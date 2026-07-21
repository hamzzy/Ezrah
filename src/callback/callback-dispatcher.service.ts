import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer } from 'kafkajs';
import { config, topics } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { PipelineEvent } from '../domain/model';
import { UnsafeCallbackUrlError } from '../domain/callback-url';
import { KafkaService } from '../kafka/kafka.service';
import {
  decodePipelineEvent,
  InvalidKafkaMessageError,
} from '../kafka/message-codec';
import { MetricsService } from '../metrics/metrics.service';
import { StructuredLogger } from '../observability/structured-logger';
import { CallbackHttpClient } from './callback-http-client';

@Injectable()
export class CallbackDispatcherService
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly logger = new StructuredLogger(
    CallbackDispatcherService.name,
  );
  private consumer?: Consumer;

  constructor(
    private readonly repository: PipelineRepository,
    private readonly kafka: KafkaService,
    private readonly metrics: MetricsService,
    private readonly http: CallbackHttpClient,
  ) {}

  async onModuleInit(): Promise<void> {
    if (!['callback', 'all'].includes(config.role)) return;
    this.consumer = this.kafka.kafka.consumer({
      groupId: 'callback-dispatcher',
    });
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: topics.PIPELINE_EVENTS,
      // New groups replay durable events; callback delivery records make that
      // replay idempotent. Existing groups resume from committed offsets.
      fromBeginning: true,
    });
    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        if (!message.value) return;
        const kafkaContext = {
          topic,
          partition,
          offset: message.offset,
        };
        let event: PipelineEvent;
        try {
          event = decodePipelineEvent(message.value.toString());
        } catch (error) {
          this.metrics.recordConsumerFailure(
            'CALLBACK_DISPATCHER',
            'malformed_message',
          );
          this.logger.warn({
            event: 'pipeline_event_discarded',
            reason: 'malformed_message',
            validationReason:
              error instanceof InvalidKafkaMessageError
                ? error.reason
                : 'unknown',
            ...kafkaContext,
          });
          return;
        }
        if (message.key?.toString() !== event.requestId) {
          this.metrics.recordConsumerFailure(
            'CALLBACK_DISPATCHER',
            'misrouted_message',
          );
          this.logger.warn({
            event: 'pipeline_event_discarded',
            reason: 'misrouted_message',
            eventId: event.eventId,
            requestId: event.requestId,
            attempt: event.attempt,
            eventType: event.type,
            ...kafkaContext,
          });
          return;
        }
        if (!['REQUEST_COMPLETED', 'REQUEST_FAILED'].includes(event.type)) {
          return;
        }
        try {
          await this.dispatch(event);
          this.logger.log({
            event: 'pipeline_event_processed',
            eventId: event.eventId,
            requestId: event.requestId,
            attempt: event.attempt,
            eventType: event.type,
            ...kafkaContext,
          });
        } catch (error) {
          this.metrics.recordConsumerFailure(
            'CALLBACK_DISPATCHER',
            'processing_error',
          );
          this.logger.error({
            event: 'pipeline_event_processing_failed',
            eventId: event.eventId,
            requestId: event.requestId,
            attempt: event.attempt,
            eventType: event.type,
            ...kafkaContext,
            errorType: error instanceof Error ? error.name : 'UnknownError',
            errorMessage:
              error instanceof Error ? error.message : String(error),
          });
          throw error;
        }
      },
    });
  }

  private async dispatch(event: PipelineEvent): Promise<void> {
    const context = await this.repository.callbackContext(event.eventId);
    if (!context || !context.request.callback_url || context.alreadyDelivered)
      return;
    const url = context.request.callback_url;
    for (
      let dispatchAttempt = 1;
      dispatchAttempt <= config.callbackMaxAttempts;
      dispatchAttempt += 1
    ) {
      const delivery = await this.repository.beginCallbackAttempt(
        event.eventId,
        event.requestId,
        url,
      );
      if (!delivery) throw new Error('Callback event no longer exists');
      const controller = new AbortController();
      const timeout = setTimeout(
        () => controller.abort(),
        config.callbackTimeoutMs,
      );
      try {
        const response = await this.http.postJson(
          url,
          JSON.stringify(event),
          event.eventId,
          controller.signal,
        );
        if (response.ok) {
          this.metrics.recordCallbackAttempt('success');
          await this.repository.completeCallbackAttempt(delivery.id, true);
          this.logDelivery(event, delivery.attempt, delivery.id, 'success');
          return;
        }
        const retryable =
          response.status === 408 ||
          response.status === 429 ||
          response.status >= 500;
        this.metrics.recordCallbackAttempt(
          retryable ? 'retryable_http_failure' : 'permanent_http_failure',
        );
        await this.repository.completeCallbackAttempt(
          delivery.id,
          false,
          `HTTP ${response.status}`,
        );
        this.logDelivery(
          event,
          delivery.attempt,
          delivery.id,
          retryable ? 'retryable_http_failure' : 'permanent_http_failure',
          response.status,
        );
        if (!retryable) return;
      } catch (error) {
        if (error instanceof UnsafeCallbackUrlError) {
          this.metrics.recordCallbackAttempt('blocked_destination');
          await this.repository.completeCallbackAttempt(
            delivery.id,
            false,
            'Blocked callback destination',
          );
          this.logDelivery(
            event,
            delivery.attempt,
            delivery.id,
            'blocked_destination',
          );
          return;
        }
        const outcome =
          error instanceof Error && error.name === 'AbortError'
            ? 'timeout'
            : 'network_failure';
        this.metrics.recordCallbackAttempt(outcome);
        await this.repository.completeCallbackAttempt(
          delivery.id,
          false,
          error instanceof Error ? error.name : 'NetworkError',
        );
        this.logDelivery(event, delivery.attempt, delivery.id, outcome);
      } finally {
        clearTimeout(timeout);
      }
      if (dispatchAttempt < config.callbackMaxAttempts)
        await new Promise((resolve) =>
          setTimeout(resolve, 250 * 2 ** (dispatchAttempt - 1)),
        );
    }
    this.logger.warn({
      event: 'callback_retries_exhausted',
      eventId: event.eventId,
      requestId: event.requestId,
      attempt: event.attempt,
      deliveryAttempts: config.callbackMaxAttempts,
    });
  }

  private logDelivery(
    event: PipelineEvent,
    deliveryAttempt: number,
    deliveryId: string | null,
    outcome: string,
    httpStatus?: number,
  ): void {
    this.logger.log({
      event: 'callback_attempt_completed',
      eventId: event.eventId,
      requestId: event.requestId,
      attempt: event.attempt,
      deliveryAttempt,
      deliveryId: deliveryId ?? undefined,
      outcome,
      httpStatus,
    });
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.consumer) await this.consumer.disconnect();
  }
}
