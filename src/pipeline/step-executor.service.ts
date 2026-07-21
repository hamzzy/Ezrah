import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer } from 'kafkajs';
import { config, stepGroups, topics } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { RequestRecord, StepCommand, StepName } from '../domain/model';
import { validateFullClaims, ValidationError } from '../domain/validation';
import { KafkaService } from '../kafka/kafka.service';
import {
  decodeStepCommand,
  InvalidKafkaMessageError,
} from '../kafka/message-codec';
import {
  ConsumerFailureReason,
  MetricsService,
} from '../metrics/metrics.service';
import { StructuredLogger } from '../observability/structured-logger';

class BusinessFailure extends Error {
  constructor(
    message: string,
    readonly code: string,
  ) {
    super(message);
  }
}

@Injectable()
export class StepExecutorService
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly logger = new StructuredLogger(StepExecutorService.name);
  private consumer?: Consumer;

  constructor(
    private readonly repository: PipelineRepository,
    private readonly kafka: KafkaService,
    private readonly metrics: MetricsService,
  ) {}

  async onModuleInit(): Promise<void> {
    const step = this.roleStep();
    if (!step) return;
    this.consumer = this.kafka.kafka.consumer({ groupId: stepGroups[step] });
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: topics[step],
      // A new consumer group must not skip commands published before its first
      // member joins. Existing groups still resume from their committed offsets.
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
        let command: StepCommand;
        try {
          command = decodeStepCommand(message.value.toString());
        } catch (error) {
          this.metrics.recordConsumerFailure(step, 'malformed_message');
          this.logger.warn({
            event: 'step_command_discarded',
            reason: 'malformed_message',
            validationReason:
              error instanceof InvalidKafkaMessageError
                ? error.reason
                : 'unknown',
            step,
            ...kafkaContext,
          });
          await this.deadLetter(
            step,
            'malformed_message',
            message.key?.toString() ?? 'unknown',
            { reason: 'Malformed step command' },
          );
          return;
        }
        if (
          command.step !== step ||
          message.key?.toString() !== command.requestId
        ) {
          this.metrics.recordConsumerFailure(step, 'misrouted_message');
          this.logger.warn({
            event: 'step_command_discarded',
            reason: 'misrouted_message',
            requestId: command.requestId,
            step,
            attempt: command.attempt,
            ...kafkaContext,
          });
          await this.deadLetter(
            step,
            'misrouted_message',
            message.key?.toString() ?? 'unknown',
            { reason: 'Invalid or misrouted step command', command },
          );
          return;
        }
        for (
          let infrastructureAttempt = 1;
          infrastructureAttempt <= 3;
          infrastructureAttempt += 1
        ) {
          try {
            await this.execute(command);
            this.logger.log({
              event: 'step_command_processed',
              requestId: command.requestId,
              step,
              attempt: command.attempt,
              infrastructureAttempt,
              ...kafkaContext,
            });
            return;
          } catch (error) {
            this.metrics.recordConsumerFailure(step, 'processing_error');
            this.logger.warn({
              event: 'step_command_processing_failed',
              requestId: command.requestId,
              step,
              attempt: command.attempt,
              infrastructureAttempt,
              ...kafkaContext,
              errorType: error instanceof Error ? error.name : 'UnknownError',
              errorMessage:
                error instanceof Error ? error.message : String(error),
            });
            if (infrastructureAttempt === 3) {
              this.logger.error({
                event: 'step_command_retries_exhausted',
                requestId: command.requestId,
                step,
                attempt: command.attempt,
                infrastructureAttempt,
                ...kafkaContext,
              });
              await this.deadLetter(
                step,
                'processing_error',
                command.requestId,
                {
                  command,
                  reason:
                    error instanceof Error ? error.message : String(error),
                },
              );
              this.logger.warn({
                event: 'step_command_dead_lettered',
                requestId: command.requestId,
                step,
                attempt: command.attempt,
                reason: 'processing_error',
                dlqTopic: `${topics[step]}.dlq`,
                ...kafkaContext,
              });
              return;
            }
            await this.delay(250 * 2 ** (infrastructureAttempt - 1));
          }
        }
      },
    });
    this.logger.log({
      event: 'kafka_consumer_started',
      topic: topics[step],
      consumerGroup: stepGroups[step],
      step,
    });
  }

  private async deadLetter(
    step: StepName,
    reason: ConsumerFailureReason,
    key: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    await this.kafka.publish(`${topics[step]}.dlq`, key, payload);
    this.metrics.recordDlqWrite(step, reason);
  }

  private roleStep(): StepName | null {
    const mapping: Record<string, StepName> = {
      identity: 'IDENTITY_VERIFICATION',
      claims: 'CLAIMS_VALIDATION',
      signing: 'CREDENTIAL_SIGNING',
    };
    return mapping[config.role] ?? null;
  }

  private async execute(command: StepCommand): Promise<void> {
    const started = await this.repository.startStep(command);
    if (!started.execute || !started.request) {
      this.logger.log({
        event: 'step_command_ignored',
        requestId: command.requestId,
        step: command.step,
        attempt: command.attempt,
      });
      return;
    }
    const beganAt = Date.now();
    try {
      const result = await this.perform(command.step, started.request);
      const durationMs = Date.now() - beganAt;
      await this.repository.completeStep(command, result, durationMs);
      this.metrics.observeStepDuration(command.step, 'success', durationMs);
      this.logger.log({
        event: 'pipeline_step_completed',
        requestId: command.requestId,
        step: command.step,
        attempt: command.attempt,
        durationMs,
      });
    } catch (error) {
      const durationMs = Date.now() - beganAt;
      if (
        error instanceof BusinessFailure ||
        error instanceof ValidationError
      ) {
        await this.repository.failStep(
          command,
          error.message,
          error instanceof BusinessFailure ? error.code : 'CLAIMS_INVALID',
        );
        this.metrics.observeStepDuration(
          command.step,
          'business_failure',
          durationMs,
        );
        this.logger.warn({
          event: 'pipeline_step_failed',
          requestId: command.requestId,
          step: command.step,
          attempt: command.attempt,
          durationMs,
          failureKind: 'business',
          errorCode:
            error instanceof BusinessFailure ? error.code : 'CLAIMS_INVALID',
        });
        return;
      }
      this.metrics.observeStepDuration(
        command.step,
        'infrastructure_failure',
        durationMs,
      );
      throw error;
    }
  }

  private async perform(
    step: StepName,
    request: RequestRecord,
  ): Promise<Record<string, unknown>> {
    if (step === 'IDENTITY_VERIFICATION') {
      await this.delay(config.simulatedDelayMs);
      if (
        request.subject_did.includes('inactive') ||
        Math.random() < config.identityFailureRate
      ) {
        throw new BusinessFailure(
          'Subject DID could not be resolved as active',
          'DID_INACTIVE',
        );
      }
      return { resolved: true, active: true };
    }
    if (step === 'CLAIMS_VALIDATION') {
      validateFullClaims(request.credential_type, request.claims);
      return { valid: true };
    }
    await this.delay(config.simulatedDelayMs);
    if (Math.random() < config.signingFailureRate) {
      throw new BusinessFailure(
        'Credential signer rejected the request',
        'SIGNING_FAILED',
      );
    }
    return {
      '@context': ['https://www.w3.org/2018/credentials/v1'],
      id: `urn:uuid:${request.id}`,
      type: ['VerifiableCredential', request.credential_type],
      issuer: 'did:example:ezrah',
      issuanceDate: new Date().toISOString(),
      credentialSubject: { id: request.subject_did, ...request.claims },
      proof: {
        type: 'SimulatedProof2026',
        proofValue: `simulated:${request.id}:${request.attempt}`,
      },
    };
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.consumer) await this.consumer.disconnect();
  }
}
