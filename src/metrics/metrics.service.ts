import { createServer, Server } from 'http';
import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from 'prom-client';
import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { config } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { StepName, steps } from '../domain/model';
import { StructuredLogger } from '../observability/structured-logger';

export type ConsumerName = StepName | 'CALLBACK_DISPATCHER';

export type CallbackOutcome =
  | 'success'
  | 'retryable_http_failure'
  | 'permanent_http_failure'
  | 'network_failure'
  | 'timeout'
  | 'blocked_destination';

export type ConsumerFailureReason =
  'malformed_message' | 'misrouted_message' | 'processing_error';

export type StepOutcome =
  'success' | 'business_failure' | 'infrastructure_failure';

@Injectable()
export class MetricsService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new StructuredLogger(MetricsService.name);
  private readonly registry = new Registry();
  private server?: Server;

  private readonly outboxPublishes = new Counter({
    name: 'credential_pipeline_outbox_publish_total',
    help: 'Outbox messages published to Kafka, partitioned by outcome.',
    labelNames: ['outcome'] as const,
    registers: [this.registry],
  });

  private readonly oldestUnpublishedAge = new Gauge({
    name: 'credential_pipeline_outbox_oldest_unpublished_age_seconds',
    help: 'Age in seconds of the oldest unpublished outbox row; zero when empty.',
    registers: [this.registry],
    collect: async () => {
      if (!['outbox', 'all'].includes(config.role)) return;
      try {
        this.oldestUnpublishedAge.set(
          await this.repository.oldestUnpublishedOutboxAgeSeconds(),
        );
      } catch (error) {
        this.logger.warn({
          event: 'outbox_age_collection_failed',
          errorType: error instanceof Error ? error.name : 'UnknownError',
          errorMessage: error instanceof Error ? error.message : String(error),
        });
      }
    },
  });

  private readonly consumerFailures = new Counter({
    name: 'credential_pipeline_kafka_consumer_failures_total',
    help: 'Kafka consumer failures by consumer and bounded reason.',
    labelNames: ['consumer', 'reason'] as const,
    registers: [this.registry],
  });

  private readonly dlqWrites = new Counter({
    name: 'credential_pipeline_kafka_dlq_writes_total',
    help: 'Step commands successfully written to a dead-letter topic.',
    labelNames: ['step', 'reason'] as const,
    registers: [this.registry],
  });

  private readonly callbackAttempts = new Counter({
    name: 'credential_pipeline_callback_attempts_total',
    help: 'Callback HTTP attempts by terminal outcome.',
    labelNames: ['outcome'] as const,
    registers: [this.registry],
  });

  private readonly stepDuration = new Histogram({
    name: 'credential_pipeline_step_duration_seconds',
    help: 'Pipeline step execution duration by step and outcome.',
    labelNames: ['step', 'outcome'] as const,
    buckets: [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
    registers: [this.registry],
  });

  constructor(private readonly repository: PipelineRepository) {
    this.registry.setDefaultLabels({ process_role: config.role });
    this.initializeApplicationSeries();
    collectDefaultMetrics({
      register: this.registry,
      prefix: 'credential_pipeline_',
    });
  }

  private initializeApplicationSeries(): void {
    if (['outbox', 'all'].includes(config.role)) {
      for (const outcome of ['success', 'failure'] as const) {
        this.outboxPublishes.inc({ outcome }, 0);
      }
    }
    const reasons: ConsumerFailureReason[] = [
      'malformed_message',
      'misrouted_message',
      'processing_error',
    ];
    const roleStep: Partial<Record<string, StepName>> = {
      identity: 'IDENTITY_VERIFICATION',
      claims: 'CLAIMS_VALIDATION',
      signing: 'CREDENTIAL_SIGNING',
    };
    const currentStep = roleStep[config.role];
    const consumers: ConsumerName[] =
      config.role === 'all'
        ? [...steps, 'CALLBACK_DISPATCHER']
        : config.role === 'callback'
          ? ['CALLBACK_DISPATCHER']
          : currentStep
            ? [currentStep]
            : [];
    for (const consumer of consumers) {
      for (const reason of reasons) {
        this.consumerFailures.inc({ consumer, reason }, 0);
      }
    }
    const instrumentedSteps: readonly StepName[] =
      config.role === 'all' ? steps : currentStep ? [currentStep] : [];
    for (const step of instrumentedSteps) {
      for (const reason of reasons) {
        this.dlqWrites.inc({ step, reason }, 0);
      }
    }
    const callbackOutcomes: CallbackOutcome[] = [
      'success',
      'retryable_http_failure',
      'permanent_http_failure',
      'network_failure',
      'timeout',
      'blocked_destination',
    ];
    if (['callback', 'all'].includes(config.role)) {
      for (const outcome of callbackOutcomes) {
        this.callbackAttempts.inc({ outcome }, 0);
      }
    }
    const stepOutcomes: StepOutcome[] = [
      'success',
      'business_failure',
      'infrastructure_failure',
    ];
    for (const step of instrumentedSteps) {
      for (const outcome of stepOutcomes) {
        this.stepDuration.zero({ step, outcome });
      }
    }
  }

  async onModuleInit(): Promise<void> {
    if (!config.metricsEnabled) return;
    this.server = createServer((request, response) => {
      if (request.method !== 'GET' || request.url !== '/metrics') {
        response.writeHead(404).end();
        return;
      }
      void this.render()
        .then((body) => {
          response.writeHead(200, {
            'content-type': this.registry.contentType,
            'cache-control': 'no-store',
          });
          response.end(body);
        })
        .catch((error: unknown) => {
          this.logger.error({
            event: 'metrics_render_failed',
            errorType: error instanceof Error ? error.name : 'UnknownError',
            errorMessage:
              error instanceof Error ? error.message : String(error),
          });
          response.writeHead(500).end();
        });
    });
    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject);
      this.server!.listen(config.metricsPort, config.metricsHost, () => {
        this.server!.off('error', reject);
        resolve();
      });
    });
    this.logger.log({
      event: 'metrics_listener_started',
      host: config.metricsHost,
      port: config.metricsPort,
    });
  }

  render(): Promise<string> {
    return this.registry.metrics();
  }

  recordOutboxPublish(outcome: 'success' | 'failure'): void {
    this.outboxPublishes.inc({ outcome });
  }

  recordConsumerFailure(
    consumer: ConsumerName,
    reason: ConsumerFailureReason,
  ): void {
    this.consumerFailures.inc({ consumer, reason });
  }

  recordDlqWrite(step: StepName, reason: ConsumerFailureReason): void {
    this.dlqWrites.inc({ step, reason });
  }

  recordCallbackAttempt(outcome: CallbackOutcome): void {
    this.callbackAttempts.inc({ outcome });
  }

  observeStepDuration(
    step: StepName,
    outcome: StepOutcome,
    durationMs: number,
  ): void {
    this.stepDuration.observe({ step, outcome }, durationMs / 1000);
  }

  async onApplicationShutdown(): Promise<void> {
    if (!this.server) return;
    await new Promise<void>((resolve, reject) => {
      this.server!.close((error) => (error ? reject(error) : resolve()));
    });
  }
}
