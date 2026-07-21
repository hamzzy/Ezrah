import { config, topics } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { RequestRecord, StepCommand, StepName } from '../domain/model';
import { KafkaService } from '../kafka/kafka.service';
import { MetricsService } from '../metrics/metrics.service';
import { StepExecutorService } from './step-executor.service';

function request(overrides: Partial<RequestRecord> = {}): RequestRecord {
  const now = new Date();
  return {
    id: '00000000-0000-4000-8000-000000000010',
    idempotency_key: 'worker-test',
    request_fingerprint: 'worker-fingerprint',
    subject_did: 'did:example:active',
    credential_type: 'EmploymentCredential',
    claims: {
      employerName: 'Ezrah',
      jobTitle: 'Engineer',
      startDate: '2024-01-01',
    },
    callback_url: null,
    status: 'RECEIVED',
    failed_step: null,
    failure_reason: null,
    attempt: 1,
    signed_credential: null,
    created_at: now,
    updated_at: now,
    ...overrides,
  };
}

function command(step: StepName): StepCommand {
  return { requestId: request().id, step, attempt: 1 };
}

type Execute = (command: StepCommand) => Promise<void>;

describe('StepExecutorService', () => {
  const original = {
    role: config.role,
    delay: config.simulatedDelayMs,
    identityFailureRate: config.identityFailureRate,
    signingFailureRate: config.signingFailureRate,
  };
  let repository: {
    startStep: jest.Mock;
    completeStep: jest.Mock;
    failStep: jest.Mock;
  };
  let kafka: { publish: jest.Mock; kafka: { consumer: jest.Mock } };
  let metrics: {
    recordConsumerFailure: jest.Mock;
    recordDlqWrite: jest.Mock;
    observeStepDuration: jest.Mock;
  };

  beforeEach(() => {
    config.simulatedDelayMs = 0;
    config.identityFailureRate = 0;
    config.signingFailureRate = 0;
    repository = {
      startStep: jest.fn(),
      completeStep: jest.fn().mockResolvedValue(true),
      failStep: jest.fn().mockResolvedValue(true),
    };
    kafka = {
      publish: jest.fn().mockResolvedValue(undefined),
      kafka: { consumer: jest.fn() },
    };
    metrics = {
      recordConsumerFailure: jest.fn(),
      recordDlqWrite: jest.fn(),
      observeStepDuration: jest.fn(),
    };
  });

  afterEach(() => {
    config.role = original.role;
    config.simulatedDelayMs = original.delay;
    config.identityFailureRate = original.identityFailureRate;
    config.signingFailureRate = original.signingFailureRate;
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  it.each<StepName>([
    'IDENTITY_VERIFICATION',
    'CLAIMS_VALIDATION',
    'CREDENTIAL_SIGNING',
  ])('completes %s successfully', async (step) => {
    const authoritative = request();
    repository.startStep.mockResolvedValue({
      execute: true,
      request: authoritative,
    });
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );

    await (service as unknown as { execute: Execute }).execute(command(step));

    expect(repository.completeStep).toHaveBeenCalledWith(
      command(step),
      expect.any(Object),
      expect.any(Number),
    );
    expect(repository.failStep).not.toHaveBeenCalled();
    expect(metrics.observeStepDuration).toHaveBeenCalledWith(
      step,
      'success',
      expect.any(Number),
    );
  });

  it('persists identity business failure instead of throwing for Kafka retry', async () => {
    repository.startStep.mockResolvedValue({
      execute: true,
      request: request({ subject_did: 'did:example:inactive' }),
    });
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );

    await (service as unknown as { execute: Execute }).execute(
      command('IDENTITY_VERIFICATION'),
    );

    expect(repository.failStep).toHaveBeenCalledWith(
      command('IDENTITY_VERIFICATION'),
      'Subject DID could not be resolved as active',
      'DID_INACTIVE',
    );
    expect(repository.completeStep).not.toHaveBeenCalled();
    expect(metrics.observeStepDuration).toHaveBeenCalledWith(
      'IDENTITY_VERIFICATION',
      'business_failure',
      expect.any(Number),
    );
  });

  it('persists deterministic claims failure as pipeline state', async () => {
    repository.startStep.mockResolvedValue({
      execute: true,
      request: request({
        claims: {
          employerName: 'Ezrah',
          jobTitle: 'Engineer',
          startDate: 'not-a-date',
        },
      }),
    });
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );

    await (service as unknown as { execute: Execute }).execute(
      command('CLAIMS_VALIDATION'),
    );

    expect(repository.failStep).toHaveBeenCalledWith(
      command('CLAIMS_VALIDATION'),
      'startDate must be a valid date',
      'CLAIMS_INVALID',
    );
    expect(repository.completeStep).not.toHaveBeenCalled();
  });

  it('does no work for duplicate, stale, or otherwise ineligible delivery', async () => {
    repository.startStep.mockResolvedValue({ execute: false });
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );

    await (service as unknown as { execute: Execute }).execute(
      command('CREDENTIAL_SIGNING'),
    );

    expect(repository.completeStep).not.toHaveBeenCalled();
    expect(repository.failStep).not.toHaveBeenCalled();
  });

  it('retries infrastructure failure three times and dead-letters the command', async () => {
    jest.useFakeTimers();
    config.role = 'identity';
    repository.startStep.mockRejectedValue(new Error('database unavailable'));
    let handler:
      | ((payload: {
          message: { value: Buffer; key: Buffer };
        }) => Promise<void>)
      | undefined;
    const consumer = {
      connect: jest.fn().mockResolvedValue(undefined),
      subscribe: jest.fn().mockResolvedValue(undefined),
      run: jest.fn().mockImplementation(async ({ eachMessage }) => {
        handler = eachMessage as typeof handler;
      }),
      disconnect: jest.fn().mockResolvedValue(undefined),
    };
    kafka.kafka.consumer.mockReturnValue(consumer);
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );
    await service.onModuleInit();

    expect(consumer.subscribe).toHaveBeenCalledWith({
      topic: topics.IDENTITY_VERIFICATION,
      fromBeginning: true,
    });

    const pending = handler!({
      message: {
        key: Buffer.from(request().id),
        value: Buffer.from(JSON.stringify(command('IDENTITY_VERIFICATION'))),
      },
    });
    await jest.runAllTimersAsync();
    await pending;

    expect(repository.startStep).toHaveBeenCalledTimes(3);
    expect(kafka.publish).toHaveBeenCalledWith(
      `${topics.IDENTITY_VERIFICATION}.dlq`,
      request().id,
      expect.objectContaining({
        command: command('IDENTITY_VERIFICATION'),
        reason: 'database unavailable',
      }),
    );
    expect(metrics.recordConsumerFailure).toHaveBeenCalledTimes(3);
    expect(metrics.recordDlqWrite).toHaveBeenCalledWith(
      'IDENTITY_VERIFICATION',
      'processing_error',
    );
    await service.onApplicationShutdown();
  });

  it('dead-letters a structurally invalid command without executing it', async () => {
    config.role = 'identity';
    let handler:
      | ((payload: {
          message: { value: Buffer; key: Buffer };
        }) => Promise<void>)
      | undefined;
    const consumer = {
      connect: jest.fn().mockResolvedValue(undefined),
      subscribe: jest.fn().mockResolvedValue(undefined),
      run: jest.fn().mockImplementation(async ({ eachMessage }) => {
        handler = eachMessage as typeof handler;
      }),
      disconnect: jest.fn().mockResolvedValue(undefined),
    };
    kafka.kafka.consumer.mockReturnValue(consumer);
    const service = new StepExecutorService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
    );
    await service.onModuleInit();

    await handler!({
      message: {
        key: Buffer.from(request().id),
        value: Buffer.from(
          JSON.stringify({
            ...command('IDENTITY_VERIFICATION'),
            attempt: 0,
          }),
        ),
      },
    });

    expect(repository.startStep).not.toHaveBeenCalled();
    expect(metrics.recordConsumerFailure).toHaveBeenCalledWith(
      'IDENTITY_VERIFICATION',
      'malformed_message',
    );
    expect(kafka.publish).toHaveBeenCalledWith(
      `${topics.IDENTITY_VERIFICATION}.dlq`,
      request().id,
      { reason: 'Malformed step command' },
    );
    expect(metrics.recordDlqWrite).toHaveBeenCalledWith(
      'IDENTITY_VERIFICATION',
      'malformed_message',
    );
    await service.onApplicationShutdown();
  });
});
