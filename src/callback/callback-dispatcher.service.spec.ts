import { config } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { PipelineEvent, RequestRecord } from '../domain/model';
import { UnsafeCallbackUrlError } from '../domain/callback-url';
import { KafkaService } from '../kafka/kafka.service';
import { MetricsService } from '../metrics/metrics.service';
import { CallbackDispatcherService } from './callback-dispatcher.service';
import { CallbackHttpClient } from './callback-http-client';

const event: PipelineEvent = {
  eventId: '00000000-0000-4000-8000-000000000020',
  requestId: '00000000-0000-4000-8000-000000000021',
  sequenceNumber: 8,
  type: 'REQUEST_COMPLETED',
  attempt: 1,
  timestamp: new Date().toISOString(),
  payload: { credential: { id: 'credential' } },
};

function request(
  callbackUrl: string | null = 'https://caller.example/callback',
): RequestRecord {
  const now = new Date();
  return {
    id: event.requestId,
    idempotency_key: 'callback-test',
    request_fingerprint: 'callback-fingerprint',
    subject_did: 'did:example:callback',
    credential_type: 'EmploymentCredential',
    claims: {},
    callback_url: callbackUrl,
    status: 'COMPLETED',
    failed_step: null,
    failure_reason: null,
    attempt: 1,
    signed_credential: {},
    created_at: now,
    updated_at: now,
  };
}

type Dispatch = (event: PipelineEvent) => Promise<void>;

describe('CallbackDispatcherService', () => {
  const original = {
    role: config.role,
    maxAttempts: config.callbackMaxAttempts,
    timeoutMs: config.callbackTimeoutMs,
  };
  let repository: {
    callbackContext: jest.Mock;
    beginCallbackAttempt: jest.Mock;
    completeCallbackAttempt: jest.Mock;
  };
  let kafka: { kafka: { consumer: jest.Mock } };
  let metrics: {
    recordCallbackAttempt: jest.Mock;
    recordConsumerFailure: jest.Mock;
  };
  let http: { postJson: jest.Mock };
  let service: CallbackDispatcherService;

  beforeEach(() => {
    let nextAttempt = 0;
    config.callbackMaxAttempts = 3;
    config.callbackTimeoutMs = 100;
    repository = {
      callbackContext: jest.fn().mockResolvedValue({
        request: request(),
        alreadyDelivered: false,
      }),
      beginCallbackAttempt: jest.fn().mockImplementation(async () => ({
        id: '00000000-0000-4000-8000-000000000022',
        attempt: (nextAttempt += 1),
      })),
      completeCallbackAttempt: jest.fn().mockResolvedValue(undefined),
    };
    kafka = { kafka: { consumer: jest.fn() } };
    metrics = {
      recordCallbackAttempt: jest.fn(),
      recordConsumerFailure: jest.fn(),
    };
    http = {
      postJson: jest.fn(),
    };
    service = new CallbackDispatcherService(
      repository as unknown as PipelineRepository,
      kafka as unknown as KafkaService,
      metrics as unknown as MetricsService,
      http as unknown as CallbackHttpClient,
    );
  });

  afterEach(() => {
    config.role = original.role;
    config.callbackMaxAttempts = original.maxAttempts;
    config.callbackTimeoutMs = original.timeoutMs;
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  it('delivers a terminal event with a stable idempotency key', async () => {
    http.postJson.mockResolvedValue({ ok: true, status: 204 });

    await (service as unknown as { dispatch: Dispatch }).dispatch(event);

    expect(http.postJson).toHaveBeenCalledWith(
      request().callback_url,
      JSON.stringify(event),
      event.eventId,
      expect.any(AbortSignal),
    );
    expect(repository.beginCallbackAttempt).toHaveBeenCalledWith(
      event.eventId,
      event.requestId,
      request().callback_url,
    );
    expect(repository.completeCallbackAttempt).toHaveBeenCalledWith(
      '00000000-0000-4000-8000-000000000022',
      true,
    );
    expect(metrics.recordCallbackAttempt).toHaveBeenCalledWith('success');
  });

  it('does not redeliver an event already recorded as successful', async () => {
    repository.callbackContext.mockResolvedValue({
      request: request(),
      alreadyDelivered: true,
    });

    await (service as unknown as { dispatch: Dispatch }).dispatch(event);

    expect(http.postJson).not.toHaveBeenCalled();
    expect(repository.beginCallbackAttempt).not.toHaveBeenCalled();
    expect(repository.completeCallbackAttempt).not.toHaveBeenCalled();
    expect(metrics.recordCallbackAttempt).not.toHaveBeenCalled();
  });

  it('skips terminal events when the request has no callback URL', async () => {
    repository.callbackContext.mockResolvedValue({
      request: request(null),
      alreadyDelivered: false,
    });

    await (service as unknown as { dispatch: Dispatch }).dispatch(event);

    expect(http.postJson).not.toHaveBeenCalled();
    expect(repository.beginCallbackAttempt).not.toHaveBeenCalled();
    expect(repository.completeCallbackAttempt).not.toHaveBeenCalled();
    expect(metrics.recordCallbackAttempt).not.toHaveBeenCalled();
  });

  it('does not retry a permanent 4xx response', async () => {
    http.postJson.mockResolvedValue({ ok: false, status: 400 });

    await (service as unknown as { dispatch: Dispatch }).dispatch(event);

    expect(http.postJson).toHaveBeenCalledTimes(1);
    expect(repository.completeCallbackAttempt).toHaveBeenCalledWith(
      '00000000-0000-4000-8000-000000000022',
      false,
      'HTTP 400',
    );
    expect(metrics.recordCallbackAttempt).toHaveBeenCalledWith(
      'permanent_http_failure',
    );
  });

  it('retries retryable HTTP failures and records every attempt', async () => {
    jest.useFakeTimers();
    http.postJson
      .mockResolvedValueOnce({ ok: false, status: 503 })
      .mockResolvedValueOnce({ ok: true, status: 204 });

    const pending = (service as unknown as { dispatch: Dispatch }).dispatch(
      event,
    );
    await jest.runAllTimersAsync();
    await pending;

    expect(http.postJson).toHaveBeenCalledTimes(2);
    expect(repository.completeCallbackAttempt).toHaveBeenNthCalledWith(
      1,
      '00000000-0000-4000-8000-000000000022',
      false,
      'HTTP 503',
    );
    expect(repository.completeCallbackAttempt).toHaveBeenNthCalledWith(
      2,
      '00000000-0000-4000-8000-000000000022',
      true,
    );
    expect(repository.beginCallbackAttempt).toHaveBeenCalledTimes(2);
    expect(metrics.recordCallbackAttempt.mock.calls).toEqual([
      ['retryable_http_failure'],
      ['success'],
    ]);
  });

  it('aborts a timed-out request and records the timeout', async () => {
    jest.useFakeTimers();
    config.callbackMaxAttempts = 1;
    config.callbackTimeoutMs = 10;
    http.postJson.mockImplementation(
      async (_url, _body, _key, signal: AbortSignal) =>
        new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            const error = new Error('aborted');
            error.name = 'AbortError';
            reject(error);
          });
        }),
    );

    const pending = (service as unknown as { dispatch: Dispatch }).dispatch(
      event,
    );
    await jest.advanceTimersByTimeAsync(10);
    await pending;

    expect(repository.completeCallbackAttempt).toHaveBeenCalledWith(
      '00000000-0000-4000-8000-000000000022',
      false,
      'AbortError',
    );
    expect(metrics.recordCallbackAttempt).toHaveBeenCalledWith('timeout');
  });

  it('records and permanently blocks an unsafe resolved destination', async () => {
    http.postJson.mockRejectedValue(
      new UnsafeCallbackUrlError('private destination'),
    );

    await (service as unknown as { dispatch: Dispatch }).dispatch(event);

    expect(http.postJson).toHaveBeenCalledTimes(1);
    expect(repository.completeCallbackAttempt).toHaveBeenCalledWith(
      '00000000-0000-4000-8000-000000000022',
      false,
      'Blocked callback destination',
    );
    expect(metrics.recordCallbackAttempt).toHaveBeenCalledWith(
      'blocked_destination',
    );
  });

  it('filters non-terminal events before callback lookup', async () => {
    config.role = 'callback';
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
    await service.onModuleInit();

    expect(consumer.subscribe).toHaveBeenCalledWith({
      topic: 'credentials.pipeline-events',
      fromBeginning: true,
    });

    await handler!({
      message: {
        key: Buffer.from(event.requestId),
        value: Buffer.from(
          JSON.stringify({
            ...event,
            type: 'STEP_COMPLETED',
            step: 'CREDENTIAL_SIGNING',
            payload: { durationMs: 10 },
          }),
        ),
      },
    });

    expect(repository.callbackContext).not.toHaveBeenCalled();
    await service.onApplicationShutdown();
  });

  it('counts and discards malformed Kafka events', async () => {
    config.role = 'callback';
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
    await service.onModuleInit();

    await handler!({
      message: {
        key: Buffer.from(event.requestId),
        value: Buffer.from('{invalid'),
      },
    });

    expect(metrics.recordConsumerFailure).toHaveBeenCalledWith(
      'CALLBACK_DISPATCHER',
      'malformed_message',
    );
    expect(repository.callbackContext).not.toHaveBeenCalled();
    await service.onApplicationShutdown();
  });

  it('counts and discards structurally invalid Kafka events', async () => {
    config.role = 'callback';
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
    await service.onModuleInit();

    await handler!({
      message: {
        key: Buffer.from(event.requestId),
        value: Buffer.from(JSON.stringify({ ...event, attempt: 0 })),
      },
    });

    expect(metrics.recordConsumerFailure).toHaveBeenCalledWith(
      'CALLBACK_DISPATCHER',
      'malformed_message',
    );
    expect(repository.callbackContext).not.toHaveBeenCalled();
    await service.onApplicationShutdown();
  });

  it('counts and discards an event published under the wrong key', async () => {
    config.role = 'callback';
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
    await service.onModuleInit();

    await handler!({
      message: {
        key: Buffer.from('00000000-0000-4000-8000-000000000099'),
        value: Buffer.from(JSON.stringify(event)),
      },
    });

    expect(metrics.recordConsumerFailure).toHaveBeenCalledWith(
      'CALLBACK_DISPATCHER',
      'misrouted_message',
    );
    expect(repository.callbackContext).not.toHaveBeenCalled();
    await service.onApplicationShutdown();
  });
});
