import { status as grpcStatus } from '@grpc/grpc-js';
import { Subject } from 'rxjs';
import { PipelineRepository } from '../database/pipeline.repository';
import { PipelineEvent, RequestRecord } from '../domain/model';
import { IdempotencyConflictError } from '../domain/validation';
import { NotificationService } from '../observation/notification.service';
import { CredentialController } from './credential.controller';

const requestId = '00000000-0000-4000-8000-000000000001';

function request(): RequestRecord {
  const now = new Date();
  return {
    id: requestId,
    idempotency_key: 'watch-test',
    request_fingerprint: 'watch-fingerprint',
    subject_did: 'did:example:watch',
    credential_type: 'EmploymentCredential',
    claims: {},
    callback_url: null,
    status: 'RECEIVED',
    failed_step: null,
    failure_reason: null,
    attempt: 1,
    signed_credential: null,
    created_at: now,
    updated_at: now,
  };
}

function event(sequenceNumber: number): PipelineEvent {
  const base = {
    eventId: `00000000-0000-4000-8000-${sequenceNumber.toString().padStart(12, '0')}`,
    requestId,
    sequenceNumber,
    attempt: 1,
    timestamp: new Date(sequenceNumber * 1000).toISOString(),
  };
  return sequenceNumber === 1
    ? {
        ...base,
        type: 'REQUEST_ACCEPTED',
        payload: {
          subjectDid: 'did:example:watch',
          credentialType: 'EmploymentCredential',
        },
      }
    : {
        ...base,
        type: 'STEP_STARTED',
        step: 'IDENTITY_VERIFICATION',
        payload: {},
      };
}

const flush = (): Promise<void> =>
  new Promise((resolve) => setImmediate(resolve));

describe('CredentialController WatchRequest', () => {
  let repository: jest.Mocked<
    Pick<PipelineRepository, 'getRequest' | 'listEvents' | 'submit'>
  >;
  let requestEvents: Subject<void>;
  let controller: CredentialController;

  beforeEach(() => {
    repository = {
      getRequest: jest.fn().mockResolvedValue(request()),
      listEvents: jest.fn().mockResolvedValue([]),
      submit: jest.fn(),
    };
    requestEvents = new Subject<void>();
    controller = new CredentialController(
      repository as unknown as PipelineRepository,
      {
        watch: jest.fn().mockReturnValue(requestEvents),
      } as unknown as NotificationService,
    );
  });

  it('reports reuse of an idempotency key for different input', async () => {
    repository.submit.mockRejectedValue(
      new IdempotencyConflictError(
        'idempotencyKey is already associated with a different request',
      ),
    );

    await expect(
      controller.submit({
        subjectDid: 'did:example:subject',
        credentialType: 'EmploymentCredential',
        claimsJson: '{}',
        idempotencyKey: 'shared-key',
      }),
    ).rejects.toMatchObject({
      error: {
        code: grpcStatus.ALREADY_EXISTS,
        message:
          'idempotencyKey is already associated with a different request',
      },
    });
  });

  it('replays durable history in sequence order', async () => {
    repository.listEvents.mockResolvedValueOnce([event(1), event(2)]);
    const received: Array<Record<string, unknown>> = [];
    const subscription = controller
      .watch({ requestId })
      .subscribe((value) => received.push(value));

    await flush();

    expect(received.map((value) => value.sequenceNumber)).toEqual([1, 2]);
    expect(repository.listEvents).toHaveBeenCalledWith(requestId, 0);
    subscription.unsubscribe();
  });

  it('does not miss an event emitted during replay', async () => {
    repository.listEvents
      .mockImplementationOnce(async () => {
        requestEvents.next();
        return [event(1)];
      })
      .mockResolvedValueOnce([event(2)]);
    const received: number[] = [];
    const subscription = controller
      .watch({ requestId })
      .subscribe((value) => received.push(value.sequenceNumber as number));

    await flush();

    expect(received).toEqual([1, 2]);
    expect(repository.listEvents).toHaveBeenNthCalledWith(2, requestId, 1);
    subscription.unsubscribe();
  });

  it('retries durable catch-up when it detects a sequence gap', async () => {
    repository.listEvents
      .mockResolvedValueOnce([event(3)])
      .mockResolvedValueOnce([event(2), event(3)]);
    const received: number[] = [];
    const subscription = controller
      .watch({ requestId, afterSequenceNumber: 1 })
      .subscribe((value) => received.push(value.sequenceNumber as number));

    await flush();

    expect(received).toEqual([2, 3]);
    expect(repository.listEvents).toHaveBeenCalledTimes(2);
    subscription.unsubscribe();
  });

  it('terminates with DATA_LOSS when a sequence gap persists', async () => {
    repository.listEvents.mockResolvedValue([event(3)]);
    const error = await new Promise<unknown>((resolve) => {
      controller
        .watch({ requestId, afterSequenceNumber: 1 })
        .subscribe({ error: resolve });
    });

    expect((error as { getError(): { code: number } }).getError().code).toBe(
      grpcStatus.DATA_LOSS,
    );
    expect(repository.listEvents).toHaveBeenCalledTimes(2);
  });

  it('removes the notification subscription on client disconnect', async () => {
    const subscription = controller.watch({ requestId }).subscribe();
    expect(requestEvents.observed).toBe(true);

    subscription.unsubscribe();
    await flush();

    expect(requestEvents.observed).toBe(false);
  });

  it.each(['getStatus', 'retry'] as const)(
    'rejects an invalid request ID in %s before querying Postgres',
    async (method) => {
      let error: unknown;
      try {
        await controller[method]({ requestId: '<REQUEST_ID>' });
      } catch (caught) {
        error = caught;
      }

      expect((error as { getError(): { code: number } }).getError()).toEqual({
        code: grpcStatus.INVALID_ARGUMENT,
        message: 'requestId must be a valid UUID',
      });
      expect(repository.getRequest).not.toHaveBeenCalled();
    },
  );

  it('rejects an invalid WatchRequest ID before creating the stream', () => {
    let error: unknown;
    try {
      controller.watch({ requestId: '<REQUEST_ID>' });
    } catch (caught) {
      error = caught;
    }

    expect((error as { getError(): { code: number } }).getError()).toEqual({
      code: grpcStatus.INVALID_ARGUMENT,
      message: 'requestId must be a valid UUID',
    });
    expect(repository.getRequest).not.toHaveBeenCalled();
    expect(requestEvents.observed).toBe(false);
  });

  it.each([-1, 1.5])(
    'rejects invalid WatchRequest cursor %s before creating the stream',
    (afterSequenceNumber) => {
      let error: unknown;
      try {
        controller.watch({ requestId, afterSequenceNumber });
      } catch (caught) {
        error = caught;
      }

      expect((error as { getError(): { code: number } }).getError()).toEqual({
        code: grpcStatus.INVALID_ARGUMENT,
        message: 'afterSequenceNumber must be a non-negative integer',
      });
      expect(repository.getRequest).not.toHaveBeenCalled();
      expect(requestEvents.observed).toBe(false);
    },
  );
});
