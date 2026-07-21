import { randomUUID } from 'crypto';
import { resolve } from 'path';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';

interface SubmitRequest {
  subjectDid: string;
  credentialType: string;
  claimsJson: string;
  idempotencyKey: string;
}

interface RequestId {
  requestId: string;
}

interface RequestStatus {
  requestId: string;
  status: string;
  attempt: number;
  signedCredentialJson?: string;
  duplicate: boolean;
}

interface PipelineEvent {
  requestId: string;
  sequenceNumber: number;
  type: string;
  step?: string;
  attempt: number;
  payloadJson: string;
}

interface CredentialPipelineClient extends grpc.Client {
  submitCredentialRequest(
    request: SubmitRequest,
    callback: grpc.requestCallback<RequestStatus>,
  ): grpc.ClientUnaryCall;
  getRequestStatus(
    request: RequestId,
    callback: grpc.requestCallback<RequestStatus>,
  ): grpc.ClientUnaryCall;
  retryRequest(
    request: RequestId,
    callback: grpc.requestCallback<RequestStatus>,
  ): grpc.ClientUnaryCall;
  watchRequest(request: {
    requestId: string;
    afterSequenceNumber: number;
  }): grpc.ClientReadableStream<PipelineEvent>;
}

type UnaryMethod<Request> = (
  request: Request,
  callback: grpc.requestCallback<RequestStatus>,
) => grpc.ClientUnaryCall;

const endpoint = process.env.GRPC_URL ?? 'localhost:50051';
const definition = protoLoader.loadSync(
  resolve(__dirname, '../src/proto/credential_pipeline.proto'),
  { keepCase: false, defaults: true, oneofs: true },
);
const descriptor = grpc.loadPackageDefinition(definition) as unknown as {
  credential: {
    v1: { CredentialPipeline: grpc.ServiceClientConstructor };
  };
};

function unary<Request>(
  method: UnaryMethod<Request>,
  request: Request,
): Promise<RequestStatus> {
  return new Promise((resolvePromise, reject) => {
    method(request, (error, response) => {
      if (error) reject(error);
      else if (response) resolvePromise(response);
      else reject(new Error('gRPC method returned no response'));
    });
  });
}

describe('CredentialPipeline gRPC API (e2e)', () => {
  let client: CredentialPipelineClient;

  beforeAll(async () => {
    client = new descriptor.credential.v1.CredentialPipeline(
      endpoint,
      grpc.credentials.createInsecure(),
    ) as unknown as CredentialPipelineClient;

    await new Promise<void>((resolvePromise, reject) => {
      client.waitForReady(Date.now() + 15_000, (error) => {
        if (error) reject(error);
        else resolvePromise();
      });
    });
  });

  afterAll(() => client.close());

  const submit = (request: SubmitRequest): Promise<RequestStatus> =>
    unary(client.submitCredentialRequest.bind(client), request);

  const getStatus = (requestId: string): Promise<RequestStatus> =>
    unary(client.getRequestStatus.bind(client), { requestId });

  const retry = (requestId: string): Promise<RequestStatus> =>
    unary(client.retryRequest.bind(client), { requestId });

  function watchUntilTerminal(requestId: string): Promise<PipelineEvent[]> {
    return new Promise((resolvePromise, reject) => {
      const events: PipelineEvent[] = [];
      const stream = client.watchRequest({
        requestId,
        afterSequenceNumber: 0,
      });
      let settled = false;

      const finish = (action: () => void): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        stream.cancel();
        action();
      };
      const timeout = setTimeout(
        () =>
          finish(() =>
            reject(new Error(`Timed out watching request ${requestId}`)),
          ),
        20_000,
      );

      stream.on('data', (event: PipelineEvent) => {
        events.push(event);
        if (['REQUEST_COMPLETED', 'REQUEST_FAILED'].includes(event.type)) {
          finish(() => resolvePromise(events));
        }
      });
      stream.on('error', (error: grpc.ServiceError) => {
        if (!settled) finish(() => reject(error));
      });
      stream.on('end', () => {
        if (!settled) {
          finish(() =>
            reject(new Error('WatchRequest ended before terminal event')),
          );
        }
      });
    });
  }

  it('rejects invalid submissions at the gRPC boundary', async () => {
    await expect(
      submit({
        subjectDid: 'did:polygon:0xinvalid',
        credentialType: 'EmploymentCredential',
        claimsJson: JSON.stringify({ employerName: 'Ezrah' }),
        idempotencyKey: `e2e-invalid-${randomUUID()}`,
      }),
    ).rejects.toMatchObject({ code: grpc.status.INVALID_ARGUMENT });
  });

  it('rejects an idempotency key reused for different input', async () => {
    const idempotencyKey = `e2e-conflict-${randomUUID()}`;
    const request: SubmitRequest = {
      subjectDid: `did:polygon:0x${randomUUID().replace(/-/g, '')}`,
      credentialType: 'EmploymentCredential',
      claimsJson: JSON.stringify({
        employerName: 'Ezrah',
        jobTitle: 'Engineer',
        startDate: '2026-07-21',
      }),
      idempotencyKey,
    };

    await submit(request);

    await expect(
      submit({
        ...request,
        claimsJson: JSON.stringify({
          employerName: 'Different employer',
          jobTitle: 'Engineer',
          startDate: '2026-07-21',
        }),
      }),
    ).rejects.toMatchObject({
      code: grpc.status.ALREADY_EXISTS,
      details: 'idempotencyKey is already associated with a different request',
    });
  });

  it('deduplicates submissions and streams one ordered pipeline to completion', async () => {
    const subjectDid = `did:polygon:0x${randomUUID().replace(/-/g, '')}`;
    const request: SubmitRequest = {
      subjectDid,
      credentialType: 'EmploymentCredential',
      claimsJson: JSON.stringify({
        employerName: 'Ezrah',
        jobTitle: 'Principal Engineer',
        startDate: '2026-07-21',
      }),
      idempotencyKey: `e2e-${randomUUID()}`,
    };

    const first = await submit(request);
    const watch = watchUntilTerminal(first.requestId);
    const duplicate = await submit(request);
    const events = await watch;

    expect(first.duplicate).toBe(false);
    expect(duplicate).toMatchObject({
      requestId: first.requestId,
      duplicate: true,
    });
    expect(events.map((event) => event.sequenceNumber)).toEqual([
      1, 2, 3, 4, 5, 6, 7, 8,
    ]);
    expect(events.map((event) => event.type)).toEqual([
      'REQUEST_ACCEPTED',
      'STEP_STARTED',
      'STEP_COMPLETED',
      'STEP_STARTED',
      'STEP_COMPLETED',
      'STEP_STARTED',
      'STEP_COMPLETED',
      'REQUEST_COMPLETED',
    ]);
    expect(
      events
        .filter((event) => event.type === 'STEP_STARTED')
        .map((event) => event.step),
    ).toEqual([
      'IDENTITY_VERIFICATION',
      'CLAIMS_VALIDATION',
      'CREDENTIAL_SIGNING',
    ]);
    expect(events.every((event) => event.requestId === first.requestId)).toBe(
      true,
    );
    expect(events.every((event) => event.attempt === 1)).toBe(true);

    const completed = await getStatus(first.requestId);
    const credential = JSON.parse(
      completed.signedCredentialJson ?? 'null',
    ) as Record<string, unknown>;
    expect(completed).toMatchObject({ status: 'COMPLETED', attempt: 1 });
    expect(credential).toMatchObject({
      id: `urn:uuid:${first.requestId}`,
      credentialSubject: { id: subjectDid, employerName: 'Ezrah' },
      proof: {
        type: 'SimulatedProof2026',
        proofValue: `simulated:${first.requestId}:1`,
      },
    });

    await expect(retry(first.requestId)).rejects.toMatchObject({
      code: grpc.status.FAILED_PRECONDITION,
    });
  });
});
