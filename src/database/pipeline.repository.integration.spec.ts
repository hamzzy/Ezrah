import { randomUUID } from 'crypto';
import { config } from '../config';
import { StepCommand, SubmitInput } from '../domain/model';
import { IdempotencyConflictError } from '../domain/validation';
import { DatabaseService } from './database.service';
import { PipelineRepository } from './pipeline.repository';

const describeWithDatabase = process.env.TEST_DATABASE_URL
  ? describe
  : describe.skip;

describeWithDatabase('PipelineRepository integration', () => {
  let database: DatabaseService;
  let repository: PipelineRepository;
  const requestIds: string[] = [];

  beforeAll(() => {
    process.env.DATABASE_URL = process.env.TEST_DATABASE_URL;
    // config is evaluated before this hook, so update its test-only value.
    config.databaseUrl = process.env.TEST_DATABASE_URL as string;
    database = new DatabaseService();
    repository = new PipelineRepository(database);
  });

  afterEach(async () => {
    await database.pool.query(
      'DROP TRIGGER IF EXISTS reject_outbox_for_atomicity ON outbox',
    );
    await database.pool.query(
      'DROP FUNCTION IF EXISTS reject_outbox_for_atomicity()',
    );
  });

  afterAll(async () => {
    if (requestIds.length) {
      await database.pool.query(
        'DELETE FROM credential_requests WHERE id = ANY($1::uuid[])',
        [requestIds],
      );
    }
    await database.onApplicationShutdown();
  });

  function input(key = randomUUID()): SubmitInput {
    return {
      subjectDid: 'did:polygon:integration',
      credentialType: 'EmploymentCredential',
      claims: {
        employerName: 'Ezrah',
        jobTitle: 'Engineer',
        startDate: '2024-01-01',
      },
      idempotencyKey: key,
    };
  }

  it('serializes concurrent duplicate submissions into one request', async () => {
    const submission = input();
    const results = await Promise.all(
      Array.from({ length: 8 }, () => repository.submit(submission)),
    );
    const ids = new Set(results.map((result) => result.request.id));
    expect(ids.size).toBe(1);
    expect(results.filter((result) => result.created)).toHaveLength(1);
    requestIds.push(results[0].request.id);
    expect(await repository.listEvents(results[0].request.id)).toHaveLength(1);
  });

  it('rejects reuse of an idempotency key for different request content', async () => {
    const original = input();
    const created = await repository.submit(original);
    requestIds.push(created.request.id);

    await expect(
      repository.submit({
        ...original,
        claims: { ...original.claims, jobTitle: 'Different role' },
      }),
    ).rejects.toBeInstanceOf(IdempotencyConflictError);
  });

  it('rejects missing required claims before persistence', async () => {
    const idempotencyKey = randomUUID();
    await expect(
      repository.submit({
        ...input(idempotencyKey),
        claims: { employerName: 'Ezrah', startDate: '2024-01-01' },
      }),
    ).rejects.toThrow('Missing required claims: jobTitle');

    const persisted = await database.pool.query(
      'SELECT 1 FROM credential_requests WHERE idempotency_key = $1',
      [idempotencyKey],
    );
    expect(persisted.rowCount).toBe(0);
  });

  it('rejects retry for a request that is not failed', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);

    expect(await repository.retry(created.request.id)).toBeNull();
    expect((await repository.getRequest(created.request.id))?.attempt).toBe(1);
  });

  it('persists ordered transitions and ignores duplicate completion', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };
    expect((await repository.startStep(command)).execute).toBe(true);
    expect(await repository.completeStep(command, { active: true }, 10)).toBe(
      true,
    );
    expect(await repository.completeStep(command, { active: true }, 10)).toBe(
      false,
    );
    const events = await repository.listEvents(created.request.id);
    expect(events.map((event) => event.sequenceNumber)).toEqual([1, 2, 3]);
    expect(events.map((event) => event.type)).toEqual([
      'REQUEST_ACCEPTED',
      'STEP_STARTED',
      'STEP_COMPLETED',
    ]);
    const downstream = await database.pool.query<{ topic: string }>(
      `SELECT topic FROM outbox
       WHERE request_id = $1 AND topic = 'credentials.claims-validation'`,
      [created.request.id],
    );
    expect(downstream.rows).toHaveLength(1);
  });

  it('rejects an invalid completion transition without publishing downstream work', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };

    expect(await repository.completeStep(command, { active: true }, 10)).toBe(
      false,
    );
    const downstream = await database.pool.query(
      `SELECT 1 FROM outbox
       WHERE request_id = $1 AND topic = 'credentials.claims-validation'`,
      [created.request.id],
    );
    expect(downstream.rowCount).toBe(0);
  });

  it('persists failure events and never enqueues downstream work', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };
    await repository.startStep(command);

    expect(
      await repository.failStep(command, 'DID inactive', 'DID_INACTIVE'),
    ).toBe(true);

    const events = await repository.listEvents(created.request.id);
    expect(events.map((item) => item.type)).toEqual([
      'REQUEST_ACCEPTED',
      'STEP_STARTED',
      'STEP_FAILED',
      'REQUEST_FAILED',
    ]);
    const downstream = await database.pool.query(
      `SELECT 1 FROM outbox
       WHERE request_id = $1 AND topic = 'credentials.claims-validation'`,
      [created.request.id],
    );
    expect(downstream.rowCount).toBe(0);
  });

  it('retries from failure, retains completed work, and rejects stale commands', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const identity: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };
    await repository.startStep(identity);
    await repository.completeStep(identity, { active: true }, 10);
    const claims: StepCommand = {
      requestId: created.request.id,
      step: 'CLAIMS_VALIDATION',
      attempt: 1,
    };
    await repository.startStep(claims);
    await repository.failStep(claims, 'invalid claim', 'CLAIMS_INVALID');

    const retried = await repository.retry(created.request.id);
    expect(retried?.attempt).toBe(2);
    expect(retried?.failed_step).toBeNull();
    expect((await repository.startStep(claims)).execute).toBe(false);

    const steps = await database.pool.query<{
      step_name: string;
      status: string;
      attempt: number;
    }>(
      `SELECT step_name, status, attempt FROM pipeline_steps
       WHERE request_id = $1 ORDER BY step_name`,
      [created.request.id],
    );
    expect(steps.rows).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          step_name: 'IDENTITY_VERIFICATION',
          status: 'completed',
          attempt: 1,
        }),
        expect.objectContaining({
          step_name: 'CLAIMS_VALIDATION',
          status: 'pending',
          attempt: 2,
        }),
        expect.objectContaining({
          step_name: 'CREDENTIAL_SIGNING',
          status: 'pending',
          attempt: 2,
        }),
      ]),
    );
  });

  it('leases outbox rows in distinct SKIP LOCKED batches', async () => {
    const first = await repository.submit(input());
    const second = await repository.submit(input());
    requestIds.push(first.request.id, second.request.id);

    const [firstBatch, secondBatch] = await Promise.all([
      repository.claimOutbox(1),
      repository.claimOutbox(1),
    ]);
    expect(firstBatch).toHaveLength(1);
    expect(secondBatch).toHaveLength(1);
    expect(firstBatch[0].id).not.toBe(secondBatch[0].id);
    expect(firstBatch[0].claim_token).toEqual(expect.any(String));
    expect(secondBatch[0].claim_token).toEqual(expect.any(String));

    await repository.markOutboxPublished(
      firstBatch[0].id,
      firstBatch[0].claim_token,
    );
    await repository.releaseOutboxClaim(
      secondBatch[0].id,
      secondBatch[0].claim_token,
    );
  });

  it('reports the durable age of the oldest unpublished outbox row', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    await database.pool.query(
      `UPDATE outbox
       SET created_at = now() - interval '10 seconds'
       WHERE request_id = $1 AND published_at IS NULL`,
      [created.request.id],
    );

    expect(
      await repository.oldestUnpublishedOutboxAgeSeconds(),
    ).toBeGreaterThanOrEqual(9);
  });

  it('allocates callback attempt numbers monotonically across redelivery', async () => {
    const created = await repository.submit({
      ...input(),
      callbackUrl: 'https://caller.example/callback',
    });
    requestIds.push(created.request.id);
    const [event] = await repository.listEvents(created.request.id);

    const first = await repository.beginCallbackAttempt(
      event.eventId,
      event.requestId,
      'https://caller.example/callback',
    );
    const second = await repository.beginCallbackAttempt(
      event.eventId,
      event.requestId,
      'https://caller.example/callback',
    );

    expect(first?.attempt).toBe(1);
    expect(second?.attempt).toBe(2);
    await repository.completeCallbackAttempt(second!.id, true);
    expect(
      (await repository.callbackContext(event.eventId))?.alreadyDelivered,
    ).toBe(true);
  });

  it('allows only one concurrent retry attempt', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };
    await repository.startStep(command);
    await repository.failStep(command, 'DID inactive', 'DID_INACTIVE');

    const retries = await Promise.all(
      Array.from({ length: 8 }, () => repository.retry(created.request.id)),
    );

    expect(retries.filter(Boolean)).toHaveLength(1);
    expect((await repository.getRequest(created.request.id))?.attempt).toBe(2);
    const events = await repository.listEvents(created.request.id);
    expect(
      events.filter((item) => item.type === 'REQUEST_RETRY_ACCEPTED'),
    ).toHaveLength(1);
  });

  it('serializes concurrent terminal writers into one monotonic event sequence', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'CREDENTIAL_SIGNING',
      attempt: 1,
    };
    await repository.startStep(command);

    const results = await Promise.all([
      repository.completeStep(command, { credential: true }, 10),
      repository.failStep(command, 'signer failed', 'SIGNING_FAILED'),
    ]);

    expect(results.filter(Boolean)).toHaveLength(1);
    const events = await repository.listEvents(created.request.id);
    expect(events.map((item) => item.sequenceNumber)).toEqual([1, 2, 3, 4]);
    expect(new Set(events.map((item) => item.sequenceNumber)).size).toBe(4);
  });

  it('rolls back request, step, event, and outbox writes when a transition fails', async () => {
    const created = await repository.submit(input());
    requestIds.push(created.request.id);
    const command: StepCommand = {
      requestId: created.request.id,
      step: 'IDENTITY_VERIFICATION',
      attempt: 1,
    };
    await repository.startStep(command);
    const beforeOutbox = await database.pool.query<{ count: string }>(
      'SELECT count(*) FROM outbox WHERE request_id = $1',
      [created.request.id],
    );
    await database.pool.query(`
      CREATE FUNCTION reject_outbox_for_atomicity() RETURNS trigger AS $$
      BEGIN
        IF NEW.request_id = '${created.request.id}'::uuid THEN
          RAISE EXCEPTION 'forced outbox failure';
        END IF;
        RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;
      CREATE TRIGGER reject_outbox_for_atomicity
      BEFORE INSERT ON outbox
      FOR EACH ROW EXECUTE FUNCTION reject_outbox_for_atomicity();
    `);

    let transitionError: unknown;
    try {
      await repository.completeStep(command, { active: true }, 10);
    } catch (error) {
      transitionError = error;
    }
    expect(transitionError).toBeInstanceOf(Error);
    expect(
      (transitionError as Error & { cause?: Error }).cause?.message,
    ).toContain('forced outbox failure');

    const [step, current, events, afterOutbox] = await Promise.all([
      database.pool.query<{ status: string }>(
        `SELECT status FROM pipeline_steps
         WHERE request_id = $1 AND step_name = 'IDENTITY_VERIFICATION'`,
        [created.request.id],
      ),
      repository.getRequest(created.request.id),
      repository.listEvents(created.request.id),
      database.pool.query<{ count: string }>(
        'SELECT count(*) FROM outbox WHERE request_id = $1',
        [created.request.id],
      ),
    ]);
    expect(step.rows[0].status).toBe('in_progress');
    expect(current?.status).toBe('IDENTITY_VERIFICATION_IN_PROGRESS');
    expect(events.map((item) => item.type)).toEqual([
      'REQUEST_ACCEPTED',
      'STEP_STARTED',
    ]);
    expect(afterOutbox.rows[0].count).toBe(beforeOutbox.rows[0].count);
  });
});
