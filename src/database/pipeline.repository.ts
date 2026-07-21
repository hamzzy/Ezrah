import { Injectable } from '@nestjs/common';
import { randomUUID } from 'crypto';
import { and, asc, eq, gt, isNull, or, sql } from 'drizzle-orm';
import { topics } from '../config';
import {
  EventType,
  EventPayloadMap,
  PipelineEvent,
  RequestRecord,
  RequestStatus,
  StepCommand,
  StepName,
  SubmitInput,
  steps,
} from '../domain/model';
import {
  deriveIdempotencyKey,
  deriveRequestFingerprint,
  IdempotencyConflictError,
  validateSubmission,
} from '../domain/validation';
import { DatabaseService, DatabaseTransaction } from './database.service';
import {
  callbackDeliveries,
  credentialRequests,
  outbox,
  pipelineEvents,
  pipelineSteps,
} from './schema';

const nextStep: Partial<Record<StepName, StepName>> = {
  IDENTITY_VERIFICATION: 'CLAIMS_VALIDATION',
  CLAIMS_VALIDATION: 'CREDENTIAL_SIGNING',
};
const inProgressStatus: Record<StepName, RequestStatus> = {
  IDENTITY_VERIFICATION: 'IDENTITY_VERIFICATION_IN_PROGRESS',
  CLAIMS_VALIDATION: 'CLAIMS_VALIDATION_IN_PROGRESS',
  CREDENTIAL_SIGNING: 'CREDENTIAL_SIGNING_IN_PROGRESS',
};
const doneStatus: Record<StepName, RequestStatus> = {
  IDENTITY_VERIFICATION: 'IDENTITY_VERIFICATION_DONE',
  CLAIMS_VALIDATION: 'CLAIMS_VALIDATION_DONE',
  CREDENTIAL_SIGNING: 'COMPLETED',
};

interface ClaimedOutboxRow {
  id: string;
  topic: string;
  key: string;
  payload: unknown;
  claim_token: string;
}

@Injectable()
export class PipelineRepository {
  constructor(private readonly database: DatabaseService) {}

  private topicFor(step: StepName): string {
    return topics[step];
  }

  private async appendEvent<Type extends EventType>(
    tx: DatabaseTransaction,
    request: RequestRecord,
    type: Type,
    payload: EventPayloadMap[Type],
    ...stepArgument: Type extends
      'STEP_STARTED' | 'STEP_COMPLETED' | 'STEP_FAILED'
      ? [StepName]
      : []
  ): Promise<PipelineEvent> {
    const step = stepArgument[0] as StepName | undefined;
    const [sequence] = await tx
      .select({
        value: sql<number>`coalesce(max(${pipelineEvents.sequence_number}), 0) + 1`,
      })
      .from(pipelineEvents)
      .where(eq(pipelineEvents.request_id, request.id));
    const [row] = await tx
      .insert(pipelineEvents)
      .values({
        request_id: request.id,
        sequence_number: sequence.value,
        type,
        step: step ?? null,
        attempt: request.attempt,
        payload,
      })
      .returning({
        id: pipelineEvents.id,
        sequence_number: pipelineEvents.sequence_number,
        created_at: pipelineEvents.created_at,
      });
    const event = {
      eventId: row.id,
      requestId: request.id,
      sequenceNumber: row.sequence_number,
      type,
      ...(step ? { step } : {}),
      attempt: request.attempt,
      timestamp: row.created_at.toISOString(),
      payload,
    } as PipelineEvent;
    await this.enqueue(tx, request.id, topics.PIPELINE_EVENTS, event);
    await tx.execute(
      sql`select pg_notify('pipeline_events', ${JSON.stringify({
        requestId: request.id,
        eventId: event.eventId,
        sequenceNumber: event.sequenceNumber,
      })})`,
    );
    return event;
  }

  private async enqueue(
    tx: DatabaseTransaction,
    requestId: string,
    topic: string,
    payload: PipelineEvent | StepCommand,
  ): Promise<void> {
    await tx.insert(outbox).values({
      request_id: requestId,
      topic,
      key: requestId,
      payload,
    });
  }

  async submit(
    input: SubmitInput,
  ): Promise<{ request: RequestRecord; created: boolean }> {
    const credentialType = validateSubmission(input);
    const fingerprint = deriveRequestFingerprint(input);
    const key = input.idempotencyKey?.trim() || deriveIdempotencyKey(input);
    return this.database.transaction(async (tx) => {
      const [request] = await tx
        .insert(credentialRequests)
        .values({
          idempotency_key: key,
          request_fingerprint: fingerprint,
          subject_did: input.subjectDid,
          credential_type: credentialType,
          claims: input.claims,
          callback_url: input.callbackUrl ?? null,
        })
        .onConflictDoNothing({ target: credentialRequests.idempotency_key })
        .returning();
      if (!request) {
        const [existing] = await tx
          .select()
          .from(credentialRequests)
          .where(eq(credentialRequests.idempotency_key, key))
          .limit(1);
        const existingFingerprint = existing.request_fingerprint.startsWith(
          'legacy:',
        )
          ? deriveRequestFingerprint({
              subjectDid: existing.subject_did,
              credentialType: existing.credential_type,
              claims: existing.claims,
              ...(existing.callback_url
                ? { callbackUrl: existing.callback_url }
                : {}),
            })
          : existing.request_fingerprint;
        if (existingFingerprint !== fingerprint) {
          throw new IdempotencyConflictError(
            'idempotencyKey is already associated with a different request',
          );
        }
        if (existing.request_fingerprint.startsWith('legacy:')) {
          await tx
            .update(credentialRequests)
            .set({ request_fingerprint: existingFingerprint })
            .where(eq(credentialRequests.id, existing.id));
        }
        return { request: existing, created: false };
      }
      await tx.insert(pipelineSteps).values(
        steps.map((step) => ({
          request_id: request.id,
          step_name: step,
        })),
      );
      await this.appendEvent(tx, request, 'REQUEST_ACCEPTED', {
        subjectDid: request.subject_did,
        credentialType: request.credential_type,
      });
      await this.enqueue(tx, request.id, topics.IDENTITY_VERIFICATION, {
        requestId: request.id,
        step: 'IDENTITY_VERIFICATION',
        attempt: request.attempt,
      });
      return { request, created: true };
    });
  }

  async getRequest(id: string): Promise<RequestRecord | null> {
    const [request] = await this.database.db
      .select()
      .from(credentialRequests)
      .where(eq(credentialRequests.id, id))
      .limit(1);
    return request ?? null;
  }

  async listEvents(requestId: string, after = 0): Promise<PipelineEvent[]> {
    const rows = await this.database.db
      .select()
      .from(pipelineEvents)
      .where(
        and(
          eq(pipelineEvents.request_id, requestId),
          gt(pipelineEvents.sequence_number, after),
        ),
      )
      .orderBy(asc(pipelineEvents.sequence_number));
    return rows.map((row) => ({
      eventId: row.id,
      requestId: row.request_id,
      sequenceNumber: row.sequence_number,
      type: row.type,
      ...(row.step ? { step: row.step } : {}),
      attempt: row.attempt,
      timestamp: row.created_at.toISOString(),
      payload: row.payload,
    })) as PipelineEvent[];
  }

  async startStep(
    command: StepCommand,
  ): Promise<{ execute: boolean; request?: RequestRecord }> {
    return this.database.transaction(async (tx) => {
      const [request] = await tx
        .select()
        .from(credentialRequests)
        .where(eq(credentialRequests.id, command.requestId))
        .for('update');
      if (
        !request ||
        request.attempt !== command.attempt ||
        request.status === 'FAILED' ||
        request.status === 'COMPLETED'
      ) {
        return { execute: false };
      }
      const [step] = await tx
        .select()
        .from(pipelineSteps)
        .where(
          and(
            eq(pipelineSteps.request_id, request.id),
            eq(pipelineSteps.step_name, command.step),
          ),
        )
        .for('update');
      if (
        !step ||
        step.attempt !== command.attempt ||
        ['completed', 'failed'].includes(step.status)
      ) {
        return { execute: false };
      }
      if (step.status === 'pending') {
        const changed = await tx
          .update(pipelineSteps)
          .set({ status: 'in_progress', started_at: new Date() })
          .where(
            and(
              eq(pipelineSteps.request_id, request.id),
              eq(pipelineSteps.step_name, command.step),
              eq(pipelineSteps.status, 'pending'),
              eq(pipelineSteps.attempt, command.attempt),
            ),
          )
          .returning({ id: pipelineSteps.id });
        if (!changed.length) return { execute: false };
        await tx
          .update(credentialRequests)
          .set({
            status: inProgressStatus[command.step],
            updated_at: new Date(),
          })
          .where(eq(credentialRequests.id, request.id));
        await this.appendEvent(tx, request, 'STEP_STARTED', {}, command.step);
      }
      return { execute: true, request };
    });
  }

  async completeStep(
    command: StepCommand,
    result: Record<string, unknown>,
    durationMs: number,
  ): Promise<boolean> {
    return this.database.transaction(async (tx) => {
      const [request] = await tx
        .select()
        .from(credentialRequests)
        .where(eq(credentialRequests.id, command.requestId))
        .for('update');
      if (!request || request.attempt !== command.attempt) return false;
      const changed = await tx
        .update(pipelineSteps)
        .set({ status: 'completed', result, completed_at: new Date() })
        .where(
          and(
            eq(pipelineSteps.request_id, request.id),
            eq(pipelineSteps.step_name, command.step),
            eq(pipelineSteps.status, 'in_progress'),
            eq(pipelineSteps.attempt, command.attempt),
          ),
        )
        .returning({ id: pipelineSteps.id });
      if (!changed.length) return false;
      const final = command.step === 'CREDENTIAL_SIGNING';
      await tx
        .update(credentialRequests)
        .set({
          status: doneStatus[command.step],
          signed_credential: final ? result : null,
          failed_step: null,
          failure_reason: null,
          updated_at: new Date(),
        })
        .where(eq(credentialRequests.id, request.id));
      await this.appendEvent(
        tx,
        request,
        'STEP_COMPLETED',
        { durationMs },
        command.step,
      );
      if (final) {
        await this.appendEvent(tx, request, 'REQUEST_COMPLETED', {
          credential: result,
        });
      } else {
        const following = nextStep[command.step] as StepName;
        await this.enqueue(tx, request.id, this.topicFor(following), {
          requestId: request.id,
          step: following,
          attempt: request.attempt,
        });
      }
      return true;
    });
  }

  async failStep(
    command: StepCommand,
    reason: string,
    errorCode: string,
  ): Promise<boolean> {
    return this.database.transaction(async (tx) => {
      const [request] = await tx
        .select()
        .from(credentialRequests)
        .where(eq(credentialRequests.id, command.requestId))
        .for('update');
      if (!request || request.attempt !== command.attempt) return false;
      const changed = await tx
        .update(pipelineSteps)
        .set({
          status: 'failed',
          error: { reason, errorCode },
          completed_at: new Date(),
        })
        .where(
          and(
            eq(pipelineSteps.request_id, request.id),
            eq(pipelineSteps.step_name, command.step),
            eq(pipelineSteps.status, 'in_progress'),
            eq(pipelineSteps.attempt, command.attempt),
          ),
        )
        .returning({ id: pipelineSteps.id });
      if (!changed.length) return false;
      await tx
        .update(credentialRequests)
        .set({
          status: 'FAILED',
          failed_step: command.step,
          failure_reason: reason,
          updated_at: new Date(),
        })
        .where(eq(credentialRequests.id, request.id));
      await this.appendEvent(
        tx,
        request,
        'STEP_FAILED',
        { reason, errorCode, retryable: true },
        command.step,
      );
      await this.appendEvent(tx, request, 'REQUEST_FAILED', {
        failedStep: command.step,
        reason,
      });
      return true;
    });
  }

  async retry(requestId: string): Promise<RequestRecord | null> {
    return this.database.transaction(async (tx) => {
      const [request] = await tx
        .select()
        .from(credentialRequests)
        .where(eq(credentialRequests.id, requestId))
        .for('update');
      if (!request || request.status !== 'FAILED' || !request.failed_step) {
        return null;
      }
      const failedStep = request.failed_step;
      const attempt = request.attempt + 1;
      const [retried] = await tx
        .update(credentialRequests)
        .set({
          status: 'RECEIVED',
          attempt,
          failed_step: null,
          failure_reason: null,
          updated_at: new Date(),
        })
        .where(
          and(
            eq(credentialRequests.id, request.id),
            eq(credentialRequests.status, 'FAILED'),
          ),
        )
        .returning();
      if (!retried) return null;
      await tx
        .update(pipelineSteps)
        .set({
          status: 'pending',
          attempt,
          result: null,
          error: null,
          started_at: null,
          completed_at: null,
        })
        .where(
          and(
            eq(pipelineSteps.request_id, request.id),
            eq(pipelineSteps.step_name, failedStep),
          ),
        );
      await tx
        .update(pipelineSteps)
        .set({ attempt })
        .where(
          and(
            eq(pipelineSteps.request_id, request.id),
            eq(pipelineSteps.status, 'pending'),
          ),
        );
      await this.appendEvent(tx, retried, 'REQUEST_RETRY_ACCEPTED', {
        failedStep,
      });
      await this.enqueue(tx, request.id, this.topicFor(failedStep), {
        requestId: request.id,
        step: failedStep,
        attempt,
      });
      return retried;
    });
  }

  async claimOutbox(limit: number): Promise<ClaimedOutboxRow[]> {
    const token = randomUUID();
    return this.database.transaction(async (tx) => {
      const selected = tx.$with('selected').as(
        tx
          .select({ id: outbox.id })
          .from(outbox)
          .where(
            and(
              isNull(outbox.published_at),
              or(
                isNull(outbox.claimed_at),
                sql`${outbox.claimed_at} < now() - interval '1 minute'`,
              ),
            ),
          )
          .orderBy(asc(outbox.created_at))
          .limit(limit)
          .for('update', { skipLocked: true }),
      );
      const rows = await tx
        .with(selected)
        .update(outbox)
        .set({ claimed_at: new Date(), claim_token: token })
        .from(selected)
        .where(eq(outbox.id, selected.id))
        .returning({
          id: outbox.id,
          topic: outbox.topic,
          key: outbox.key,
          payload: outbox.payload,
          claim_token: outbox.claim_token,
        });
      return rows.map((row) => ({
        ...row,
        claim_token: row.claim_token as string,
      }));
    });
  }

  async oldestUnpublishedOutboxAgeSeconds(): Promise<number> {
    const [row] = await this.database.db
      .select({
        ageSeconds: sql<number>`coalesce(extract(epoch from (now() - min(${outbox.created_at}))), 0)::double precision`,
      })
      .from(outbox)
      .where(isNull(outbox.published_at));
    return Math.max(0, Number(row?.ageSeconds ?? 0));
  }

  async markOutboxPublished(id: string, token: string): Promise<void> {
    await this.database.db
      .update(outbox)
      .set({ published_at: new Date(), claimed_at: null, claim_token: null })
      .where(and(eq(outbox.id, id), eq(outbox.claim_token, token)));
  }

  async releaseOutboxClaim(id: string, token: string): Promise<void> {
    await this.database.db
      .update(outbox)
      .set({ claimed_at: null, claim_token: null })
      .where(and(eq(outbox.id, id), eq(outbox.claim_token, token)));
  }

  async callbackContext(
    eventId: string,
  ): Promise<{ request: RequestRecord; alreadyDelivered: boolean } | null> {
    const [event] = await this.database.db
      .select({ request_id: pipelineEvents.request_id })
      .from(pipelineEvents)
      .where(eq(pipelineEvents.id, eventId))
      .limit(1);
    if (!event) return null;
    const request = await this.getRequest(event.request_id);
    if (!request) return null;
    const [delivered] = await this.database.db
      .select({ id: callbackDeliveries.id })
      .from(callbackDeliveries)
      .where(
        and(
          eq(callbackDeliveries.event_id, eventId),
          eq(callbackDeliveries.status, 'success'),
        ),
      )
      .limit(1);
    return { request, alreadyDelivered: Boolean(delivered) };
  }

  async beginCallbackAttempt(
    eventId: string,
    requestId: string,
    url: string,
  ): Promise<{ id: string; attempt: number } | null> {
    return this.database.transaction(async (tx) => {
      const [event] = await tx
        .select({ id: pipelineEvents.id })
        .from(pipelineEvents)
        .where(
          and(
            eq(pipelineEvents.id, eventId),
            eq(pipelineEvents.request_id, requestId),
          ),
        )
        .for('update');
      if (!event) return null;
      const [next] = await tx
        .select({
          attempt: sql<number>`coalesce(max(${callbackDeliveries.attempt}), 0) + 1`,
        })
        .from(callbackDeliveries)
        .where(eq(callbackDeliveries.event_id, eventId));
      const [delivery] = await tx
        .insert(callbackDeliveries)
        .values({
          request_id: requestId,
          event_id: eventId,
          url,
          attempt: next.attempt,
          status: 'pending',
        })
        .returning({ id: callbackDeliveries.id });
      return { id: delivery.id, attempt: next.attempt };
    });
  }

  async completeCallbackAttempt(
    deliveryId: string,
    success: boolean,
    error?: string,
  ): Promise<void> {
    await this.database.db
      .update(callbackDeliveries)
      .set({
        status: success ? 'success' : 'failed',
        last_error: error ?? null,
        delivered_at: success ? new Date() : null,
      })
      .where(
        and(
          eq(callbackDeliveries.id, deliveryId),
          eq(callbackDeliveries.status, 'pending'),
        ),
      );
  }
}
