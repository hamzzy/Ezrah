import { sql } from 'drizzle-orm';
import {
  check,
  index,
  integer,
  jsonb,
  pgEnum,
  pgTable,
  text,
  timestamp,
  unique,
  uniqueIndex,
  uuid,
} from 'drizzle-orm/pg-core';
import {
  CredentialType,
  EventType,
  RequestStatus,
  StepName,
  StepStatus,
} from '../domain/model';

export const requestStatusEnum = pgEnum('request_status', [
  'RECEIVED',
  'IDENTITY_VERIFICATION_IN_PROGRESS',
  'IDENTITY_VERIFICATION_DONE',
  'CLAIMS_VALIDATION_IN_PROGRESS',
  'CLAIMS_VALIDATION_DONE',
  'CREDENTIAL_SIGNING_IN_PROGRESS',
  'COMPLETED',
  'FAILED',
]);
export const stepNameEnum = pgEnum('step_name', [
  'IDENTITY_VERIFICATION',
  'CLAIMS_VALIDATION',
  'CREDENTIAL_SIGNING',
]);
export const stepStatusEnum = pgEnum('step_status', [
  'pending',
  'in_progress',
  'completed',
  'failed',
]);
export const eventTypeEnum = pgEnum('event_type', [
  'REQUEST_ACCEPTED',
  'REQUEST_RETRY_ACCEPTED',
  'STEP_STARTED',
  'STEP_COMPLETED',
  'STEP_FAILED',
  'REQUEST_COMPLETED',
  'REQUEST_FAILED',
]);
export const callbackStatusEnum = pgEnum('callback_status', [
  'pending',
  'success',
  'failed',
]);

export const credentialRequests = pgTable(
  'credential_requests',
  {
    id: uuid().defaultRandom().primaryKey(),
    idempotency_key: text().notNull().unique(),
    subject_did: text().notNull(),
    credential_type: text().$type<CredentialType>().notNull(),
    claims: jsonb().$type<Record<string, unknown>>().notNull(),
    callback_url: text(),
    status: requestStatusEnum()
      .$type<RequestStatus>()
      .notNull()
      .default('RECEIVED'),
    failed_step: stepNameEnum().$type<StepName>(),
    failure_reason: text(),
    attempt: integer().notNull().default(1),
    signed_credential: jsonb().$type<Record<string, unknown>>(),
    created_at: timestamp({ withTimezone: true }).notNull().defaultNow(),
    updated_at: timestamp({ withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [
    check(
      'credential_requests_subject_did_check',
      sql`${table.subject_did} <> ''`,
    ),
    check(
      'credential_requests_credential_type_check',
      sql`${table.credential_type} IN ('EmploymentCredential', 'IdentityCredential', 'KYCCredential')`,
    ),
    check(
      'credential_requests_claims_check',
      sql`jsonb_typeof(${table.claims}) = 'object'`,
    ),
    check('credential_requests_attempt_check', sql`${table.attempt} > 0`),
    index('credential_requests_status_idx').on(table.status),
  ],
);

export const pipelineSteps = pgTable(
  'pipeline_steps',
  {
    id: uuid().defaultRandom().primaryKey(),
    request_id: uuid()
      .notNull()
      .references(() => credentialRequests.id, { onDelete: 'cascade' }),
    step_name: stepNameEnum().$type<StepName>().notNull(),
    status: stepStatusEnum().$type<StepStatus>().notNull().default('pending'),
    attempt: integer().notNull().default(1),
    result: jsonb().$type<Record<string, unknown>>(),
    error: jsonb().$type<Record<string, unknown>>(),
    started_at: timestamp({ withTimezone: true }),
    completed_at: timestamp({ withTimezone: true }),
  },
  (table) => [
    unique('pipeline_steps_request_id_step_name_unique').on(
      table.request_id,
      table.step_name,
    ),
    check('pipeline_steps_attempt_check', sql`${table.attempt} > 0`),
  ],
);

export const pipelineEvents = pgTable(
  'pipeline_events',
  {
    id: uuid().defaultRandom().primaryKey(),
    request_id: uuid()
      .notNull()
      .references(() => credentialRequests.id, { onDelete: 'cascade' }),
    sequence_number: integer().notNull(),
    type: eventTypeEnum().$type<EventType>().notNull(),
    step: stepNameEnum().$type<StepName>(),
    attempt: integer().notNull(),
    payload: jsonb().$type<Record<string, unknown>>().notNull().default({}),
    created_at: timestamp({ withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [
    unique('pipeline_events_request_id_sequence_number_unique').on(
      table.request_id,
      table.sequence_number,
    ),
    check(
      'pipeline_events_sequence_number_check',
      sql`${table.sequence_number} > 0`,
    ),
    check('pipeline_events_attempt_check', sql`${table.attempt} > 0`),
    index('pipeline_events_request_sequence_idx').on(
      table.request_id,
      table.sequence_number,
    ),
  ],
);

export const outbox = pgTable(
  'outbox',
  {
    id: uuid().defaultRandom().primaryKey(),
    request_id: uuid()
      .notNull()
      .references(() => credentialRequests.id, { onDelete: 'cascade' }),
    topic: text().notNull(),
    key: text().notNull(),
    payload: jsonb().$type<unknown>().notNull(),
    created_at: timestamp({ withTimezone: true }).notNull().defaultNow(),
    published_at: timestamp({ withTimezone: true }),
    claimed_at: timestamp({ withTimezone: true }),
    claim_token: uuid(),
  },
  (table) => [
    index('outbox_unpublished_idx')
      .on(table.created_at)
      .where(sql`${table.published_at} IS NULL`),
  ],
);

export const callbackDeliveries = pgTable(
  'callback_deliveries',
  {
    id: uuid().defaultRandom().primaryKey(),
    request_id: uuid()
      .notNull()
      .references(() => credentialRequests.id, { onDelete: 'cascade' }),
    event_id: uuid()
      .notNull()
      .references(() => pipelineEvents.id, { onDelete: 'cascade' }),
    url: text().notNull(),
    attempt: integer().notNull(),
    status: callbackStatusEnum().notNull(),
    last_error: text(),
    delivered_at: timestamp({ withTimezone: true }),
    created_at: timestamp({ withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [
    unique('callback_deliveries_event_id_attempt_unique').on(
      table.event_id,
      table.attempt,
    ),
    uniqueIndex('callback_one_success_per_event_idx')
      .on(table.event_id)
      .where(sql`${table.status} = 'success'`),
    index('callback_deliveries_status_idx').on(table.status, table.created_at),
    check('callback_deliveries_attempt_check', sql`${table.attempt} > 0`),
  ],
);
