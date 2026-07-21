import {
  EventType,
  credentialTypes,
  PipelineEvent,
  StepCommand,
  StepName,
  steps,
} from '../domain/model';
import { isUuid } from '../domain/identifier';

const eventTypes: readonly EventType[] = [
  'REQUEST_ACCEPTED',
  'REQUEST_RETRY_ACCEPTED',
  'STEP_STARTED',
  'STEP_COMPLETED',
  'STEP_FAILED',
  'REQUEST_COMPLETED',
  'REQUEST_FAILED',
];

const stepEventTypes: readonly EventType[] = [
  'STEP_STARTED',
  'STEP_COMPLETED',
  'STEP_FAILED',
];

export class InvalidKafkaMessageError extends Error {
  constructor(readonly reason: string) {
    super(reason);
    this.name = 'InvalidKafkaMessageError';
  }
}

function parseObject(serialized: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(serialized) as unknown;
  } catch {
    throw new InvalidKafkaMessageError('invalid_json');
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new InvalidKafkaMessageError('expected_object');
  }
  return value as Record<string, unknown>;
}

function isStep(value: unknown): value is StepName {
  return typeof value === 'string' && steps.includes(value as StepName);
}

function isEventType(value: unknown): value is EventType {
  return typeof value === 'string' && eventTypes.includes(value as EventType);
}

function isPositiveInteger(value: unknown): value is number {
  return Number.isInteger(value) && (value as number) > 0;
}

function requireUuid(value: unknown, field: string): asserts value is string {
  if (!isUuid(value)) {
    throw new InvalidKafkaMessageError(`invalid_${field}`);
  }
}

function requireString(value: unknown, field: string): asserts value is string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new InvalidKafkaMessageError(`invalid_${field}`);
  }
}

function requireStep(value: unknown, field: string): asserts value is StepName {
  if (!isStep(value)) {
    throw new InvalidKafkaMessageError(`invalid_${field}`);
  }
}

export function decodeStepCommand(serialized: string): StepCommand {
  const value = parseObject(serialized);
  requireUuid(value.requestId, 'request_id');
  if (!isStep(value.step)) {
    throw new InvalidKafkaMessageError('invalid_step');
  }
  if (!isPositiveInteger(value.attempt)) {
    throw new InvalidKafkaMessageError('invalid_attempt');
  }
  return {
    requestId: value.requestId,
    step: value.step,
    attempt: value.attempt,
  };
}

export function decodePipelineEvent(serialized: string): PipelineEvent {
  const value = parseObject(serialized);
  requireUuid(value.eventId, 'event_id');
  requireUuid(value.requestId, 'request_id');
  if (!isPositiveInteger(value.sequenceNumber)) {
    throw new InvalidKafkaMessageError('invalid_sequence_number');
  }
  if (!isEventType(value.type)) {
    throw new InvalidKafkaMessageError('invalid_event_type');
  }
  if (!isPositiveInteger(value.attempt)) {
    throw new InvalidKafkaMessageError('invalid_attempt');
  }
  if (
    typeof value.timestamp !== 'string' ||
    !Number.isFinite(Date.parse(value.timestamp))
  ) {
    throw new InvalidKafkaMessageError('invalid_timestamp');
  }
  if (
    !value.payload ||
    typeof value.payload !== 'object' ||
    Array.isArray(value.payload)
  ) {
    throw new InvalidKafkaMessageError('invalid_payload');
  }

  const requiresStep = stepEventTypes.includes(value.type);
  if (requiresStep && !isStep(value.step)) {
    throw new InvalidKafkaMessageError('missing_or_invalid_step');
  }
  if (!requiresStep && value.step !== undefined) {
    throw new InvalidKafkaMessageError('unexpected_step');
  }

  const payload = value.payload as Record<string, unknown>;
  switch (value.type) {
    case 'REQUEST_ACCEPTED':
      requireString(payload.subjectDid, 'subject_did');
      if (
        typeof payload.credentialType !== 'string' ||
        !credentialTypes.includes(
          payload.credentialType as (typeof credentialTypes)[number],
        )
      ) {
        throw new InvalidKafkaMessageError('invalid_credential_type');
      }
      break;
    case 'REQUEST_RETRY_ACCEPTED':
      requireStep(payload.failedStep, 'failed_step');
      break;
    case 'STEP_STARTED':
      break;
    case 'STEP_COMPLETED':
      if (
        typeof payload.durationMs !== 'number' ||
        !Number.isFinite(payload.durationMs) ||
        payload.durationMs < 0
      ) {
        throw new InvalidKafkaMessageError('invalid_duration_ms');
      }
      break;
    case 'STEP_FAILED':
      requireString(payload.reason, 'reason');
      requireString(payload.errorCode, 'error_code');
      if (typeof payload.retryable !== 'boolean') {
        throw new InvalidKafkaMessageError('invalid_retryable');
      }
      break;
    case 'REQUEST_COMPLETED':
      if (
        !payload.credential ||
        typeof payload.credential !== 'object' ||
        Array.isArray(payload.credential)
      ) {
        throw new InvalidKafkaMessageError('invalid_credential');
      }
      break;
    case 'REQUEST_FAILED':
      requireStep(payload.failedStep, 'failed_step');
      requireString(payload.reason, 'reason');
      break;
  }

  return {
    eventId: value.eventId,
    requestId: value.requestId,
    sequenceNumber: value.sequenceNumber,
    type: value.type,
    ...(requiresStep ? { step: value.step as StepName } : {}),
    attempt: value.attempt,
    timestamp: value.timestamp,
    payload,
  } as PipelineEvent;
}
