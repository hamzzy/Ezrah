import { PipelineEvent, StepCommand } from '../domain/model';
import {
  decodePipelineEvent,
  decodeStepCommand,
  InvalidKafkaMessageError,
} from './message-codec';

const command: StepCommand = {
  requestId: '00000000-0000-4000-8000-000000000001',
  step: 'IDENTITY_VERIFICATION',
  attempt: 1,
};

const event: PipelineEvent = {
  eventId: '00000000-0000-4000-8000-000000000002',
  requestId: command.requestId,
  sequenceNumber: 1,
  type: 'REQUEST_ACCEPTED',
  attempt: 1,
  timestamp: '2026-07-21T09:00:00.000Z',
  payload: {
    subjectDid: 'did:example:subject',
    credentialType: 'EmploymentCredential',
  },
};

describe('Kafka message codecs', () => {
  it('decodes a valid step command', () => {
    expect(decodeStepCommand(JSON.stringify(command))).toEqual(command);
  });

  it.each([
    ['non-object JSON', '[]'],
    ['invalid request ID', JSON.stringify({ ...command, requestId: 'bad' })],
    ['unknown step', JSON.stringify({ ...command, step: 'UNKNOWN' })],
    ['non-positive attempt', JSON.stringify({ ...command, attempt: 0 })],
  ])('rejects a step command with %s', (_case, serialized) => {
    expect(() => decodeStepCommand(serialized)).toThrow(
      InvalidKafkaMessageError,
    );
  });

  it('decodes a valid pipeline event', () => {
    expect(decodePipelineEvent(JSON.stringify(event))).toEqual(event);
  });

  it.each([
    [
      'an unknown event type',
      JSON.stringify({ ...event, type: 'REQUEST_UNKNOWN' }),
    ],
    [
      'a non-positive sequence',
      JSON.stringify({ ...event, sequenceNumber: 0 }),
    ],
    [
      'an invalid timestamp',
      JSON.stringify({ ...event, timestamp: 'not-a-date' }),
    ],
    ['a non-object payload', JSON.stringify({ ...event, payload: [] })],
    [
      'a missing step on a step event',
      JSON.stringify({ ...event, type: 'STEP_STARTED' }),
    ],
    [
      'a step on a request event',
      JSON.stringify({ ...event, step: 'IDENTITY_VERIFICATION' }),
    ],
    [
      'an invalid type-specific payload',
      JSON.stringify({ ...event, type: 'REQUEST_COMPLETED', payload: {} }),
    ],
  ])('rejects a pipeline event with %s', (_case, serialized) => {
    expect(() => decodePipelineEvent(serialized)).toThrow(
      InvalidKafkaMessageError,
    );
  });

  it('accepts a step event with a valid step', () => {
    const stepEvent: PipelineEvent = {
      ...event,
      type: 'STEP_COMPLETED',
      step: 'IDENTITY_VERIFICATION',
      payload: { durationMs: 10 },
    };

    expect(decodePipelineEvent(JSON.stringify(stepEvent))).toEqual(stepEvent);
  });
});
