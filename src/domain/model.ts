export const credentialTypes = [
  'EmploymentCredential',
  'IdentityCredential',
  'KYCCredential',
] as const;
export type CredentialType = (typeof credentialTypes)[number];

export const steps = [
  'IDENTITY_VERIFICATION',
  'CLAIMS_VALIDATION',
  'CREDENTIAL_SIGNING',
] as const;
export type StepName = (typeof steps)[number];
export type RequestStatus =
  | 'RECEIVED'
  | 'IDENTITY_VERIFICATION_IN_PROGRESS'
  | 'IDENTITY_VERIFICATION_DONE'
  | 'CLAIMS_VALIDATION_IN_PROGRESS'
  | 'CLAIMS_VALIDATION_DONE'
  | 'CREDENTIAL_SIGNING_IN_PROGRESS'
  | 'COMPLETED'
  | 'FAILED';
export type StepStatus = 'pending' | 'in_progress' | 'completed' | 'failed';
export interface EventPayloadMap {
  REQUEST_ACCEPTED: {
    subjectDid: string;
    credentialType: CredentialType;
  };
  REQUEST_RETRY_ACCEPTED: { failedStep: StepName };
  STEP_STARTED: Record<string, never>;
  STEP_COMPLETED: { durationMs: number };
  STEP_FAILED: { reason: string; errorCode: string; retryable: boolean };
  REQUEST_COMPLETED: { credential: Record<string, unknown> };
  REQUEST_FAILED: { failedStep: StepName; reason: string };
}
export type EventType = keyof EventPayloadMap;
export type StepEventType = 'STEP_STARTED' | 'STEP_COMPLETED' | 'STEP_FAILED';

export interface SubmitInput {
  subjectDid: string;
  credentialType: string;
  claims: Record<string, unknown>;
  callbackUrl?: string;
  idempotencyKey?: string;
}
interface PipelineEventBase {
  eventId: string;
  requestId: string;
  sequenceNumber: number;
  attempt: number;
  timestamp: string;
}
export type PipelineEvent = {
  [Type in EventType]: PipelineEventBase & {
    type: Type;
    payload: EventPayloadMap[Type];
  } & (Type extends StepEventType ? { step: StepName } : { step?: never });
}[EventType];
export interface StepCommand {
  requestId: string;
  step: StepName;
  attempt: number;
}
export interface RequestRecord {
  id: string;
  idempotency_key: string;
  request_fingerprint: string;
  subject_did: string;
  credential_type: CredentialType;
  claims: Record<string, unknown>;
  callback_url: string | null;
  status: RequestStatus;
  failed_step: StepName | null;
  failure_reason: string | null;
  attempt: number;
  signed_credential: Record<string, unknown> | null;
  created_at: Date;
  updated_at: Date;
}
export interface StepRecord {
  request_id: string;
  step_name: StepName;
  status: StepStatus;
  attempt: number;
}
