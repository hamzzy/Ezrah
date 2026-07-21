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
export type EventType =
  | 'REQUEST_ACCEPTED'
  | 'REQUEST_RETRY_ACCEPTED'
  | 'STEP_STARTED'
  | 'STEP_COMPLETED'
  | 'STEP_FAILED'
  | 'REQUEST_COMPLETED'
  | 'REQUEST_FAILED';

export interface SubmitInput {
  subjectDid: string;
  credentialType: string;
  claims: Record<string, unknown>;
  callbackUrl?: string;
  idempotencyKey?: string;
}
export interface PipelineEvent {
  eventId: string;
  requestId: string;
  sequenceNumber: number;
  type: EventType;
  step?: StepName;
  attempt: number;
  timestamp: string;
  payload: Record<string, unknown>;
}
export interface StepCommand {
  requestId: string;
  step: StepName;
  attempt: number;
}
export interface RequestRecord {
  id: string;
  idempotency_key: string;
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
