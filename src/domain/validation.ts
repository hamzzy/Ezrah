import { createHash } from 'crypto';
import { CredentialType, credentialTypes, SubmitInput } from './model';
import { parseCallbackUrl, UnsafeCallbackUrlError } from './callback-url';

const requiredClaims: Record<CredentialType, readonly string[]> = {
  EmploymentCredential: ['employerName', 'jobTitle', 'startDate'],
  IdentityCredential: ['fullName', 'dateOfBirth', 'nationalId'],
  KYCCredential: [
    'fullName',
    'dateOfBirth',
    'residenceCountry',
    'documentType',
    'documentNumber',
  ],
};

export class ValidationError extends Error {}
export class IdempotencyConflictError extends Error {}

export function canonicalize(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalize).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    const object = value as Record<string, unknown>;
    return `{${Object.keys(object)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalize(object[key])}`)
      .join(',')}}`;
  }
  return JSON.stringify(value);
}

export function deriveRequestFingerprint(input: SubmitInput): string {
  return createHash('sha256')
    .update(
      canonicalize({
        callbackUrl: input.callbackUrl ?? null,
        claims: input.claims,
        credentialType: input.credentialType,
        subjectDid: input.subjectDid,
      }),
    )
    .digest('hex');
}

export function deriveIdempotencyKey(input: SubmitInput): string {
  return deriveRequestFingerprint(input);
}

export function validateSubmission(input: SubmitInput): CredentialType {
  if (
    typeof input.subjectDid !== 'string' ||
    !/^did:[a-z0-9]+:[^\s:]+(?::[^\s:]+)*$/.test(input.subjectDid)
  ) {
    throw new ValidationError(
      'subjectDid must use did:<method>:<method-specific-id> format',
    );
  }
  if (!credentialTypes.includes(input.credentialType as CredentialType)) {
    throw new ValidationError(
      `Unsupported credential type: ${input.credentialType}`,
    );
  }
  if (
    !input.claims ||
    typeof input.claims !== 'object' ||
    Array.isArray(input.claims)
  ) {
    throw new ValidationError('claims must be an object');
  }
  const credentialType = input.credentialType as CredentialType;
  const missing = requiredClaims[credentialType].filter((field) => {
    const value = input.claims[field];
    return (
      value === undefined ||
      value === null ||
      (typeof value === 'string' && value.trim() === '')
    );
  });
  if (missing.length)
    throw new ValidationError(`Missing required claims: ${missing.join(', ')}`);
  if (input.callbackUrl !== undefined) {
    try {
      parseCallbackUrl(input.callbackUrl);
    } catch (error) {
      if (error instanceof UnsafeCallbackUrlError) {
        throw new ValidationError(error.message);
      }
      throw error;
    }
  }
  if (input.idempotencyKey !== undefined) {
    const key = input.idempotencyKey.trim();
    if (!key) throw new ValidationError('idempotencyKey must not be blank');
    if (key.length > 255) {
      throw new ValidationError(
        'idempotencyKey must be at most 255 characters',
      );
    }
  }
  return credentialType;
}

const validDate = (value: unknown): value is string =>
  typeof value === 'string' && !Number.isNaN(Date.parse(value));

export function validateFullClaims(
  type: CredentialType,
  claims: Record<string, unknown>,
): void {
  validateSubmission({
    subjectDid: 'did:validated:subject',
    credentialType: type,
    claims,
  });
  for (const field of ['dateOfBirth', 'startDate', 'endDate']) {
    if (claims[field] !== undefined && !validDate(claims[field])) {
      throw new ValidationError(`${field} must be a valid date`);
    }
  }
  if (
    validDate(claims.dateOfBirth) &&
    new Date(claims.dateOfBirth).getTime() > Date.now()
  ) {
    throw new ValidationError('dateOfBirth cannot be in the future');
  }
  if (
    validDate(claims.startDate) &&
    validDate(claims.endDate) &&
    new Date(claims.startDate) > new Date(claims.endDate)
  ) {
    throw new ValidationError('startDate cannot be after endDate');
  }
}
