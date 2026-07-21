import {
  canonicalize,
  deriveIdempotencyKey,
  deriveRequestFingerprint,
  validateFullClaims,
  validateSubmission,
  ValidationError,
} from './validation';

describe('credential validation', () => {
  const valid = {
    subjectDid: 'did:polygon:0xabc',
    credentialType: 'EmploymentCredential',
    claims: {
      employerName: 'Ezrah',
      jobTitle: 'Engineer',
      startDate: '2024-01-01',
    },
  };

  it('accepts a structurally valid request', () => {
    expect(validateSubmission(valid)).toBe('EmploymentCredential');
  });

  it('rejects a missing required claim', () => {
    expect(() =>
      validateSubmission({ ...valid, claims: { employerName: 'Ezrah' } }),
    ).toThrow(ValidationError);
  });

  it('rejects unsupported credential types', () => {
    expect(() =>
      validateSubmission({ ...valid, credentialType: 'Unknown' }),
    ).toThrow(ValidationError);
  });

  it.each([
    ['', 'subjectDid must use did:<method>:<method-specific-id> format'],
    [
      'did:polygon',
      'subjectDid must use did:<method>:<method-specific-id> format',
    ],
    [
      'did:Polygon:abc',
      'subjectDid must use did:<method>:<method-specific-id> format',
    ],
    [
      'did:polygon:bad value',
      'subjectDid must use did:<method>:<method-specific-id> format',
    ],
  ])('rejects malformed subject DID %j', (subjectDid, message) => {
    expect(() => validateSubmission({ ...valid, subjectDid })).toThrow(message);
  });

  it('rejects arrays as claim documents', () => {
    expect(() =>
      validateSubmission({
        ...valid,
        claims: [] as unknown as Record<string, unknown>,
      }),
    ).toThrow('claims must be an object');
  });

  it('treats whitespace-only required string claims as missing', () => {
    expect(() =>
      validateSubmission({
        ...valid,
        claims: { ...valid.claims, jobTitle: '   ' },
      }),
    ).toThrow('Missing required claims: jobTitle');
  });

  it.each([
    ['', 'idempotencyKey must not be blank'],
    ['   ', 'idempotencyKey must not be blank'],
    ['x'.repeat(256), 'idempotencyKey must be at most 255 characters'],
  ])('rejects invalid idempotency key %j', (idempotencyKey, message) => {
    expect(() => validateSubmission({ ...valid, idempotencyKey })).toThrow(
      message,
    );
  });

  it('rejects an explicitly supplied empty callback URL', () => {
    expect(() => validateSubmission({ ...valid, callbackUrl: '' })).toThrow(
      'callbackUrl must be a valid HTTP(S) URL',
    );
  });

  it('canonicalizes nested objects independently of key order', () => {
    expect(canonicalize({ b: 2, a: { d: 4, c: 3 } })).toBe(
      canonicalize({ a: { c: 3, d: 4 }, b: 2 }),
    );
  });

  it('derives stable idempotency keys for reordered claims', () => {
    const first = deriveIdempotencyKey(valid);
    const second = deriveIdempotencyKey({
      ...valid,
      claims: {
        startDate: '2024-01-01',
        jobTitle: 'Engineer',
        employerName: 'Ezrah',
      },
    });
    expect(first).toBe(second);
  });

  it('includes callback delivery semantics in the request fingerprint', () => {
    expect(deriveRequestFingerprint(valid)).not.toBe(
      deriveRequestFingerprint({
        ...valid,
        callbackUrl: 'https://caller.example/callback',
      }),
    );
  });

  it('rejects malformed claims in the asynchronous validation tier', () => {
    expect(() =>
      validateFullClaims('EmploymentCredential', {
        employerName: 'Ezrah',
        jobTitle: 'Engineer',
        startDate: 'not-a-date',
      }),
    ).toThrow('startDate must be a valid date');
  });
});
