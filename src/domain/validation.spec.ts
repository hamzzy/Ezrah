import {
  canonicalize,
  deriveIdempotencyKey,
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
