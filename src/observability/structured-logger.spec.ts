import { StructuredLogger } from './structured-logger';

describe('StructuredLogger', () => {
  afterEach(() => jest.restoreAllMocks());

  it('writes structured context and redacts sensitive fields', () => {
    const write = jest.spyOn(process.stdout, 'write').mockReturnValue(true);
    const logger = new StructuredLogger('Worker');

    logger.log({
      event: 'step_completed',
      requestId: 'request-1',
      topic: 'credentials.identity-verification',
      partition: 2,
      offset: '42',
      claims: { nationalId: 'sensitive' },
    });

    const record = JSON.parse(String(write.mock.calls[0][0])) as Record<
      string,
      unknown
    >;
    expect(record).toMatchObject({
      level: 'info',
      context: 'Worker',
      event: 'step_completed',
      requestId: 'request-1',
      partition: 2,
      offset: '42',
      claims: '[REDACTED]',
    });
  });
});
