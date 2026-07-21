export const config = {
  role: process.env.PROCESS_ROLE ?? 'all',
  grpcUrl: process.env.GRPC_URL ?? '0.0.0.0:50051',
  databaseUrl:
    process.env.DATABASE_URL ??
    'postgres://credential:credential@localhost:5432/credential_pipeline',
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  kafkaClientId: process.env.KAFKA_CLIENT_ID ?? 'credential-pipeline',
  identityFailureRate: Number(process.env.IDENTITY_FAILURE_RATE ?? '0.1'),
  signingFailureRate: Number(process.env.SIGNING_FAILURE_RATE ?? '0.1'),
  simulatedDelayMs: Number(process.env.SIMULATED_DELAY_MS ?? '300'),
  outboxBatchSize: Number(process.env.OUTBOX_BATCH_SIZE ?? '50'),
  callbackTimeoutMs: Number(process.env.CALLBACK_TIMEOUT_MS ?? '5000'),
  callbackMaxAttempts: Number(process.env.CALLBACK_MAX_ATTEMPTS ?? '5'),
  metricsEnabled: process.env.METRICS_ENABLED !== 'false',
  metricsHost: process.env.METRICS_HOST ?? '0.0.0.0',
  metricsPort: Number(process.env.METRICS_PORT ?? '9464'),
};

export const topics = {
  IDENTITY_VERIFICATION: 'credentials.identity-verification',
  CLAIMS_VALIDATION: 'credentials.claims-validation',
  CREDENTIAL_SIGNING: 'credentials.credential-signing',
  PIPELINE_EVENTS: 'credentials.pipeline-events',
} as const;

export const stepGroups = {
  IDENTITY_VERIFICATION: 'identity-verification-workers',
  CLAIMS_VALIDATION: 'claims-validation-workers',
  CREDENTIAL_SIGNING: 'credential-signing-workers',
} as const;
