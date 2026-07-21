# Credential Issuance Pipeline

A gRPC-only, Kafka-driven, Postgres-backed credential pipeline implemented with NestJS and strict TypeScript. A valid submission is acknowledged immediately and progresses asynchronously through identity verification, deterministic claims validation, and signing.

## Run it

Prerequisites: Docker with Compose v2. Then:

```bash
docker compose up --build
```

The gRPC server listens on `localhost:50051`. Compose starts Postgres, a single-node Kafka KRaft broker, creates topics and applies migrations through explicit one-shot initialization services, and then runs the API, outbox relay, callback dispatcher, and one independently scalable process for each pipeline step.

The API contract is [`src/proto/credential_pipeline.proto`](src/proto/credential_pipeline.proto). With `grpcurl` installed, reflection is not required:

```bash
grpcurl -plaintext \
  -import-path src/proto -proto credential_pipeline.proto \
  -d '{"subjectDid":"did:polygon:0xabc123","credentialType":"EmploymentCredential","claimsJson":"{\"employerName\":\"Ezrah\",\"jobTitle\":\"Engineer\",\"startDate\":\"2024-01-01\"}","idempotencyKey":"demo-1"}' \
  localhost:50051 credential.v1.CredentialPipeline/SubmitCredentialRequest
```

Use the returned ID with `GetRequestStatus`, `WatchRequest`, or `RetryRequest`. Random identity/signing failures can be disabled for deterministic local runs:

```bash
IDENTITY_FAILURE_RATE=0 SIGNING_FAILURE_RATE=0 docker compose up --build
```

Stop with `docker compose down`; add `-v` only when you intentionally want to remove persisted database state.

## Test through the gRPC API

This service intentionally has no REST endpoint. Test it with `grpcurl` or a gRPC client such as Postman. The protobuf is loaded at runtime, so no generated client code is required; Nest copies the contract into `dist/proto` during the build.

Install `grpcurl` if needed (`brew install grpcurl` on macOS), start the stack, and run the commands below from the repository root. Use a new idempotency key when repeating a scenario against the same persisted database.

### 1. Submit a valid request

```bash
grpcurl -plaintext \
  -import-path src/proto \
  -proto credential_pipeline.proto \
  -d '{
    "subjectDid":"did:polygon:0xabc123",
    "credentialType":"EmploymentCredential",
    "claimsJson":"{\"employerName\":\"Ezrah\",\"jobTitle\":\"Engineer\",\"startDate\":\"2026-07-21\"}",
    "idempotencyKey":"manual-success-1"
  }' \
  localhost:50051 \
  credential.v1.CredentialPipeline/SubmitCredentialRequest
```

The acknowledgement is immediate and contains a `requestId`. Copy that value for the remaining commands; processing continues asynchronously.

### 2. Watch progress in real time

```bash
grpcurl -plaintext \
  -import-path src/proto \
  -proto credential_pipeline.proto \
  -d '{"requestId":"<REQUEST_ID>","afterSequenceNumber":0}' \
  localhost:50051 \
  credential.v1.CredentialPipeline/WatchRequest
```

The call first replays durable events after the supplied sequence and then continues streaming new events. A successful first attempt produces:

```text
REQUEST_ACCEPTED
STEP_STARTED    IDENTITY_VERIFICATION
STEP_COMPLETED  IDENTITY_VERIFICATION
STEP_STARTED    CLAIMS_VALIDATION
STEP_COMPLETED  CLAIMS_VALIDATION
STEP_STARTED    CREDENTIAL_SIGNING
STEP_COMPLETED  CREDENTIAL_SIGNING
REQUEST_COMPLETED
```

The stream remains open for future events; stop it with `Ctrl+C` after observing the terminal event.

### 3. Read the materialized status

```bash
grpcurl -plaintext \
  -import-path src/proto \
  -proto credential_pipeline.proto \
  -d '{"requestId":"<REQUEST_ID>"}' \
  localhost:50051 \
  credential.v1.CredentialPipeline/GetRequestStatus
```

A completed request returns `status: "COMPLETED"` and `signedCredentialJson`.

### 4. Verify duplicate submission handling

Run the submit command from step 1 again without changing `manual-success-1`. It returns the same `requestId` with `duplicate: true` and does not enqueue a second pipeline.

### 5. Verify failure and resume-from-failure

This request passes synchronous required-field validation and identity verification, then fails deterministically in claims validation because `startDate` is not a valid date:

```bash
grpcurl -plaintext \
  -import-path src/proto \
  -proto credential_pipeline.proto \
  -d '{
    "subjectDid":"did:polygon:0xabc456",
    "credentialType":"EmploymentCredential",
    "claimsJson":"{\"employerName\":\"Ezrah\",\"jobTitle\":\"Engineer\",\"startDate\":\"not-a-date\"}",
    "idempotencyKey":"manual-failure-1"
  }' \
  localhost:50051 \
  credential.v1.CredentialPipeline/SubmitCredentialRequest
```

Watch its returned ID as in step 2. The stream ends that attempt with `STEP_FAILED` for `CLAIMS_VALIDATION`, followed by `REQUEST_FAILED`. Then request an explicit retry:

```bash
grpcurl -plaintext \
  -import-path src/proto \
  -proto credential_pipeline.proto \
  -d '{"requestId":"<FAILED_REQUEST_ID>"}' \
  localhost:50051 \
  credential.v1.CredentialPipeline/RetryRequest
```

The response reports `attempt: 2`. Replay the event stream again to see `REQUEST_RETRY_ACCEPTED` and a new `CLAIMS_VALIDATION` attempt without another identity-verification event. Because request input is immutable and this example remains invalid, the claims step fails again; the purpose of this scenario is to demonstrate that completed steps do not re-run.

In Postman, create a gRPC request for `localhost:50051`, import [`src/proto/credential_pipeline.proto`](src/proto/credential_pipeline.proto), and use plaintext transport. The four available methods are `SubmitCredentialRequest`, `GetRequestStatus`, `WatchRequest`, and `RetryRequest`.

## Architecture and boundaries

```text
gRPC API ──transaction──> Postgres request + steps + event + outbox
                              │                     │
                              │ NOTIFY (wake-up)    └──> outbox relay ──> Kafka
                              │                                      step topics
                              v                                           │
                    WatchRequest streams                    identity → claims → signing
                                                                      │
Kafka pipeline-events ──> callback dispatcher ──HTTP POST──> callback URL
```

Postgres is authoritative. Kafka transports commands and durable event copies; consumers always re-check database state before acting. All meaningful transitions lock the parent request and atomically update request state, update step state, append ordered events, and enqueue outbox records.

The implementation intentionally sends initial and downstream step commands through the transactional outbox as well as events. The design diagram showed some direct Kafka writes, but direct publication after a database commit has a crash gap. Using the same outbox for commands closes that gap without changing Kafka's role.

### Topics and groups

| Topic                               | Key        | Consumer group                  |
| ----------------------------------- | ---------- | ------------------------------- |
| `credentials.identity-verification` | request ID | `identity-verification-workers` |
| `credentials.claims-validation`     | request ID | `claims-validation-workers`     |
| `credentials.credential-signing`    | request ID | `credential-signing-workers`    |
| `credentials.pipeline-events`       | request ID | `callback-dispatcher`           |
| each step topic +`.dlq`             | request ID | operations/manual replay        |

There is one topic and one consumer group per step so partition count and worker replicas can scale independently. All messages use `requestId` as the Kafka key, preserving per-request partition order. Compose creates six partitions per topic; production replication factors and retention are deployment concerns.

Consumers use the earliest offset only when their group has no committed position, preventing a first-start race where the relay publishes before the first worker joins. Established groups resume from committed offsets. Replaying into a new group is safe because workers guard transitions against authoritative Postgres state and callback delivery is idempotent by event ID.

Expected business failures are persisted as `STEP_FAILED` and `REQUEST_FAILED`; they are never concealed inside Kafka retry loops. Infrastructure exceptions receive three bounded attempts with exponential backoff and then go to the step-specific DLQ.

## Correctness decisions

### Submission and duplicate delivery

The API synchronously checks the credential type, DID shape, required claim presence, and callback URL before opening a transaction. Invalid input receives gRPC `INVALID_ARGUMENT` and writes nothing.

A caller may supply an idempotency key. Otherwise the service hashes a canonical, recursively key-sorted representation of `(subjectDid, credentialType, claims, callbackUrl)`. The same request fingerprint is stored separately from the client-facing key. Reusing a key with identical input returns the original request; reusing it for different input returns gRPC `ALREADY_EXISTS` instead of silently aliasing unrelated work. A unique Postgres constraint and `INSERT ... ON CONFLICT DO NOTHING` make concurrent identical submissions converge on one request ID. Only the transaction that inserts the request enqueues work.

Kafka delivery is at least once. Each command carries its request attempt. Workers lock and compare authoritative request/step state; stale attempts and terminal steps are no-ops. A redelivery after a crash while a step is `in_progress` may safely resume the simulated operation without emitting another `STEP_STARTED`; guarded completion permits only one terminal transition.

### Retry

`RetryRequest` takes a row lock and accepts only `FAILED`. It increments the request attempt, resets only `failed_step`, retains earlier completed results, appends a retry event, and enqueues only that step's new-attempt command. The conditional update and row lock serialize concurrent retries. Old commands cannot mutate the new attempt.

`REQUEST_RETRY_ACCEPTED` is a documented extension to the architecture's initial event union. The implementation brief requires the new attempt to be observable immediately, and none of the original event types represented that transition accurately.

### Pipeline event schema

Every event uses one envelope: `eventId`, `requestId`, monotonic `sequenceNumber`, `type`, optional `step`, `attempt`, timestamp, and type-specific payload. A transaction locks the parent request before computing the next sequence, and `(request_id, sequence_number)` is unique.

The common envelope makes every event independently attributable, ordered, and safe to deduplicate. `eventId` provides delivery identity, `requestId` provides correlation and the Kafka partition key, `sequenceNumber` defines the canonical per-request order, and `attempt` separates an explicit retry from stale work belonging to an earlier attempt. Keeping type-specific data inside `payload` allows event details to evolve without changing the fields consumers need for routing and state reconstruction.

In TypeScript, `PipelineEvent` is a discriminated union keyed by `type`: each event type has its own payload shape, and step events require `step` while request-level events forbid it. Consumer-boundary decoders validate both the common envelope and the selected type-specific payload before application code sees the message. This gives JSON messages schema-like runtime safety without adding a Schema Registry to the take-home stack.

The event stream reconstructs the complete pipeline lifecycle—current phase, completed and failed steps, attempt boundaries, failure details, and final credential—but deliberately does not reproduce the complete sensitive request document. Claims remain in Postgres and are excluded from progress events to avoid expanding their distribution through Kafka, callbacks, and long-lived observers. An authorized caller that needs the materialized outcome can use `GetRequestStatus`; the original submitter already possesses the submitted claims.

### Real-time observation and alternatives considered

`WatchRequest` subscribes to Postgres notifications before replaying durable events. Notifications contain only a request ID/event cursor and are wake-up signals, never event data. The in-process registry routes each notification to subscribers for that request ID instead of scanning or waking every connected watcher, and removes the keyed channel when its last subscriber leaves. The watcher queries by sequence cursor, performs catch-up again after subscription, detects gaps, and unsubscribes on client cancellation. `GetRequestStatus` is the polling fallback.

The selected design combines a server-streaming gRPC API with durable Postgres replay and `LISTEN`/`NOTIFY` wake-ups. Polling alone would be simpler but would add observation latency and repeated database reads. Giving upstream callers direct Kafka access would preserve durability but would expose internal topics, credentials, offsets, and consumer-group lifecycle. In-memory pub/sub would be low latency but could neither survive process restarts nor replay missed events. Postgres notifications provide low-latency wake-ups without becoming a source of truth; if a notification is lost, the next catch-up query still reads the canonical event history.

### Outbox and callbacks

Relay instances claim batches with `FOR UPDATE SKIP LOCKED`, stamp a lease token in a short database transaction, then publish outside the transaction. A row is marked published only after Kafka acknowledges it; abandoned leases expire after one minute. This allows multiple relay instances without holding database connections while Kafka is slow.

The callback consumer filters terminal events, skips absent URLs and already-successful deliveries, applies a timeout and bounded exponential retry, and records every physical attempt. Before network I/O it locks the event, allocates the next attempt number in Postgres, and inserts a `pending` delivery row; completion changes that same row to `success` or `failed`. A process crash therefore leaves an auditable pending attempt, and Kafka redelivery allocates a new monotonic attempt rather than overwriting or reusing loop-local numbering. `408`, `429`, network errors, and `5xx` are retryable; other `4xx` responses are permanent. `Idempotency-Key: <eventId>` lets recipients deduplicate the unavoidable publish/ack crash window. Callback logs contain identifiers and error classes, not claims or credentials. The receiver contract is documented in [`src/openapi/callbacks.openapi.yaml`](src/openapi/callbacks.openapi.yaml). OpenAPI describes this HTTP callback only; protobuf remains the correct contract for the gRPC-only service.

Callback destinations are treated as untrusted. Submission rejects credentials in URLs, unsupported schemes, localhost, and literal private/reserved addresses. Delivery resolves every hostname, rejects the destination if any answer is non-public, and pins an approved address into the HTTP/TLS connection. Redirects are not followed, which prevents redirect-based SSRF; production should additionally enforce network-level egress policy.

Example terminal callback body:

```json
{
  "eventId": "6ad9e0c7-1c6d-4f43-a6ed-f8d198a7bc09",
  "requestId": "32bfa099-eb4f-49de-92bd-d5961acd20bd",
  "sequenceNumber": 8,
  "type": "REQUEST_COMPLETED",
  "attempt": 1,
  "timestamp": "2026-07-21T09:00:00.000Z",
  "payload": {
    "credential": {
      "id": "urn:uuid:32bfa099-eb4f-49de-92bd-d5961acd20bd"
    }
  }
}
```

### Operational metrics

Each process exposes Prometheus text format on `GET /metrics` over a dedicated internal listener. Compose binds the endpoints to loopback only:

| Process             | Local endpoint                  |
| ------------------- | ------------------------------- |
| API                 | `http://localhost:9464/metrics` |
| outbox relay        | `http://localhost:9465/metrics` |
| identity worker     | `http://localhost:9466/metrics` |
| claims worker       | `http://localhost:9467/metrics` |
| signing worker      | `http://localhost:9468/metrics` |
| callback dispatcher | `http://localhost:9469/metrics` |

Application metrics use bounded `step`, `outcome`, and `reason` labels—never request IDs, callback URLs, claims, or credential data:

- `credential_pipeline_outbox_publish_total{outcome}`
- `credential_pipeline_outbox_oldest_unpublished_age_seconds`
- `credential_pipeline_kafka_consumer_failures_total{consumer,reason}`
- `credential_pipeline_kafka_dlq_writes_total{step,reason}`
- `credential_pipeline_callback_attempts_total{outcome}`
- `credential_pipeline_step_duration_seconds{step,outcome}`

Standard process/runtime metrics are emitted with the `credential_pipeline_` prefix. Configure the listener with `METRICS_ENABLED`, `METRICS_HOST`, and `METRICS_PORT`; production deployments should keep it on an authenticated or private observability network.

Application and framework logs are newline-delimited JSON. Operational records use stable `event` names and include the relevant request, event, step, attempt, topic, partition, and offset fields. Claims, credentials, proofs, authorization values, cookies, tokens, passwords, and secrets are redacted by key and are never intentionally passed into log records.

## Data model

The typed schema in [`src/database/schema.ts`](src/database/schema.ts) is the source of truth. Drizzle Kit generates reviewable SQL such as [`drizzle/20260721084544_initial.sql`](drizzle/20260721084544_initial.sql), and the migration runner applies it while maintaining Drizzle's migration journal. It creates:

- `credential_requests`: current materialized request state, unique idempotency key, and independently stored request fingerprint;
- `pipeline_steps`: one row per request/step with a unique pair constraint;
- `pipeline_events`: canonical append-only event history;
- `outbox`: leased, retryable Postgres-to-Kafka delivery;
- `callback_deliveries`: monotonic, crash-auditable attempt records with at most one successful delivery per event.

Foreign keys, enums, checks, partial indexes, and uniqueness constraints protect invariants even if multiple service replicas race.

## Development and verification

Local Node development requires Node.js 20.19 or newer and expects Postgres and Kafka at the defaults in `src/config.ts`:

```bash
npm ci
npm run db:migrate
npm run build
npm test
npm run lint
```

For a single local Node process, set `PROCESS_ROLE=all`. To run the same process boundaries as Compose, start these commands in separate terminals after migrations and topic creation:

```bash
PROCESS_ROLE=api npm run start:prod
PROCESS_ROLE=outbox npm run start:prod
PROCESS_ROLE=identity npm run start:prod
PROCESS_ROLE=claims npm run start:prod
PROCESS_ROLE=signing npm run start:prod
PROCESS_ROLE=callback npm run start:prod
```

### Environment reference

| Variable                | Default                   | Purpose                                                                    |
| ----------------------- | ------------------------- | -------------------------------------------------------------------------- |
| `PROCESS_ROLE`          | `all`                     | `api`, `outbox`, `identity`, `claims`, `signing`, `callback`, or all roles |
| `GRPC_URL`              | `0.0.0.0:50051`           | gRPC bind address                                                          |
| `DATABASE_URL`          | local credential database | Postgres connection string                                                 |
| `KAFKA_BROKERS`         | `localhost:9092`          | comma-separated Kafka brokers                                              |
| `KAFKA_CLIENT_ID`       | `credential-pipeline`     | Kafka client identifier                                                    |
| `SIMULATED_DELAY_MS`    | `300`                     | simulated I/O step latency                                                 |
| `IDENTITY_FAILURE_RATE` | `0.1`                     | simulated identity business-failure probability                            |
| `SIGNING_FAILURE_RATE`  | `0.1`                     | simulated signing business-failure probability                             |
| `OUTBOX_BATCH_SIZE`     | `50`                      | maximum rows claimed by one relay poll                                     |
| `CALLBACK_TIMEOUT_MS`   | `5000`                    | callback request deadline                                                  |
| `CALLBACK_MAX_ATTEMPTS` | `5`                       | bounded callback delivery attempts                                         |
| `METRICS_ENABLED`       | `true`                    | enable the internal Prometheus listener                                    |
| `METRICS_HOST`          | `0.0.0.0`                 | metrics bind address inside the process/container                          |
| `METRICS_PORT`          | `9464`                    | metrics listener port                                                      |

After changing the schema, run `npm run db:generate` and review the generated SQL before applying it. `npm run db:check` validates migration snapshot consistency. Drizzle handles typed transactions and ordinary queries; the dedicated Postgres `LISTEN/NOTIFY` connection deliberately continues to use `pg` because it is a long-lived notification transport rather than a query.

The focused unit tests cover synchronous validation, deeper claims validation, canonical serialization, and stable fallback keys. Database-backed integration tests cover concurrent duplicate submissions, ordered/idempotent transitions, failed-step retry, downstream attempt propagation, and stale-message rejection. Run them against a migrated disposable database:

```bash
TEST_DATABASE_URL=postgres://credential:credential@localhost:5432/credential_pipeline_test npm run test:integration
```

The black-box end-to-end suite exercises the public gRPC API, idempotent submission, the replay/live event stream, the complete Kafka worker chain, signed output, and retry guards. Start the stack with deterministic workers, then run it:

```bash
docker compose -f docker-compose.yml -f docker-compose.e2e.yml up -d --build --force-recreate
npm run test:e2e
```

`GRPC_URL` can point the suite at a different endpoint. A production continuation should add Kafka crash/rebalance tests and callback receiver contract tests in CI.

GitHub Actions runs formatting, linting, compilation, migration consistency, unit tests, Postgres integration tests, dependency auditing for critical production advisories, and the full deterministic Compose E2E flow.

## Known limitations

- Identity resolution, claim checks, and credential signing are deliberately simulated; there is no signing-key material in this repository.
- Compose uses single-node development Kafka and Postgres without TLS, authentication, replication, or high availability.
- Kafka commands/events use JSON with explicit runtime decoders at every consumer boundary rather than schema-registry-enforced Protobuf or Avro. Invalid envelopes are counted and discarded safely; invalid or misrouted step commands are also written to a step-specific DLQ.
- `LISTEN`/`NOTIFY` is suitable for this scope but would need load testing or a dedicated fan-out tier for very high watcher counts.
- Kafka consumer lag should be scraped from the broker/consumer-group plane with a Kafka exporter in production; this repository exposes application outcome and DLQ metrics.
- Automated business retry and CDC are intentionally documented evolutions, not baseline behavior. The submitted architecture requires visible business failures, explicit `RetryRequest`, and the transactional outbox relay.
- Application-level callback filtering is defense in depth; production must also restrict egress at the network boundary.

## Load limits and production follow-ups

The first pressure points are Postgres event writes/notifications, followed by signing-worker lag and callback concurrency. I would monitor Kafka consumer lag, outbox oldest-row age, transition latency, callback outcome counts, pool saturation, and watcher counts. Scaling path:

1. add partitions and step-worker replicas according to per-step lag;
2. batch relay publication and cap callback concurrency per destination;
3. partition/archive `pipeline_events` and `outbox` by time;
4. replace Postgres `LISTEN/NOTIFY` fan-out with a dedicated internal pub/sub tier if watcher/event volume becomes dominant, while keeping Postgres replay authoritative;
5. use a replicated Kafka cluster, TLS/SASL, Postgres HA, secrets management, and network egress controls for callback SSRF protection.

With more time I would add protobuf code generation rather than runtime loading, OpenTelemetry metrics/traces, readiness endpoints on a separate internal admin listener, schema-registry compatibility checks, configurable retry policies, and automated integration/chaos tests. Cryptographic signing and DID resolution are intentionally simulated as required by the exercise.
