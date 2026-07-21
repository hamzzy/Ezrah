
# Ezrah Backend Engineer — Take home.

|                      |                                                          |
| -------------------- | -------------------------------------------------------- |
| **Role**       | Senior Backend Engineer                                  |
| **Time**       | Up to 4 days — work at your own pace                    |
| **Submission** | GitHub / GitLab repo — send in reply to takehome email. |
| **Contact**    | chibuike@ezrah.co                                        |

---

## Before you start

We are not looking for a complete production system. We are not timing you. We want to understand how you think — how you design systems, what trade-offs you make, and how clearly you can communicate the decisions behind your implementation.

There is no single correct solution. Two strong engineers could approach this differently and both produce excellent submissions. What we are evaluating is whether your design is sound, your reasoning is clear, and your implementation reflects how you actually work.

Do not over-engineer. Do not under-explain.

---

## The problem

Ezrah needs an internal pipeline service that processes credential requests asynchronously. This service sits behind our existing APIs — it has no public HTTP interface. Upstream services submit requests to it and expect to be notified when processing completes or fails.

Processing a credential request involves multiple sequential steps. Each step can fail independently. A failure at any step should halt processing for that request and produce enough information to understand what went wrong and recover safely.

The system will need to handle many concurrent requests. Design for that from the start.

---

## Credential requests

A credential request represents an instruction to issue a verifiable credential to a subject. Each request carries:

- A **subject DID** — a decentralised identifier for the person the credential is being issued to (e.g. `did:polygon:0xabc123...`)
- A **credential type** — one of `EmploymentCredential`, `IdentityCredential`, or `KYCCredential`
- A **claims payload** — a set of key-value attributes that must be present for the credential type to be valid. The required fields differ by type:

| Credential type          | Required claims                                                                           |
| ------------------------ | ----------------------------------------------------------------------------------------- |
| `EmploymentCredential` | `employerName`, `jobTitle`, `startDate`                                             |
| `IdentityCredential`   | `fullName`, `dateOfBirth`, `nationalId`                                             |
| `KYCCredential`        | `fullName`, `dateOfBirth`, `residenceCountry`, `documentType`, `documentNumber` |

- An optional **callback URL** — if provided, the system must POST the final outcome to this URL when the request completes or fails

A request is considered invalid if required claims for its credential type are missing. Invalid requests should be rejected before entering the pipeline.

---

## The pipeline

Each valid credential request must pass through three steps in order:

1. **Identity verification** — confirm the subject DID is resolvable and active. You do not need to implement real DID resolution — simulate this step with an artificial delay and an occasional random failure.
2. **Claims validation** — verify that the claims payload satisfies the rules for the credential type. This step is deterministic — it either passes or fails based on the data, with no randomness.
3. **Credential signing** — produce a signed credential payload. You do not need to implement real cryptographic signing — simulate this step with an artificial delay and an occasional random failure.

How you model these steps as Kafka consumers, what topics carry work between them, and how state is persisted at each transition are your design decisions.

---

## Pipeline events

As a request moves through the pipeline, the system must emit structured events that reflect what is happening. These events are the mechanism by which upstream callers observe progress — how you expose them is up to you, but the events themselves must be well-defined, consistently structured, and cover the following:

- A request has been accepted and is queued for processing
- A pipeline step has started
- A pipeline step has completed successfully
- A pipeline step has failed, including which step and why
- The overall request has completed, including the signed credential payload
- The overall request has failed, including the step at which it failed and the reason

How these events are produced, stored, and delivered to callers — whether through a streaming gRPC response, a pub/sub mechanism, polling, or something else — is an open design decision. Document what you chose and why.

---

## What the system must do

**Accept requests** from upstream services and begin processing them asynchronously. The caller should receive an acknowledgement immediately — they should not wait for processing to complete.

**Process each request through the pipeline** in the order described above. A failure in any step must stop the pipeline for that request. Steps that have already completed must not re-run if the request is retried.

**Allow callers to observe progress in real time.** Upstream services need to know what is happening to a request as it moves through the pipeline — not just the final outcome.

**Deliver results** when processing completes or fails, to the callback URL if one was provided.

**Handle retries gracefully.** A failed request must be retryable. The system must resume from the point of failure, not restart from the beginning.

---

## Constraints

These are fixed. Everything else is your design decision.

- The service exposes a **gRPC interface** — no HTTP server
- The pipeline must be driven by **Kafka** — use it as the backbone for fanning out and sequencing work between steps
- Use **NestJS** and **TypeScript** (strict mode)
- Use **Postgres** for persistence
- The system must be runnable locally with a single command
- Upstream callers may send the same request more than once — your system must handle this correctly

---

## What we will evaluate

**Design** — Does the system make sense? Are the components well-separated? Would this hold up under real load? Are the hard problems — ordering, failure, concurrency, duplicate submissions — actually solved rather than glossed over?

**Kafka usage** — Did you use Kafka in a way that makes sense for this problem? Partition strategy, consumer design, how you handle failures and retries within a log-based system — these are not trivial. We want to see that you understand the tool.

**Event design** — Are your pipeline events well-structured and consistent? Do they carry enough information for a caller to reconstruct the full state of a request from the event stream alone?

**Real-time observation** — How does a caller watch a request move through the pipeline? This is an open design problem. There are multiple valid approaches. We want to see which one you chose and why.

**Resilience** — What happens when a step fails? What happens when a consumer crashes mid-processing? What happens when the same request arrives twice at the same time? These are not edge cases — they are the system.

**Clarity of reasoning** — Can you explain why you made the choices you made? The README matters as much as the code.

---

## The README

This is not optional and it is not a setup guide. It is a written record of your engineering decisions. A strong submission with a weak README will score lower than a slightly less complete submission where the candidate can clearly articulate their design.

At minimum, address:

- What does your system architecture look like and why
- How did you design your Kafka topics and consumer groups — what drove those decisions
- How are pipeline events structured — what schema did you settle on and why
- How does a caller observe pipeline progress in real time — what approach did you take and what alternatives did you consider
- How does your system handle duplicate submissions safely
- How does retry work — what does "resume from failure" mean in a Kafka-based pipeline
- What would break first under high load, and how would you address it
- What would you do differently with more time

---

## Submission

- GitHub or GitLab repo
- Send in reply to Takehome email (chibuike@ezrah.co)
- The system must be runnable by a reviewer who has never seen your code before — include everything they need
- Note anything incomplete and how you would approach finishing it

We review every submission carefully.
