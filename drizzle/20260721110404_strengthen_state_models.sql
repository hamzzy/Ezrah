DROP INDEX "pipeline_events_request_sequence_idx";--> statement-breakpoint
ALTER TABLE "credential_requests" ADD COLUMN "request_fingerprint" text;--> statement-breakpoint
UPDATE "credential_requests"
SET "request_fingerprint" = 'legacy:' || "idempotency_key";--> statement-breakpoint
ALTER TABLE "credential_requests" ALTER COLUMN "request_fingerprint" SET NOT NULL;
