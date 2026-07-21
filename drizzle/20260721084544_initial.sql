CREATE TYPE "public"."callback_status" AS ENUM('pending', 'success', 'failed');--> statement-breakpoint
CREATE TYPE "public"."event_type" AS ENUM('REQUEST_ACCEPTED', 'REQUEST_RETRY_ACCEPTED', 'STEP_STARTED', 'STEP_COMPLETED', 'STEP_FAILED', 'REQUEST_COMPLETED', 'REQUEST_FAILED');--> statement-breakpoint
CREATE TYPE "public"."request_status" AS ENUM('RECEIVED', 'IDENTITY_VERIFICATION_IN_PROGRESS', 'IDENTITY_VERIFICATION_DONE', 'CLAIMS_VALIDATION_IN_PROGRESS', 'CLAIMS_VALIDATION_DONE', 'CREDENTIAL_SIGNING_IN_PROGRESS', 'COMPLETED', 'FAILED');--> statement-breakpoint
CREATE TYPE "public"."step_name" AS ENUM('IDENTITY_VERIFICATION', 'CLAIMS_VALIDATION', 'CREDENTIAL_SIGNING');--> statement-breakpoint
CREATE TYPE "public"."step_status" AS ENUM('pending', 'in_progress', 'completed', 'failed');--> statement-breakpoint
CREATE TABLE "callback_deliveries" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"request_id" uuid NOT NULL,
	"event_id" uuid NOT NULL,
	"url" text NOT NULL,
	"attempt" integer NOT NULL,
	"status" "callback_status" NOT NULL,
	"last_error" text,
	"delivered_at" timestamp with time zone,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "callback_deliveries_event_id_attempt_unique" UNIQUE("event_id","attempt"),
	CONSTRAINT "callback_deliveries_attempt_check" CHECK ("callback_deliveries"."attempt" > 0)
);
--> statement-breakpoint
CREATE TABLE "credential_requests" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"idempotency_key" text NOT NULL,
	"subject_did" text NOT NULL,
	"credential_type" text NOT NULL,
	"claims" jsonb NOT NULL,
	"callback_url" text,
	"status" "request_status" DEFAULT 'RECEIVED' NOT NULL,
	"failed_step" "step_name",
	"failure_reason" text,
	"attempt" integer DEFAULT 1 NOT NULL,
	"signed_credential" jsonb,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "credential_requests_idempotency_key_unique" UNIQUE("idempotency_key"),
	CONSTRAINT "credential_requests_subject_did_check" CHECK ("credential_requests"."subject_did" <> ''),
	CONSTRAINT "credential_requests_credential_type_check" CHECK ("credential_requests"."credential_type" IN ('EmploymentCredential', 'IdentityCredential', 'KYCCredential')),
	CONSTRAINT "credential_requests_claims_check" CHECK (jsonb_typeof("credential_requests"."claims") = 'object'),
	CONSTRAINT "credential_requests_attempt_check" CHECK ("credential_requests"."attempt" > 0)
);
--> statement-breakpoint
CREATE TABLE "outbox" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"request_id" uuid NOT NULL,
	"topic" text NOT NULL,
	"key" text NOT NULL,
	"payload" jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	"published_at" timestamp with time zone,
	"claimed_at" timestamp with time zone,
	"claim_token" uuid
);
--> statement-breakpoint
CREATE TABLE "pipeline_events" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"request_id" uuid NOT NULL,
	"sequence_number" integer NOT NULL,
	"type" "event_type" NOT NULL,
	"step" "step_name",
	"attempt" integer NOT NULL,
	"payload" jsonb DEFAULT '{}'::jsonb NOT NULL,
	"created_at" timestamp with time zone DEFAULT now() NOT NULL,
	CONSTRAINT "pipeline_events_request_id_sequence_number_unique" UNIQUE("request_id","sequence_number"),
	CONSTRAINT "pipeline_events_sequence_number_check" CHECK ("pipeline_events"."sequence_number" > 0),
	CONSTRAINT "pipeline_events_attempt_check" CHECK ("pipeline_events"."attempt" > 0)
);
--> statement-breakpoint
CREATE TABLE "pipeline_steps" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"request_id" uuid NOT NULL,
	"step_name" "step_name" NOT NULL,
	"status" "step_status" DEFAULT 'pending' NOT NULL,
	"attempt" integer DEFAULT 1 NOT NULL,
	"result" jsonb,
	"error" jsonb,
	"started_at" timestamp with time zone,
	"completed_at" timestamp with time zone,
	CONSTRAINT "pipeline_steps_request_id_step_name_unique" UNIQUE("request_id","step_name"),
	CONSTRAINT "pipeline_steps_attempt_check" CHECK ("pipeline_steps"."attempt" > 0)
);
--> statement-breakpoint
ALTER TABLE "callback_deliveries" ADD CONSTRAINT "callback_deliveries_request_id_credential_requests_id_fk" FOREIGN KEY ("request_id") REFERENCES "public"."credential_requests"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "callback_deliveries" ADD CONSTRAINT "callback_deliveries_event_id_pipeline_events_id_fk" FOREIGN KEY ("event_id") REFERENCES "public"."pipeline_events"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "outbox" ADD CONSTRAINT "outbox_request_id_credential_requests_id_fk" FOREIGN KEY ("request_id") REFERENCES "public"."credential_requests"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "pipeline_events" ADD CONSTRAINT "pipeline_events_request_id_credential_requests_id_fk" FOREIGN KEY ("request_id") REFERENCES "public"."credential_requests"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
ALTER TABLE "pipeline_steps" ADD CONSTRAINT "pipeline_steps_request_id_credential_requests_id_fk" FOREIGN KEY ("request_id") REFERENCES "public"."credential_requests"("id") ON DELETE cascade ON UPDATE no action;--> statement-breakpoint
CREATE UNIQUE INDEX "callback_one_success_per_event_idx" ON "callback_deliveries" USING btree ("event_id") WHERE "callback_deliveries"."status" = 'success';--> statement-breakpoint
CREATE INDEX "callback_deliveries_status_idx" ON "callback_deliveries" USING btree ("status","created_at");--> statement-breakpoint
CREATE INDEX "credential_requests_status_idx" ON "credential_requests" USING btree ("status");--> statement-breakpoint
CREATE INDEX "outbox_unpublished_idx" ON "outbox" USING btree ("created_at") WHERE "outbox"."published_at" IS NULL;--> statement-breakpoint
CREATE INDEX "pipeline_events_request_sequence_idx" ON "pipeline_events" USING btree ("request_id","sequence_number");