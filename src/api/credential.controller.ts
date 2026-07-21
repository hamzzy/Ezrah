import { status as grpcStatus } from '@grpc/grpc-js';
import { Controller } from '@nestjs/common';
import { GrpcMethod, RpcException } from '@nestjs/microservices';
import { Observable, Subscription } from 'rxjs';
import { PipelineRepository } from '../database/pipeline.repository';
import { isUuid } from '../domain/identifier';
import { PipelineEvent, RequestRecord, SubmitInput } from '../domain/model';
import {
  IdempotencyConflictError,
  ValidationError,
} from '../domain/validation';
import { NotificationService } from '../observation/notification.service';
import { StructuredLogger } from '../observability/structured-logger';

interface SubmitRequest {
  subjectDid: string;
  credentialType: string;
  claimsJson: string;
  callbackUrl?: string;
  idempotencyKey?: string;
}
interface IdRequest {
  requestId: string;
  afterSequenceNumber?: number;
}
interface StatusResponse {
  requestId: string;
  status: string;
  attempt: number;
  failedStep?: string;
  failureReason?: string;
  signedCredentialJson?: string;
  duplicate: boolean;
}

@Controller()
export class CredentialController {
  private readonly logger = new StructuredLogger(CredentialController.name);

  constructor(
    private readonly repository: PipelineRepository,
    private readonly notifications: NotificationService,
  ) {}

  private response(request: RequestRecord, duplicate = false): StatusResponse {
    return {
      requestId: request.id,
      status: request.status,
      attempt: request.attempt,
      ...(request.failed_step ? { failedStep: request.failed_step } : {}),
      ...(request.failure_reason
        ? { failureReason: request.failure_reason }
        : {}),
      ...(request.signed_credential
        ? { signedCredentialJson: JSON.stringify(request.signed_credential) }
        : {}),
      duplicate,
    };
  }

  private rpc(code: grpcStatus, message: string): RpcException {
    return new RpcException({ code, message });
  }

  private requestId(value: string): string {
    if (!isUuid(value)) {
      this.logger.warn({
        event: 'credential_request_lookup_rejected',
        reason: 'invalid_request_id',
      });
      throw this.rpc(
        grpcStatus.INVALID_ARGUMENT,
        'requestId must be a valid UUID',
      );
    }
    return value;
  }

  private eventCursor(value: number | undefined): number {
    const cursor = value ?? 0;
    if (!Number.isInteger(cursor) || cursor < 0) {
      throw this.rpc(
        grpcStatus.INVALID_ARGUMENT,
        'afterSequenceNumber must be a non-negative integer',
      );
    }
    return cursor;
  }

  @GrpcMethod('CredentialPipeline', 'SubmitCredentialRequest')
  async submit(message: SubmitRequest): Promise<StatusResponse> {
    let claims: Record<string, unknown>;
    try {
      const parsed = JSON.parse(message.claimsJson) as unknown;
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed))
        throw new Error();
      claims = parsed as Record<string, unknown>;
    } catch {
      this.logger.warn({
        event: 'credential_request_rejected',
        reason: 'malformed_claims_json',
      });
      throw this.rpc(
        grpcStatus.INVALID_ARGUMENT,
        'claimsJson must contain a JSON object',
      );
    }
    const input: SubmitInput = {
      subjectDid: message.subjectDid,
      credentialType: message.credentialType,
      claims,
      ...(message.callbackUrl !== undefined
        ? { callbackUrl: message.callbackUrl }
        : {}),
      ...(message.idempotencyKey !== undefined
        ? { idempotencyKey: message.idempotencyKey }
        : {}),
    };
    try {
      const result = await this.repository.submit(input);
      this.logger.log({
        event: result.created
          ? 'credential_request_accepted'
          : 'credential_request_deduplicated',
        requestId: result.request.id,
        attempt: result.request.attempt,
        status: result.request.status,
      });
      return this.response(result.request, !result.created);
    } catch (error) {
      if (error instanceof ValidationError) {
        this.logger.warn({
          event: 'credential_request_rejected',
          reason: 'validation_failed',
          validationError: error.message,
        });
        throw this.rpc(grpcStatus.INVALID_ARGUMENT, error.message);
      }
      if (error instanceof IdempotencyConflictError) {
        throw this.rpc(grpcStatus.ALREADY_EXISTS, error.message);
      }
      throw error;
    }
  }

  @GrpcMethod('CredentialPipeline', 'GetRequestStatus')
  async getStatus(message: IdRequest): Promise<StatusResponse> {
    const requestId = this.requestId(message.requestId);
    const request = await this.repository.getRequest(requestId);
    if (!request) throw this.rpc(grpcStatus.NOT_FOUND, 'Request not found');
    return this.response(request);
  }

  @GrpcMethod('CredentialPipeline', 'RetryRequest')
  async retry(message: IdRequest): Promise<StatusResponse> {
    const requestId = this.requestId(message.requestId);
    const existing = await this.repository.getRequest(requestId);
    if (!existing) throw this.rpc(grpcStatus.NOT_FOUND, 'Request not found');
    const retried = await this.repository.retry(requestId);
    if (!retried)
      throw this.rpc(
        grpcStatus.FAILED_PRECONDITION,
        'Only FAILED requests can be retried',
      );
    this.logger.log({
      event: 'credential_request_retry_accepted',
      requestId: retried.id,
      attempt: retried.attempt,
      status: retried.status,
    });
    return this.response(retried);
  }

  @GrpcMethod('CredentialPipeline', 'WatchRequest')
  watch(message: IdRequest): Observable<Record<string, unknown>> {
    const requestId = this.requestId(message.requestId);
    const initialCursor = this.eventCursor(message.afterSequenceNumber);
    return new Observable((subscriber) => {
      let cursor = initialCursor;
      let reading = false;
      let rerun = false;
      let gapRetries = 0;
      const catchUp = async (): Promise<void> => {
        if (reading) {
          rerun = true;
          return;
        }
        reading = true;
        try {
          do {
            rerun = false;
            const events = await this.repository.listEvents(requestId, cursor);
            for (const event of events) {
              if (event.sequenceNumber !== cursor + 1 && cursor !== 0) {
                if (gapRetries >= 1) {
                  throw this.rpc(
                    grpcStatus.DATA_LOSS,
                    `Event sequence gap after ${cursor}`,
                  );
                }
                gapRetries += 1;
                rerun = true;
                break;
              }
              cursor = event.sequenceNumber;
              gapRetries = 0;
              subscriber.next(this.toProtoEvent(event));
            }
          } while (rerun && !subscriber.closed);
        } catch (error) {
          subscriber.error(error);
        } finally {
          reading = false;
        }
      };
      // Subscribe before replay. The final catch-up triggered immediately afterwards
      // closes the replay-to-live handoff race using the durable sequence cursor.
      const subscription: Subscription = this.notifications
        .watch(requestId)
        .subscribe(() => void catchUp());
      this.logger.log({
        event: 'request_watch_opened',
        requestId,
        afterSequenceNumber: cursor,
      });
      void this.repository
        .getRequest(requestId)
        .then((request) => {
          if (!request)
            subscriber.error(
              this.rpc(grpcStatus.NOT_FOUND, 'Request not found'),
            );
          else void catchUp();
        })
        .catch((error: unknown) => subscriber.error(error));
      return () => {
        subscription.unsubscribe();
        this.logger.log({
          event: 'request_watch_closed',
          requestId,
          lastSequenceNumber: cursor,
        });
      };
    });
  }

  private toProtoEvent(event: PipelineEvent): Record<string, unknown> {
    return {
      eventId: event.eventId,
      requestId: event.requestId,
      sequenceNumber: event.sequenceNumber,
      type: event.type,
      ...(event.step ? { step: event.step } : {}),
      attempt: event.attempt,
      timestamp: event.timestamp,
      payloadJson: JSON.stringify(event.payload),
    };
  }
}
