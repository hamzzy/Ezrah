import { status as grpcStatus } from '@grpc/grpc-js';
import { Catch, RpcExceptionFilter } from '@nestjs/common';
import { RpcException } from '@nestjs/microservices';
import { Observable, throwError } from 'rxjs';
import { StructuredLogger } from '../observability/structured-logger';

interface CodedError {
  code?: unknown;
  cause?: unknown;
}

interface GrpcError {
  code: grpcStatus;
  message: string;
}

const unavailableCodes = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ETIMEDOUT',
  '57P01', // PostgreSQL admin shutdown
  '57P02', // PostgreSQL crash shutdown
  '57P03', // PostgreSQL cannot connect now
  '53300', // PostgreSQL too many connections
]);

@Catch()
export class GrpcExceptionFilter implements RpcExceptionFilter<unknown> {
  private readonly logger = new StructuredLogger(GrpcExceptionFilter.name);

  catch(exception: unknown): Observable<never> {
    if (exception instanceof RpcException) {
      const explicit = exception.getError();
      if (this.isGrpcError(explicit)) {
        return throwError(() => explicit);
      }
    }

    const errorCode = this.findErrorCode(exception);
    const unavailable =
      (errorCode !== undefined && unavailableCodes.has(errorCode)) ||
      errorCode?.startsWith('08') === true; // PostgreSQL connection exceptions
    const response: GrpcError = unavailable
      ? {
          code: grpcStatus.UNAVAILABLE,
          message: 'Service temporarily unavailable',
        }
      : {
          code: grpcStatus.INTERNAL,
          message: 'Internal server error',
        };

    this.logger.error({
      event: 'grpc_request_failed',
      grpcCode: grpcStatus[response.code],
      errorType: exception instanceof Error ? exception.name : 'UnknownError',
      errorCode,
    });
    return throwError(() => response);
  }

  private isGrpcError(value: string | object): value is GrpcError {
    if (!value || typeof value !== 'object') return false;
    const candidate = value as Partial<GrpcError>;
    return (
      typeof candidate.code === 'number' &&
      typeof candidate.message === 'string'
    );
  }

  private findErrorCode(error: unknown): string | undefined {
    let current = error;
    for (let depth = 0; depth < 4; depth += 1) {
      if (!current || typeof current !== 'object') return undefined;
      const coded = current as CodedError;
      if (typeof coded.code === 'string' || typeof coded.code === 'number') {
        return String(coded.code);
      }
      current = coded.cause;
    }
    return undefined;
  }
}
