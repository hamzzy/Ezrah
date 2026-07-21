import { status as grpcStatus } from '@grpc/grpc-js';
import { RpcException } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { GrpcExceptionFilter } from './grpc-exception.filter';

describe('GrpcExceptionFilter', () => {
  const filter = new GrpcExceptionFilter();

  it('preserves an explicitly classified RPC error', async () => {
    const error = { code: grpcStatus.NOT_FOUND, message: 'Request not found' };

    await expect(
      firstValueFrom(filter.catch(new RpcException(error))),
    ).rejects.toEqual(error);
  });

  it('maps a nested database connectivity error to UNAVAILABLE', async () => {
    const error = Object.assign(new Error('query failed'), {
      cause: Object.assign(new Error('connection refused'), {
        code: 'ECONNREFUSED',
      }),
    });

    await expect(firstValueFrom(filter.catch(error))).rejects.toEqual({
      code: grpcStatus.UNAVAILABLE,
      message: 'Service temporarily unavailable',
    });
  });

  it('maps an unexpected defect to INTERNAL without exposing details', async () => {
    await expect(
      firstValueFrom(
        filter.catch(new Error('sensitive implementation detail')),
      ),
    ).rejects.toEqual({
      code: grpcStatus.INTERNAL,
      message: 'Internal server error',
    });
  });
});
