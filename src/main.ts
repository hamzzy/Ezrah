import { join } from 'path';
import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module';
import { GrpcExceptionFilter } from './api/grpc-exception.filter';
import { config } from './config';
import { StructuredLogger } from './observability/structured-logger';

const logger = new StructuredLogger('Bootstrap');

async function bootstrap(): Promise<void> {
  if (['api', 'all'].includes(config.role)) {
    const app = await NestFactory.createMicroservice<MicroserviceOptions>(
      AppModule,
      {
        logger,
        transport: Transport.GRPC,
        options: {
          package: 'credential.v1',
          protoPath: join(__dirname, 'proto/credential_pipeline.proto'),
          url: config.grpcUrl,
          loader: {
            keepCase: false,
            longs: Number,
            defaults: true,
            oneofs: true,
          },
        },
      },
    );
    app.useGlobalFilters(new GrpcExceptionFilter());
    app.enableShutdownHooks();
    await app.listen();
    return;
  }
  const app = await NestFactory.createApplicationContext(AppModule, {
    logger,
  });
  app.enableShutdownHooks();
}
void bootstrap().catch((error: unknown) => {
  logger.fatal({
    event: 'bootstrap_failed',
    errorType: error instanceof Error ? error.name : 'UnknownError',
    errorMessage: error instanceof Error ? error.message : String(error),
  });
  process.exitCode = 1;
});
