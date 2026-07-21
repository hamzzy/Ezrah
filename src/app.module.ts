import { Module } from '@nestjs/common';
import { CredentialController } from './api/credential.controller';
import { CallbackDispatcherService } from './callback/callback-dispatcher.service';
import { CallbackHttpClient } from './callback/callback-http-client';
import { DatabaseService } from './database/database.service';
import { PipelineRepository } from './database/pipeline.repository';
import { KafkaService } from './kafka/kafka.service';
import { MetricsService } from './metrics/metrics.service';
import { NotificationService } from './observation/notification.service';
import { OutboxRelayService } from './outbox/outbox-relay.service';
import { StepExecutorService } from './pipeline/step-executor.service';

@Module({
  imports: [],
  controllers: [CredentialController],
  providers: [
    DatabaseService,
    PipelineRepository,
    NotificationService,
    KafkaService,
    MetricsService,
    StepExecutorService,
    OutboxRelayService,
    CallbackDispatcherService,
    CallbackHttpClient,
  ],
})
export class AppModule {}
