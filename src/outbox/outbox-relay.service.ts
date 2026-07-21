import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { config } from '../config';
import { PipelineRepository } from '../database/pipeline.repository';
import { KafkaService } from '../kafka/kafka.service';
import { MetricsService } from '../metrics/metrics.service';
import { StructuredLogger } from '../observability/structured-logger';

@Injectable()
export class OutboxRelayService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new StructuredLogger(OutboxRelayService.name);
  private stopping = false;
  private running?: Promise<void>;

  constructor(
    private readonly repository: PipelineRepository,
    private readonly kafka: KafkaService,
    private readonly metrics: MetricsService,
  ) {}

  onModuleInit(): void {
    if (!['outbox', 'all'].includes(config.role)) return;
    this.running = this.loop();
  }

  private async loop(): Promise<void> {
    while (!this.stopping) {
      try {
        const rows = await this.repository.claimOutbox(config.outboxBatchSize);
        if (!rows.length) {
          await this.delay(200);
          continue;
        }
        await Promise.all(rows.map((row) => this.relay(row)));
      } catch (error) {
        this.logger.error({
          event: 'outbox_poll_failed',
          errorType: error instanceof Error ? error.name : 'UnknownError',
          errorMessage: error instanceof Error ? error.message : String(error),
        });
        await this.delay(1000);
      }
    }
  }

  private async relay(row: {
    id: string;
    topic: string;
    key: string;
    payload: unknown;
    claim_token: string;
  }): Promise<void> {
    let kafkaAcknowledged = false;
    try {
      await this.kafka.publish(row.topic, row.key, row.payload);
      kafkaAcknowledged = true;
      this.metrics.recordOutboxPublish('success');
      await this.repository.markOutboxPublished(row.id, row.claim_token);
    } catch (error) {
      if (!kafkaAcknowledged) this.metrics.recordOutboxPublish('failure');
      await this.repository.releaseOutboxClaim(row.id, row.claim_token);
      this.logger.error({
        event: 'outbox_relay_failed',
        outboxId: row.id,
        requestId: row.key,
        topic: row.topic,
        kafkaAcknowledged,
        errorType: error instanceof Error ? error.name : 'UnknownError',
        errorMessage: error instanceof Error ? error.message : String(error),
      });
    }
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  async onApplicationShutdown(): Promise<void> {
    this.stopping = true;
    await this.running;
  }
}
