import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Admin, Kafka, logLevel, Partitioners, Producer } from 'kafkajs';
import { config, topics } from '../config';
import { StructuredLogger } from '../observability/structured-logger';

@Injectable()
export class KafkaService implements OnModuleInit, OnApplicationShutdown {
  private readonly logger = new StructuredLogger(KafkaService.name);
  readonly kafka = new Kafka({
    clientId: config.kafkaClientId,
    brokers: config.kafkaBrokers,
    logLevel: logLevel.WARN,
    retry: { retries: 5 },
  });
  readonly producer: Producer = this.kafka.producer({
    allowAutoTopicCreation: false,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  private admin?: Admin;
  private connected = false;

  async onModuleInit(): Promise<void> {
    if (config.role === 'api') return;
    // Compose uses a one-shot kafka-init service to prevent consumers racing topic
    // creation. The all-in-one local role retains this convenience bootstrap.
    if (config.role === 'all') {
      this.admin = this.kafka.admin();
      await this.admin.connect();
      const stepTopics = Object.values(topics).filter(
        (topic) => topic !== topics.PIPELINE_EVENTS,
      );
      await this.admin.createTopics({
        waitForLeaders: true,
        topics: [
          ...Object.values(topics).map((topic) => ({
            topic,
            numPartitions: 6,
            replicationFactor: 1,
          })),
          ...stepTopics.map((topic) => ({
            topic: `${topic}.dlq`,
            numPartitions: 6,
            replicationFactor: 1,
          })),
        ],
      });
    }
    await this.producer.connect();
    this.connected = true;
    this.logger.log({
      event: 'kafka_producer_connected',
      clientId: config.kafkaClientId,
    });
  }

  async publish(topic: string, key: string, payload: unknown): Promise<void> {
    const metadata = await this.producer.send({
      topic,
      messages: [{ key, value: JSON.stringify(payload) }],
    });
    this.logger.log({
      event: 'kafka_message_published',
      requestId: key,
      topic,
      records: metadata.map((record) => ({
        partition: record.partition,
        offset: record.baseOffset,
      })),
    });
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.connected) await this.producer.disconnect();
    if (this.admin) await this.admin.disconnect();
  }
}
