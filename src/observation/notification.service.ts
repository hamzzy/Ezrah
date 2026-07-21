import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Client, Notification } from 'pg';
import { Subject } from 'rxjs';
import { config } from '../config';
import { StructuredLogger } from '../observability/structured-logger';

@Injectable()
export class NotificationService
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly logger = new StructuredLogger(NotificationService.name);
  private readonly client = new Client({
    connectionString: config.databaseUrl,
  });
  readonly requestEvents = new Subject<string>();
  private connected = false;

  async onModuleInit(): Promise<void> {
    if (!['api', 'all'].includes(config.role)) return;
    await this.client.connect();
    this.connected = true;
    this.client.on('notification', (notification: Notification) => {
      if (!notification.payload) return;
      try {
        const value = JSON.parse(notification.payload) as {
          requestId?: string;
        };
        if (value.requestId) this.requestEvents.next(value.requestId);
      } catch (error) {
        this.logger.warn({
          event: 'postgres_notification_discarded',
          errorType: error instanceof Error ? error.name : 'UnknownError',
        });
      }
    });
    this.client.on('error', (error) =>
      this.logger.error({
        event: 'postgres_listener_error',
        errorType: error.name,
        errorMessage: error.message,
      }),
    );
    await this.client.query('LISTEN pipeline_events');
  }

  async onApplicationShutdown(): Promise<void> {
    this.requestEvents.complete();
    if (this.connected) await this.client.end();
  }
}
