import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { Client, Notification } from 'pg';
import { Observable, Subject } from 'rxjs';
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
  private readonly requestChannels = new Map<
    string,
    { subject: Subject<void>; subscribers: number }
  >();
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
        if (value.requestId) this.notifyRequest(value.requestId);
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

  watch(requestId: string): Observable<void> {
    return new Observable((subscriber) => {
      let channel = this.requestChannels.get(requestId);
      if (!channel) {
        channel = { subject: new Subject<void>(), subscribers: 0 };
        this.requestChannels.set(requestId, channel);
      }
      channel.subscribers += 1;
      const subscription = channel.subject.subscribe(subscriber);
      return () => {
        subscription.unsubscribe();
        const current = this.requestChannels.get(requestId);
        if (!current) return;
        current.subscribers -= 1;
        if (current.subscribers === 0) {
          current.subject.complete();
          this.requestChannels.delete(requestId);
        }
      };
    });
  }

  private notifyRequest(requestId: string): void {
    this.requestChannels.get(requestId)?.subject.next();
  }

  async onApplicationShutdown(): Promise<void> {
    for (const channel of this.requestChannels.values()) {
      channel.subject.complete();
    }
    this.requestChannels.clear();
    if (this.connected) await this.client.end();
  }
}
