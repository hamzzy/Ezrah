import { NotificationService } from './notification.service';

describe('NotificationService watcher registry', () => {
  it('wakes only watchers registered for the notified request', () => {
    const service = new NotificationService();
    const first = jest.fn();
    const second = jest.fn();
    const firstSubscription = service.watch('request-1').subscribe(first);
    const secondSubscription = service.watch('request-2').subscribe(second);

    (
      service as unknown as { notifyRequest(requestId: string): void }
    ).notifyRequest('request-1');

    expect(first).toHaveBeenCalledTimes(1);
    expect(second).not.toHaveBeenCalled();
    firstSubscription.unsubscribe();
    secondSubscription.unsubscribe();
  });

  it('shares a request channel and removes it after the final unsubscribe', () => {
    const service = new NotificationService();
    const first = service.watch('request-1').subscribe();
    const second = service.watch('request-1').subscribe();
    const channels = (
      service as unknown as { requestChannels: Map<string, unknown> }
    ).requestChannels;

    expect(channels.size).toBe(1);
    first.unsubscribe();
    expect(channels.size).toBe(1);
    second.unsubscribe();
    expect(channels.size).toBe(0);
  });
});
