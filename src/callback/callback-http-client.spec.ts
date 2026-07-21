import { promises as dns } from 'dns';
import { UnsafeCallbackUrlError } from '../domain/callback-url';
import { CallbackHttpClient } from './callback-http-client';

describe('CallbackHttpClient', () => {
  afterEach(() => jest.restoreAllMocks());

  it('rejects a hostname when any resolved address is private', async () => {
    const lookup = jest.spyOn(dns, 'lookup') as unknown as jest.Mock;
    lookup.mockResolvedValue([
      { address: '203.0.113.10', family: 4 },
      { address: '10.0.0.4', family: 4 },
    ]);
    const client = new CallbackHttpClient();

    await expect(
      client.postJson(
        'https://callback.example/events',
        '{}',
        'event-id',
        new AbortController().signal,
      ),
    ).rejects.toBeInstanceOf(UnsafeCallbackUrlError);
  });

  it('rejects a hostname with no DNS addresses', async () => {
    const lookup = jest.spyOn(dns, 'lookup') as unknown as jest.Mock;
    lookup.mockResolvedValue([]);
    const client = new CallbackHttpClient();

    await expect(
      client.postJson(
        'https://callback.example/events',
        '{}',
        'event-id',
        new AbortController().signal,
      ),
    ).rejects.toBeInstanceOf(UnsafeCallbackUrlError);
  });
});
