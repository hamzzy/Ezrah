import { promises as dns } from 'dns';
import { request as httpRequest } from 'http';
import { request as httpsRequest } from 'https';
import { Injectable } from '@nestjs/common';
import {
  isPublicIpAddress,
  parseCallbackUrl,
  UnsafeCallbackUrlError,
} from '../domain/callback-url';

export interface CallbackHttpResponse {
  ok: boolean;
  status: number;
}

@Injectable()
export class CallbackHttpClient {
  async postJson(
    destination: string,
    body: string,
    idempotencyKey: string,
    signal: AbortSignal,
  ): Promise<CallbackHttpResponse> {
    const url = parseCallbackUrl(destination);
    const addresses = await dns.lookup(url.hostname, {
      all: true,
      verbatim: true,
    });
    if (
      !addresses.length ||
      addresses.some(({ address }) => !isPublicIpAddress(address))
    ) {
      throw new UnsafeCallbackUrlError(
        'Callback hostname resolved to a private or reserved address',
      );
    }
    const pinned = addresses[0];
    const request = url.protocol === 'https:' ? httpsRequest : httpRequest;
    return new Promise((resolve, reject) => {
      let settled = false;
      const complete = (action: () => void): void => {
        if (settled) return;
        settled = true;
        action();
      };
      const payloadLength = Buffer.byteLength(body);
      const outgoing = request(
        url,
        {
          method: 'POST',
          signal,
          maxHeaderSize: 16 * 1024,
          headers: {
            'content-type': 'application/json',
            'content-length': payloadLength,
            'idempotency-key': idempotencyKey,
          },
          // Pin the address validated above into the socket connection. This
          // closes the DNS-rebinding gap between validation and connection.
          lookup: (_hostname, _options, callback) =>
            callback(null, pinned.address, pinned.family),
        },
        (response) => {
          const status = response.statusCode ?? 0;
          response.destroy();
          complete(() =>
            resolve({ ok: status >= 200 && status < 300, status }),
          );
        },
      );
      outgoing.once('error', (error) => complete(() => reject(error)));
      outgoing.end(body);
    });
  }
}
