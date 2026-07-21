import * as ipaddr from 'ipaddr.js';

export class UnsafeCallbackUrlError extends Error {}

function normalizedAddress(address: string): string {
  return address.startsWith('[') && address.endsWith(']')
    ? address.slice(1, -1)
    : address;
}

export function isPublicIpAddress(address: string): boolean {
  const parsed = ipaddr.parse(normalizedAddress(address));
  if (parsed.kind() === 'ipv6' && parsed.range() === 'ipv4Mapped') {
    return (parsed as ipaddr.IPv6).toIPv4Address().range() === 'unicast';
  }
  return parsed.range() === 'unicast';
}

export function parseCallbackUrl(value: string): URL {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new UnsafeCallbackUrlError('callbackUrl must be a valid HTTP(S) URL');
  }
  if (
    !['http:', 'https:'].includes(url.protocol) ||
    !url.hostname ||
    url.username ||
    url.password
  ) {
    throw new UnsafeCallbackUrlError(
      'callbackUrl must be a valid HTTP(S) URL without credentials',
    );
  }
  const hostname = normalizedAddress(url.hostname).toLowerCase();
  if (
    hostname === 'localhost' ||
    hostname.endsWith('.localhost') ||
    (ipaddr.isValid(hostname) && !isPublicIpAddress(hostname))
  ) {
    throw new UnsafeCallbackUrlError(
      'callbackUrl must not target a private or reserved address',
    );
  }
  url.hash = '';
  return url;
}
