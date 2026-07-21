import {
  isPublicIpAddress,
  parseCallbackUrl,
  UnsafeCallbackUrlError,
} from './callback-url';

describe('callback URL security policy', () => {
  it.each([
    'http://127.0.0.1/callback',
    'http://10.0.0.1/callback',
    'http://169.254.169.254/latest/meta-data',
    'http://[::1]/callback',
    'http://[fc00::1]/callback',
    'http://[::ffff:127.0.0.1]/callback',
    'http://localhost/callback',
    'http://service.localhost/callback',
  ])('rejects local, private, mapped, or metadata destination %s', (url) => {
    expect(() => parseCallbackUrl(url)).toThrow(UnsafeCallbackUrlError);
  });

  it.each([
    'file:///etc/passwd',
    'ftp://public.example/callback',
    'https://user:password@public.example/callback',
  ])('rejects unsafe callback URL form %s', (url) => {
    expect(() => parseCallbackUrl(url)).toThrow(UnsafeCallbackUrlError);
  });

  it('accepts and normalizes an HTTP(S) public hostname', () => {
    expect(
      parseCallbackUrl('https://PUBLIC.example/callback#fragment').href,
    ).toBe('https://public.example/callback');
  });

  it('classifies only globally routable unicast addresses as public', () => {
    expect(isPublicIpAddress('8.8.8.8')).toBe(true);
    expect(isPublicIpAddress('2606:4700:4700::1111')).toBe(true);
    expect(isPublicIpAddress('192.168.1.1')).toBe(false);
    expect(isPublicIpAddress('fe80::1')).toBe(false);
  });
});
