import { LoggerService } from '@nestjs/common';
import { config } from '../config';

type LogLevel = 'debug' | 'error' | 'fatal' | 'info' | 'warn';

const sensitiveKey =
  /authorization|cookie|credential|claims|password|private.?key|proof|secret|token/i;

export class StructuredLogger implements LoggerService {
  constructor(private readonly defaultContext?: string) {}

  log(message: unknown, ...optionalParams: unknown[]): void {
    this.write('info', message, optionalParams);
  }

  error(message: unknown, ...optionalParams: unknown[]): void {
    this.write('error', message, optionalParams);
  }

  warn(message: unknown, ...optionalParams: unknown[]): void {
    this.write('warn', message, optionalParams);
  }

  debug(message: unknown, ...optionalParams: unknown[]): void {
    this.write('debug', message, optionalParams);
  }

  verbose(message: unknown, ...optionalParams: unknown[]): void {
    this.write('debug', message, optionalParams);
  }

  fatal(message: unknown, ...optionalParams: unknown[]): void {
    this.write('fatal', message, optionalParams);
  }

  private write(
    level: LogLevel,
    message: unknown,
    optionalParams: unknown[],
  ): void {
    const context =
      [...optionalParams]
        .reverse()
        .find((value) => typeof value === 'string') ?? this.defaultContext;
    const record: Record<string, unknown> = {
      timestamp: new Date().toISOString(),
      level,
      service: 'credential-pipeline',
      processRole: config.role,
      ...(context ? { context } : {}),
      ...this.messageFields(message),
    };
    const output = `${JSON.stringify(record, (key, value: unknown) => {
      if (sensitiveKey.test(key)) return '[REDACTED]';
      if (typeof value === 'bigint') return value.toString();
      return value;
    })}\n`;
    (level === 'error' || level === 'fatal'
      ? process.stderr
      : process.stdout
    ).write(output);
  }

  private messageFields(message: unknown): Record<string, unknown> {
    if (message instanceof Error) {
      return {
        event: 'unhandled_error',
        errorType: message.name,
        errorMessage: message.message,
      };
    }
    if (message && typeof message === 'object' && !Array.isArray(message)) {
      return message as Record<string, unknown>;
    }
    return { message: String(message) };
  }
}
