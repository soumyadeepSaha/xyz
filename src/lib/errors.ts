export class AppError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message?: string,
    readonly headers: Record<string, string> = {},
    readonly details?: unknown,
  ) {
    super(message ?? code);
  }
}

export const badRequest = (msg: string, details?: unknown) => new AppError(400, 'bad_request', msg, {}, details);
export const unauthorized = (msg = 'unauthorized') => new AppError(401, 'unauthorized', msg);
export const forbidden = (msg = 'forbidden') => new AppError(403, 'forbidden', msg);
export const notFound = (msg = 'not_found') => new AppError(404, 'not_found', msg);
export const conflict = (code: string, msg?: string, details?: unknown) => new AppError(409, code, msg, {}, details);
export const tooMany = (retryAfterSec: number, code = 'rate_limited', details?: unknown) =>
  new AppError(429, code, 'too many requests, retry later', { 'Retry-After': String(Math.max(1, Math.ceil(retryAfterSec))) }, details);
export const unavailable = (code = 'unavailable', retryAfterSec = 1) =>
  new AppError(503, code, 'temporarily unavailable', { 'Retry-After': String(retryAfterSec) });
