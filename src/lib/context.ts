import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';

export interface RequestContext {
  correlationId: string;
  userId?: string;
  service?: string;
}

export const als = new AsyncLocalStorage<RequestContext>();

export const ctx = (): RequestContext | undefined => als.getStore();
export const correlationId = (): string | undefined => als.getStore()?.correlationId;

/** Run fn inside a correlation context (used by HTTP hooks and event consumers). */
export function withContext<T>(c: Partial<RequestContext>, fn: () => T): T {
  const parent = als.getStore();
  return als.run({ ...parent, ...c, correlationId: c.correlationId ?? parent?.correlationId ?? randomUUID() }, fn);
}

export const newId = () => randomUUID();
