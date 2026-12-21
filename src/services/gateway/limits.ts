import type { Redis } from 'ioredis';

/**
 * Token bucket in Redis (atomic Lua, server clock). Returns [allowed, retryAfterSec].
 * Shared across gateway replicas, so limits hold cluster-wide.
 */
const TOKEN_BUCKET = `
local rate = tonumber(ARGV[1]); local burst = tonumber(ARGV[2]); local cost = tonumber(ARGV[3])
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local b = redis.call('HMGET', KEYS[1], 'tk', 'ts')
local tokens = tonumber(b[1]); local ts = tonumber(b[2])
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) / 1000 * rate)
local allowed = 0; local retry = 0
if tokens >= cost then tokens = tokens - cost; allowed = 1 else retry = (cost - tokens) / rate end
redis.call('HSET', KEYS[1], 'tk', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {allowed, tostring(retry)}`;

/**
 * FIFO waiting room per flash SKU (virtual queue):
 *  - each user gets a monotonically increasing ticket on first arrival;
 *  - a "served" cursor advances at `rate` tickets/second (bounded by issued tickets, so an idle
 *    queue admits instantly and arrival bursts are smoothed to what inventory can absorb);
 *  - a user is admitted when ticket <= served; otherwise gets position + ETA (=> 429 Retry-After).
 * Fair (first come, first served), stateless for the gateway, and O(1) per request.
 * Returns [admitted, position, retryAfterSec, ticket].
 */
const WAITING_ROOM = `
local seqK, servedK, tsK, ticketK = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local rate = tonumber(ARGV[1]); local burst = tonumber(ARGV[2]); local ttl = tonumber(ARGV[3]); local peek = ARGV[4] == '1'
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local seq = tonumber(redis.call('GET', seqK) or '0')
local served = tonumber(redis.call('GET', servedK) or '0')
local lastRaw = redis.call('GET', tsK)
if not lastRaw then
  served = seq + burst -- fresh/idle room starts full: the first burst is admitted immediately
else
  served = math.min(seq + burst, served + math.max(0, now - tonumber(lastRaw)) / 1000 * rate)
end
redis.call('SET', servedK, tostring(served), 'EX', ttl); redis.call('SET', tsK, tostring(now), 'EX', ttl)
local ticket = tonumber(redis.call('GET', ticketK) or '0')
if ticket == 0 then
  if peek then return {0, 0, '0', 0} end
  seq = redis.call('INCR', seqK); redis.call('EXPIRE', seqK, ttl)
  ticket = seq
  redis.call('SET', ticketK, ticket, 'EX', ttl)
end
if ticket <= served then
  if not peek then redis.call('DEL', ticketK) end
  return {1, 0, '0', ticket}
end
local pos = math.ceil(ticket - served)
return {0, pos, tostring(pos / rate), ticket}`;

export class Limiter {
  constructor(private r: Redis) {
    r.defineCommand('tokenBucket', { numberOfKeys: 1, lua: TOKEN_BUCKET });
    r.defineCommand('waitingRoom', { numberOfKeys: 4, lua: WAITING_ROOM });
  }

  async take(key: string, rate: number, burst: number, cost = 1): Promise<{ allowed: boolean; retryAfter: number }> {
    const [a, retry] = (await (this.r as any).tokenBucket(`rl:${key}`, rate, burst, cost)) as [number, string];
    return { allowed: a === 1, retryAfter: Number(retry) };
  }

  async admit(sku: string, userId: string, rate: number, burst: number, peek = false) {
    const k = `wr:${sku}`;
    const [admitted, position, retry, ticket] = (await (this.r as any).waitingRoom(`${k}:seq`, `${k}:served`, `${k}:ts`, `${k}:t:${userId}`, rate, burst, 900, peek ? '1' : '0')) as [number, number, string, number];
    return { admitted: admitted === 1, position, retryAfter: Number(retry), ticket };
  }
}
