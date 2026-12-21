package gateway

import (
	"context"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// edgeScript: edge admission for the reserve hot path in ONE Redis round-trip:
//  1. sold-out fast path (final answer, cheapest)  -> {'soldout'}
//  2. per-user token bucket                        -> {'rate', retry}
//  3. FIFO waiting room (flash SKUs only)          -> {'queue', position, retry, ticket}
//     -> {'ok'}
//
// Waiting room: each user gets a ticket from a per-SKU counter; a "served" cursor advances at wrRate/s
// (bounded by issued tickets + burst, so an idle room admits instantly). ticket <= served => admitted.
var edgeScript = redis.NewScript(`
local soldK, rlK, seqK, servedK, tsK, ticketK = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6]
if redis.call('EXISTS', soldK) == 1 then return {'soldout'} end
local rate = tonumber(ARGV[1]); local burst = tonumber(ARGV[2]); local flash = ARGV[3] == '1'
local wrRate = tonumber(ARGV[4]); local wrBurst = tonumber(ARGV[5]); local ttl = 900
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local b = redis.call('HMGET', rlK, 'tk', 'ts')
local tokens = tonumber(b[1]); local ts = tonumber(b[2])
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) / 1000 * rate)
local exp = math.ceil(burst / rate * 1000) + 1000
if tokens < 1 then
  redis.call('HSET', rlK, 'tk', tostring(tokens), 'ts', tostring(now)); redis.call('PEXPIRE', rlK, exp)
  return {'rate', tostring((1 - tokens) / rate)}
end
redis.call('HSET', rlK, 'tk', tostring(tokens - 1), 'ts', tostring(now)); redis.call('PEXPIRE', rlK, exp)
if not flash then return {'ok'} end
local seq = tonumber(redis.call('GET', seqK) or '0')
local served = tonumber(redis.call('GET', servedK) or '0')
local lastRaw = redis.call('GET', tsK)
if not lastRaw then served = seq + wrBurst else served = math.min(seq + wrBurst, served + math.max(0, now - tonumber(lastRaw)) / 1000 * wrRate) end
redis.call('SET', servedK, tostring(served), 'EX', ttl); redis.call('SET', tsK, tostring(now), 'EX', ttl)
local ticket = tonumber(redis.call('GET', ticketK) or '0')
if ticket == 0 then
  seq = redis.call('INCR', seqK); redis.call('EXPIRE', seqK, ttl); ticket = seq
  redis.call('SET', ticketK, ticket, 'EX', ttl)
end
if ticket <= served then redis.call('DEL', ticketK); return {'ok'} end
local pos = math.ceil(ticket - served)
return {'queue', pos, tostring(pos / wrRate), ticket}`)

// bucketScript: plain token bucket (per user / per IP) — returns {allowed, retryAfterSec}.
var bucketScript = redis.NewScript(`
local rate = tonumber(ARGV[1]); local burst = tonumber(ARGV[2])
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local b = redis.call('HMGET', KEYS[1], 'tk', 'ts')
local tokens = tonumber(b[1]); local ts = tonumber(b[2])
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) / 1000 * rate)
local allowed = 0; local retry = 0
if tokens >= 1 then tokens = tokens - 1; allowed = 1 else retry = (1 - tokens) / rate end
redis.call('HSET', KEYS[1], 'tk', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {allowed, tostring(retry)}`)

// peekScript: waiting-room status without taking a ticket.
var peekScript = redis.NewScript(`
local seq = tonumber(redis.call('GET', KEYS[1]) or '0'); local served = tonumber(redis.call('GET', KEYS[2]) or '0')
local ticket = tonumber(redis.call('GET', KEYS[3]) or '0')
return {ticket, tostring(served), seq}`)

type Decision struct {
	Kind       string // ok | soldout | rate | queue
	RetryAfter float64
	Position   int64
	Ticket     int64
}

type Limiter struct{ rdb *redis.Client }

func wrKeys(sku string) (string, string, string) {
	k := "wr:" + sku
	return k + ":seq", k + ":served", k + ":ts"
}

func (l *Limiter) Edge(ctx context.Context, sku, user string, flash bool, userRate, userBurst, wrRate, wrBurst float64) (Decision, error) {
	seq, served, ts := wrKeys(sku)
	f := "0"
	if flash {
		f = "1"
	}
	res, err := edgeScript.Run(ctx, l.rdb, []string{"soldout:" + sku, "rl:user:" + user + ":reserve", seq, served, ts, "wr:" + sku + ":t:" + user},
		userRate, userBurst, f, wrRate, wrBurst).Slice()
	if err != nil {
		return Decision{}, err
	}
	d := Decision{Kind: res[0].(string)}
	switch d.Kind {
	case "rate":
		d.RetryAfter = num(res[1])
	case "queue":
		d.Position, d.RetryAfter, d.Ticket = int64(num(res[1])), num(res[2]), int64(num(res[3]))
	}
	return d, nil
}

func (l *Limiter) Take(ctx context.Context, key string, rate, burst float64) (bool, float64, error) {
	res, err := bucketScript.Run(ctx, l.rdb, []string{"rl:" + key}, rate, burst).Slice()
	if err != nil {
		return true, 0, err
	}
	return num(res[0]) == 1, num(res[1]), nil
}

func (l *Limiter) Peek(ctx context.Context, sku, user string, wrRate float64) (inQueue bool, position int64, eta float64, err error) {
	seq, served, _ := wrKeys(sku)
	res, err := peekScript.Run(ctx, l.rdb, []string{seq, served, "wr:" + sku + ":t:" + user}).Slice()
	if err != nil {
		return false, 0, 0, err
	}
	ticket, srv := num(res[0]), num(res[1])
	if ticket == 0 {
		return false, 0, 0, nil
	}
	pos := max(0, ticket-srv)
	return true, int64(pos), pos / wrRate, nil
}

func num(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case string:
		f, _ := strconv.ParseFloat(x, 64)
		return f
	case float64:
		return x
	}
	return 0
}
