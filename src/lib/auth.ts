import { SignJWT, jwtVerify } from 'jose';
import { config } from './config.js';

/**
 * Two trust zones:
 *  - Client -> gateway: user JWT (HS256, `typ: user`), issued by /api/auth/token or /api/eval/setup.
 *  - Gateway/service -> service: short-lived internal JWT (`typ: svc`, audience = target service),
 *    carrying the authenticated user id. Services reject any request without a valid internal token,
 *    so nothing behind the gateway is reachable with a user token alone.
 */
const userKey = new TextEncoder().encode(config.jwtSecret);
const svcKey = new TextEncoder().encode(config.internalJwtSecret);

export interface UserClaims {
  sub: string;
  role: 'customer' | 'admin';
}

export async function issueUserToken(userId: string, role: UserClaims['role'] = 'customer', ttl = '12h') {
  return new SignJWT({ role, typ: 'user' })
    .setProtectedHeader({ alg: 'HS256' })
    .setSubject(userId)
    .setIssuer('blinkut-gateway')
    .setIssuedAt()
    .setExpirationTime(ttl)
    .sign(userKey);
}

// Verified-token cache: HMAC verification on every request is the gateway's biggest CPU cost at peak.
const userCache = new Map<string, { claims: UserClaims; exp: number }>();

export async function verifyUserToken(token: string): Promise<UserClaims> {
  const now = Date.now();
  const hit = userCache.get(token);
  if (hit && hit.exp > now) return hit.claims;
  const { payload } = await jwtVerify(token, userKey, { issuer: 'blinkut-gateway' });
  if (payload.typ !== 'user' || !payload.sub) throw new Error('invalid token type');
  const claims: UserClaims = { sub: payload.sub, role: (payload.role as UserClaims['role']) ?? 'customer' };
  if (userCache.size > 100_000) userCache.clear();
  userCache.set(token, { claims, exp: Math.min((payload.exp ?? 0) * 1000, now + 5 * 60_000) });
  return claims;
}

// Cache internal tokens per (caller,audience,user) for a few seconds — signing on every hop is wasteful.
const svcCache = new Map<string, { token: string; exp: number }>();

export async function issueServiceToken(caller: string, audience: string, userId?: string) {
  const key = `${caller}|${audience}|${userId ?? ''}`;
  const now = Date.now();
  const hit = svcCache.get(key);
  if (hit && hit.exp > now + 5_000) return hit.token;
  const token = await new SignJWT({ typ: 'svc', uid: userId })
    .setProtectedHeader({ alg: 'HS256' })
    .setSubject(caller)
    .setAudience(audience)
    .setIssuedAt()
    .setExpirationTime('60s')
    .sign(svcKey);
  if (svcCache.size > 50_000) svcCache.clear();
  svcCache.set(key, { token, exp: now + 60_000 });
  return token;
}

const verifyCache = new Map<string, { caller: string; userId?: string; exp: number }>();

export async function verifyServiceToken(token: string, audience: string) {
  const now = Date.now();
  const hit = verifyCache.get(token + audience);
  if (hit && hit.exp > now) return hit;
  const { payload } = await jwtVerify(token, svcKey, { audience });
  if (payload.typ !== 'svc') throw new Error('not a service token');
  const out = { caller: String(payload.sub), userId: payload.uid as string | undefined, exp: (payload.exp ?? 0) * 1000 };
  if (verifyCache.size > 50_000) verifyCache.clear();
  verifyCache.set(token + audience, out);
  return out;
}
