/**
 * State + fan-out backends.
 *
 *  - MemoryStore / MemoryBroker: single node, zero setup (default).
 *  - RedisStore  / RedisBroker : many nodes behind a load balancer. All shared state
 *    (sequence numbers, history, read receipts, presence) lives in Redis and every
 *    event is fanned out with Redis PUB/SUB, so a user on node A chats with a user on node B.
 *
 * Both implement the same async interface, so ChatService does not care which one it gets.
 */
import { EventEmitter } from 'node:events';
import { RedisClient } from './redis.js';

const HISTORY_CAP = 1000;
const DEDUPE_TTL_S = 600;

export class MemoryStore {
  constructor() {
    this.seq = new Map(); this.msgs = new Map(); this.readMap = new Map();
    this.chans = new Map(); this.pres = new Map(); this.dedupeMap = new Map();
  }
  async nextSeq(ch) { const n = (this.seq.get(ch) || 0) + 1; this.seq.set(ch, n); return n; }
  async lastSeq(ch) { return this.seq.get(ch) || 0; }
  async append(ch, msg) {
    const list = this.msgs.get(ch) || [];
    list.push(msg);
    if (list.length > HISTORY_CAP) list.splice(0, list.length - HISTORY_CAP);
    this.msgs.set(ch, list);
  }
  async history(ch, after = 0, limit = 100) {
    return (this.msgs.get(ch) || []).filter((m) => m.seq > after).slice(-limit);
  }
  async setRead(ch, user, seq) {
    const r = this.readMap.get(ch) || {};
    r[user] = Math.max(r[user] || 0, seq);
    this.readMap.set(ch, r);
    return r[user];
  }
  async reads(ch) { return { ...(this.readMap.get(ch) || {}) }; }
  async channels() { return [...this.chans.values()]; }
  async addChannel(c) { if (!this.chans.has(c.id)) this.chans.set(c.id, c); return this.chans.get(c.id); }
  async presence(user, delta) {
    const n = (this.pres.get(user) || 0) + delta;
    if (n <= 0) this.pres.delete(user); else this.pres.set(user, n);
    return Math.max(0, n);
  }
  async online() { return [...this.pres.keys()]; }
  async dedupeGet(cid) { return this.dedupeMap.get(cid) || null; }
  async dedupeSet(cid, val) {
    this.dedupeMap.set(cid, val);
    setTimeout(() => this.dedupeMap.delete(cid), DEDUPE_TTL_S * 1000).unref();
  }
  async close() {}
}

export class MemoryBroker extends EventEmitter {
  async publish(evt) { queueMicrotask(() => this.emit('event', evt)); }
  async close() {}
}

const K = (s) => `pulse:${s}`;
const SET_MAX_LUA = `local c = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0')
if tonumber(ARGV[2]) > c then redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]) return tonumber(ARGV[2]) end
return c`;

const pairs = (arr) => {
  const o = {};
  for (let i = 0; i < (arr || []).length; i += 2) o[arr[i]] = arr[i + 1];
  return o;
};

export class RedisStore {
  constructor(client) { this.r = client; }
  async nextSeq(ch) { return this.r.call('INCR', K(`seq:${ch}`)); }
  async lastSeq(ch) { return Number(await this.r.call('GET', K(`seq:${ch}`))) || 0; }
  async append(ch, msg) {
    await this.r.call('RPUSH', K(`msgs:${ch}`), JSON.stringify(msg));
    await this.r.call('LTRIM', K(`msgs:${ch}`), -HISTORY_CAP, -1);
  }
  async history(ch, after = 0, limit = 100) {
    const raw = await this.r.call('LRANGE', K(`msgs:${ch}`), -Math.max(limit * 2, 200), -1);
    return raw.map((s) => JSON.parse(s)).filter((m) => m.seq > after).sort((a, b) => a.seq - b.seq).slice(-limit);
  }
  async setRead(ch, user, seq) { return this.r.call('EVAL', SET_MAX_LUA, 1, K(`reads:${ch}`), user, seq); }
  async reads(ch) {
    const o = pairs(await this.r.call('HGETALL', K(`reads:${ch}`)));
    for (const k in o) o[k] = Number(o[k]);
    return o;
  }
  async channels() { return Object.values(pairs(await this.r.call('HGETALL', K('channels')))).map((s) => JSON.parse(s)); }
  async addChannel(c) {
    await this.r.call('HSETNX', K('channels'), c.id, JSON.stringify(c));
    return JSON.parse(await this.r.call('HGET', K('channels'), c.id));
  }
  async presence(user, delta) {
    const n = await this.r.call('HINCRBY', K('presence'), user, delta);
    if (n <= 0) await this.r.call('HDEL', K('presence'), user);
    return Math.max(0, n);
  }
  async online() {
    const o = pairs(await this.r.call('HGETALL', K('presence')));
    return Object.keys(o).filter((u) => Number(o[u]) > 0);
  }
  async dedupeGet(cid) { const v = await this.r.call('GET', K(`cid:${cid}`)); return v ? JSON.parse(v) : null; }
  async dedupeSet(cid, val) { await this.r.call('SET', K(`cid:${cid}`), JSON.stringify(val), 'EX', DEDUPE_TTL_S); }
  async close() { this.r.quit(); }
}

export class RedisBroker extends EventEmitter {
  constructor(pub, sub) {
    super();
    this.pub = pub; this.sub = sub;
    sub.on('message', (_ch, payload) => this.emit('event', JSON.parse(payload)));
  }
  async init() { await this.sub.subscribe(K('events')); return this; }
  async publish(evt) { await this.pub.call('PUBLISH', K('events'), JSON.stringify(evt)); }
  async close() { this.pub.quit(); this.sub.quit(); }
}

export async function createBackends(redisUrl) {
  if (!redisUrl) return { store: new MemoryStore(), broker: new MemoryBroker(), kind: 'memory' };
  const [cmd, pub, sub] = await Promise.all([1, 2, 3].map(() => new RedisClient(redisUrl).connect()));
  return { store: new RedisStore(cmd), broker: await new RedisBroker(pub, sub).init(), kind: 'redis' };
}
