/**
 * ChatService – the protocol and the delivery guarantees.
 *
 * Guarantees:
 *  - Total order per channel: every message gets a sequence number from an atomic
 *    counter (INCR in Redis), so all clients on all nodes see the same order.
 *  - At-least-once from client + idempotency on server = effectively exactly-once:
 *    the client retries unacked messages with the same client id (cid); the server
 *    remembers cid -> seq for 10 minutes and just re-acks duplicates.
 *  - Gap-free delivery: clients track the last seq per channel. On reconnect, or when
 *    they see seq N+2 after N, they ask for `sync` and the server replays history.
 *  - Read receipts are monotonic (a stale "read up to 3" never overrides "read up to 9").
 *
 * Wire protocol (JSON over WebSocket), client -> server:
 *   {t:'send', ch, text, cid}   {t:'sync', ch, after}   {t:'typing', ch}
 *   {t:'read', ch, seq}         {t:'create', name}       {t:'dm', with}     {t:'ping', ts}
 * server -> client:
 *   welcome, msg, ack, history, typing, read, presence, channel, pong, error
 */
import crypto from 'node:crypto';

const NAME_RE = /^[a-z0-9][a-z0-9-]{0,30}$/;
const USER_RE = /^[\w.-]{1,24}$/;
const DEFAULT_CHANNELS = [
  { id: 'general', name: 'general', kind: 'public', topic: 'Company-wide announcements and chatter' },
  { id: 'engineering', name: 'engineering', kind: 'public', topic: 'Design reviews, incidents, deploys' },
  { id: 'random', name: 'random', kind: 'public', topic: 'Non-work banter and memes' },
];

/** Token bucket – smooth rate limit with bursts (default 10 burst, 5 msg/s refill). */
export class TokenBucket {
  constructor(capacity = 10, refillPerSec = 5, now = () => Date.now()) {
    this.capacity = capacity; this.tokens = capacity; this.refill = refillPerSec;
    this.now = now; this.last = now();
  }
  take() {
    const t = this.now();
    this.tokens = Math.min(this.capacity, this.tokens + ((t - this.last) / 1000) * this.refill);
    this.last = t;
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }
}

export const dmId = (a, b) => `dm:${[a, b].sort().join('|')}`;

export class ChatService {
  constructor({ store, broker, nodeId }) {
    this.store = store;
    this.broker = broker;
    this.nodeId = nodeId;
    this.conns = new Set();      // local connections on THIS node
    this.metrics = { messages: 0, connections: 0, startedAt: Date.now() };
    broker.on('event', (evt) => this.#deliver(evt));
  }

  async init() {
    for (const c of DEFAULT_CHANNELS) await this.store.addChannel(c);
    return this;
  }

  canSee(user, ch) {
    if (!ch) return false;
    if (ch.kind === 'public') return true;
    return ch.members?.includes(user);
  }

  async #channel(id) {
    return (await this.store.channels()).find((c) => c.id === id);
  }

  async connect(ws, user) {
    if (!USER_RE.test(user || '')) { ws.close(4001, 'invalid user name'); return; }
    const conn = { ws, user, bucket: new TokenBucket(), typingAt: 0 };
    this.conns.add(conn);
    this.metrics.connections++;

    const count = await this.store.presence(user, +1);
    if (count === 1) await this.broker.publish({ t: 'presence', user, online: true });

    const channels = (await this.store.channels()).filter((c) => this.canSee(user, c));
    const lastSeqs = {};
    const reads = {};
    for (const c of channels) {
      lastSeqs[c.id] = await this.store.lastSeq(c.id);
      reads[c.id] = (await this.store.reads(c.id))[user] || 0;
    }
    this.#send(conn, {
      t: 'welcome', user, node: this.nodeId, channels, lastSeqs, reads,
      online: await this.store.online(),
    });

    ws.on('message', (raw) => this.#onMessage(conn, raw).catch((err) => {
      console.error(err);
      this.#send(conn, { t: 'error', msg: 'internal error' });
    }));
    ws.on('close', async () => {
      this.conns.delete(conn);
      const left = await this.store.presence(user, -1).catch(() => 1);
      if (left === 0) await this.broker.publish({ t: 'presence', user, online: false }).catch(() => {});
    });
  }

  async #onMessage(conn, raw) {
    let m;
    try { m = JSON.parse(raw); } catch { return this.#send(conn, { t: 'error', msg: 'bad json' }); }
    switch (m.t) {
      case 'ping': return this.#send(conn, { t: 'pong', ts: m.ts });
      case 'send': return this.#handleSend(conn, m);
      case 'sync': {
        const ch = await this.#channel(m.ch);
        if (!this.canSee(conn.user, ch)) return this.#send(conn, { t: 'error', msg: 'no access' });
        const msgs = await this.store.history(m.ch, Number(m.after) || 0, 200);
        return this.#send(conn, { t: 'history', ch: m.ch, msgs, reads: await this.store.reads(m.ch) });
      }
      case 'typing': {
        const now = Date.now();
        if (now - conn.typingAt < 1500) return; // server-side throttle
        conn.typingAt = now;
        const ch = await this.#channel(m.ch);
        if (this.canSee(conn.user, ch)) await this.broker.publish({ t: 'typing', ch: m.ch, user: conn.user, kind: ch.kind, members: ch.members });
        return;
      }
      case 'read': {
        const ch = await this.#channel(m.ch);
        if (!this.canSee(conn.user, ch)) return;
        const seq = await this.store.setRead(m.ch, conn.user, Number(m.seq) || 0);
        return this.broker.publish({ t: 'read', ch: m.ch, user: conn.user, seq, kind: ch.kind, members: ch.members });
      }
      case 'create': {
        const name = String(m.name || '').toLowerCase().trim().replace(/\s+/g, '-');
        if (!NAME_RE.test(name)) return this.#send(conn, { t: 'error', msg: 'Channel names: lowercase letters, numbers, dashes' });
        const ch = await this.store.addChannel({ id: name, name, kind: 'public', topic: String(m.topic || '').slice(0, 120), createdBy: conn.user });
        return this.broker.publish({ t: 'channel', ch });
      }
      case 'dm': {
        const other = String(m.with || '');
        if (!USER_RE.test(other) || other === conn.user) return this.#send(conn, { t: 'error', msg: 'invalid user' });
        const id = dmId(conn.user, other);
        const ch = await this.store.addChannel({ id, name: id, kind: 'dm', members: [conn.user, other].sort() });
        return this.broker.publish({ t: 'channel', ch });
      }
      default: return this.#send(conn, { t: 'error', msg: `unknown type ${m.t}` });
    }
  }

  async #handleSend(conn, m) {
    const text = String(m.text ?? '').trim();
    const cid = String(m.cid || '').slice(0, 64);
    if (!text || text.length > 4000) return this.#send(conn, { t: 'error', msg: 'Message must be 1–4000 characters', cid });
    if (!cid) return this.#send(conn, { t: 'error', msg: 'cid required' });
    const ch = await this.#channel(m.ch);
    if (!this.canSee(conn.user, ch)) return this.#send(conn, { t: 'error', msg: 'no access', cid });

    // Idempotency: a retried send (same cid) is acked again, never stored twice.
    const dup = await this.store.dedupeGet(`${conn.user}:${cid}`);
    if (dup) return this.#send(conn, { t: 'ack', cid, ch: m.ch, seq: dup.seq, ts: dup.ts, dup: true });

    if (!conn.bucket.take()) return this.#send(conn, { t: 'error', msg: 'Slow down – you are sending too fast', cid, rateLimited: true });

    const seq = await this.store.nextSeq(m.ch);
    const msg = { seq, id: crypto.randomUUID(), ch: m.ch, user: conn.user, text, ts: Date.now(), cid, node: this.nodeId };
    await this.store.append(m.ch, msg);
    await this.store.dedupeSet(`${conn.user}:${cid}`, { seq, ts: msg.ts });
    await this.store.setRead(m.ch, conn.user, seq); // you have read your own message
    this.metrics.messages++;
    this.#send(conn, { t: 'ack', cid, ch: m.ch, seq, ts: msg.ts });
    await this.broker.publish({ t: 'msg', ch: m.ch, m: msg, kind: ch.kind, members: ch.members });
  }

  /** Called for every event published by ANY node: deliver to matching local sockets. */
  #deliver(evt) {
    const visible = (user) => evt.kind !== 'dm' || evt.members?.includes(user)
      || (evt.t === 'channel' && (evt.ch.kind === 'public' || evt.ch.members?.includes(user)));
    const payload = JSON.stringify(evt.t === 'msg' || evt.t === 'typing' || evt.t === 'read'
      ? { ...evt, kind: undefined, members: undefined } : evt);
    for (const c of this.conns) {
      if (evt.t === 'channel') { if (!this.canSee(c.user, evt.ch)) continue; }
      else if (!visible(c.user)) continue;
      if (evt.t === 'typing' && evt.user === c.user) continue;
      // Backpressure: drop typing indicators for slow consumers rather than buffering forever.
      if (c.ws.bufferedAmount > 1_000_000 && evt.t === 'typing') continue;
      c.ws.send(payload);
    }
  }

  #send(conn, obj) { conn.ws.send(JSON.stringify(obj)); }
}
