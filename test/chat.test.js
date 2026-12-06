import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, execSync } from 'node:child_process';
import net from 'node:net';
import { startServer } from '../src/server.js';
import { TokenBucket, dmId } from '../src/chat.js';

/** Test client: wraps the built-in WebSocket (Node 22+) with a "wait for message" helper. */
function client(port, user) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws?user=${user}`);
    const inbox = [];
    const waiters = [];
    ws.onmessage = (e) => {
      const m = JSON.parse(e.data);
      const i = waiters.findIndex((w) => w.pred(m));
      if (i >= 0) waiters.splice(i, 1)[0].resolve(m); else inbox.push(m);
    };
    ws.onerror = reject;
    const c = {
      ws,
      send: (o) => ws.send(JSON.stringify(o)),
      next(pred, ms = 2000) {
        const i = inbox.findIndex(pred);
        if (i >= 0) return Promise.resolve(inbox.splice(i, 1)[0]);
        return new Promise((res, rej) => {
          const w = { pred, resolve: res };
          waiters.push(w);
          setTimeout(() => { const k = waiters.indexOf(w); if (k >= 0) { waiters.splice(k, 1); rej(new Error('timeout waiting for message')); } }, ms);
        });
      },
      has: (pred) => inbox.some(pred),
      close: () => ws.close(),
    };
    c.next((m) => m.t === 'welcome').then((w) => { c.welcome = w; resolve(c); }, reject);
  });
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('token bucket allows bursts then refills', () => {
  let now = 0;
  const b = new TokenBucket(3, 2, () => now);
  assert.ok(b.take() && b.take() && b.take());
  assert.equal(b.take(), false);
  now += 500; // +1 token
  assert.equal(b.take(), true);
  assert.equal(b.take(), false);
});

test('dm ids are order-independent', () => assert.equal(dmId('bob', 'asha'), dmId('asha', 'bob')));

test('send -> ack + broadcast with increasing sequence numbers', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'asha');
    const b = await client(s.port, 'ravi');
    assert.deepEqual(a.welcome.channels.map((c) => c.id).sort(), ['engineering', 'general', 'random']);
    a.send({ t: 'send', ch: 'general', text: 'hello', cid: 'c1' });
    a.send({ t: 'send', ch: 'general', text: 'world', cid: 'c2' });
    const ack1 = await a.next((m) => m.t === 'ack' && m.cid === 'c1');
    const ack2 = await a.next((m) => m.t === 'ack' && m.cid === 'c2');
    assert.equal(ack2.seq, ack1.seq + 1);
    const m1 = await b.next((m) => m.t === 'msg' && m.m.cid === 'c1');
    const m2 = await b.next((m) => m.t === 'msg' && m.m.cid === 'c2');
    assert.deepEqual([m1.m.seq, m2.m.seq], [1, 2]);
    assert.equal(m1.m.user, 'asha');
    a.close(); b.close();
  } finally { await s.close(); }
});

test('retried send with the same cid is not stored twice (idempotency)', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'asha');
    a.send({ t: 'send', ch: 'random', text: 'once', cid: 'dup' });
    const first = await a.next((m) => m.t === 'ack');
    a.send({ t: 'send', ch: 'random', text: 'once', cid: 'dup' });
    const second = await a.next((m) => m.t === 'ack');
    assert.equal(second.seq, first.seq);
    assert.equal(second.dup, true);
    a.send({ t: 'sync', ch: 'random', after: 0 });
    const h = await a.next((m) => m.t === 'history');
    assert.equal(h.msgs.length, 1);
    a.close();
  } finally { await s.close(); }
});

test('offline user catches up via sync(after=lastSeq)', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'asha');
    for (let i = 1; i <= 5; i++) { a.send({ t: 'send', ch: 'general', text: `m${i}`, cid: `k${i}` }); await a.next((m) => m.t === 'ack' && m.cid === `k${i}`); }
    const b = await client(s.port, 'late');
    assert.equal(b.welcome.lastSeqs.general, 5);
    b.send({ t: 'sync', ch: 'general', after: 2 });
    const h = await b.next((m) => m.t === 'history');
    assert.deepEqual(h.msgs.map((m) => m.text), ['m3', 'm4', 'm5']);
    a.close(); b.close();
  } finally { await s.close(); }
});

test('direct messages are only delivered to the two members', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'asha');
    const b = await client(s.port, 'ravi');
    const c = await client(s.port, 'eve');
    a.send({ t: 'dm', with: 'ravi' });
    const ch = (await a.next((m) => m.t === 'channel')).ch;
    await b.next((m) => m.t === 'channel');
    a.send({ t: 'send', ch: ch.id, text: 'secret', cid: 'd1' });
    await b.next((m) => m.t === 'msg' && m.m.text === 'secret');
    await sleep(150);
    assert.equal(c.has((m) => m.t === 'msg' || m.t === 'channel'), false);
    c.send({ t: 'sync', ch: ch.id, after: 0 });
    assert.equal((await c.next((m) => m.t === 'error')).msg, 'no access');
    a.close(); b.close(); c.close();
  } finally { await s.close(); }
});

test('read receipts are monotonic and broadcast', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'asha');
    const b = await client(s.port, 'ravi');
    b.send({ t: 'read', ch: 'general', seq: 9 });
    assert.equal((await a.next((m) => m.t === 'read')).seq, 9);
    b.send({ t: 'read', ch: 'general', seq: 3 }); // stale, out-of-order receipt
    assert.equal((await a.next((m) => m.t === 'read')).seq, 9);
    a.close(); b.close();
  } finally { await s.close(); }
});

test('rate limiter rejects floods', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'spammer');
    for (let i = 0; i < 20; i++) a.send({ t: 'send', ch: 'random', text: 'x', cid: `f${i}` });
    const err = await a.next((m) => m.t === 'error' && m.rateLimited);
    assert.ok(err);
    a.close();
  } finally { await s.close(); }
});

test('oversized frames are rejected with close code 1009', async () => {
  const s = await startServer({ port: 0 });
  try {
    const a = await client(s.port, 'big');
    const closed = new Promise((r) => { a.ws.onclose = (e) => r(e.code); });
    a.ws.send('x'.repeat(70 * 1024));
    assert.equal(await closed, 1009);
  } finally { await s.close(); }
});

// ---------- multi-node through Redis (skipped automatically if redis-server is not installed) ----------
const hasRedis = (() => { try { execSync('redis-server --version', { stdio: 'ignore' }); return true; } catch { return false; } })();

test('two nodes share order and fan-out through Redis pub/sub', { skip: !hasRedis && 'redis-server not installed' }, async () => {
  const port = await new Promise((r) => { const srv = net.createServer().listen(0, () => { const p = srv.address().port; srv.close(() => r(p)); }); });
  const redis = spawn('redis-server', ['--port', String(port), '--save', '', '--appendonly', 'no'], { stdio: 'ignore' });
  await sleep(400);
  const url = `redis://127.0.0.1:${port}`;
  const n1 = await startServer({ port: 0, redisUrl: url, nodeId: 'node-1' });
  const n2 = await startServer({ port: 0, redisUrl: url, nodeId: 'node-2' });
  try {
    const a = await client(n1.port, 'asha');
    const b = await client(n2.port, 'ravi');
    assert.notEqual(a.welcome.node, b.welcome.node);
    assert.ok(b.welcome.online.includes('asha'));
    a.send({ t: 'send', ch: 'general', text: 'from node 1', cid: 'x1' });
    b.send({ t: 'send', ch: 'general', text: 'from node 2', cid: 'x2' });
    const got = await b.next((m) => m.t === 'msg' && m.m.cid === 'x1');
    const got2 = await a.next((m) => m.t === 'msg' && m.m.cid === 'x2');
    assert.equal(got.m.node, 'node-1');
    assert.equal(got2.m.node, 'node-2');
    assert.deepEqual(new Set([got.m.seq, got2.m.seq]), new Set([1, 2])); // one global order
    a.close(); b.close();
    await sleep(100);
  } finally {
    await n1.close(); await n2.close();
    redis.kill();
  }
});
