/**
 * Load test: N concurrent users in one channel, each sending M messages.
 * Measures end-to-end fan-out latency (send -> received by every other client).
 *
 *   npm start                                   (terminal 1)
 *   node scripts/loadtest.js --users 200 --messages 5 [--url ws://localhost:3000/ws] [--url2 ws://localhost:3001/ws]
 *
 * With --url2, half the users connect to a second node, so cross-node (Redis) latency is measured.
 */
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const USERS = Number(arg('users', 200));
const MESSAGES = Number(arg('messages', 5));
const URLS = [arg('url', 'ws://localhost:3000/ws'), arg('url2', null)].filter(Boolean);
const CH = 'loadtest';

const latencies = [];
let received = 0;
const expected = USERS * MESSAGES * (USERS - 1);

function connect(i) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${URLS[i % URLS.length]}?user=load${i}`);
    ws.onmessage = (e) => {
      const m = JSON.parse(e.data);
      if (m.t === 'welcome') return resolve(ws);
      if (m.t === 'msg' && m.m.ch === CH && m.m.user !== `load${i}`) {
        received++;
        latencies.push(Date.now() - Number(m.m.text.split('|')[1]));
      }
    };
    ws.onerror = () => reject(new Error(`client ${i} failed to connect`));
  });
}

const pct = (arr, p) => arr[Math.min(arr.length - 1, Math.floor((p / 100) * arr.length))];

console.log(`Connecting ${USERS} users to ${URLS.join(' + ')} …`);
const t0 = Date.now();
const clients = [];
for (let i = 0; i < USERS; i += 50) {
  clients.push(...(await Promise.all(Array.from({ length: Math.min(50, USERS - i) }, (_, k) => connect(i + k)))));
}
console.log(`Connected in ${Date.now() - t0} ms`);
clients[0].send(JSON.stringify({ t: 'create', name: CH }));
await new Promise((r) => setTimeout(r, 300));

const start = Date.now();
for (let m = 0; m < MESSAGES; m++) {
  clients.forEach((ws, i) => {
    // spread sends over ~1s per round to stay under the per-user rate limit
    setTimeout(() => ws.send(JSON.stringify({ t: 'send', ch: CH, text: `msg ${m}|${Date.now()}`, cid: `lt-${i}-${m}-${start}` })), Math.random() * 1000 + m * 1000);
  });
}

const deadline = Date.now() + MESSAGES * 1000 + 15000;
while (received < expected && Date.now() < deadline) await new Promise((r) => setTimeout(r, 100));
const secs = (Date.now() - start) / 1000;
latencies.sort((a, b) => a - b);

console.log('\n──────── results ────────');
console.log(`messages sent        ${USERS * MESSAGES}`);
console.log(`deliveries           ${received.toLocaleString()} / ${expected.toLocaleString()} (${((received / expected) * 100).toFixed(2)}%)`);
console.log(`delivery throughput  ${Math.round(received / secs).toLocaleString()} msg/s`);
console.log(`latency p50 / p95 / p99   ${pct(latencies, 50)} / ${pct(latencies, 95)} / ${pct(latencies, 99)} ms`);
clients.forEach((c) => c.close());
setTimeout(() => process.exit(0), 200);
