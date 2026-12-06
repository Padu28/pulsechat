/**
 * PulseChat node. Run one (in-memory) or many (with Redis) behind a load balancer.
 *
 *   node src/server.js                                   # single node, http://localhost:3000
 *   REDIS_URL=redis://localhost:6379 PORT=3001 node src/server.js
 *   REDIS_URL=redis://localhost:6379 PORT=3002 node src/server.js   # users on 3001 and 3002 chat together
 */
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from './ws.js';
import { ChatService } from './chat.js';
import { createBackends } from './backends.js';

const PUBLIC = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml' };

export async function startServer({ port = 3000, redisUrl, nodeId } = {}) {
  const { store, broker, kind } = await createBackends(redisUrl);
  const id = nodeId || `${os.hostname().split('.')[0]}:${port}`;
  const chat = await new ChatService({ store, broker, nodeId: id }).init();

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://x');
    if (url.pathname === '/api/health') {
      const body = JSON.stringify({ ok: true, node: id, backend: kind, connections: chat.conns.size, ...chat.metrics });
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(body);
    }
    const rel = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
    const file = path.resolve(PUBLIC, rel);
    if (!file.startsWith(PUBLIC + path.sep) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) {
      res.writeHead(404); return res.end('Not found');
    }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    fs.createReadStream(file).pipe(res);
  });

  const wss = new WebSocketServer(server, { path: '/ws' });
  wss.on('connection', (ws, req, url) => chat.connect(ws, url.searchParams.get('user')));

  await new Promise((r) => server.listen(port, r));
  const actualPort = server.address().port;
  return {
    port: actualPort, chat, server,
    async close() {
      wss.close();
      server.closeAllConnections?.();
      await new Promise((r) => server.close(r));
      await broker.close(); await store.close();
    },
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const port = Number(process.env.PORT) || 3000;
  const s = await startServer({ port, redisUrl: process.env.REDIS_URL });
  console.log(`PulseChat node ${s.chat.nodeId} on http://localhost:${s.port}  (backend: ${process.env.REDIS_URL ? 'redis' : 'memory'})`);
  const shutdown = async () => { await s.close(); process.exit(0); };
  process.on('SIGINT', shutdown); process.on('SIGTERM', shutdown);
}
