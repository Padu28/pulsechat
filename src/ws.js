/**
 * Minimal, dependency-free WebSocket server (RFC 6455) on top of node:http.
 * Written from scratch so the whole protocol is visible – handshake, framing,
 * masking, fragmentation, ping/pong heartbeats and close codes.
 */
import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const OP = { CONT: 0x0, TEXT: 0x1, BIN: 0x2, CLOSE: 0x8, PING: 0x9, PONG: 0xa };

export class WebSocketServer extends EventEmitter {
  /**
   * @param {import('node:http').Server} server
   * @param {{path?:string, maxPayload?:number, heartbeatMs?:number}} opts
   */
  constructor(server, { path = '/ws', maxPayload = 64 * 1024, heartbeatMs = 30000 } = {}) {
    super();
    this.clients = new Set();
    server.on('upgrade', (req, socket) => {
      const url = new URL(req.url, 'http://x');
      const key = req.headers['sec-websocket-key'];
      if (url.pathname !== path || !key || req.headers.upgrade?.toLowerCase() !== 'websocket') {
        socket.end('HTTP/1.1 400 Bad Request\r\n\r\n');
        return;
      }
      const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
      socket.write(
        'HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
      );
      socket.setNoDelay(true);
      const ws = new WebSocketConnection(socket, maxPayload);
      this.clients.add(ws);
      ws.on('close', () => this.clients.delete(ws));
      this.emit('connection', ws, req, url);
    });

    // Heartbeat: a client that misses a pong for a whole interval is dead (e.g. laptop lid closed).
    this.timer = setInterval(() => {
      for (const ws of this.clients) {
        if (!ws.alive) { ws.terminate(); continue; }
        ws.alive = false;
        ws.ping();
      }
    }, heartbeatMs);
    this.timer.unref();
  }
  close() {
    clearInterval(this.timer);
    for (const ws of this.clients) ws.terminate();
  }
}

export class WebSocketConnection extends EventEmitter {
  constructor(socket, maxPayload) {
    super();
    this.socket = socket;
    this.maxPayload = maxPayload;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.fragmentOp = 0;
    this.alive = true;
    this.open = true;
    socket.on('data', (d) => this.#onData(d));
    socket.on('close', () => this.#finish(1006));
    socket.on('error', () => this.#finish(1006));
  }

  get bufferedAmount() { return this.socket.writableLength; }

  send(data) {
    if (!this.open) return false;
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data));
    return this.#writeFrame(Buffer.isBuffer(data) ? OP.BIN : OP.TEXT, payload);
  }
  ping() { if (this.open) this.#writeFrame(OP.PING, Buffer.alloc(0)); }
  close(code = 1000, reason = '') {
    if (!this.open) return;
    const r = Buffer.from(reason);
    const p = Buffer.alloc(2 + r.length);
    p.writeUInt16BE(code, 0);
    r.copy(p, 2);
    this.#writeFrame(OP.CLOSE, p);
    this.socket.end();
    this.#finish(code);
  }
  terminate() { this.socket.destroy(); this.#finish(1006); }

  #finish(code) {
    if (!this.open) return;
    this.open = false;
    this.emit('close', code);
  }

  #writeFrame(opcode, payload) {
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.from([0x80 | opcode, len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
    }
    return this.socket.write(Buffer.concat([header, payload]));
  }

  #onData(chunk) {
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, chunk]) : chunk;
    while (this.open) {
      const b = this.buffer;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0;
      const opcode = b[0] & 0x0f;
      const masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f;
      let off = 2;
      if (len === 126) {
        if (b.length < 4) return;
        len = b.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (b.length < 10) return;
        const big = b.readBigUInt64BE(2);
        if (big > BigInt(this.maxPayload)) return this.close(1009, 'message too big');
        len = Number(big); off = 10;
      }
      if (!masked) return this.close(1002, 'client frames must be masked');
      if (len > this.maxPayload) return this.close(1009, 'message too big');
      if (b.length < off + 4 + len) return; // wait for the rest of the frame
      const mask = b.subarray(off, off + 4);
      const payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      this.buffer = b.subarray(off + 4 + len);
      this.#onFrame(fin, opcode, payload);
    }
  }

  #onFrame(fin, opcode, payload) {
    this.alive = true; // any traffic proves the peer is alive
    switch (opcode) {
      case OP.PING: this.#writeFrame(OP.PONG, payload); return;
      case OP.PONG: return;
      case OP.CLOSE: this.close(payload.length >= 2 ? payload.readUInt16BE(0) : 1000); return;
      case OP.TEXT:
      case OP.BIN:
      case OP.CONT: {
        if (opcode !== OP.CONT) { this.fragments = []; this.fragmentOp = opcode; }
        this.fragments.push(payload);
        const total = this.fragments.reduce((a, f) => a + f.length, 0);
        if (total > this.maxPayload) return this.close(1009, 'message too big');
        if (!fin) return;
        const msg = Buffer.concat(this.fragments);
        this.fragments = [];
        this.emit('message', this.fragmentOp === OP.TEXT ? msg.toString('utf8') : msg);
        return;
      }
      default: this.close(1002, 'unknown opcode');
    }
  }
}
