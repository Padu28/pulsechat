/**
 * Tiny Redis client speaking RESP2 over a raw TCP socket (node:net). Supports
 * pipelined commands and pub/sub – enough for a horizontally scaled chat backend
 * without pulling in a dependency.
 */
import net from 'node:net';
import { EventEmitter } from 'node:events';

export class RedisClient extends EventEmitter {
  constructor(url = 'redis://127.0.0.1:6379') {
    super();
    const u = new URL(url);
    this.host = u.hostname || '127.0.0.1';
    this.port = Number(u.port) || 6379;
    this.password = u.password ? decodeURIComponent(u.password) : null;
    this.pending = [];   // FIFO of {resolve,reject} – Redis answers in order
    this.buffer = Buffer.alloc(0);
    this.subscriber = false;
  }

  connect() {
    return new Promise((resolve, reject) => {
      this.socket = net.createConnection({ host: this.host, port: this.port }, async () => {
        try {
          if (this.password) await this.call('AUTH', this.password);
          resolve(this);
        } catch (e) { reject(e); }
      });
      this.socket.setNoDelay(true);
      this.socket.once('error', reject);
      this.socket.on('error', (e) => this.emit('error', e));
      this.socket.on('data', (d) => this.#onData(d));
      this.socket.on('close', () => {
        for (const p of this.pending.splice(0)) p.reject(new Error('redis connection closed'));
        this.emit('close');
      });
    });
  }

  /** Send one command, e.g. call('SET', 'k', 'v'). Resolves with the parsed reply. */
  call(...args) {
    return new Promise((resolve, reject) => {
      let out = `*${args.length}\r\n`;
      for (const a of args) {
        const s = String(a);
        out += `$${Buffer.byteLength(s)}\r\n${s}\r\n`;
      }
      this.pending.push({ resolve, reject });
      this.socket.write(out);
    });
  }

  async subscribe(...channels) {
    this.subscriber = true;
    return this.call('SUBSCRIBE', ...channels);
  }

  quit() { this.socket?.end(); }

  #onData(data) {
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, data]) : data;
    for (;;) {
      const r = parse(this.buffer, 0);
      if (!r) return; // incomplete reply – wait for more bytes
      this.buffer = this.buffer.subarray(r.next);
      const v = r.value;
      if (this.subscriber && Array.isArray(v) && v[0] === 'message') {
        this.emit('message', v[1], v[2]);
        continue;
      }
      const p = this.pending.shift();
      if (!p) continue;
      if (v instanceof Error) p.reject(v); else p.resolve(v);
    }
  }
}

/** RESP parser. Returns {value, next} or null if the buffer does not hold a full reply yet. */
function parse(buf, i) {
  if (i >= buf.length) return null;
  const end = buf.indexOf('\r\n', i);
  if (end < 0) return null;
  const type = String.fromCharCode(buf[i]);
  const line = buf.toString('utf8', i + 1, end);
  const next = end + 2;
  switch (type) {
    case '+': return { value: line, next };
    case '-': return { value: new Error(line), next };
    case ':': return { value: Number(line), next };
    case '$': {
      const len = Number(line);
      if (len < 0) return { value: null, next };
      if (buf.length < next + len + 2) return null;
      return { value: buf.toString('utf8', next, next + len), next: next + len + 2 };
    }
    case '*': {
      const n = Number(line);
      if (n < 0) return { value: null, next };
      const arr = [];
      let pos = next;
      for (let k = 0; k < n; k++) {
        const r = parse(buf, pos);
        if (!r) return null;
        arr.push(r.value);
        pos = r.next;
      }
      return { value: arr, next: pos };
    }
    default: throw new Error(`unknown RESP type ${type}`);
  }
}
