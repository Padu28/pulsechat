# 💬 PulseChat: Teams-style real-time chat that scales out

![ci](https://github.com/Padu28/pulsechat/actions/workflows/ci.yml/badge.svg)

PulseChat is a real-time team chat with channels, direct messages, presence, typing indicators, read receipts and offline sync.
It is built to run on **many nodes behind a load balancer**, with Redis pub/sub fanning messages out between nodes.
The WebSocket server (RFC 6455) and the Redis client (RESP protocol) are both **written from scratch**, so you can explain every byte on the wire.

> **Zero dependencies.** You only need Node.js 22 or newer. Redis is optional and only needed for multi-node mode.

![screenshot](docs/screenshot.png)

| Sign-in | Direct message with read receipts |
|---|---|
| ![Sign-in](docs/sign-in.png) | ![Direct message with read receipts](docs/direct-message.png) |

## 📊 Measured results (local machine)

| Scenario | Deliveries | Throughput | Fan-out latency p50 / p95 / p99 |
|---|---|---|---|
| 1 node, 200 users, 1,000 msgs | 199,000 / 199,000 (100%) | ~39.7k msg/s | 1 / 3 / 5 ms |
| **2 nodes + Redis**, 200 users | 199,000 / 199,000 (100%) | ~39.7k msg/s | 2 / 5 / 7 ms |

Reproduce with `npm run loadtest` (see below).

## ✨ Features

- **Channels and DMs.** Public channels anyone can join, plus private 1:1 DMs. The server enforces access: DMs are only delivered to their two members.
- **Total ordering.** Every message gets a per-channel sequence number from an atomic `INCR`, so every client on every node sees the same order.
- **Effectively exactly-once delivery.** The client retries until it gets an ack (at-least-once), and the server dedupes by client message ID (`cid`, 10-minute TTL). Retries never duplicate a message.
- **Gap-free offline sync.** Clients track `lastSeq` per channel. After a reconnect, or when they see seq N+2 after N, they request `sync(after=N)` and the server replays the missing messages.
- **Offline outbox.** Messages typed while offline show a clock icon and are sent automatically after reconnecting.
- **Read receipts.** They are monotonic (an atomic Lua script in Redis), so a late "read up to 3" never overrides "read up to 9". Your messages show ✓ (sent) or ✓✓ (seen by N).
- **Presence and typing.** Presence uses connection counting across tabs and nodes. Typing indicators are throttled on both client and server and dropped first for slow consumers (backpressure).
- **Resilience.** Reconnects use exponential backoff with jitter (avoiding a thundering herd after a deploy), and ping/pong heartbeats detect dead connections.
- **Abuse protection.** A token-bucket rate limiter allows a burst of 10, then 5 msg/s. Frames are capped at 64 KB (close code 1009) and inputs are validated.
- **Teams-like UI.** It has an app rail, channel list with unread badges and previews, message grouping, a "New messages" divider, date separators, **bold** and `code` formatting, a people panel, live RTT and a delivery counter.

## 🚀 Run it

```bash
git clone https://github.com/Padu28/pulsechat.git
cd pulsechat
npm start                       # http://localhost:3000, single node, in-memory
npm test                        # 10 tests (the multi-node test runs if redis-server is installed)
```
Open two browser windows with different names (or `http://localhost:3000/?user=asha` and `?user=ravi`) and chat.

**Multiple nodes** (Redis via Docker, WSL or Memurai on Windows):
```bash
docker run -p 6379:6379 redis
REDIS_URL=redis://localhost:6379 PORT=3001 npm start
REDIS_URL=redis://localhost:6379 PORT=3002 npm start
# asha on :3001 and ravi on :3002 chat in real time; the sidebar shows which node you are on
```
On Windows PowerShell, set the variables first: `$env:REDIS_URL="redis://localhost:6379"; $env:PORT=3001; npm start`.

**Load test:**
```bash
node scripts/loadtest.js --users 200 --messages 5
node scripts/loadtest.js --users 200 --messages 5 --url ws://localhost:3001/ws --url2 ws://localhost:3002/ws
```

## 🏗 Architecture

```mermaid
flowchart LR
  U1[Browser A] -- WebSocket --> LB{{Load balancer<br/>sticky by connection}}
  U2[Browser B] -- WebSocket --> LB
  LB --> N1[Node 1<br/>ws.js + ChatService]
  LB --> N2[Node 2<br/>ws.js + ChatService]
  N1 <-- "INCR seq, RPUSH history,<br/>HSET reads, presence" --> R[(Redis)]
  N2 <--> R
  N1 -- PUBLISH events --> R
  R -- SUBSCRIBE --> N1 & N2
```

**Message path:** client `send{cid}` → node validates, rate-limits and dedupes → `INCR seq:{channel}` → `RPUSH` history → `ack{cid,seq}` to the sender →
`PUBLISH` → **every** node receives the event and delivers it to its *local* sockets that are allowed to see it.

### Wire protocol (JSON)
| Client → server | Server → client |
|---|---|
| `send {ch, text, cid}` | `welcome {channels, lastSeqs, reads, online, node}` |
| `sync {ch, after}` | `msg {m:{seq, user, text, ts}}` · `ack {cid, seq}` |
| `read {ch, seq}` · `typing {ch}` | `history {msgs, reads}` · `read` · `typing` |
| `create {name}` · `dm {with}` · `ping` | `presence` · `channel` · `pong` · `error` |

### Design decisions (interview talking points)
- **Why per-channel sequence numbers instead of timestamps?** Clocks on different nodes drift. A single atomic counter gives a total order and makes gaps detectable.
- **Why not exactly-once over the network?** It isn't possible in general. At-least-once delivery plus an idempotency key gives the same result.
- **Why one Redis topic?** It keeps things simple at this scale. At Teams scale you would partition: one topic per channel (or per channel shard), and each node subscribes only to the channels its users have open.
- **Store:** Redis lists capped at 1,000 messages. In production, messages would go to a durable store such as Cosmos DB or Cassandra, partitioned by `channel_id` and clustered by `seq`, with Redis as a hot cache.
- **Presence at scale:** connection counts per user plus a heartbeat TTL so that crashed nodes don't leave ghost users.
- **On Azure:** App Service or AKS for the nodes, Azure Cache for Redis, and Azure Web PubSub as a managed alternative to self-hosted WebSockets.

## 📄 Resume bullets
- Built a Teams-style chat backend in Node.js with a **hand-written RFC 6455 WebSocket server** and **RESP Redis client**, scaling horizontally via Redis pub/sub.
- Guaranteed **per-channel total ordering, idempotent retries and gap-free offline sync** using atomic sequence numbers, client message IDs and replay from the last seen sequence.
- Load-tested **200 concurrent users across 2 nodes: 199k deliveries at 100% success, p99 fan-out latency of 7 ms**. Added token-bucket rate limiting, heartbeats and backpressure handling.

## 🗂 Structure
```
src/ws.js          WebSocket server (handshake, framing, masking, fragmentation, ping/pong)
src/redis.js       RESP client with pipelining + pub/sub
src/backends.js    MemoryStore/Broker and RedisStore/Broker (same interface)
src/chat.js        ChatService: protocol, ordering, idempotency, receipts, rate limiting
src/server.js      HTTP + static UI + /api/health
public/            Teams-style web client (outbox, gap detection, reconnect)
scripts/loadtest.js
test/chat.test.js
```
