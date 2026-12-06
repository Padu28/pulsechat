/**
 * PulseChat web client.
 *
 * Reliability features on the client side:
 *  - Outbox: every message gets a client id (cid) and stays "pending" until the server acks it.
 *    On reconnect, all unacked messages are re-sent with the same cid (server dedupes).
 *  - Ordering + gap detection: per-channel `lastSeq`. Messages that arrive out of order are
 *    buffered; a gap triggers a `sync` so nothing is ever silently lost.
 *  - Reconnect with exponential backoff + jitter (avoids a thundering herd after a deploy).
 */
const $ = (s) => document.querySelector(s);
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const store = {
  get: (k) => { try { return sessionStorage.getItem(k); } catch { return null; } },
  set: (k, v) => { try { sessionStorage.setItem(k, v); } catch { /* private mode */ } },
};

const S = {
  me: null, ws: null, node: '', connected: false, retry: 0,
  channels: new Map(),     // id -> channel
  msgs: new Map(),         // id -> Map(seq -> msg)
  lastSeq: new Map(),      // id -> highest contiguous seq we have
  serverSeq: new Map(),    // id -> latest seq the server told us about (for unread)
  myRead: new Map(),       // id -> seq I have read
  reads: new Map(),        // id -> {user: seq}
  loaded: new Set(),       // channels whose history we fetched
  pendingBuf: new Map(),   // id -> Map(seq -> msg) out-of-order buffer
  outbox: new Map(),       // cid -> {ch, text, ts, status}
  typing: new Map(),       // id -> Map(user -> ts)
  online: new Set(),
  known: new Set(),        // every user we have seen
  active: 'general',
  delivered: 0,
  firstUnread: null,
};

// ---------------- avatars ----------------
const COLORS = ['#c4314b', '#ca5010', '#8764b8', '#038387', '#0078d4', '#498205', '#986f0b', '#e3008c', '#4f6bed', '#00b7c3'];
const colorOf = (name) => COLORS[[...name].reduce((h, c) => (h * 31 + c.charCodeAt(0)) >>> 0, 7) % COLORS.length];
const initials = (n) => n.replace(/[^a-zA-Z0-9]/g, ' ').trim().split(/\s+/).map((p) => p[0]).join('').slice(0, 2) || n[0];
const avatar = (name, { size = '', presence = true } = {}) =>
  `<div class="avatar ${size}" style="background:${colorOf(name)}" title="${esc(name)}">${esc(initials(name))}${presence ? `<span class="presence ${S.online.has(name) ? 'on' : ''}"></span>` : ''}</div>`;

function fmtText(t) {
  return esc(t)
    .replace(/\*\*(.+?)\*\*/g, '<b>$1</b>')
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener">$1</a>');
}
const fmtTime = (ts) => new Date(ts).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
const dayLabel = (ts) => {
  const d = new Date(ts); const today = new Date();
  const y = new Date(); y.setDate(today.getDate() - 1);
  if (d.toDateString() === today.toDateString()) return 'Today';
  if (d.toDateString() === y.toDateString()) return 'Yesterday';
  return d.toLocaleDateString([], { weekday: 'long', day: 'numeric', month: 'long' });
};
function toast(msg) {
  const el = document.createElement('div');
  el.className = 'toast'; el.textContent = msg;
  $('#toasts').append(el);
  setTimeout(() => el.remove(), 3500);
}
const chTitle = (c) => (c.kind === 'dm' ? c.members.find((m) => m !== S.me) || S.me : c.name);

// ---------------- connection ----------------
function connect() {
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  const ws = new WebSocket(`${proto}://${location.host}/ws?user=${encodeURIComponent(S.me)}`);
  S.ws = ws;
  setConn('connecting');
  ws.onopen = () => { S.retry = 0; };
  ws.onmessage = (e) => handle(JSON.parse(e.data));
  ws.onclose = (e) => {
    S.connected = false;
    if (e.code === 4001) { toast('Invalid name'); logout(); return; }
    setConn('offline');
    const delay = Math.min(15000, 500 * 2 ** S.retry++) * (0.5 + Math.random() / 2);
    $('#banner').hidden = false;
    $('#banner').className = 'banner';
    $('#banner').textContent = `Connection lost. Reconnecting in ${Math.ceil(delay / 1000)}s… Messages you send now will be delivered when you are back online.`;
    setTimeout(connect, delay);
  };
}
const send = (obj) => { if (S.connected) S.ws.send(JSON.stringify(obj)); };

function setConn(state) {
  const el = $('#conn');
  el.className = `conn ${state === 'online' ? 'on' : state === 'offline' ? 'off' : ''}`;
  $('#connText').textContent = state === 'online' ? 'Connected' : state === 'offline' ? 'Offline' : 'Connecting…';
}

// ---------------- protocol handlers ----------------
function handle(m) {
  switch (m.t) {
    case 'welcome': return onWelcome(m);
    case 'msg': return onMsg(m.m);
    case 'ack': return onAck(m);
    case 'history': return onHistory(m);
    case 'typing': return onTyping(m);
    case 'read': return onRead(m);
    case 'presence':
      if (m.online) S.online.add(m.user); else S.online.delete(m.user);
      S.known.add(m.user);
      return renderPeople();
    case 'channel': {
      const isNew = !S.channels.has(m.ch.id);
      S.channels.set(m.ch.id, m.ch);
      renderChannels();
      if (isNew && m.ch.createdBy === S.me) openChannel(m.ch.id);
      if (isNew && m.ch.kind === 'dm' && m.ch.members.includes(S.me) && S.pendingDm === m.ch.id) openChannel(m.ch.id);
      return;
    }
    case 'pong': $('#rtt').textContent = `${Math.round(performance.now() - m.ts)} ms`; return;
    case 'error':
      if (m.cid && S.outbox.has(m.cid)) {
        S.outbox.get(m.cid).status = 'failed';
        if (m.rateLimited) setTimeout(() => retryOne(m.cid), 1200);
        renderMessages();
      }
      return toast(m.msg);
  }
}

function onWelcome(m) {
  S.connected = true;
  S.node = m.node;
  setConn('online');
  $('#banner').hidden = true;
  $('#nodeInfo').textContent = `node ${m.node}`;
  S.online = new Set(m.online);
  m.online.forEach((u) => S.known.add(u));
  for (const c of m.channels) {
    S.channels.set(c.id, c);
    S.serverSeq.set(c.id, m.lastSeqs[c.id] || 0);
    if (!S.myRead.has(c.id)) S.myRead.set(c.id, m.reads[c.id] || 0);
    if (c.kind === 'dm') c.members.forEach((u) => S.known.add(u));
  }
  // Catch up on everything we missed while offline (gap-free resume).
  for (const id of S.loaded) send({ t: 'sync', ch: id, after: S.lastSeq.get(id) || 0 });
  if (!S.channels.has(S.active)) S.active = 'general';
  openChannel(S.active, true);
  // Flush the outbox: anything not acked is sent again with the same cid.
  for (const cid of S.outbox.keys()) retryOne(cid);
  renderChannels(); renderPeople();
}

function retryOne(cid) {
  const o = S.outbox.get(cid);
  if (!o || o.status === 'sent') return;
  o.status = 'pending';
  send({ t: 'send', ch: o.ch, text: o.text, cid });
}

function onHistory({ ch, msgs, reads }) {
  S.loaded.add(ch);
  S.reads.set(ch, reads || {});
  for (const msg of msgs) ingest(msg, true);
  flushBuffer(ch);
  // History can contain users we have never seen.
  msgs.forEach((x) => S.known.add(x.user));
  if (ch === S.active) { renderMessages(true); markRead(); }
  renderChannels(); renderPeople();
}

function ingest(msg, fromHistory = false) {
  const ch = msg.ch;
  if (!S.msgs.has(ch)) S.msgs.set(ch, new Map());
  const map = S.msgs.get(ch);
  if (map.has(msg.seq)) return false;
  const last = S.lastSeq.get(ch) || 0;
  if (!fromHistory && msg.seq > last + 1 && S.loaded.has(ch)) {
    // Out of order or a gap: buffer it and ask the server for what we are missing.
    if (!S.pendingBuf.has(ch)) S.pendingBuf.set(ch, new Map());
    S.pendingBuf.get(ch).set(msg.seq, msg);
    send({ t: 'sync', ch, after: last });
    return false;
  }
  map.set(msg.seq, msg);
  if (msg.seq > last) S.lastSeq.set(ch, msg.seq);
  S.serverSeq.set(ch, Math.max(S.serverSeq.get(ch) || 0, msg.seq));
  if (msg.cid && S.outbox.has(msg.cid) && msg.user === S.me) S.outbox.delete(msg.cid);
  return true;
}

function flushBuffer(ch) {
  const buf = S.pendingBuf.get(ch);
  if (!buf) return;
  for (const seq of [...buf.keys()].sort((a, b) => a - b)) {
    if (seq <= (S.lastSeq.get(ch) || 0) + 1) { ingest(buf.get(seq), true); buf.delete(seq); }
  }
}

function onMsg(msg) {
  S.known.add(msg.user);
  S.serverSeq.set(msg.ch, Math.max(S.serverSeq.get(msg.ch) || 0, msg.seq));
  if (!S.loaded.has(msg.ch)) { renderChannels(); return notify(msg); }
  const added = ingest(msg);
  flushBuffer(msg.ch);
  if (added) {
    S.delivered++;
    $('#deliveredCount').textContent = S.delivered;
    S.typing.get(msg.ch)?.delete(msg.user);
    if (msg.ch === S.active) { renderMessages(false, msg.seq); if (document.hasFocus()) markRead(); }
    else notify(msg);
  }
  renderChannels(); renderTyping();
}

function notify(msg) {
  if (msg.user === S.me) return;
  if (msg.ch !== S.active || !document.hasFocus()) document.title = '• PulseChat';
}

function onAck({ cid, ch, seq, ts }) {
  const o = S.outbox.get(cid);
  if (!o) return;
  o.status = 'sent';
  // Turn the optimistic message into a real one with its global sequence number.
  S.outbox.delete(cid);
  ingest({ seq, ch, user: S.me, text: o.text, ts, cid }); // may buffer + sync if earlier messages are still in flight
  S.myRead.set(ch, Math.max(S.myRead.get(ch) || 0, seq));
  flushBuffer(ch);
  if (ch === S.active) renderMessages();
  renderChannels();
}

function onTyping({ ch, user }) {
  if (!S.typing.has(ch)) S.typing.set(ch, new Map());
  S.typing.get(ch).set(user, Date.now());
  renderTyping();
}

function onRead({ ch, user, seq }) {
  if (!S.reads.has(ch)) S.reads.set(ch, {});
  const r = S.reads.get(ch);
  r[user] = Math.max(r[user] || 0, seq);
  if (user === S.me) { S.myRead.set(ch, Math.max(S.myRead.get(ch) || 0, seq)); renderChannels(); }
  if (ch === S.active) renderMessages();
}

function markRead() {
  const seq = S.lastSeq.get(S.active) || 0;
  if (seq > (S.myRead.get(S.active) || 0)) {
    S.myRead.set(S.active, seq);
    send({ t: 'read', ch: S.active, seq });
  }
  document.title = 'PulseChat';
  renderChannels();
}

// ---------------- rendering ----------------
function renderChannels() {
  const q = $('#chFilter').value.trim().toLowerCase();
  const list = [...S.channels.values()].filter((c) => !q || chTitle(c).toLowerCase().includes(q));
  const preview = (c) => {
    const map = S.msgs.get(c.id);
    if (!map || !map.size) return c.kind === 'dm' ? 'Direct message' : esc(c.topic || '');
    const last = [...map.values()].pop();
    return `${last.user === S.me ? 'You' : esc(last.user)}: ${esc(last.text.slice(0, 60))}`;
  };
  const item = (c) => {
    const unread = Math.max(0, (S.serverSeq.get(c.id) || 0) - (S.myRead.get(c.id) || 0));
    const icon = c.kind === 'dm' ? avatar(chTitle(c)) : '<span class="hash">#</span>';
    return `<li class="ch-item ${c.id === S.active ? 'active' : ''} ${unread && c.id !== S.active ? 'unread' : ''}" data-ch="${esc(c.id)}">
      ${icon}<span class="meta"><span class="nm">${esc(chTitle(c))}</span><span class="pv">${preview(c)}</span></span>
      ${unread && c.id !== S.active ? `<span class="unread-badge">${unread > 99 ? '99+' : unread}</span>` : ''}</li>`;
  };
  $('#chList').innerHTML = list.filter((c) => c.kind !== 'dm').sort((a, b) => a.name.localeCompare(b.name)).map(item).join('');
  const dms = list.filter((c) => c.kind === 'dm');
  $('#dmList').innerHTML = dms.length ? dms.map(item).join('') : '<li class="ch-item muted small" style="cursor:default">Click a person to start a chat</li>';
}

function renderPeople() {
  const people = [...S.known].sort((a, b) => (S.online.has(b) - S.online.has(a)) || a.localeCompare(b));
  $('#onlineCount').textContent = `· ${S.online.size} online`;
  $('#memberList').innerHTML = people.map((u) => `<li data-user="${esc(u)}">${avatar(u)}
    <span><b>${esc(u)}</b>${u === S.me ? ' <span class="muted">(you)</span>' : ''}<span class="sub">${S.online.has(u) ? 'Available' : 'Offline'}</span></span></li>`).join('');
  $('#facepile').innerHTML = people.filter((u) => S.online.has(u)).slice(0, 5).map((u) => avatar(u, { presence: false })).join('');
  $('#meAvatar').innerHTML = avatar(S.me);
}

function renderMessages(scrollToEnd = false, flashSeq = null) {
  const box = $('#messages');
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 120;
  const ch = S.active;
  const msgs = [...(S.msgs.get(ch)?.values() || [])].sort((a, b) => a.seq - b.seq);
  const pending = [...S.outbox.entries()].filter(([, o]) => o.ch === ch).map(([cid, o]) => ({ user: S.me, text: o.text, ts: o.ts, cid, pending: o.status }));
  const reads = S.reads.get(ch) || {};
  const c = S.channels.get(ch);

  if (!msgs.length && !pending.length) {
    box.innerHTML = `<div class="empty-chat"><div class="big">👋</div><h3>${c?.kind === 'dm' ? `Start a conversation with ${esc(chTitle(c))}` : `Welcome to #${esc(c?.name || ch)}`}</h3>
      <p>${c?.kind === 'dm' ? 'Messages here are only visible to the two of you.' : esc(c?.topic || 'Say hello!')}</p></div>`;
    $('#pendingCount').textContent = S.outbox.size;
    return;
  }

  let html = '';
  let prev = null;
  let lastDay = '';
  for (const m of [...msgs, ...pending]) {
    const day = dayLabel(m.ts);
    if (day !== lastDay) { html += `<div class="day">${day}</div>`; lastDay = day; prev = null; }
    if (S.firstUnread && m.seq === S.firstUnread) { html += '<div class="new-divider">New messages</div>'; prev = null; }
    const mine = m.user === S.me;
    const cont = prev && prev.user === m.user && m.ts - prev.ts < 5 * 60 * 1000;
    let status = '';
    if (mine) {
      if (m.pending === 'failed') status = '<span class="status failed" title="Not sent – will retry">⚠ Retrying</span>';
      else if (m.pending) status = '<span class="status pending" title="Sending…"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg></span>';
      else {
        const seenBy = Object.entries(reads).filter(([u, s]) => u !== S.me && s >= m.seq).map(([u]) => u);
        status = seenBy.length
          ? `<span class="status seen" title="Seen by ${esc(seenBy.join(', '))}"><svg viewBox="0 0 24 24"><path d="M2 12l5 5L18 6M9 15l2 2L22 6"/></svg>${c?.kind === 'dm' ? 'Seen' : seenBy.length}</span>`
          : '<span class="status" title="Sent"><svg viewBox="0 0 24 24"><path d="M5 12l5 5L20 7"/></svg></span>';
      }
    }
    html += `<div class="msg ${mine ? 'mine' : ''} ${cont ? 'cont' : ''} ${m.pending ? 'pending' : ''} ${flashSeq && m.seq === flashSeq ? 'flash' : ''}">
      <div class="gutter">${!mine && !cont ? avatar(m.user, { presence: false }) : ''}</div>
      <div class="bubble">${cont ? '' : `<div class="who">${mine ? '' : `<b>${esc(m.user)}</b>`}<time title="seq #${m.seq ?? '…'}">${fmtTime(m.ts)}</time></div>`}
        <div class="txt">${fmtText(m.text)}${status}</div></div></div>`;
    prev = m;
  }
  box.innerHTML = html;
  $('#pendingCount').textContent = S.outbox.size;
  if (scrollToEnd || nearBottom) box.scrollTop = box.scrollHeight;
}

function renderTyping() {
  const now = Date.now();
  const map = S.typing.get(S.active) || new Map();
  const users = [...map.entries()].filter(([u, t]) => u !== S.me && now - t < 3500).map(([u]) => u);
  $('#typing').innerHTML = users.length
    ? `<span class="dots"><i></i><i></i><i></i></span> ${esc(users.slice(0, 3).join(', '))} ${users.length === 1 ? 'is' : 'are'} typing…`
    : '';
}
setInterval(renderTyping, 1000);

function openChannel(id, keep = false) {
  const c = S.channels.get(id);
  if (!c) return;
  S.active = id;
  const read = S.myRead.get(id) || 0;
  S.firstUnread = !keep && (S.serverSeq.get(id) || 0) > read ? read + 1 : null;
  $('#chName').textContent = c.kind === 'dm' ? chTitle(c) : c.name;
  $('#chTopic').textContent = c.kind === 'dm' ? (S.online.has(chTitle(c)) ? 'Available' : 'Offline') : c.topic || '';
  $('#chAvatar').outerHTML = c.kind === 'dm'
    ? `<div id="chAvatar">${avatar(chTitle(c))}</div>` : '<div class="ch-avatar" id="chAvatar">#</div>';
  $('#input').placeholder = c.kind === 'dm' ? `Message ${chTitle(c)}` : `Message #${c.name}`;
  if (!S.loaded.has(id)) { $('#messages').innerHTML = ''; send({ t: 'sync', ch: id, after: 0 }); }
  else { renderMessages(true); markRead(); }
  renderChannels(); renderTyping();
  $('#input').focus();
}

// ---------------- actions ----------------
function sendMessage() {
  const text = $('#input').value.trim();
  if (!text) return;
  const cid = crypto.randomUUID ? crypto.randomUUID() : `${Date.now()}-${Math.random()}`;
  S.outbox.set(cid, { ch: S.active, text, ts: Date.now(), status: 'pending' });
  send({ t: 'send', ch: S.active, text, cid });
  $('#input').value = '';
  autosize();
  S.firstUnread = null;
  renderMessages(true);
}
function autosize() { const t = $('#input'); t.style.height = 'auto'; t.style.height = `${Math.min(180, t.scrollHeight)}px`; }

function startDm(user) {
  if (user === S.me) return;
  const id = `dm:${[S.me, user].sort().join('|')}`;
  if (S.channels.has(id)) return openChannel(id);
  S.pendingDm = id;
  send({ t: 'dm', with: user });
}

function logout() { store.set('pulse.user', ''); location.reload(); }

function start(name) {
  S.me = name;
  S.known.add(name);
  store.set('pulse.user', name);
  $('#login').hidden = true;
  $('#app').hidden = false;
  $('#meAvatar').title = `${name} – click to sign out`;
  renderPeople();
  connect();
  setInterval(() => send({ t: 'ping', ts: performance.now() }), 5000);
}

$('#loginForm').onsubmit = (e) => { e.preventDefault(); start($('#nameInput').value.trim()); };
$('#composer').onsubmit = (e) => { e.preventDefault(); sendMessage(); };
let lastTyping = 0;
$('#input').addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); sendMessage(); return; }
  if (Date.now() - lastTyping > 2000) { lastTyping = Date.now(); send({ t: 'typing', ch: S.active }); }
});
$('#input').addEventListener('input', autosize);
$('#chFilter').oninput = renderChannels;
$('#chList').onclick = $('#dmList').onclick = (e) => { const li = e.target.closest('[data-ch]'); if (li) openChannel(li.dataset.ch); };
$('#memberList').onclick = (e) => { const li = e.target.closest('[data-user]'); if (li) startDm(li.dataset.user); };
$('#toggleMembers').onclick = () => $('#members').classList.toggle('hidden');
$('#meAvatar').onclick = () => { if (confirm('Sign out?')) logout(); };
$('#newChannelBtn').onclick = () => { $('#channelForm').reset(); $('#channelModal').showModal(); };
$('#channelModal').addEventListener('close', () => {
  if ($('#channelModal').returnValue === 'ok') send({ t: 'create', name: $('#newChName').value, topic: $('#newChTopic').value });
});
window.addEventListener('focus', () => markRead());

const saved = store.get('pulse.user');
const fromUrl = new URLSearchParams(location.search).get('user');
if (fromUrl || saved) start(fromUrl || saved);
else $('#nameInput').focus();
