'use strict';
// SquadLink relay v2 — compatible avec le client SquadLink (hello/challenge/auth/roster/pos/cosmetics/friend_request)
// + pings (wp) + téléphone : présence, messages (dm), appels audio/vidéo (signalisation + relais des trames).
const { WebSocketServer } = require('ws');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = parseInt(process.env.PORT || '8765', 10);
const HOST = process.env.HOST || '0.0.0.0';
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const QUEUE_FILE = path.join(DATA_DIR, 'queue.json');
const MAX_QUEUE = 100;
const RING_TIMEOUT_MS = 45000;
const ID_RE = /^[A-Za-z0-9_-]{6,48}$/;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** @type {Map<string, any>} uuid -> client */
const clients = new Map();
/** callId -> {a, b, video, state, created, timer} */
const calls = new Map();
/** uuid -> [{from,name,id,text,ts}] */
let queue = {};
try { fs.mkdirSync(DATA_DIR, { recursive: true }); queue = JSON.parse(fs.readFileSync(QUEUE_FILE, 'utf8')); } catch (_) { queue = {}; }
let saveTimer = null;
function saveQueue() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    fs.writeFile(QUEUE_FILE, JSON.stringify(queue), () => {});
  }, 1000);
}

function uuidOfKey(der) {
  const md5 = crypto.createHash('md5').update(der).digest();
  md5[6] = (md5[6] & 0x0f) | 0x30;
  md5[8] = (md5[8] & 0x3f) | 0x80;
  const h = md5.toString('hex');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

function send(c, obj) {
  if (c && c.ws.readyState === 1) {
    try { c.ws.send(JSON.stringify(obj)); } catch (_) { /* ignore */ }
  }
}
function sendError(c, message) { send(c, { t: 'error', message }); }

// token bucket
function allow(c, kind, perSec, burst) {
  const now = Date.now();
  const b = (c.buckets[kind] ||= { tokens: burst, last: now });
  b.tokens = Math.min(burst, b.tokens + ((now - b.last) / 1000) * perSec);
  b.last = now;
  if (b.tokens < 1) return false;
  b.tokens -= 1;
  return true;
}

function sameServer(a, b) { return a.serverKey && a.serverKey === b.serverKey; }

function playerInfo(c) { return { uuid: c.uuid, name: c.name, cosmetics: c.cosmetics || {} }; }

function leaveServer(c) {
  if (!c.serverKey) return;
  for (const o of clients.values()) {
    if (o !== c && sameServer(o, c)) send(o, { t: 'leave', uuid: c.uuid });
  }
}

function joinServer(c, key) {
  leaveServer(c);
  c.serverKey = key;
  if (!key) { send(c, { t: 'roster', players: [] }); return; }
  const players = [];
  for (const o of clients.values()) {
    if (o !== c && sameServer(o, c)) {
      players.push(playerInfo(o));
      send(o, { t: 'join', ...playerInfo(c) });
    }
  }
  send(c, { t: 'roster', players });
}

// ---------------------------------------------------------------- calls
function busy(uuid) {
  for (const call of calls.values()) {
    if (call.state === 'active' && (call.a === uuid || call.b === uuid)) return true;
  }
  return false;
}
function endCall(id, reason, notifyBoth) {
  const call = calls.get(id);
  if (!call) return;
  clearTimeout(call.timer);
  calls.delete(id);
  const a = clients.get(call.a), b = clients.get(call.b);
  if (notifyBoth) { send(a, { t: 'call_end', id, reason }); send(b, { t: 'call_end', id, reason }); }
}
function peerOf(call, uuid) { return call.a === uuid ? call.b : call.b === uuid ? call.a : null; }
function endCallsOf(uuid, reason) {
  for (const [id, call] of [...calls]) {
    if (call.a === uuid || call.b === uuid) {
      const other = clients.get(peerOf(call, uuid));
      clearTimeout(call.timer);
      calls.delete(id);
      send(other, { t: 'call_end', id, reason });
    }
  }
}

// ---------------------------------------------------------------- handlers
const handlers = {
  ping(c) { send(c, { t: 'pong' }); },

  server(c, m) {
    if (typeof m.key !== 'string' || m.key.length > 128) return;
    joinServer(c, m.key);
  },

  cosmetics(c, m) {
    if (!m.data || typeof m.data !== 'object' || JSON.stringify(m.data).length > 4096) return;
    c.cosmetics = m.data;
    for (const o of clients.values()) if (o !== c && sameServer(o, c)) send(o, { t: 'cosmetics', uuid: c.uuid, data: m.data });
  },

  pos(c, m) {
    if (!allow(c, 'pos', 12, 24)) return;
    if (!Array.isArray(m.to)) return;
    const msg = { t: 'pos', from: c.uuid, name: c.name, dim: String(m.dim || '').slice(0, 64), x: +m.x, y: +m.y, z: +m.z, yaw: +m.yaw || 0 };
    if (![msg.x, msg.y, msg.z].every(Number.isFinite)) return;
    for (const id of m.to.slice(0, 64)) {
      const o = clients.get(String(id).toLowerCase());
      if (o && o !== c && sameServer(o, c)) send(o, msg);
    }
  },

  // ping / waypoint ponctuel : renvoyé aux amis choisis (même serveur Minecraft)
  wp(c, m) {
    if (!allow(c, 'wp', 1.5, 6) || !Array.isArray(m.to)) return;
    const x = +m.x, y = +m.y, z = +m.z;
    if (![x, y, z].every(Number.isFinite)) return;
    const ent = String(m.ent || '').toLowerCase();
    const msg = {
      t: 'wp', from: c.uuid, name: c.name,
      dim: String(m.dim || '').slice(0, 64), x, y, z,
      type: (m.type | 0) & 15, style: (m.style | 0) & 15, color: (m.color | 0) & 0xffffff,
      ttl: Math.max(1, Math.min(30, (m.ttl | 0) || 10)),
      ent: UUID_RE.test(ent) ? ent : '',
      label: String(m.label || '').replace(/[\u0000-\u001f\u007f\u00a7]/g, '').slice(0, 48),
      count: Math.max(0, Math.min(99999, m.count | 0)),
      item: !!m.item,
    };
    for (const id of m.to.slice(0, 64)) {
      const o = clients.get(String(id).toLowerCase());
      if (o && o !== c && sameServer(o, c)) send(o, msg);
    }
  },

  friend_request(c, m) {
    if (!allow(c, 'fr', 0.5, 5)) return;
    const o = clients.get(String(m.to || '').toLowerCase());
    if (o && o !== c && sameServer(o, c)) send(o, { t: 'friend_request', from: c.uuid, name: c.name });
  },

  presence(c, m) {
    if (!allow(c, 'presence', 2, 4) || !Array.isArray(m.uuids)) return;
    const online = [];
    for (const id of m.uuids.slice(0, 300)) {
      const o = clients.get(String(id).toLowerCase());
      if (o) online.push({ uuid: o.uuid, name: o.name, busy: busy(o.uuid), here: sameServer(o, c) });
    }
    send(c, { t: 'presence', online });
  },

  dm(c, m) {
    if (!allow(c, 'dm', 2, 8)) { send(c, { t: 'dm_ack', id: m.id, status: 'rate_limited' }); return; }
    const to = String(m.to || '').toLowerCase();
    const text = typeof m.text === 'string' ? m.text.slice(0, 500) : '';
    if (!UUID_RE.test(to) || !ID_RE.test(String(m.id || '')) || !text.trim() || to === c.uuid) {
      send(c, { t: 'dm_ack', id: m.id, status: 'rejected' });
      return;
    }
    const msg = { t: 'dm', from: c.uuid, name: c.name, id: m.id, text, ts: Date.now() };
    const o = clients.get(to);
    if (o) { send(o, msg); send(c, { t: 'dm_ack', id: m.id, status: 'delivered' }); return; }
    const q = (queue[to] ||= []);
    q.push({ from: c.uuid, name: c.name, id: m.id, text, ts: msg.ts });
    while (q.length > MAX_QUEUE) q.shift();
    saveQueue();
    send(c, { t: 'dm_ack', id: m.id, status: 'queued' });
  },

  typing(c, m) {
    if (!allow(c, 'typing', 1, 3)) return;
    const o = clients.get(String(m.to || '').toLowerCase());
    if (o) send(o, { t: 'typing', from: c.uuid });
  },

  call_invite(c, m) {
    const to = String(m.to || '').toLowerCase();
    const id = String(m.id || '');
    if (!allow(c, 'call', 1, 6) || !ID_RE.test(id) || calls.has(id) || to === c.uuid) return;
    const o = clients.get(to);
    if (!o) { send(c, { t: 'call_state', id, state: 'unreachable' }); return; }
    if (busy(c.uuid) || busy(to)) { send(c, { t: 'call_state', id, state: 'busy' }); return; }
    const call = { a: c.uuid, b: to, video: !!m.video, state: 'ringing', created: Date.now(), timer: null };
    call.timer = setTimeout(() => {
      const cur = calls.get(id);
      if (cur && cur.state === 'ringing') {
        send(clients.get(cur.a), { t: 'call_state', id, state: 'no_answer' });
        send(clients.get(cur.b), { t: 'call_end', id, reason: 'missed' });
        calls.delete(id);
      }
    }, RING_TIMEOUT_MS);
    calls.set(id, call);
    send(o, { t: 'call_invite', from: c.uuid, name: c.name, id, video: call.video });
    send(c, { t: 'call_state', id, state: 'ringing' });
  },

  call_accept(c, m) {
    const call = calls.get(String(m.id || ''));
    if (!call || call.b !== c.uuid || call.state !== 'ringing') return;
    clearTimeout(call.timer);
    call.state = 'active';
    call.started = Date.now();
    send(clients.get(call.a), { t: 'call_accept', id: m.id, from: c.uuid });
  },

  call_decline(c, m) {
    const id = String(m.id || '');
    const call = calls.get(id);
    if (!call || call.b !== c.uuid || call.state !== 'ringing') return;
    send(clients.get(call.a), { t: 'call_decline', id });
    endCall(id, 'declined', false);
  },

  call_end(c, m) {
    const id = String(m.id || '');
    const call = calls.get(id);
    if (!call || (call.a !== c.uuid && call.b !== c.uuid)) return;
    send(clients.get(peerOf(call, c.uuid)), { t: 'call_end', id, reason: call.state === 'ringing' ? 'cancelled' : 'hangup' });
    endCall(id, '', false);
  },

  call_video(c, m) {
    const call = calls.get(String(m.id || ''));
    if (!call || call.state !== 'active') return;
    const peer = peerOf(call, c.uuid);
    if (!peer) return;
    send(clients.get(peer), { t: 'call_video', id: m.id, on: !!m.on });
  },

  frame(c, m) {
    const call = calls.get(String(m.id || ''));
    if (!call || call.state !== 'active' || !call.video) return;
    if (typeof m.data !== 'string' || m.data.length > 96 * 1024 || !allow(c, 'frame', 14, 20)) return;
    const peer = peerOf(call, c.uuid);
    if (peer) send(clients.get(peer), { t: 'frame', id: m.id, w: m.w | 0, h: m.h | 0, data: m.data });
  },

  audio(c, m) {
    const call = calls.get(String(m.id || ''));
    if (!call || call.state !== 'active') return;
    if (typeof m.data !== 'string' || m.data.length > 6000 || !allow(c, 'audio', 80, 160)) return;
    const peer = peerOf(call, c.uuid);
    if (peer) send(clients.get(peer), { t: 'audio', id: m.id, data: m.data });
  },
};

// ---------------------------------------------------------------- connection
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('SquadLink relay v2.2.0 OK\n');
});
const wss = new WebSocketServer({ server, maxPayload: 160 * 1024 });
server.listen(PORT, HOST);

wss.on('connection', (ws) => {
  const c = { ws, uuid: null, name: '', key: null, authed: false, challenge: null, serverKey: '', cosmetics: null, buckets: {}, alive: true };
  const authTimeout = setTimeout(() => { if (!c.authed) ws.close(4001, 'auth timeout'); }, 10000);
  ws.on('pong', () => { c.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    let m;
    try { m = JSON.parse(data.toString('utf8')); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (!c.authed) {
      if (m.t === 'hello') {
        try {
          const der = Buffer.from(String(m.key), 'base64');
          const uuid = uuidOfKey(der);
          if (String(m.uuid).toLowerCase() !== uuid) { sendError(c, 'uuid invalide'); ws.close(4002, 'bad uuid'); return; }
          crypto.createPublicKey({ key: der, format: 'der', type: 'spki' });
          c.uuid = uuid;
          c.key = der;
          c.name = String(m.name || '').replace(/[^\w]/g, '').slice(0, 16) || 'Joueur';
          c.challenge = crypto.randomBytes(24).toString('hex');
          send(c, { t: 'challenge', id: c.challenge });
        } catch (_) { sendError(c, 'cle invalide'); ws.close(4002, 'bad key'); }
      } else if (m.t === 'auth' && c.challenge) {
        let ok = false;
        try {
          ok = crypto.verify(null, Buffer.from(c.challenge, 'utf8'), { key: c.key, format: 'der', type: 'spki' }, Buffer.from(String(m.sig), 'base64'));
        } catch (_) { ok = false; }
        if (!ok) { sendError(c, 'signature invalide'); ws.close(4003, 'bad signature'); return; }
        c.authed = true;
        clearTimeout(authTimeout);
        const previous = clients.get(c.uuid);
        if (previous) { previous.replaced = true; previous.ws.close(4004, 'replaced'); leaveServer(previous); endCallsOf(c.uuid, 'replaced'); }
        clients.set(c.uuid, c);
        send(c, { t: 'welcome' });
        const pending = queue[c.uuid];
        if (pending && pending.length) {
          delete queue[c.uuid];
          saveQueue();
          for (const q of pending) send(c, { t: 'dm', from: q.from, name: q.name, id: q.id, text: q.text, ts: q.ts, late: true });
        }
      }
      return;
    }
    const h = handlers[m.t];
    if (h) {
      try { h(c, m); } catch (e) { console.error('handler error', m.t, e); }
    }
  });

  ws.on('close', () => {
    clearTimeout(authTimeout);
    if (c.authed && clients.get(c.uuid) === c) {
      leaveServer(c);
      endCallsOf(c.uuid, 'disconnected');
      clients.delete(c.uuid);
    }
  });
  ws.on('error', () => {});
});

setInterval(() => {
  for (const ws of wss.clients) {
    const c = [...clients.values()].find((x) => x.ws === ws);
    if (c && !c.alive) { ws.terminate(); continue; }
    if (c) c.alive = false;
    try { ws.ping(); } catch (_) { /* ignore */ }
  }
}, 30000).unref();

console.log(`SquadLink relay v2 en écoute sur ws://${HOST}:${PORT}`);
module.exports = { wss, clients, calls };
