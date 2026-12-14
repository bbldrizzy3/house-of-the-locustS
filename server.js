'use strict';
/*
 * House of the Locust - web + lobby server.
 *  - Serves index.html (the whole game lives in that one file).
 *  - Runs a WebSocket lobby at /ws (create / join / start / relay).
 * The server never simulates the game. It relays player state and keeps
 * the shared bits (collected keys / batteries) so every client agrees.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'index.html');
let cached = null, cachedGz = null, cachedAt = 0;
function serve(req, res) {
  let p;
  try { p = new URL(req.url, 'http://x').pathname; } catch (e) { res.writeHead(400); return res.end('Bad request'); }
  if (p === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (p !== '/' && p !== '/index.html') { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
  fs.stat(INDEX, (err, st) => {
    if (err) { res.writeHead(500); return res.end('index.html is missing'); }
    if (!cached || cachedAt !== st.mtimeMs) { cached = fs.readFileSync(INDEX); cachedGz = zlib.gzipSync(cached); cachedAt = st.mtimeMs; }
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const buf = gz ? cachedGz : cached;
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'Content-Length': buf.length };
    if (gz) h['Content-Encoding'] = 'gzip';
    res.writeHead(200, h); res.end(req.method === 'HEAD' ? undefined : buf);
  });
}

const server = http.createServer(serve);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });

/* ---------------------------------------------------------------- rooms */
const COLORS = ['#e8412f', '#4a90e2', '#2ecc71', '#f2c94c', '#b36bff', '#ff8fb3', '#35d0c4', '#ff9f43'];
const rooms = new Map();
let nextId = 1;

function makeCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  for (let n = 0; n < 200; n++) {
    let c = '';
    for (let i = 0; i < 4; i++) c += A[Math.floor(Math.random() * A.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const clean = (s, fb, max) => {
  s = String(s == null ? '' : s).replace(/[\u0000-\u001f<>&"'`\\]/g, '').trim().slice(0, max);
  return s || fb;
};
const send = (ws, o) => { if (ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) { /* ignore */ } } };
const bcast = (room, o, exceptId) => { for (const p of room.players.values()) if (p.id !== exceptId) send(p.ws, o); };
const num = (v, d) => (typeof v === 'number' && isFinite(v) ? Math.round(v * 100) / 100 : d);

function roomInfo(r) {
  return {
    t: 'room', code: r.code, name: r.name, pub: r.pub, max: r.max, state: r.state, host: r.host,
    players: [...r.players.values()].map((p) => ({ id: p.id, name: p.name, color: p.color }))
  };
}
function takenOf(r) { return { k: [...r.taken.k], b: [...r.taken.b] }; }

function leave(p) {
  const r = p.room;
  if (!r) return;
  p.room = null;
  r.players.delete(p.id);
  if (!r.players.size) { rooms.delete(r.code); return; }
  if (r.host === p.id) r.host = r.players.keys().next().value;
  bcast(r, { t: 'left', id: p.id });
  bcast(r, roomInfo(r));
}

function joinRoom(p, r) {
  if (p.room) leave(p);
  const used = new Set([...r.players.values()].map((q) => q.slot));
  let slot = 0; while (used.has(slot)) slot++;
  p.slot = slot; p.color = COLORS[slot % COLORS.length]; p.room = r;
  r.players.set(p.id, p);
  bcast(r, roomInfo(r));
  if (r.state === 'playing') send(p.ws, { t: 'start', seed: r.seed, taken: takenOf(r), slot });
}

const handlers = {
  ping(p) { send(p.ws, { t: 'pong' }); },
  name(p, m) { p.name = clean(m.name, p.name, 16); },
  list(p) {
    const out = [];
    for (const r of rooms.values()) {
      if (!r.pub || r.players.size >= r.max) continue;
      out.push({ code: r.code, name: r.name, count: r.players.size, max: r.max, state: r.state, host: r.players.get(r.host).name });
      if (out.length >= 30) break;
    }
    send(p.ws, { t: 'rooms', rooms: out });
  },
  create(p, m) {
    p.name = clean(m.name, p.name, 16);
    const code = makeCode();
    if (!code) return send(p.ws, { t: 'err', msg: 'The server is full. Try again in a minute.' });
    const max = Math.max(2, Math.min(8, m.max | 0 || 8));
    const r = { code, name: clean(m.roomName, p.name + "'s house", 24), pub: !!m.pub, max, state: 'lobby',
      seed: 0, host: p.id, players: new Map(), taken: { k: new Set(), b: new Set() }, t0: 0 };
    rooms.set(code, r);
    joinRoom(p, r);
  },
  join(p, m) {
    p.name = clean(m.name, p.name, 16);
    const r = rooms.get(String(m.code || '').toUpperCase().trim());
    if (!r) return send(p.ws, { t: 'err', msg: 'No lobby with that code.' });
    if (r.players.size >= r.max) return send(p.ws, { t: 'err', msg: 'That lobby is full.' });
    joinRoom(p, r);
  },
  leave(p) { leave(p); },
  start(p) {
    const r = p.room;
    if (!r || r.host !== p.id || r.state === 'playing') return;
    r.state = 'playing';
    r.seed = (Math.random() * 4294967296) >>> 0;
    r.taken = { k: new Set(), b: new Set() };
    r.t0 = Date.now();
    for (const q of r.players.values()) send(q.ws, { t: 'start', seed: r.seed, taken: takenOf(r), slot: q.slot });
    bcast(r, roomInfo(r));
  },
  s(p, m) { // player state, relayed untouched apart from whitelisting
    const r = p.room; if (!r) return;
    bcast(r, {
      t: 's', id: p.id, x: num(m.x, 0), y: num(m.y, 0), z: num(m.z, 0), yw: num(m.yw, 0), pt: num(m.pt, 0),
      h: num(m.h, 1.8), f: m.f ? 1 : 0, hd: m.hd ? 1 : 0, sp: m.sp ? 1 : 0, sl: m.sl ? 1 : 0, dd: m.dd ? 1 : 0
    }, p.id);
  },
  m(p, m) { // monster snapshot from the host
    const r = p.room; if (!r || r.host !== p.id || !Array.isArray(m.a) || m.a.length > 400) return;
    bcast(r, { t: 'm', a: m.a }, p.id);
  },
  pick(p, m) {
    const r = p.room; if (!r || r.state !== 'playing') return;
    const k = m.k === 'k' ? 'k' : m.k === 'b' ? 'b' : null; const i = m.i | 0;
    if (!k || i < 0 || i > 999 || r.taken[k].has(i)) return;
    r.taken[k].add(i);
    bcast(r, { t: 'pick', k, i, by: p.id });
  },
  hit(p, m) {
    const r = p.room; if (!r || r.host !== p.id) return;
    const q = r.players.get(m.to | 0); if (q) send(q.ws, { t: 'hit', mi: m.mi | 0 });
  },
  gasp(p, m) {
    const r = p.room; if (!r) return;
    bcast(r, { t: 'gasp', id: p.id, x: num(m.x, 0), z: num(m.z, 0) }, p.id);
  },
  win(p) {
    const r = p.room; if (!r || r.state !== 'playing') return;
    r.state = 'won';
    bcast(r, { t: 'won', by: p.id, name: p.name, time: Math.round((Date.now() - r.t0) / 1000) });
    bcast(r, roomInfo(r));
  }
};

wss.on('connection', (ws) => {
  const p = { id: nextId++, ws, name: 'Guest' + (100 + Math.floor(Math.random() * 900)), room: null, slot: 0, color: COLORS[0], alive: true, n: 0, nt: Date.now() };
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  send(ws, { t: 'hello', id: p.id });
  ws.on('message', (data) => {
    const now = Date.now();
    if (now - p.nt > 1000) { p.nt = now; p.n = 0; }
    if (++p.n > 240) return; // flood guard
    let m; try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const h = handlers[m.t];
    if (h && Object.prototype.hasOwnProperty.call(handlers, m.t)) h(p, m);
  });
  ws.on('close', () => leave(p));
  ws.on('error', () => leave(p));
});

// Keep connections alive through proxies and drop dead sockets.
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) { ws.terminate(); return; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* ignore */ }
  });
}, 25000).unref();

server.listen(PORT, () => console.log('House of the Locust listening on :' + PORT));
