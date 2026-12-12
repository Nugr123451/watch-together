const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const GIPHY_KEY = process.env.GIPHY_KEY || '';

// ---------- HTTP: страница + поиск гифок ----------
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname === '/gifs') return handleGifs(u, res);
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
});

async function handleGifs(u, res) {
  const h = { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' };
  if (!GIPHY_KEY) {
    res.writeHead(503, h);
    return res.end(JSON.stringify({ error: 'На сервере не задан GIPHY_KEY' }));
  }
  const q = (u.searchParams.get('q') || '').trim().slice(0, 100);
  const api = new URL('https://api.giphy.com/v1/gifs/' + (q ? 'search' : 'trending'));
  api.searchParams.set('api_key', GIPHY_KEY);
  api.searchParams.set('limit', '24');
  api.searchParams.set('rating', 'pg-13');
  if (q) api.searchParams.set('q', q);
  try {
    const r = await fetch(api);
    const j = await r.json();
    const list = (j.data || [])
      .map(g => ({
        id: g.id,
        url: g.images && g.images.fixed_height && g.images.fixed_height.url,
        preview: g.images && g.images.fixed_height_small && g.images.fixed_height_small.url
      }))
      .filter(g => g.url && g.preview);
    res.writeHead(200, h);
    res.end(JSON.stringify(list));
  } catch (e) {
    res.writeHead(502, h);
    res.end(JSON.stringify({ error: 'Giphy недоступен' }));
  }
}

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
const conns = new Map(); // ws -> info
const rooms = new Map(); // room -> { clients:Set, state, chat:[] }

const clean = (s, n) => String(s || '').replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, n);
const sendTo = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

function validGif(u) {
  try {
    const x = new URL(u);
    return x.protocol === 'https:' && (x.hostname === 'giphy.com' || x.hostname.endsWith('.giphy.com'));
  } catch { return false; }
}

function broadcastPeers(r) {
  const list = [...r.clients].map(c => {
    const i = conns.get(c);
    return { id: i.cid, uid: i.uid, name: i.name, voice: i.voice };
  });
  r.clients.forEach(c => {
    sendTo(c, { type: 'peers', list });
    sendTo(c, { type: 'count', n: list.length }); // для веб-версии
  });
}

wss.on('connection', (ws, req) => {
  const q = new URL(req.url, 'http://x').searchParams;
  const room = clean(q.get('room'), 40);
  const info = {
    cid: crypto.randomBytes(4).toString('hex'),
    uid: clean(q.get('uid'), 40) || crypto.randomBytes(8).toString('hex'),
    name: clean(q.get('name'), 24) || 'Гость',
    room, url: '', title: '', voice: false
  };
  conns.set(ws, info);
  sendTo(ws, { type: 'welcome', id: info.cid });

  let r = null;
  if (room) {
    if (!rooms.has(room)) rooms.set(room, { clients: new Set(), state: null, chat: [] });
    r = rooms.get(room);
    r.clients.add(ws);
    if (r.state) {
      const s = r.state;
      const time = s.playing ? s.time + (Date.now() - s.ts) / 1000 : s.time;
      sendTo(ws, { type: 'state', kind: s.kind, src: s.src, playing: s.playing, time });
    }
    sendTo(ws, { type: 'history', list: r.chat });
    broadcastPeers(r);
  }

  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    switch (m.type) {
      case 'state': {
        if (!r) return;
        r.state = { kind: m.kind, src: m.src, playing: !!m.playing, time: +m.time || 0, ts: Date.now() };
        const out = { type: 'state', kind: m.kind, src: m.src, playing: !!m.playing, time: +m.time || 0 };
        r.clients.forEach(c => c !== ws && sendTo(c, out));
        break;
      }
      case 'chat': {
        if (!r) return;
        const text = clean(m.text, 500);
        let gif = null;
        if (m.gif && validGif(m.gif.url) && validGif(m.gif.preview)) gif = { url: m.gif.url, preview: m.gif.preview };
        if (!text && !gif) return;
        const msg = { uid: info.uid, name: info.name, text, gif, ts: Date.now() };
        r.chat.push(msg);
        if (r.chat.length > 50) r.chat.shift();
        r.clients.forEach(c => sendTo(c, { type: 'chat', msg }));
        break;
      }
      case 'meta':
        info.url = clean(m.url, 500);
        info.title = clean(m.title, 120);
        break;
      case 'rename':
        info.name = clean(m.name, 24) || info.name;
        if (r) broadcastPeers(r);
        break;
      case 'voice':
        info.voice = !!m.on;
        if (r) broadcastPeers(r);
        break;
      case 'signal': {
        if (!r) return;
        for (const c of r.clients) {
          if (conns.get(c).cid === m.to) { sendTo(c, { type: 'signal', from: info.cid, data: m.data }); break; }
        }
        break;
      }
      case 'who': {
        const ids = Array.isArray(m.ids) ? m.ids.slice(0, 100).map(x => clean(x, 40)) : [];
        const list = ids.map(id => {
          let best = null;
          for (const i of conns.values()) {
            if (i.uid !== id) continue;
            if (!best || (i.room && !best.room)) best = i;
          }
          if (!best) return { uid: id, online: false };
          const rr = best.room ? rooms.get(best.room) : null;
          return {
            uid: id, online: true, name: best.name, room: best.room,
            url: best.url, title: best.title, count: rr ? rr.clients.size : 0
          };
        });
        sendTo(ws, { type: 'who', list });
        break;
      }
    }
  });

  ws.on('close', () => {
    conns.delete(ws);
    if (r) {
      r.clients.delete(ws);
      if (!r.clients.size) rooms.delete(room); else broadcastPeers(r);
    }
  });
});

server.listen(PORT, () => console.log('Сервер запущен: http://localhost:' + PORT));
