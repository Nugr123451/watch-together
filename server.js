const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // room -> { clients:Set, state }

function sendCount(r) {
  const msg = JSON.stringify({ type: 'count', n: r.clients.size });
  r.clients.forEach(c => c.readyState === 1 && c.send(msg));
}

wss.on('connection', (ws, req) => {
  const room = new URL(req.url, 'http://x').searchParams.get('room') || 'main';
  if (!rooms.has(room)) rooms.set(room, { clients: new Set(), state: null });
  const r = rooms.get(room);
  r.clients.add(ws);

  // новому участнику сразу отдаём текущее состояние
  if (r.state) {
    const s = r.state;
    const time = s.playing ? s.time + (Date.now() - s.ts) / 1000 : s.time;
    ws.send(JSON.stringify({ type: 'state', kind: s.kind, src: s.src, playing: s.playing, time }));
  }
  sendCount(r);

  ws.on('message', data => {
    let m; try { m = JSON.parse(data); } catch { return; }
    if (m.type !== 'state') return;
    r.state = { kind: m.kind, src: m.src, playing: !!m.playing, time: +m.time || 0, ts: Date.now() };
    const out = JSON.stringify({ type: 'state', kind: m.kind, src: m.src, playing: !!m.playing, time: +m.time || 0 });
    r.clients.forEach(c => c !== ws && c.readyState === 1 && c.send(out));
  });

  ws.on('close', () => {
    r.clients.delete(ws);
    if (!r.clients.size) rooms.delete(room); else sendCount(r);
  });
});

server.listen(PORT, () => console.log('Открой http://localhost:' + PORT));
