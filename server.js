// Ludo Online - tiny realtime server: static files + WebSocket document store (in memory).
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const PAGE = path.join(__dirname, 'public', 'index.html');

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  fs.readFile(PAGE, (e, buf) => {
    if (e) { res.writeHead(500); return res.end('missing index.html'); }
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    res.end(buf);
  });
});

const docs = new Map();   // path -> {data, t}
const subs = new Set();   // {ws, path, kind}
const OK = /^games\/[A-Z0-9]{5}(\/players\/[A-Za-z0-9_-]{1,64})?$/;
const parent = p => p.split('/').slice(0, -1).join('/');
const colDocs = c => [...docs].filter(([p]) => parent(p) === c).map(([p, v]) => ({ id: p.split('/').pop(), data: v.data }));
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const snap = s => s.kind === 'doc'
  ? { t: 'snap', path: s.path, kind: 'doc', exists: docs.has(s.path), data: docs.has(s.path) ? docs.get(s.path).data : null }
  : { t: 'snap', path: s.path, kind: 'col', docs: colDocs(s.path) };

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });
wss.on('connection', ws => {
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'set' && OK.test(m.path) && m.data && typeof m.data === 'object') {
      docs.set(m.path, { data: m.data, t: Date.now() });
      send(ws, { t: 'ack', id: m.id });
      for (const s of subs) {
        if ((s.kind === 'doc' && s.path === m.path) || (s.kind === 'col' && s.path === parent(m.path))) send(s.ws, snap(s));
      }
    } else if (m.t === 'get' && OK.test(m.path)) {
      send(ws, { t: 'got', id: m.id, exists: docs.has(m.path), data: docs.has(m.path) ? docs.get(m.path).data : null });
    } else if (m.t === 'sub' && typeof m.path === 'string' && (m.kind === 'doc' || m.kind === 'col')) {
      const s = { ws, path: m.path, kind: m.kind, sid: m.sid }; subs.add(s); send(ws, { ...snap(s), sid: m.sid });
    } else if (m.t === 'unsub') {
      for (const s of subs) if (s.ws === ws && s.sid === m.sid) subs.delete(s);
    }
  });
  ws.on('close', () => { for (const s of subs) if (s.ws === ws) subs.delete(s); });
});
// forget games idle for 24h
setInterval(() => { const cut = Date.now() - 864e5; for (const [p, v] of docs) if (v.t < cut) docs.delete(p); }, 36e5);
server.listen(PORT, () => console.log('Ludo on :' + PORT));
