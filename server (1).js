const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX = 6;
const page = () => fs.readFileSync(path.join(__dirname, 'index.html'));
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.end('ok'); return; }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(page());
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });
const rooms = new Map();
let seq = 0;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const announce = r => { const p = {}; for (const c of r) p[c.id] = c.pres; const h = [...r][0].id; for (const c of r) send(c, { t: 'peers', p, h }); };
wss.on('connection', ws => {
  ws.id = 'p' + (++seq).toString(36) + Math.random().toString(36).slice(2, 5);
  ws.room = null; ws.pres = {};
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!ws.room) {
      if (m.t !== 'join') return;
      const code = String(m.room || '').toLowerCase().replace(/[^a-z0-9-]/g, '').slice(0, 20);
      if (!code) return;
      let r = rooms.get(code); if (!r) { r = new Set(); rooms.set(code, r); }
      if (r.size >= MAX) { send(ws, { t: 'full' }); ws.close(); return; }
      ws.room = code; r.add(ws); send(ws, { t: 'hi', id: ws.id });
      announce(r);
      return;
    }
    const r = rooms.get(ws.room); if (!r) return;
    if (m.t === 'pr' && m.d && typeof m.d === 'object') {
      ws.pres = m.d; for (const c of r) if (c !== ws) send(c, { t: 'pr', id: ws.id, d: m.d });
    } else if (m.t === 'ev' && typeof m.k === 'string' && m.k.length < 20) {
      for (const c of r) send(c, { t: 'ev', k: m.k, d: m.d, from: ws.id });
    }
  });
  ws.on('close', () => {
    if (!ws.room) return;
    const r = rooms.get(ws.room); if (!r) return;
    r.delete(ws);
    if (r.size === 0) rooms.delete(ws.room); else announce(r);
  });
});
server.listen(PORT, () => console.log('Dhamaka Strike running on port ' + PORT));
