const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');

const app = express();
app.use(express.static('public'));
app.get('/config', (_, res) => res.json({ clientId: process.env.SPOTIFY_CLIENT_ID || '' }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> { clients:Set<ws>, last:object|null }

const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const count = (r) => r.clients.size;

wss.on('connection', (ws) => {
  let room = null, role = null;
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'ping') return send(ws, { type: 'pong', c: m.c, s: Date.now() });
    if (m.type === 'join') {
      room = String(m.room || '').toUpperCase().slice(0, 8);
      role = m.role === 'host' ? 'host' : 'follower';
      if (!rooms.has(room)) {
        if (role !== 'host') return send(ws, { type: 'error', msg: 'Room not found. Ask the host for the code.' });
        rooms.set(room, { clients: new Set(), last: null });
      }
      const r = rooms.get(room);
      r.clients.add(ws);
      send(ws, { type: 'joined', room, listeners: count(r) });
      if (r.last) send(ws, r.last);
      r.clients.forEach((c) => send(c, { type: 'listeners', n: count(r) }));
    }
    if (m.type === 'state' && role === 'host' && room) {
      const r = rooms.get(room);
      r.last = { type: 'state', uri: m.uri, pos: m.pos, playing: m.playing, t: m.t, name: m.name, artist: m.artist, art: m.art };
      r.clients.forEach((c) => c !== ws && send(c, r.last));
    }
  });
  ws.on('close', () => {
    const r = rooms.get(room);
    if (!r) return;
    r.clients.delete(ws);
    if (!r.clients.size) rooms.delete(room);
    else r.clients.forEach((c) => send(c, { type: 'listeners', n: count(r) }));
  });
});

server.listen(process.env.PORT || 3000, () => console.log('Listening on', process.env.PORT || 3000));
