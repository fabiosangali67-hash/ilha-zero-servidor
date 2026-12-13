// Servidor do Ilha Zero: junta jogadores por 20 s e repassa as mensagens da sala
const { WebSocketServer } = require('ws');
const WAIT = Number(process.env.WAIT || 20000);
const wss = new WebSocketServer({ port: process.env.PORT || 8787, maxPayload: 64 * 1024 });
const queues = new Map();
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));

function start(key) {
  const room = queues.get(key);
  if (!room) return;
  queues.delete(key);
  clearTimeout(room.timer);
  room.started = true;
  const seed = (Math.random() * 2 ** 31) | 0;
  room.players.forEach((p, i) => (p.slot = i));
  const names = room.players.map((p) => p.name);
  room.players.forEach((p) => send(p, { t: 'start', seed, slot: p.slot, size: room.size, names, host: p.slot === 0 }));
}

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && !ws.room) {
      const size = m.size === 25 ? 25 : 50;
      const key = size + (m.zb ? 'z' : '') + (m.armed ? 'a' : '');
      let room = queues.get(key);
      if (!room) {
        room = { size, players: [], ends: Date.now() + WAIT };
        room.timer = setTimeout(() => start(key), WAIT);
        queues.set(key, room);
      }
      ws.name = String(m.name || 'Jogador').replace(/[<>&"']/g, '').slice(0, 14);
      ws.room = room;
      room.players.push(ws);
      room.players.forEach((p) => send(p, { t: 'queue', n: room.players.length, size, left: room.ends - Date.now() }));
      if (room.players.length >= size) start(key);
    } else if (ws.room && ws.room.started) {
      m.from = ws.slot;
      ws.room.players.forEach((p) => p !== ws && send(p, m));
    }
  });
  ws.on('close', () => {
    const room = ws.room;
    if (!room) return;
    const wasHost = room.players[0] === ws;
    room.players = room.players.filter((p) => p !== ws);
    if (room.started) {
      room.players.forEach((p) => send(p, { t: 'left', from: ws.slot }));
      if (wasHost && room.players[0]) send(room.players[0], { t: 'host' });
    }
  });
});
console.log('Servidor pronto na porta', process.env.PORT || 8787);
