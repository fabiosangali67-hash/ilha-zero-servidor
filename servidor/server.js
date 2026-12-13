// Servidor do Ilha Zero: contas por código, amigos, grupos, sala de espera e repasse
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const WAIT = Number(process.env.WAIT || 20000);
const wss = new WebSocketServer({ port: process.env.PORT || 8787, maxPayload: 64 * 1024 });
const queues = new Map(), users = new Map(), parties = new Map(), partyOf = new Map();
const send = (ws, m) => ws && ws.readyState === 1 && ws.send(JSON.stringify(m));
const clean = (s) => String(s || 'Jogador').replace(/[<>&"'`]/g, '').slice(0, 14);

function partyUpdate(p) {
  const members = p.members.map((c) => ({ code: c, name: users.get(c)?.name || c }));
  p.members.forEach((c) => send(users.get(c), { t: 'party', leader: p.members[0], members }));
}
function quitParty(code) {
  const p = partyOf.get(code);
  if (!p) return;
  p.members = p.members.filter((c) => c !== code);
  partyOf.delete(code);
  send(users.get(code), { t: 'party', members: [] });
  partyUpdate(p);
  if (p.members.length < 2) p.members.forEach((c) => partyOf.delete(c));
}
function start(room) {
  if (queues.get(room.key) === room) queues.delete(room.key);
  clearTimeout(room.timer);
  room.started = true;
  const seed = (Math.random() * 2 ** 31) | 0;
  room.players.forEach((p, i) => (p.slot = i));
  const names = room.players.map((p) => p.name);
  const teams = room.players.map((p) => p.team);
  room.players.forEach((p) => send(p, { t: 'start', seed, slot: p.slot, size: room.size, zb: room.zb, armed: room.armed, names, teams, host: p.slot === 0 }));
}
function announce(room) {
  room.players.forEach((p) => send(p, { t: 'queue', n: room.players.length, size: room.size, left: room.ends - Date.now() }));
}
function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  const wasHost = room.players[0] === ws;
  room.players = room.players.filter((p) => p !== ws);
  if (room.started) {
    room.players.forEach((p) => send(p, { t: 'left', from: ws.slot }));
    if (wasHost) send(room.players[0], { t: 'host' });
  } else if (room.players.length) announce(room);
  else { clearTimeout(room.timer); queues.delete(room.key); }
}
function join(ws, m) {
  if (m.name) ws.name = clean(m.name);
  const party = partyOf.get(ws.code);
  if (party && party.members[0] !== ws.code) return;
  const group = (party ? party.members.map((c) => users.get(c)).filter(Boolean) : [ws]);
  group.forEach(leaveRoom);
  const size = m.size === 25 ? 25 : 50, zb = !!m.zb, armed = !!m.armed;
  const key = m.bots ? 'bots:' + ws.code : size + (zb ? 'z' : '') + (armed ? 'a' : '');
  let room = queues.get(key);
  if (room && room.players.length + group.length > room.size) { start(room); room = null; }
  if (!room) {
    const wait = m.bots ? 1500 : WAIT;
    room = { key, size, zb, armed, players: [], ends: Date.now() + wait };
    room.timer = setTimeout(() => start(room), wait);
    queues.set(key, room);
  }
  const team = group.length > 1 ? 'g' + ws.code : ws.code;
  group.forEach((p) => { p.room = room; p.team = team; room.players.push(p); });
  announce(room);
  if (room.players.length >= size) start(room);
}

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'hello') {
      // o código público vem da chave secreta: ninguém se passa por outro
      if (ws.code || !/^[0-9a-f]{24}$/.test(m.key)) return;
      ws.code = crypto.createHash('sha256').update(m.key).digest('hex').slice(0, 6).toUpperCase();
      ws.name = clean(m.name);
      users.set(ws.code, ws);
      send(ws, { t: 'me', code: ws.code });
      const p = partyOf.get(ws.code);
      if (p) partyUpdate(p);
      return;
    }
    if (!ws.code) return;
    if (m.t === 'who' && Array.isArray(m.codes)) {
      send(ws, { t: 'presence', list: m.codes.slice(0, 100).map((c) => ({ code: c, online: users.has(c), name: users.get(c)?.name })) });
    } else if (m.t === 'invite') {
      if (m.name) ws.name = clean(m.name);
      send(users.get(m.code), { t: 'invited', from: ws.code, name: ws.name });
    } else if (m.t === 'accept') {
      if (m.name) ws.name = clean(m.name);
      if (!users.has(m.from) || m.from === ws.code) return send(ws, { t: 'note', text: 'Essa pessoa saiu' });
      let p = partyOf.get(m.from);
      if (p && p === partyOf.get(ws.code)) return;
      if (p && p.members.length >= 4) return send(ws, { t: 'note', text: 'O grupo está cheio' });
      quitParty(ws.code);
      if (!p) { p = { members: [m.from] }; parties.set(m.from, p); partyOf.set(m.from, p); }
      p.members.push(ws.code);
      partyOf.set(ws.code, p);
      partyUpdate(p);
    } else if (m.t === 'quit') quitParty(ws.code);
    else if (m.t === 'join') join(ws, m);
    else if (m.t === 'cancel') {
      const room = ws.room;
      if (room && !room.started) room.players.filter((p) => p.team === ws.team).forEach((p) => { send(p, { t: 'cancelled' }); leaveRoom(p); });
    } else if (ws.room && ws.room.started) {
      m.from = ws.slot;
      ws.room.players.forEach((p) => p !== ws && send(p, m));
    }
  });
  ws.on('close', () => {
    leaveRoom(ws);
    if (!ws.code || users.get(ws.code) !== ws) return;
    users.delete(ws.code);
    // 40 s para recarregar a página sem perder o grupo
    setTimeout(() => { if (!users.has(ws.code)) quitParty(ws.code); }, 40000);
  });
});
console.log('Servidor pronto na porta', process.env.PORT || 8787);
