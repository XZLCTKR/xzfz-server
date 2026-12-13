/* 守护村庄 · 联机房间服务器（零依赖，Node 18+ 直接跑）
 *
 * 一个房间最多 4 人：1 名房主 + 3 名队友。服务器只做中继，不碰游戏逻辑。
 *
 * 本地运行：node server.js            → ws://127.0.0.1:8898
 * 指定端口：node server.js 9000
 * 部署：丢到任意支持 WebSocket 的 Node 平台（Render / Railway / Zeabur / VPS），
 *       平台会注入 PORT 环境变量；部署后用 wss://你的域名 连。
 *
 * 协议（文本 JSON）：
 *   → {t:'host'}                     开房，返回 {t:'hosted', code, id:0}
 *   → {t:'join', code:'1234'}        加入，返回 {t:'joined', code, id:1|2, total:N}
 *                                    同时通知房主和已在场的人 {t:'peerJoined', id}
 *   → {t:'msg', d:any}               房主发的会广播给所有队友；队友发的只转给房主
 *   队友收到：{t:'peer', from: id, d}
 *   房主收到：{t:'peer', from: id, d}
 *   有人离开：{t:'peerLeft', id}
 */
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || process.argv[2] || 8898;
const MAX_PLAYERS = 4;              /* 房主 + 3 名队友 */
const rooms = new Map();            /* code -> { host, clients: Map(socket -> id), nextId } */
const sockets = new Map();          /* ws -> { room, role, id } */

/* ---------------- 极简 WebSocket 服务端（RFC6455 子集） ---------------- */
function acceptKey(key) {
  return crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
}
function sendFrame(sock, str, opcode = 1) {
  if (!sock || sock.destroyed) return;
  const payload = Buffer.from(str, 'utf8');
  const len = payload.length;
  let head;
  if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x80 | opcode;
  try { sock.write(Buffer.concat([head, payload])); } catch (e) {}
}
function sendJson(sock, obj) { sendFrame(sock, JSON.stringify(obj)); }

function parseFrames(state, chunk, onMessage, onClose) {
  state.buf = Buffer.concat([state.buf, chunk]);
  for (;;) {
    const b = state.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0;
    const opcode = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let offset = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); offset = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); offset = 10; }
    const maskLen = masked ? 4 : 0;
    if (b.length < offset + maskLen + len) return;
    let payload = b.slice(offset + maskLen, offset + maskLen + len);
    if (masked) {
      const mask = b.slice(offset, offset + 4);
      const out = Buffer.alloc(len);
      for (let i = 0; i < len; i++) out[i] = payload[i] ^ mask[i & 3];
      payload = out;
    }
    state.buf = b.slice(offset + maskLen + len);
    if (opcode === 8) { onClose(); return; }
    if (opcode === 9) { sendFrame(state.sock, payload.toString(), 10); continue; }
    if (opcode === 1 || opcode === 2) {
      if (!fin) continue;
      onMessage(payload.toString('utf8'));
    }
  }
}

const server = http.createServer((req, res) => {
  const detail = [...rooms.entries()].map(([c, r]) =>
    c + ':' + (1 + r.clients.size) + '/' + MAX_PLAYERS).join(' ');
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('守护村庄联机房间服务器运行中 · rooms=' + rooms.size +
          (detail ? '\n' + detail : '') + '\n');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return; }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + acceptKey(key) + '\r\n\r\n'
  );
  socket.setNoDelay(true);

  const state = { sock: socket, buf: Buffer.alloc(0) };
  const info = { room: null, role: null, id: null };
  sockets.set(socket, info);

  const broadcastToClients = (obj, skip) => {
    const r = rooms.get(info.room);
    if (!r) return;
    for (const c of r.clients.keys()) if (c !== skip) sendJson(c, obj);
  };

  const cleanup = () => {
    if (!sockets.has(socket)) return;
    sockets.delete(socket);
    if (!info.room) return;
    const r = rooms.get(info.room);
    if (!r) return;
    if (info.role === 'host') {
      /* 房主离开 → 通知所有队友并销毁房间 */
      for (const c of r.clients.keys()) sendJson(c, { t: 'peerLeft', id: 0 });
      rooms.delete(info.room);
    } else {
      r.clients.delete(socket);
      sendJson(r.host, { t: 'peerLeft', id: info.id });
      broadcastToClients({ t: 'peerLeft', id: info.id }, socket);
    }
    try { socket.destroy(); } catch (e) {}
  };

  socket.on('data', (chunk) => {
    parseFrames(state, chunk, (text) => {
      let msg;
      try { msg = JSON.parse(text); } catch (e) { return; }

      if (msg.t === 'host') {
        if (info.room) return;
        let code = String(msg.code || '');
        if (!/^\d{4}$/.test(code) || rooms.has(code)) {
          do { code = String(1000 + Math.floor(Math.random() * 9000)); } while (rooms.has(code));
        }
        rooms.set(code, { host: socket, clients: new Map(), nextId: 0 });
        info.room = code; info.role = 'host'; info.id = 0;
        sendJson(socket, { t: 'hosted', code, id: 0 });
        console.log('[room] host', code);
      } else if (msg.t === 'join') {
        const r = rooms.get(String(msg.code || ''));
        if (!r) { sendJson(socket, { t: 'err', msg: '房间不存在' }); return; }
        if (1 + r.clients.size >= MAX_PLAYERS) { sendJson(socket, { t: 'err', msg: '房间已满（最多 4 人）' }); return; }
        r.nextId += 1;
        info.room = String(msg.code); info.role = 'client'; info.id = r.nextId;
        r.clients.set(socket, info.id);
        sendJson(socket, { t: 'joined', code: info.room, id: info.id, total: 1 + r.clients.size });
        sendJson(r.host, { t: 'peerJoined', id: info.id });
        broadcastToClients({ t: 'peerJoined', id: info.id }, socket);
        console.log('[room] join', info.room, 'id=' + info.id, '总人数=' + (1 + r.clients.size));
      } else if (msg.t === 'msg') {
        const r = rooms.get(info.room);
        if (!r) return;
        if (info.role === 'host') {
          broadcastToClients({ t: 'peer', from: 0, d: msg.d });
        } else {
          sendJson(r.host, { t: 'peer', from: info.id, d: msg.d });
        }
      } else if (msg.t === 'ping') {
        sendJson(socket, { t: 'pong' });
      }
    }, cleanup);
  });
  socket.on('close', cleanup);
  socket.on('error', cleanup);
});

/* 心跳：清掉半死连接 */
setInterval(() => {
  for (const s of sockets.keys()) {
    try { sendJson(s, { t: 'ping' }); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => {
  console.log('联机服务器已启动: ws://127.0.0.1:' + PORT +
              '  （最多 ' + MAX_PLAYERS + ' 人/房间，端口可用 PORT 环境变量覆盖）');
});
