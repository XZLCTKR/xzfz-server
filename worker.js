/* 守护村庄 · Cloudflare Workers 房间服务器（免费、无需绑卡、无需域名）
 *
 * 一个房间最多 4 人：1 房主 + 3 队友。协议与 net/server.js 完全一致。
 * 部署：见同目录 README
 *
 * 客户端填的地址就是本 Worker 的域名，例如：
 *   wss://xzfz-rooms.你的子域.workers.dev
 * （游戏会自动连到 "/"，不用加路径）
 */

const MAX_PLAYERS = 4;          /* 房主 + 3 队友 */

export class Hub {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.rooms = new Map();     /* code -> { host, clients: Map(ws -> id), nextId } */
    this.metas = new WeakMap(); /* ws -> { room, role, id } */
  }

  /* 普通 HTTP 请求：给个状态页，方便你确认服务活着 */
  async fetch(request) {
    const url = new URL(request.url);
    const upgrade = request.headers.get('Upgrade') || '';
    if (upgrade.toLowerCase() !== 'websocket') {
      const detail = [...this.rooms.entries()]
        .map(([c, r]) => c + ':' + (1 + r.clients.size) + '/' + MAX_PLAYERS).join(' ');
      return new Response(
        '守护村庄联机房间服务器运行中 · rooms=' + this.rooms.size + (detail ? '\n' + detail : '') + '\n',
        { headers: { 'content-type': 'text/plain; charset=utf-8' } }
      );
    }
    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();
    this.attach(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  attach(ws) {
    this.metas.set(ws, { room: null, role: null, id: null });
    ws.addEventListener('message', ev => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch (e) { return; }
      this.onMessage(ws, msg);
    });
    ws.addEventListener('close', () => this.cleanup(ws));
    ws.addEventListener('error', () => this.cleanup(ws));
  }

  send(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
  }

  broadcastClients(room, obj, skip) {
    for (const c of room.clients.keys()) if (c !== skip) this.send(c, obj);
  }

  onMessage(ws, msg) {
    const meta = this.metas.get(ws);
    if (!meta) return;

    if (msg.t === 'host') {
      if (meta.room) return;
      let code = String(msg.code || '');
      if (!/^\d{4}$/.test(code) || this.rooms.has(code)) {
        do { code = String(1000 + Math.floor(Math.random() * 9000)); } while (this.rooms.has(code));
      }
      this.rooms.set(code, { host: ws, clients: new Map(), nextId: 0 });
      meta.room = code; meta.role = 'host'; meta.id = 0;
      this.send(ws, { t: 'hosted', code, id: 0 });
      return;
    }

    if (msg.t === 'join') {
      const code = String(msg.code || '');
      const room = this.rooms.get(code);
      if (!room) { this.send(ws, { t: 'err', msg: '房间不存在' }); return; }
      if (1 + room.clients.size >= MAX_PLAYERS) {
        this.send(ws, { t: 'err', msg: '房间已满（最多 ' + MAX_PLAYERS + ' 人）' });
        return;
      }
      room.nextId += 1;
      meta.room = code; meta.role = 'client'; meta.id = room.nextId;
      room.clients.set(ws, meta.id);
      this.send(ws, { t: 'joined', code, id: meta.id, total: 1 + room.clients.size });
      this.send(room.host, { t: 'peerJoined', id: meta.id });
      this.broadcastClients(room, { t: 'peerJoined', id: meta.id }, ws);
      return;
    }

    if (msg.t === 'msg') {
      const room = this.rooms.get(meta.room);
      if (!room) return;
      if (meta.role === 'host') {
        this.broadcastClients(room, { t: 'peer', from: 0, d: msg.d });
      } else {
        this.send(room.host, { t: 'peer', from: meta.id, d: msg.d });
      }
      return;
    }

    if (msg.t === 'ping') this.send(ws, { t: 'pong' });
  }

  cleanup(ws) {
    const meta = this.metas.get(ws);
    if (!meta || !meta.room) { this.metas.delete(ws); return; }
    const room = this.rooms.get(meta.room);
    this.metas.delete(ws);
    if (!room) return;
    if (meta.role === 'host') {
      for (const c of room.clients.keys()) this.send(c, { t: 'peerLeft', id: 0 });
      this.rooms.delete(meta.room);
    } else {
      room.clients.delete(ws);
      this.send(room.host, { t: 'peerLeft', id: meta.id });
      this.broadcastClients(room, { t: 'peerLeft', id: meta.id }, ws);
    }
  }
}

export default {
  async fetch(request, env) {
    /* 所有连接进同一个 Hub（房间表都在里面）；小规模完全够用 */
    const id = env.HUB.idFromName('hub');
    return env.HUB.get(id).fetch(request);
  }
};
