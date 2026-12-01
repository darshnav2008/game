'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const os = require('os');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '0.0.0.0';
const INDEX_PATH = path.join(__dirname, 'index.html');
const FALLBACK_PATH = path.join(__dirname, 'skybrawl_pc_arena_fighter.html');

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_WS_PAYLOAD = 256 * 1024;
const HOST_GRACE_MS = 20000;

let cachedHtml = { mtimeMs: 0, raw: null, gzip: null };

function loadIndexHtml() {
  const filePath = fs.existsSync(INDEX_PATH) ? INDEX_PATH : FALLBACK_PATH;
  const stat = fs.statSync(filePath);
  if (stat.mtimeMs !== cachedHtml.mtimeMs || !cachedHtml.raw) {
    const raw = fs.readFileSync(filePath);
    const gzip = zlib.gzipSync(raw, { level: 6 });
    cachedHtml = { mtimeMs: stat.mtimeMs, raw, gzip };
  }
  return cachedHtml;
}

/** Encode a single RFC 6455 WebSocket frame from server to client (unmasked). */
function wsEncodeFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let hdr;
  if (len < 126) {
    hdr = Buffer.allocUnsafe(2);
    hdr[0] = 0x80 | (opcode & 0x0f);
    hdr[1] = len;
  } else if (len < 65536) {
    hdr = Buffer.allocUnsafe(4);
    hdr[0] = 0x80 | (opcode & 0x0f);
    hdr[1] = 126;
    hdr.writeUInt16BE(len, 2);
  } else {
    hdr = Buffer.allocUnsafe(10);
    hdr[0] = 0x80 | (opcode & 0x0f);
    hdr[1] = 127;
    hdr.writeUInt32BE(0, 2);
    hdr.writeUInt32BE(len, 6);
  }
  return Buffer.concat([hdr, payloadBuf]);
}

function wsSend(ws, obj) {
  if (!ws || ws.destroyed || !ws.writable || ws._closed) return;
  try {
    const payload = Buffer.from(JSON.stringify(obj), 'utf8');
    ws.write(wsEncodeFrame(0x1, payload));
  } catch (_) {}
}

function wsSendControl(ws, opcode, payload = Buffer.alloc(0)) {
  if (!ws || ws.destroyed || !ws.writable || ws._closed) return;
  try {
    ws.write(wsEncodeFrame(opcode, payload));
  } catch (_) {}
}

/** Attach RFC 6455 frame parser to an upgraded TCP socket. */
function attachWsFrameParser(ws, onJson, onDisconnect) {
  let buf = Buffer.alloc(0);
  let fragChunks = [];
  let fragOpcode = 0;

  ws.on('data', chunk => {
    buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
    while (buf.length >= 2) {
      const b0 = buf[0];
      const b1 = buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;

      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (buf.length < 10) return;
        const hi = buf.readUInt32BE(2);
        const lo = buf.readUInt32BE(6);
        if (hi > 0 || lo > MAX_WS_PAYLOAD) {
          ws.destroy();
          return;
        }
        len = lo;
        offset = 10;
      }

      if (len > MAX_WS_PAYLOAD) {
        ws.destroy();
        return;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + len) return;

      let payload = buf.subarray(offset + maskLen, offset + maskLen + len);
      if (masked) {
        const mask = buf.subarray(offset, offset + 4);
        const unmasked = Buffer.allocUnsafe(len);
        for (let i = 0; i < len; i++) {
          unmasked[i] = payload[i] ^ mask[i & 3];
        }
        payload = unmasked;
      }
      buf = buf.subarray(offset + maskLen + len);

      if (opcode === 0x8) {
        ws._closed = true;
        wsSendControl(ws, 0x8);
        ws.end();
        onDisconnect();
        return;
      }
      if (opcode === 0x9) {
        wsSendControl(ws, 0xA, payload);
        continue;
      }
      if (opcode === 0xA) {
        ws._lastPong = Date.now();
        continue;
      }

      if (opcode === 0x1 || opcode === 0x2) {
        fragOpcode = opcode;
        fragChunks = [payload];
      } else if (opcode === 0x0) {
        fragChunks.push(payload);
      }

      if (fin && fragOpcode === 0x1 && fragChunks.length) {
        const text = Buffer.concat(fragChunks).toString('utf8');
        fragChunks = [];
        fragOpcode = 0;
        try {
          const msg = JSON.parse(text);
          if (msg && typeof msg === 'object') onJson(msg);
        } catch (_) {}
      } else if (fin) {
        fragChunks = [];
        fragOpcode = 0;
      }
    }
  });

  ws.on('close', onDisconnect);
  ws.on('error', onDisconnect);
}

/* ==================== WEBSOCKET ROOM RELAY ==================== */
const rooms = new Map(); // code -> { code, hostWs, hostGraceTimer, guests: Map<cid, ws> }
const wsClients = new Set();

function closeRoom(code, reason) {
  const room = rooms.get(code);
  if (!room) return;
  if (room.hostGraceTimer) {
    clearTimeout(room.hostGraceTimer);
    room.hostGraceTimer = null;
  }
  for (const gWs of room.guests.values()) {
    wsSend(gWs, { t: 'from_host', msg: { t: 'room_closed', reason: reason || 'Host closed the room.' } });
  }
  rooms.delete(code);
}

function handleRelayMessage(ws, data) {
  const t = data.t;
  const code = String(data.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 10);

  if (t === 'host_open' && code.length >= 4) {
    let room = rooms.get(code);
    if (room && room.hostWs && room.hostWs !== ws && !room.hostWs.destroyed) {
      wsSend(ws, { t: 'host_conflict', code });
      return;
    }
    if (!room) {
      room = { code, hostWs: ws, hostGraceTimer: null, guests: new Map() };
      rooms.set(code, room);
    } else {
      if (room.hostGraceTimer) {
        clearTimeout(room.hostGraceTimer);
        room.hostGraceTimer = null;
      }
      room.hostWs = ws;
    }
    ws._meta = { role: 'host', code };
    wsSend(ws, { t: 'host_ready', code });
    return;
  }

  if (t === 'host_close' && code) {
    const room = rooms.get(code);
    if (room && room.hostWs === ws) {
      closeRoom(code, 'Host closed the room.');
    }
    return;
  }

  if (t === 'guest_join' && code.length >= 4) {
    const cid = String(data.cid || '').slice(0, 32);
    if (!cid) return;
    const room = rooms.get(code);
    if (!room || (!room.hostWs && !room.hostGraceTimer)) {
      wsSend(ws, { t: 'err', code, msg: 'Room "' + code + '" not found on server.' });
      return;
    }
    room.guests.set(cid, ws);
    ws._meta = { role: 'guest', code, cid };
    wsSend(ws, { t: 'ws_paired', code, cid });
    if (room.hostWs) {
      wsSend(room.hostWs, { t: 'peer_open', cid });
    }
    return;
  }

  if (t === 'to_host' && code) {
    const room = rooms.get(code);
    const cid = String(data.cid || (ws._meta && ws._meta.cid) || '').slice(0, 32);
    if (room && room.hostWs && cid && data.msg) {
      wsSend(room.hostWs, { t: 'from_guest', cid, msg: data.msg });
    }
    return;
  }

  if (t === 'to_guest' && code) {
    const room = rooms.get(code);
    const cid = String(data.cid || '').slice(0, 32);
    if (room && room.hostWs === ws && cid && data.msg) {
      const gWs = room.guests.get(cid);
      if (gWs) wsSend(gWs, { t: 'from_host', msg: data.msg });
    }
    return;
  }

  if (t === 'broadcast' && code) {
    const room = rooms.get(code);
    if (room && room.hostWs === ws && data.msg) {
      const ex = data.excludeId || null;
      for (const [gCid, gWs] of room.guests.entries()) {
        if (ex && gCid === ex) continue;
        wsSend(gWs, { t: 'from_host', msg: data.msg });
      }
    }
  }
}

function handleWsDisconnect(ws) {
  if (ws._disconnected) return;
  ws._disconnected = true;
  ws._closed = true;
  wsClients.delete(ws);

  const meta = ws._meta;
  if (!meta) return;
  const room = rooms.get(meta.code);
  if (!room) return;

  if (meta.role === 'guest') {
    if (room.guests.get(meta.cid) === ws) {
      room.guests.delete(meta.cid);
      if (room.hostWs) {
        wsSend(room.hostWs, { t: 'peer_close', cid: meta.cid });
      }
    }
  } else if (meta.role === 'host') {
    if (room.hostWs === ws) {
      room.hostWs = null;
      if (room.hostGraceTimer) clearTimeout(room.hostGraceTimer);
      room.hostGraceTimer = setTimeout(() => {
        const cur = rooms.get(meta.code);
        if (cur && !cur.hostWs) {
          closeRoom(meta.code, 'Host disconnected.');
        }
      }, HOST_GRACE_MS);
    }
  }
}

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];

  if (urlPath === '/api/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify({ ok: true, mode: 'multiplayer-ws', ws: true, rooms: rooms.size }));
    return;
  }

  if (urlPath === '/' || urlPath === '/index.html' || urlPath === '/skybrawl_pc_arena_fighter.html') {
    try {
      const { raw, gzip } = loadIndexHtml();
      const acceptGzip = /\bgzip\b/i.test(req.headers['accept-encoding'] || '');
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-cache',
        ...(acceptGzip ? { 'Content-Encoding': 'gzip' } : {})
      });
      res.end(acceptGzip ? gzip : raw);
    } catch (err) {
      res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Failed to load game HTML: ' + err.message);
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

server.on('upgrade', (req, socket) => {
  const urlPath = (req.url || '/').split('?')[0];
  const upgrade = String(req.headers['upgrade'] || '').toLowerCase();
  const key = req.headers['sec-websocket-key'];
  if (urlPath !== '/ws' || upgrade !== 'websocket' || !key) {
    socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
    socket.destroy();
    return;
  }

  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);
  socket._lastPong = Date.now();
  wsClients.add(socket);

  attachWsFrameParser(
    socket,
    msg => handleRelayMessage(socket, msg),
    () => handleWsDisconnect(socket)
  );
});

const wsPingTimer = setInterval(() => {
  const now = Date.now();
  for (const ws of wsClients) {
    if (now - (ws._lastPong || now) > 65000) {
      try { ws.destroy(); } catch (_) {}
      handleWsDisconnect(ws);
      continue;
    }
    wsSendControl(ws, 0x9);
  }
}, 20000);
if (wsPingTimer.unref) wsPingTimer.unref();

if (require.main === module) {
  server.listen(PORT, HOST, () => {
    console.log(`\n⚔️  SKYBRAWL Web Game + WebSocket Relay running!`);
    console.log(`   Local: http://localhost:${PORT}`);
    const nets = os.networkInterfaces();
    for (const list of Object.values(nets)) {
      for (const net of list || []) {
        if (net.family === 'IPv4' && !net.internal) {
          console.log(`   LAN:   http://${net.address}:${PORT}`);
        }
      }
    }
    console.log('');
  });
}

module.exports = { server, rooms, closeRoom };
