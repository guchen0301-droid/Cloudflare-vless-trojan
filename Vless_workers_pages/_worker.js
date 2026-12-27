import { connect } from 'cloudflare:sockets';

let uuid = 'a7c9e2f4-3b1d-4e8a-9c5f-2d6b8a1e4f70';

function uuidBytes(u) {
  const s = u.split('-').join('');
  const o = new Uint8Array(16);
  for (let i = 0; i < 16; i++) o[i] = parseInt(s.slice(i * 2, i * 2 + 2), 16);
  return o;
}
function earlyData(s) {
  s = s.split('-').join('+').split('_').join('/');
  while (s.length % 4) s += '=';
  const b = atob(s);
  const o = new Uint8Array(b.length);
  for (let i = 0; i < b.length; i++) o[i] = b.charCodeAt(i);
  return o;
}
function concat(a, b) {
  const o = new Uint8Array(a.length + b.length);
  o.set(a); o.set(b, a.length);
  return o;
}
async function toBytes(d) {
  if (d instanceof ArrayBuffer) return new Uint8Array(d);
  if (ArrayBuffer.isView(d)) return new Uint8Array(d.buffer, d.byteOffset, d.byteLength);
  if (typeof Blob !== 'undefined' && d instanceof Blob) return new Uint8Array(await d.arrayBuffer());
  return new TextEncoder().encode(String(d));
}
function parseHeader(buf, ub) {
  if (buf.length < 18) return null;
  for (let i = 0; i < 16; i++) if (buf[1 + i] !== ub[i]) throw new Error('bad uuid');
  const version = buf[0];
  let off = 18 + buf[17];
  if (buf.length < off + 4) return null;
  const command = buf[off];
  const port = (buf[off + 1] << 8) | buf[off + 2];
  const type = buf[off + 3];
  off += 4;
  let host = '';
  if (type === 1) {
    if (buf.length < off + 4) return null;
    host = Array.from(buf.slice(off, off + 4)).join('.'); off += 4;
  } else if (type === 2) {
    if (buf.length < off + 1) return null;
    const len = buf[off];
    if (buf.length < off + 1 + len) return null;
    host = new TextDecoder().decode(buf.slice(off + 1, off + 1 + len)); off += 1 + len;
  } else if (type === 3) {
    if (buf.length < off + 16) return null;
    const p = [];
    for (let i = 0; i < 16; i += 2) p.push(((buf[off + i] << 8) | buf[off + i + 1]).toString(16));
    host = p.join(':'); off += 16;
  } else throw new Error('bad address type');
  return { version, command, port, host, payload: buf.slice(off) };
}
async function handle(ws, early, ub) {
  const readable = new ReadableStream({
    start(controller) {
      let closed = false;
      const enqueue = (v) => { if (!closed) { try { controller.enqueue(v); } catch (e) {} } };
      if (early) { try { enqueue(earlyData(early)); } catch (e) {} }
      ws.addEventListener('message', (e) => { toBytes(e.data).then(enqueue).catch(() => {}); });
      ws.addEventListener('close', () => { closed = true; try { controller.close(); } catch (e) {} });
      ws.addEventListener('error', () => { closed = true; try { controller.error(new Error('websocket error')); } catch (e) {} });
    }
  });
  const reader = readable.getReader();
  let buf = new Uint8Array(0);
  let header = null;
  while (!header) {
    const r = await reader.read();
    if (r.done) return;
    buf = concat(buf, r.value);
    header = parseHeader(buf, ub);
  }
  if (header.command !== 1) throw new Error('only tcp supported');
  const remote = connect({ hostname: header.host, port: header.port });
  const writer = remote.writable.getWriter();
  if (header.payload.length) await writer.write(header.payload);
  try { ws.send(new Uint8Array([header.version, 0])); } catch (e) {}
  const remoteToWs = (async () => {
    const r = remote.readable.getReader();
    try {
      while (true) {
        const chunk = await r.read();
        if (chunk.done) break;
        try { ws.send(chunk.value); } catch (e) { break; }
      }
    } catch (e) {}
    try { ws.close(); } catch (e) {}
  })();
  remoteToWs.catch(() => {});
  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      await writer.write(chunk.value);
    }
  } catch (e) {}
  try { await writer.close(); } catch (e) {}
  try { remote.close(); } catch (e) {}
  try { await remoteToWs; } catch (e) {}
}
export default {
  async fetch(request, env, ctx) {
    try {
      const u = env && env.uuid ? String(env.uuid) : uuid;
      const url = new URL(request.url);
      if (request.headers.get('Upgrade') !== 'websocket') {
        if (url.pathname === '/' + u) {
          const host = url.hostname;
          const link = 'vless://' + u + '@' + host + ':443?encryption=none&security=tls&sni=' + host + '&fp=chrome&type=ws&host=' + host + '&path=%2F#CF-Pages-VLESS';
          return new Response(link + '\n', { headers: { 'Content-Type': 'text/plain;charset=utf-8' } });
        }
        return new Response('Hello World!', { headers: { 'Content-Type': 'text/plain;charset=utf-8' } });
      }
      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      server.accept();
      try { server.binaryType = 'arraybuffer'; } catch (e) {}
      const early = request.headers.get('sec-websocket-protocol') || '';
      const task = handle(server, early, uuidBytes(u)).catch(() => { try { server.close(); } catch (e) {} });
      if (ctx && ctx.waitUntil) ctx.waitUntil(task);
      return new Response(null, { status: 101, webSocket: client });
    } catch (e) {
      return new Response('Hello World!', { headers: { 'Content-Type': 'text/plain;charset=utf-8' } });
    }
  }
};
