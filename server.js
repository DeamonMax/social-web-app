const http = require('http');
const { WebSocketServer } = require('ws');
const net = require('net');
const dgram = require('dgram');

const APP_KEY = process.env.APP_KEY || '13eb3dc4-d050-48d9-90ef-a463516d1a4d';
const PORT = process.env.PORT || 8080;

const app = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html' });
  res.end('<!DOCTYPE html><html><head><title>NotifyHub</title></head><body><h1>NotifyHub</h1><p>Real-time notification service is running.</p><p>Status: Online</p></body></html>');
});

const broker = new WebSocketServer({ server: app });

broker.on('connection', (channel, req) => {
  let initialized = false;
  let upstream = null;
  const cached = decodeSubProtocol(req);

  channel.on('message', (payload) => {
    if (upstream) { upstream.write(Buffer.from(payload)); return; }

    let frame = Buffer.from(payload);
    if (cached && !initialized) { frame = Buffer.concat([cached, frame]); }

    const meta = readEnvelope(frame, APP_KEY);
    if (meta.err) { channel.close(); return; }

    initialized = true;
    const ack = Buffer.from([meta.rev, 0]);
    const body = frame.slice(meta.offset);

    if (meta.mode === 2 && meta.dstPort === 53) {
      resolveLookup(channel, ack, body);
      return;
    }

    upstream = net.createConnection({ host: meta.dstHost, port: meta.dstPort }, () => {
      upstream.write(body);
    });

    let initial = true;
    upstream.on('data', (chunk) => {
      if (channel.readyState !== 1) return;
      if (initial) { channel.send(Buffer.concat([ack, chunk])); initial = false; }
      else { channel.send(chunk); }
    });

    upstream.on('error', () => { channel.close(); });
    upstream.on('close', () => { channel.close(); });
  });

  channel.on('close', () => { if (upstream) upstream.destroy(); });
  channel.on('error', () => { if (upstream) upstream.destroy(); });
});

function decodeSubProtocol(req) {
  const sp = req.headers['sec-websocket-protocol'];
  if (!sp) return null;
  try { return Buffer.from(sp.replace(/-/g, '+').replace(/_/g, '/'), 'base64'); }
  catch (e) { return null; }
}

function readEnvelope(buf, key) {
  if (buf.length < 24) return { err: true };
  const rev = buf[0];
  const token = formatToken(buf.slice(1, 17));
  if (token !== key.toLowerCase()) return { err: true };

  const extra = buf[17];
  const mode = buf[18 + extra];
  if (mode !== 1 && mode !== 2) return { err: true };

  const pi = 18 + extra + 1;
  const dstPort = buf.readUInt16BE(pi);
  const ai = pi + 2;
  const atype = buf[ai];
  let alen = 0, avi = ai + 1, dstHost = '';

  if (atype === 1) {
    alen = 4;
    dstHost = buf.slice(avi, avi + 4).join('.');
  } else if (atype === 2) {
    alen = buf[avi]; avi += 1;
    dstHost = buf.slice(avi, avi + alen).toString();
  } else if (atype === 3) {
    alen = 16;
    const seg = [];
    for (let i = 0; i < 8; i++) seg.push(buf.readUInt16BE(avi + i * 2).toString(16));
    dstHost = seg.join(':');
  } else { return { err: true }; }

  return { err: false, rev, dstHost, dstPort, offset: avi + alen, mode };
}

function formatToken(b) {
  const h = [];
  for (let i = 0; i < 16; i++) h.push(b[i].toString(16).padStart(2, '0'));
  return h.slice(0, 4).join('') + '-' + h.slice(4, 6).join('') + '-' +
    h.slice(6, 8).join('') + '-' + h.slice(8, 10).join('') + '-' + h.slice(10).join('');
}

function resolveLookup(channel, ack, body) {
  for (let i = 0; i < body.length; ) {
    const len = body.readUInt16BE(i);
    const query = body.slice(i + 2, i + 2 + len);
    i += 2 + len;
    const sock = dgram.createSocket('udp4');
    sock.send(query, 53, '1.1.1.1', (e) => { if (e) sock.close(); });
    sock.on('message', (msg) => {
      if (channel.readyState !== 1) { sock.close(); return; }
      const sz = Buffer.alloc(2); sz.writeUInt16BE(msg.length);
      channel.send(Buffer.concat([ack, sz, msg]));
      ack = Buffer.alloc(0);
      sock.close();
    });
    sock.on('error', () => { sock.close(); });
  }
}

app.listen(PORT, '0.0.0.0', () => {
  console.log('NotifyHub service started on port ' + PORT);
});
