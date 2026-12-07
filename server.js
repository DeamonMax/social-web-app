const http = require('http');
const { WebSocketServer } = require('ws');
const net = require('net');
const dgram = require('dgram');

const UUID = '13eb3dc4-d050-48d9-90ef-a463516d1a4d';
const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html' });
  res.end('<html><body><h1>Welcome</h1><p>App is running.</p></body></html>');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  let headerSent = false;
  let tcpSocket = null;

  const earlyData = getEarlyData(req);

  ws.on('message', (data) => {
    if (tcpSocket) {
      tcpSocket.write(Buffer.from(data));
      return;
    }

    let buf = Buffer.from(data);
    if (earlyData && !headerSent) {
      buf = Buffer.concat([earlyData, buf]);
    }

    const result = parseVlessHeader(buf, UUID);
    if (result.hasError) {
      ws.close();
      return;
    }

    headerSent = true;
    const responseHeader = Buffer.from([result.version, 0]);
    const rawData = buf.slice(result.rawDataIndex);

    if (result.isUDP && result.portRemote === 53) {
      handleDNS(ws, responseHeader, rawData);
      return;
    }

    tcpSocket = net.createConnection(
      { host: result.addressRemote, port: result.portRemote },
      () => {
        tcpSocket.write(rawData);
      }
    );

    let first = true;
    tcpSocket.on('data', (chunk) => {
      if (ws.readyState !== 1) return;
      if (first) {
        ws.send(Buffer.concat([responseHeader, chunk]));
        first = false;
      } else {
        ws.send(chunk);
      }
    });

    tcpSocket.on('error', () => { ws.close(); });
    tcpSocket.on('close', () => { ws.close(); });
  });

  ws.on('close', () => {
    if (tcpSocket) tcpSocket.destroy();
  });

  ws.on('error', () => {
    if (tcpSocket) tcpSocket.destroy();
  });
});

function getEarlyData(req) {
  const proto = req.headers['sec-websocket-protocol'];
  if (!proto) return null;
  try {
    const str = proto.replace(/-/g, '+').replace(/_/g, '/');
    return Buffer.from(str, 'base64');
  } catch (e) {
    return null;
  }
}

function parseVlessHeader(buffer, userID) {
  if (buffer.length < 24) return { hasError: true };

  const version = buffer[0];
  const idBytes = buffer.slice(1, 17);
  const receivedID = byteToUUID(idBytes);
  if (receivedID !== userID.toLowerCase()) return { hasError: true };

  const optLength = buffer[17];
  const command = buffer[18 + optLength];

  let isUDP = false;
  if (command === 1) {}
  else if (command === 2) isUDP = true;
  else return { hasError: true };

  const portIndex = 18 + optLength + 1;
  const portRemote = buffer.readUInt16BE(portIndex);

  const addressIndex = portIndex + 2;
  const addressType = buffer[addressIndex];
  let addressLength = 0;
  let addressValueIndex = addressIndex + 1;
  let addressValue = '';

  switch (addressType) {
    case 1:
      addressLength = 4;
      addressValue = buffer.slice(addressValueIndex, addressValueIndex + 4).join('.');
      break;
    case 2:
      addressLength = buffer[addressValueIndex];
      addressValueIndex += 1;
      addressValue = buffer.slice(addressValueIndex, addressValueIndex + addressLength).toString();
      break;
    case 3:
      addressLength = 16;
      const ipv6 = [];
      for (let i = 0; i < 8; i++) {
        ipv6.push(buffer.readUInt16BE(addressValueIndex + i * 2).toString(16));
      }
      addressValue = ipv6.join(':');
      break;
    default:
      return { hasError: true };
  }

  return {
    hasError: false,
    version,
    addressRemote: addressValue,
    portRemote,
    rawDataIndex: addressValueIndex + addressLength,
    isUDP
  };
}

function byteToUUID(bytes) {
  const hex = [];
  for (let i = 0; i < 16; i++) {
    hex.push(bytes[i].toString(16).padStart(2, '0'));
  }
  return (
    hex.slice(0, 4).join('') + '-' +
    hex.slice(4, 6).join('') + '-' +
    hex.slice(6, 8).join('') + '-' +
    hex.slice(8, 10).join('') + '-' +
    hex.slice(10, 16).join('')
  );
}

function handleDNS(ws, responseHeader, rawData) {
  for (let i = 0; i < rawData.length; ) {
    const len = rawData.readUInt16BE(i);
    const dnsQuery = rawData.slice(i + 2, i + 2 + len);
    i += 2 + len;

    const client = dgram.createSocket('udp4');
    client.send(dnsQuery, 53, '1.1.1.1', (err) => {
      if (err) { client.close(); return; }
    });
    client.on('message', (msg) => {
      if (ws.readyState !== 1) { client.close(); return; }
      const sizeBuffer = Buffer.alloc(2);
      sizeBuffer.writeUInt16BE(msg.length);
      ws.send(Buffer.concat([responseHeader, sizeBuffer, msg]));
      responseHeader = Buffer.alloc(0);
      client.close();
    });
    client.on('error', () => { client.close(); });
  }
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('Server running on port ' + PORT);
});
