// Render WebSocket TCP Tunnel Server
// Receives WS connections, reads destination, opens TCP, relays data

const http = require('http');
const net = require('net');
const url = require('url');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const PATH = process.env.WS_PATH || '/tunnel';

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
    return;
  }
  res.writeHead(404);
  res.end('not found');
});

const wss = new WebSocketServer({ server, path: PATH });

wss.on('connection', (ws) => {
  let targetSocket = null;
  let handshakeDone = false;
  let pendingBuffers = [];

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);

    if (!handshakeDone) {
      // Parse destination: [2 bytes: port (BE)] [1 byte: addrLen] [N bytes: addr]
      if (buf.length < 3) return;

      const port = buf.readUInt16BE(0);
      const addrLen = buf[2];
      if (buf.length < 3 + addrLen) return;

      const addr = buf.slice(3, 3 + addrLen).toString();
      const remaining = buf.slice(3 + addrLen);

      targetSocket = new net.Socket();
      targetSocket.setTimeout(30000);

      targetSocket.connect(port, addr, () => {
        handshakeDone = true;
        // Send remaining data from first message
        if (remaining.length > 0) {
          targetSocket.write(remaining);
        }
        // Flush pending
        pendingBuffers.forEach(b => targetSocket.write(b));
        pendingBuffers = [];
      });

      targetSocket.on('data', (remoteData) => {
        if (ws.readyState === 1) {
          ws.send(remoteData);
        }
      });

      targetSocket.on('close', () => {
        if (ws.readyState === 1) ws.close();
      });

      targetSocket.on('error', (err) => {
        if (ws.readyState === 1) {
          ws.send(Buffer.concat([
            Buffer.from([0xff, 0xff, 0xff, 0xff]), // error signal
            Buffer.from(err.message)
          ]));
        }
      });

      targetSocket.on('timeout', () => {
        targetSocket.destroy();
      });

      return;
    }

    // Relay data to target
    if (targetSocket && !targetSocket.destroyed) {
      if (buf.length === 4 && buf.readUInt32BE(0) === 0xffffffff) {
        // Close signal
        targetSocket.end();
      } else {
        targetSocket.write(buf);
      }
    } else {
      pendingBuffers.push(buf);
    }
  });

  ws.on('close', () => {
    if (targetSocket) targetSocket.destroy();
  });

  ws.on('error', () => {
    if (targetSocket) targetSocket.destroy();
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Tunnel server on :${PORT}`);
  console.log(`Path: ${PATH}`);
});
