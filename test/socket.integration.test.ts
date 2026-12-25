import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket as WsClient, WebSocketServer } from 'ws';
import {
  WaelioSocket,
  createSocket,
  type WebSocketConstructor,
} from '../src/index.js';

function createTestServer(): Promise<{
  server: WebSocketServer;
  url: string;
}> {
  return new Promise((resolve) => {
    const server = new WebSocketServer({ port: 0 });
    server.on('listening', () => {
      const addr = server.address();
      if (typeof addr === 'object' && addr) {
        resolve({ server, url: `ws://127.0.0.1:${addr.port}` });
      }
    });
  });
}

describe('WaelioSocket (integration)', () => {
  const servers: WebSocketServer[] = [];
  const sockets: WaelioSocket[] = [];

  afterEach(async () => {
    for (const s of sockets.splice(0)) {
      s.disconnect();
    }
    await Promise.all(
      servers.splice(0).map(
        (srv) =>
          new Promise<void>((resolve) => {
            for (const client of srv.clients) {
              client.terminate();
            }
            srv.close(() => resolve());
          })
      )
    );
  });

  it('delivers queued messages from createSocket().send() against a live server', async () => {
    const { server, url } = await createTestServer();
    servers.push(server);

    server.on('connection', (conn) => {
      conn.on('message', (data) => {
        const msg = JSON.parse(data.toString());
        conn.send(JSON.stringify({ type: 'echo', original: msg }));
      });
    });

    const opts =
      typeof globalThis.WebSocket === 'function'
        ? undefined
        : { WebSocket: WsClient as unknown as WebSocketConstructor };

    const client = createSocket(url, opts);
    sockets.push(client);

    const received = new Promise<any>((resolve) => {
      client.once('echo', resolve);
    });

    // Sent immediately while socket is still CONNECTING (README Quick Start pattern)
    client.send({ type: 'chat:message', text: 'Hello real server!' });

    const reply = await received;
    expect(reply).toEqual({
      type: 'echo',
      original: { type: 'chat:message', text: 'Hello real server!' },
    });
  });

  it('auto-reconnects after server-initiated close and flushes queued messages', async () => {
    const { server, url } = await createTestServer();
    servers.push(server);

    let connectionCount = 0;
    server.on('connection', (conn) => {
      connectionCount++;
      if (connectionCount === 1) {
        // Simulate server restart closing first connection cleanly
        setTimeout(() => conn.close(1001, 'Restarting'), 20);
      } else {
        conn.on('message', (data) => {
          const msg = JSON.parse(data.toString());
          conn.send(JSON.stringify({ type: 'ack', text: msg.text }));
        });
      }
    });

    const client = createSocket(url, {
      WebSocket: WsClient as unknown as WebSocketConstructor,
      retryDelay: 30,
      jitter: 0,
    });
    sockets.push(client);

    const ackPromise = new Promise<any>((resolve) => {
      client.once('ack', resolve);
    });

    await new Promise<void>((resolve) => {
      client.onClose(() => {
        // Queue message during reconnect window
        client.send({ type: 'after:reconnect', text: 'survived' });
        resolve();
      });
    });

    const ack = await ackPromise;
    expect(connectionCount).toBe(2);
    expect(ack).toEqual({ type: 'ack', text: 'survived' });
  });

  it('reconnects manually after disconnect() against a live server', async () => {
    const { server, url } = await createTestServer();
    servers.push(server);

    let connections = 0;
    server.on('connection', (conn) => {
      connections++;
      conn.send(JSON.stringify({ type: 'welcome', n: connections }));
    });

    const opts =
      typeof globalThis.WebSocket === 'function'
        ? undefined
        : { WebSocket: WsClient as unknown as WebSocketConstructor };

    const client = new WaelioSocket(url, opts);
    sockets.push(client);

    const firstWelcome = new Promise<any>((resolve) =>
      client.once('welcome', resolve)
    );
    client.connect();
    expect(await firstWelcome).toEqual({ type: 'welcome', n: 1 });

    client.disconnect();
    expect(client.isConnected).toBe(false);

    const secondWelcome = new Promise<any>((resolve) =>
      client.once('welcome', resolve)
    );
    client.connect();
    expect(await secondWelcome).toEqual({ type: 'welcome', n: 2 });
  });
});
