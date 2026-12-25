# @waelio/sockets

[![CI](https://github.com/waelio/Sockets/actions/workflows/ci.yml/badge.svg)](https://github.com/waelio/Sockets/actions/workflows/ci.yml)
[![npm version](https://img.shields.io/npm/v/@waelio/sockets.svg)](https://www.npmjs.com/package/@waelio/sockets)
[![license](https://img.shields.io/npm/l/@waelio/sockets.svg)](./LICENSE)
[![zero dependencies](https://img.shields.io/badge/dependencies-0-brightgreen.svg)](./package.json)

Lightweight, zero-dependency, typed native **WebSocket client** for browsers and Node.js — with outbound message queueing, exponential backoff reconnect, heartbeat dead-connection detection, and typed event routing.

## Features

- **Zero runtime dependencies** — built on native `WebSocket`, with optional custom `WebSocket` injection (e.g. `ws` on Node < 22)
- **Outbound message queue** — calling `send()` while connecting or reconnecting queues messages and flushes them in order on open
- **Resilient auto-reconnect** — exponential backoff with configurable cap (`maxRetryDelay`), jitter, and clean-close handling
- **Heartbeat with dead-socket detection** — sends periodic pings and closes stale connections if no server response arrives before `heartbeatTimeout`
- **Type-safe event routing** — generic `WaelioSocket<Events>` map, wildcard (`'*'`), `once()`, `subscribe()` unsubscribe helpers, and raw/binary frame listeners
- **Dual ESM & CommonJS** — ships both ESM and CJS builds with full TypeScript declarations

## Install

```bash
npm install @waelio/sockets
```

## Quick Start

```ts
import { createSocket } from '@waelio/sockets';

const ws = createSocket('wss://your-server.com/ws');

ws.on('chat:message', (msg) => console.log(msg));
ws.on('*', (msg) => console.log('any message:', msg));

// Safe to call immediately — queued until the connection opens
ws.send({ type: 'chat:message', text: 'Hello!', author: 'waelio' });
```

## Typed Event Map

```ts
import { createSocket } from '@waelio/sockets';

interface ChatEvents {
  'chat:message': { type: 'chat:message'; text: string; author: string };
  'user:joined': { type: 'user:joined'; userId: string };
}

const ws = createSocket<ChatEvents>('wss://your-server.com/ws');

// `msg` is automatically inferred as `{ type: 'chat:message'; text: string; author: string }`
const unsubscribe = ws.subscribe('chat:message', (msg) => {
  console.log(`${msg.author}: ${msg.text}`);
});

ws.once('user:joined', (msg) => {
  console.log('First user joined:', msg.userId);
});

// Later
unsubscribe();
```

## Configuration

```ts
import { WaelioSocket } from '@waelio/sockets';

const ws = new WaelioSocket('wss://your-server.com/ws', {
  reconnect: true,             // auto-reconnect on close (default: true)
  reconnectOnCleanClose: true, // also reconnect on server-initiated clean close (default: true)
  maxRetries: 5,               // max reconnect attempts, or Infinity (default: 5)
  retryDelay: 1000,            // base backoff delay in ms (default: 1000)
  maxRetryDelay: 30_000,       // maximum backoff delay in ms (default: 30000)
  jitter: 0.2,                 // random backoff jitter factor 0..1 (default: 0.2)
  heartbeatInterval: 15_000,   // send ping every N ms, 0 = disabled (default: 0)
  heartbeatTimeout: 5000,      // close & reconnect if silent for N ms (default: 5000)
  heartbeatMessage: () => ({ type: 'ping', ts: Date.now() }),
  queueMessages: true,         // queue sends while disconnected (default: true)
  maxQueueSize: 100,           // max queued messages, 0 = unlimited (default: 100)
  protocols: undefined,        // optional WebSocket subprotocol(s)
  debug: false,                // verbose console logging (default: false)
});

ws.onOpen(() => console.log('connected'));
ws.onClose((ev) => console.log('closed', ev.code, ev.reason));
ws.onError((ev) => console.error('error', ev));
ws.onReconnect(({ attempt, delay }) => console.log(`retry #${attempt} in ${delay}ms`));
ws.onReconnectFailed(() => console.warn('gave up reconnecting'));
ws.onRaw((data) => console.log('raw frame:', data));

ws.connect();
```

## Platform Support

`@waelio/sockets` has zero Node/DOM runtime or type dependencies and works across JavaScript runtimes and operating systems:

| Platform | Support | Notes |
| --- | --- | --- |
| Browsers & Web Workers | Native | Uses `globalThis.WebSocket` |
| Node.js 22+ | Native | Uses built-in global `WebSocket` (ESM & CJS) |
| Node.js 18 / 20 | Supported | Pass `ws` via `options.WebSocket` |
| Deno | Native | `import { createSocket } from 'npm:@waelio/sockets'` |
| Bun | Native | Built-in `WebSocket` (ESM & CJS) |
| Cloudflare Workers / Edge | Native | Zero Node built-ins, self-contained `.d.ts` (no `DOM` lib needed) |
| React Native / Expo / Electron | Native | Uses built-in `WebSocket` |
| Dev / Build OS | Linux, macOS, Windows | Cross-platform build & test scripts |

### Node.js < 22 Example

```ts
import WebSocket from 'ws';
import { createSocket } from '@waelio/sockets';

const ws = createSocket('wss://your-server.com/ws', { WebSocket });
```

## API Reference

| Method / Property | Description |
| --- | --- |
| `connect()` | Opens (or re-opens after `disconnect()`) the WebSocket connection |
| `disconnect(code?, reason?)` | Manually closes the connection, clears the queue, and stops auto-reconnect |
| `send(payload)` | Serializes JSON and sends (or queues while disconnected) |
| `sendRaw(data)` | Sends a raw string or binary payload (`ArrayBuffer`, `Blob`, `TypedArray`) |
| `clearQueue()` | Empties the outbound message queue |
| `on(type, handler)` | Registers a listener for a message `type` or `'*'` (chainable) |
| `once(type, handler)` | Registers a one-time listener (chainable) |
| `subscribe(type, handler)` | Registers a listener and returns an `() => void` unsubscribe function |
| `off(type, handler)` | Removes a listener registered with `on`, `once`, or `subscribe` |
| `onRaw(handler)` / `offRaw(handler)` | Listen/unlisten to all raw incoming payloads (including binary/non-JSON) |
| `onOpen` / `offOpen` | Connection opened lifecycle hooks |
| `onClose` / `offClose` | Connection closed lifecycle hooks |
| `onError` / `offError` | Error lifecycle hooks |
| `onReconnect` / `offReconnect` | Fired when a reconnect attempt is scheduled |
| `onReconnectFailed` / `offReconnectFailed` | Fired when `maxRetries` is exhausted |
| `removeAllListeners(type?)` | Removes listeners for one `type`, or all listeners if omitted |
| `isConnected` | `boolean` — true when `readyState === ReadyState.OPEN` |
| `readyState` | Current numeric WebSocket state (`ReadyState.CONNECTING/OPEN/CLOSING/CLOSED`) |
| `queueSize` | Number of queued outbound messages waiting to flush |
| `retryCount` | Number of reconnect attempts since last open |

## License

MIT © [Wael Wahbeh](https://waelio.com)
