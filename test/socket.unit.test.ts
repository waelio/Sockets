import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  ReadyState,
  WaelioSocket,
  createSocket,
  type WebSocketLike,
  type WsMessage,
  type WsRawData,
} from '../src/index.js';

class MockWebSocket implements WebSocketLike {
  static instances: MockWebSocket[] = [];

  readonly url: string;
  readonly protocols?: string | string[];
  readyState: number = ReadyState.CONNECTING;
  sent: WsRawData[] = [];
  closeArgs: Array<{ code?: number; reason?: string }> = [];

  onopen: ((ev: any) => void) | null = null;
  onmessage: ((ev: any) => void) | null = null;
  onerror: ((ev: any) => void) | null = null;
  onclose: ((ev: any) => void) | null = null;

  constructor(url: string, protocols?: string | string[]) {
    this.url = url;
    this.protocols = protocols;
    MockWebSocket.instances.push(this);
  }

  send(data: WsRawData): void {
    this.sent.push(data);
  }

  close(code = 1000, reason = ''): void {
    this.closeArgs.push({ code, reason });
    if (this.readyState === ReadyState.CLOSED) return;
    this.readyState = ReadyState.CLOSED;
    this.onclose?.({ code, reason, wasClean: code === 1000 });
  }

  // Test helpers
  simulateOpen(): void {
    this.readyState = ReadyState.OPEN;
    this.onopen?.({});
  }

  simulateMessage(data: unknown): void {
    this.onmessage?.({ data });
  }

  simulateError(err: unknown = new Error('boom')): void {
    this.onerror?.(err);
  }

  simulateClose(code = 1006, reason = '', wasClean = false): void {
    this.readyState = ReadyState.CLOSED;
    this.onclose?.({ code, reason, wasClean });
  }
}

describe('WaelioSocket (unit)', () => {
  beforeEach(() => {
    MockWebSocket.instances = [];
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('queues messages while connecting and flushes FIFO on open', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });

    ws.send({ type: 'first', n: 1 });
    ws.send({ type: 'second', n: 2 });

    expect(ws.isConnected).toBe(false);
    expect(ws.readyState).toBe(ReadyState.CONNECTING);
    expect(ws.queueSize).toBe(2);

    const mock = MockWebSocket.instances[0]!;
    expect(mock.sent).toEqual([]);

    mock.simulateOpen();

    expect(ws.isConnected).toBe(true);
    expect(ws.queueSize).toBe(0);
    expect(mock.sent).toEqual([
      JSON.stringify({ type: 'first', n: 1 }),
      JSON.stringify({ type: 'second', n: 2 }),
    ]);
  });

  it('respects queueMessages: false and maxQueueSize / clearQueue', () => {
    const noQueue = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      queueMessages: false,
    });
    noQueue.send({ type: 'dropped' });
    expect(noQueue.queueSize).toBe(0);
    MockWebSocket.instances[0]!.simulateOpen();
    expect(MockWebSocket.instances[0]!.sent).toEqual([]);

    const bounded = new WaelioSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      maxQueueSize: 2,
    });
    bounded.send({ type: 'a' }).send({ type: 'b' }).send({ type: 'c' });
    expect(bounded.queueSize).toBe(2);

    bounded.connect();
    MockWebSocket.instances[1]!.simulateOpen();
    expect(MockWebSocket.instances[1]!.sent).toEqual([
      JSON.stringify({ type: 'b' }),
      JSON.stringify({ type: 'c' }),
    ]);

    bounded.disconnect();
    bounded.send({ type: 'queued-again' });
    expect(bounded.queueSize).toBe(1);
    bounded.clearQueue();
    expect(bounded.queueSize).toBe(0);
  });

  it('allows reconnecting via connect() after disconnect()', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });
    const first = MockWebSocket.instances[0]!;
    first.simulateOpen();

    ws.disconnect(1000, 'bye');
    expect(first.closeArgs).toEqual([{ code: 1000, reason: 'bye' }]);
    expect(ws.isConnected).toBe(false);
    expect(ws.readyState).toBe(ReadyState.CLOSED);

    // Must not auto-reconnect after manual disconnect
    vi.advanceTimersByTime(10_000);
    expect(MockWebSocket.instances).toHaveLength(1);

    // Manual connect() should work cleanly
    ws.connect();
    expect(MockWebSocket.instances).toHaveLength(2);
    MockWebSocket.instances[1]!.simulateOpen();
    expect(ws.isConnected).toBe(true);
  });

  it('routes typed messages, wildcard listeners, once(), and subscribe()', () => {
    interface ChatEvents {
      'chat:message': { type: 'chat:message'; text: string };
      'user:joined': { type: 'user:joined'; id: number };
    }

    const ws = createSocket<ChatEvents>('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });
    const mock = MockWebSocket.instances[0]!;
    mock.simulateOpen();

    const receivedTexts: string[] = [];
    const wildTypes: string[] = [];
    const onceCalls: number[] = [];

    const unsub = ws.subscribe('chat:message', (msg) => {
      receivedTexts.push(msg.text);
    });
    ws.on('*', (msg) => {
      wildTypes.push(msg.type);
    });
    ws.once('user:joined', (msg) => {
      onceCalls.push(msg.id);
    });

    mock.simulateMessage(JSON.stringify({ type: 'chat:message', text: 'hi' }));
    mock.simulateMessage(JSON.stringify({ type: 'user:joined', id: 42 }));
    mock.simulateMessage(JSON.stringify({ type: 'user:joined', id: 99 }));

    unsub();
    mock.simulateMessage(
      JSON.stringify({ type: 'chat:message', text: 'after-unsub' })
    );

    expect(receivedTexts).toEqual(['hi']);
    expect(onceCalls).toEqual([42]);
    expect(wildTypes).toEqual([
      'chat:message',
      'user:joined',
      'user:joined',
      'chat:message',
    ]);
  });

  it('allows cancelling a once() listener with off()', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });
    const mock = MockWebSocket.instances[0]!;
    mock.simulateOpen();

    const fn = vi.fn();
    ws.once('ping', fn);
    ws.off('ping', fn);

    mock.simulateMessage(JSON.stringify({ type: 'ping' }));
    expect(fn).not.toHaveBeenCalled();
  });

  it('supports raw/binary messages and lifecycle listener removal', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      protocols: ['v1.chat'],
    });
    const mock = MockWebSocket.instances[0]!;
    expect(mock.protocols).toEqual(['v1.chat']);

    const onOpen = vi.fn();
    const onClose = vi.fn();
    const onError = vi.fn();
    const onRaw = vi.fn();

    ws.onOpen(onOpen).onClose(onClose).onError(onError).onRaw(onRaw);
    mock.simulateOpen();
    expect(onOpen).toHaveBeenCalledTimes(1);

    const bytes = new Uint8Array([1, 2, 3]).buffer;
    mock.simulateMessage(bytes);
    mock.simulateMessage('plain text frame');
    expect(onRaw).toHaveBeenNthCalledWith(1, bytes);
    expect(onRaw).toHaveBeenNthCalledWith(2, 'plain text frame');

    mock.simulateError();
    expect(onError).toHaveBeenCalledTimes(1);

    ws.offOpen(onOpen).offClose(onClose).offError(onError).offRaw(onRaw);
    mock.simulateMessage('ignored');
    mock.simulateError();
    mock.simulateClose(1000, '', true);

    expect(onRaw).toHaveBeenCalledTimes(2);
    expect(onError).toHaveBeenCalledTimes(1);
    expect(onClose).not.toHaveBeenCalled();
  });

  it('reconnects with capped exponential backoff and fires onReconnectFailed', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      reconnect: true,
      maxRetries: 3,
      retryDelay: 100,
      maxRetryDelay: 250,
      jitter: 0,
    });

    const attempts: Array<{ attempt: number; delay: number }> = [];
    const onFailed = vi.fn();
    ws.onReconnect((info) =>
      attempts.push({ attempt: info.attempt, delay: info.delay })
    );
    ws.onReconnectFailed(onFailed);

    // 1st close (even clean server close reconnects by default)
    MockWebSocket.instances[0]!.simulateClose(1001, 'Server restart', true);
    expect(attempts).toEqual([{ attempt: 1, delay: 100 }]);
    expect(ws.retryCount).toBe(1);

    vi.advanceTimersByTime(100);
    expect(MockWebSocket.instances).toHaveLength(2);
    MockWebSocket.instances[1]!.simulateClose(1006, '', false);
    expect(attempts[1]).toEqual({ attempt: 2, delay: 200 });

    vi.advanceTimersByTime(200);
    expect(MockWebSocket.instances).toHaveLength(3);
    MockWebSocket.instances[2]!.simulateClose(1006, '', false);
    // Capped at maxRetryDelay = 250 instead of 400
    expect(attempts[2]).toEqual({ attempt: 3, delay: 250 });

    vi.advanceTimersByTime(250);
    expect(MockWebSocket.instances).toHaveLength(4);
    MockWebSocket.instances[3]!.simulateClose(1006, '', false);

    expect(onFailed).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(10_000);
    expect(MockWebSocket.instances).toHaveLength(4);
  });

  it('respects reconnectOnCleanClose: false', () => {
    createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      reconnect: true,
      reconnectOnCleanClose: false,
      retryDelay: 50,
      jitter: 0,
    });

    MockWebSocket.instances[0]!.simulateClose(1000, 'Normal', true);
    vi.advanceTimersByTime(1000);
    expect(MockWebSocket.instances).toHaveLength(1);
  });

  it('detects dead connections via heartbeatTimeout and reconnects', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
      heartbeatInterval: 1000,
      heartbeatTimeout: 400,
      heartbeatMessage: { type: 'hb' },
      retryDelay: 200,
      jitter: 0,
    });

    const first = MockWebSocket.instances[0]!;
    first.simulateOpen();

    // Tick 1: server responds with pong -> stays connected
    vi.advanceTimersByTime(1000);
    expect(first.sent).toEqual([JSON.stringify({ type: 'hb' })]);
    vi.advanceTimersByTime(200);
    first.simulateMessage(JSON.stringify({ type: 'pong' }));
    vi.advanceTimersByTime(300);
    expect(ws.isConnected).toBe(true);

    // Tick 2: server goes silent -> closes after heartbeatTimeout (400ms)
    vi.advanceTimersByTime(500); // reaches t=2000 -> sends 2nd heartbeat
    expect(first.sent).toHaveLength(2);
    vi.advanceTimersByTime(400);

    expect(first.closeArgs).toEqual([
      { code: 4000, reason: 'Heartbeat timeout' },
    ]);
    expect(ws.isConnected).toBe(false);

    // Auto-reconnect kicks in after retryDelay
    vi.advanceTimersByTime(200);
    expect(MockWebSocket.instances).toHaveLength(2);
  });

  it('supports removeAllListeners(type) and removeAllListeners()', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });
    const mock = MockWebSocket.instances[0]!;
    mock.simulateOpen();

    const a = vi.fn();
    const b = vi.fn();
    ws.on('a', a).on('b', b);

    ws.removeAllListeners('a');
    mock.simulateMessage(JSON.stringify({ type: 'a' }));
    mock.simulateMessage(JSON.stringify({ type: 'b' }));
    expect(a).not.toHaveBeenCalled();
    expect(b).toHaveBeenCalledTimes(1);

    ws.removeAllListeners();
    mock.simulateMessage(JSON.stringify({ type: 'b' }));
    expect(b).toHaveBeenCalledTimes(1);
  });

  it('throws a helpful error when no WebSocket implementation exists', () => {
    const original = globalThis.WebSocket;
    vi.stubGlobal('WebSocket', undefined);
    try {
      expect(() => new WaelioSocket('wss://example.com/ws').connect()).toThrow(
        /No global WebSocket implementation found/
      );
    } finally {
      vi.stubGlobal('WebSocket', original);
    }
  });

  it('supports 1.0.0 untyped generic handler signature', () => {
    const ws = createSocket('wss://example.com/ws', {
      WebSocket: MockWebSocket,
    });
    const mock = MockWebSocket.instances[0]!;
    mock.simulateOpen();

    interface Custom extends WsMessage {
      type: 'custom';
      value: number;
    }

    let seen = 0;
    ws.on<Custom>('custom', (msg) => {
      seen = msg.value;
    });
    mock.simulateMessage(JSON.stringify({ type: 'custom', value: 7 }));
    expect(seen).toBe(7);
  });
});
