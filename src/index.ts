// ─── Constants ────────────────────────────────────────────────────────────────

export const ReadyState = {
  CONNECTING: 0,
  OPEN: 1,
  CLOSING: 2,
  CLOSED: 3,
} as const;

export type ReadyStateValue = (typeof ReadyState)[keyof typeof ReadyState];

// ─── Types ────────────────────────────────────────────────────────────────────

export type WsMessageType = string;

export interface WsMessage<TType extends string = WsMessageType> {
  type: TType;
  [key: string]: unknown;
}

export type WsEventMap = Record<string, WsMessage>;

export type WsHandler<T = WsMessage> = (msg: T) => void;

export interface WsBlobLike {
  readonly size: number;
  readonly type: string;
}

export type WsRawData =
  | string
  | ArrayBufferLike
  | ArrayBufferView
  | WsBlobLike;

export type WsRawHandler = (data: unknown) => void;
export type Unsubscribe = () => void;

export interface WsCloseEvent {
  readonly code: number;
  readonly reason: string;
  readonly wasClean: boolean;
}

export interface WsErrorEvent {
  readonly type?: string;
  readonly message?: string;
  readonly error?: unknown;
}

export interface WsReconnectInfo {
  attempt: number;
  delay: number;
  maxRetries: number;
}

export interface WebSocketLike {
  readonly readyState: number;
  onopen: ((ev: any) => void) | null;
  onmessage: ((ev: any) => void) | null;
  onerror: ((ev: any) => void) | null;
  onclose: ((ev: any) => void) | null;
  send(data: WsRawData): void;
  close(code?: number, reason?: string): void;
}

export interface WebSocketConstructor {
  new (url: string, protocols?: string | string[]): WebSocketLike;
}

export interface WaelioSocketOptions {
  /** Automatically reconnect when the connection closes unexpectedly. Default: true */
  reconnect?: boolean;
  /** Reconnect even when the server closes with a clean close frame (e.g. 1000/1001). Default: true */
  reconnectOnCleanClose?: boolean;
  /** Max reconnect attempts (use `Infinity` for unlimited). Default: 5 */
  maxRetries?: number;
  /** Base delay between reconnect attempts in ms. Default: 1000 */
  retryDelay?: number;
  /** Maximum backoff delay in ms. Default: 30000 */
  maxRetryDelay?: number;
  /** Random jitter factor (0 to 1) applied to reconnect backoff. Default: 0.2 */
  jitter?: number;
  /** Heartbeat ping interval in ms (0 = disabled). Default: 0 */
  heartbeatInterval?: number;
  /** Time in ms to wait for any server response after a heartbeat before reconnecting (0 = disabled). Default: 5000 */
  heartbeatTimeout?: number;
  /** Payload (or factory) sent on each heartbeat tick. Default: `{ type: 'ping', ts: Date.now() }` */
  heartbeatMessage?: WsMessage | (() => WsMessage);
  /** Queue outbound messages while connecting/reconnecting and flush on open. Default: true */
  queueMessages?: boolean;
  /** Maximum number of queued outbound messages (0 = unlimited). Default: 100 */
  maxQueueSize?: number;
  /** Optional WebSocket subprotocol(s) passed to `new WebSocket(url, protocols)`. */
  protocols?: string | string[];
  /** Custom WebSocket constructor (useful for Node < 22 with `ws` or testing). */
  WebSocket?: WebSocketConstructor;
  /** Enable verbose console logging. Default: false */
  debug?: boolean;
}

interface ResolvedOptions {
  reconnect: boolean;
  reconnectOnCleanClose: boolean;
  maxRetries: number;
  retryDelay: number;
  maxRetryDelay: number;
  jitter: number;
  heartbeatInterval: number;
  heartbeatTimeout: number;
  heartbeatMessage: WsMessage | (() => WsMessage);
  queueMessages: boolean;
  maxQueueSize: number;
  protocols?: string | string[];
  WebSocket?: WebSocketConstructor;
  debug: boolean;
}

// ─── WaelioSocket ─────────────────────────────────────────────────────────────

/**
 * A lightweight, typed native WebSocket client with outbound queueing,
 * exponential backoff reconnect, heartbeat dead-connection detection,
 * and typed event routing.
 *
 * @example
 * ```ts
 * import { WaelioSocket } from '@waelio/sockets';
 *
 * interface Events {
 *   'chat:message': { type: 'chat:message'; text: string; author: string };
 * }
 *
 * const ws = new WaelioSocket<Events>('wss://example.com/ws');
 *
 * ws.on('chat:message', (msg) => console.log(msg.text));
 * ws.connect();
 * ws.send({ type: 'chat:message', text: 'Hello!', author: 'waelio' });
 * ```
 */
export class WaelioSocket<TEvents extends WsEventMap = WsEventMap> {
  private readonly url: string;
  private readonly options: ResolvedOptions;

  private ws: WebSocketLike | null = null;
  private handlers = new Map<string, Map<WsHandler, boolean>>();
  private rawHandlers = new Set<WsRawHandler>();
  private openHandlers = new Set<() => void>();
  private closeHandlers = new Set<(ev: WsCloseEvent) => void>();
  private errorHandlers = new Set<(ev: WsErrorEvent) => void>();
  private reconnectHandlers = new Set<(info: WsReconnectInfo) => void>();
  private reconnectFailedHandlers = new Set<() => void>();

  private messageQueue: WsRawData[] = [];
  private retries = 0;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimeoutTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private manualClose = false;

  constructor(url: string, options: WaelioSocketOptions = {}) {
    this.url = url;
    this.options = {
      reconnect: options.reconnect ?? true,
      reconnectOnCleanClose: options.reconnectOnCleanClose ?? true,
      maxRetries: options.maxRetries ?? 5,
      retryDelay: options.retryDelay ?? 1000,
      maxRetryDelay: options.maxRetryDelay ?? 30_000,
      jitter: Math.min(1, Math.max(0, options.jitter ?? 0.2)),
      heartbeatInterval: options.heartbeatInterval ?? 0,
      heartbeatTimeout: options.heartbeatTimeout ?? 5000,
      heartbeatMessage:
        options.heartbeatMessage ?? (() => ({ type: 'ping', ts: Date.now() })),
      queueMessages: options.queueMessages ?? true,
      maxQueueSize: options.maxQueueSize ?? 100,
      protocols: options.protocols,
      WebSocket: options.WebSocket,
      debug: options.debug ?? false,
    };
  }

  // ── Connection ─────────────────────────────────────────────────────────────

  connect(): this {
    this.manualClose = false;
    this._cancelReconnect();

    if (
      this.ws &&
      (this.ws.readyState === ReadyState.OPEN ||
        this.ws.readyState === ReadyState.CONNECTING)
    ) {
      return this;
    }

    if (this.ws) {
      this._detachSocket(this.ws);
      this.ws = null;
    }

    const WsCtor = this._resolveWebSocketConstructor();
    const socket =
      this.options.protocols !== undefined
        ? new WsCtor(this.url, this.options.protocols)
        : new WsCtor(this.url);

    this.ws = socket;

    socket.onopen = (): void => {
      if (this.ws !== socket) return;
      this.retries = 0;
      this._startHeartbeat();
      this._flushQueue();
      for (const fn of [...this.openHandlers]) fn();
    };

    socket.onmessage = (ev: { readonly data?: unknown }): void => {
      if (this.ws !== socket) return;
      this._clearHeartbeatTimeout();

      const data = ev?.data;
      for (const fn of [...this.rawHandlers]) {
        fn(data);
      }

      if (typeof data !== 'string') {
        return;
      }

      let parsed: unknown;
      try {
        parsed = JSON.parse(data);
      } catch {
        if (this.rawHandlers.size === 0 && this.options.debug) {
          console.warn('[WaelioSocket] non-JSON message received:', data);
        }
        return;
      }

      if (parsed === null || typeof parsed !== 'object') {
        return;
      }

      const msg = parsed as WsMessage;
      const type = String(msg.type ?? '');
      this._dispatch(type, msg);
      if (type !== '*') {
        this._dispatch('*', msg);
      }
    };

    socket.onerror = (ev: WsErrorEvent): void => {
      if (this.ws !== socket) return;
      for (const fn of [...this.errorHandlers]) fn(ev ?? {});
    };

    socket.onclose = (ev: Partial<WsCloseEvent> | undefined): void => {
      if (this.ws !== socket) return;
      this.ws = null;
      this._stopHeartbeat();

      const closeEvent: WsCloseEvent = {
        code: typeof ev?.code === 'number' ? ev.code : 1006,
        reason: typeof ev?.reason === 'string' ? ev.reason : '',
        wasClean: Boolean(ev?.wasClean),
      };

      for (const fn of [...this.closeHandlers]) fn(closeEvent);

      const shouldReconnect =
        !this.manualClose &&
        this.options.reconnect &&
        (this.options.reconnectOnCleanClose || !closeEvent.wasClean);

      if (shouldReconnect) {
        this._scheduleReconnect();
      }
    };

    return this;
  }

  disconnect(code = 1000, reason?: string): this {
    this.manualClose = true;
    this.retries = 0;
    this._stopHeartbeat();
    this._cancelReconnect();
    this.clearQueue();

    if (this.ws) {
      const socket = this.ws;
      this.ws = null;
      this._detachSocket(socket);
      if (
        socket.readyState === ReadyState.OPEN ||
        socket.readyState === ReadyState.CONNECTING
      ) {
        if (reason !== undefined) {
          socket.close(code, reason);
        } else {
          socket.close(code);
        }
      }
    }
    return this;
  }

  // ── Sending ────────────────────────────────────────────────────────────────

  send(payload: WsMessage | object): this {
    return this.sendRaw(JSON.stringify(payload));
  }

  /** Send raw text or binary data directly (queued while connecting if `queueMessages` is true). */
  sendRaw(data: WsRawData): this {
    if (this.ws?.readyState === ReadyState.OPEN) {
      this.ws.send(data);
    } else if (this.options.queueMessages) {
      this._enqueue(data);
    } else if (this.options.debug) {
      console.warn('[WaelioSocket] send() called while not connected');
    }
    return this;
  }

  /** Clear all queued outbound messages. */
  clearQueue(): this {
    this.messageQueue.length = 0;
    return this;
  }

  // ── Event Listeners ────────────────────────────────────────────────────────

  /** Listen for a specific message type (or `'*'` for all parsed JSON messages). */
  on<K extends keyof TEvents & string>(
    type: K,
    handler: WsHandler<TEvents[K]>
  ): this;
  on(type: '*', handler: WsHandler<TEvents[keyof TEvents]>): this;
  on<T extends WsMessage = WsMessage>(
    type: string,
    handler: WsHandler<T>
  ): this;
  on(type: string, handler: WsHandler<any>): this {
    if (!this.handlers.has(type)) {
      this.handlers.set(type, new Map());
    }
    this.handlers.get(type)!.set(handler as WsHandler, false);
    return this;
  }

  /** Listen for a single occurrence of a message type (or `'*'`). */
  once<K extends keyof TEvents & string>(
    type: K,
    handler: WsHandler<TEvents[K]>
  ): this;
  once(type: '*', handler: WsHandler<TEvents[keyof TEvents]>): this;
  once<T extends WsMessage = WsMessage>(
    type: string,
    handler: WsHandler<T>
  ): this;
  once(type: string, handler: WsHandler<any>): this {
    if (!this.handlers.has(type)) {
      this.handlers.set(type, new Map());
    }
    this.handlers.get(type)!.set(handler as WsHandler, true);
    return this;
  }

  /** Subscribe to a message type and receive an unsubscribe function. */
  subscribe<K extends keyof TEvents & string>(
    type: K,
    handler: WsHandler<TEvents[K]>
  ): Unsubscribe;
  subscribe(type: '*', handler: WsHandler<TEvents[keyof TEvents]>): Unsubscribe;
  subscribe<T extends WsMessage = WsMessage>(
    type: string,
    handler: WsHandler<T>
  ): Unsubscribe;
  subscribe(type: string, handler: WsHandler<any>): Unsubscribe {
    this.on(type, handler);
    return () => {
      this.off(type, handler);
    };
  }

  /** Remove a specific message-type listener (registered via `on`, `once`, or `subscribe`). */
  off<K extends keyof TEvents & string>(
    type: K,
    handler: WsHandler<TEvents[K]>
  ): this;
  off(type: '*', handler: WsHandler<TEvents[keyof TEvents]>): this;
  off<T extends WsMessage = WsMessage>(
    type: string,
    handler: WsHandler<T>
  ): this;
  off(type: string, handler: WsHandler<any>): this {
    const map = this.handlers.get(type);
    if (map) {
      map.delete(handler as WsHandler);
      if (map.size === 0) {
        this.handlers.delete(type);
      }
    }
    return this;
  }

  /** Listen to every raw incoming message payload (including binary or non-JSON frames). */
  onRaw(handler: WsRawHandler): this {
    this.rawHandlers.add(handler);
    return this;
  }

  /** Remove a raw message listener. */
  offRaw(handler: WsRawHandler): this {
    this.rawHandlers.delete(handler);
    return this;
  }

  /** Called once the WebSocket connection is open. */
  onOpen(handler: () => void): this {
    this.openHandlers.add(handler);
    return this;
  }

  /** Remove an open lifecycle listener. */
  offOpen(handler: () => void): this {
    this.openHandlers.delete(handler);
    return this;
  }

  /** Called when the WebSocket connection closes. */
  onClose(handler: (ev: WsCloseEvent) => void): this {
    this.closeHandlers.add(handler);
    return this;
  }

  /** Remove a close lifecycle listener. */
  offClose(handler: (ev: WsCloseEvent) => void): this {
    this.closeHandlers.delete(handler);
    return this;
  }

  /** Called when the WebSocket encounters an error. */
  onError(handler: (ev: WsErrorEvent) => void): this {
    this.errorHandlers.add(handler);
    return this;
  }

  /** Remove an error lifecycle listener. */
  offError(handler: (ev: WsErrorEvent) => void): this {
    this.errorHandlers.delete(handler);
    return this;
  }

  /** Called when a reconnect attempt is scheduled. */
  onReconnect(handler: (info: WsReconnectInfo) => void): this {
    this.reconnectHandlers.add(handler);
    return this;
  }

  /** Remove a reconnect listener. */
  offReconnect(handler: (info: WsReconnectInfo) => void): this {
    this.reconnectHandlers.delete(handler);
    return this;
  }

  /** Called when `maxRetries` is exhausted and automatic reconnection stops. */
  onReconnectFailed(handler: () => void): this {
    this.reconnectFailedHandlers.add(handler);
    return this;
  }

  /** Remove a reconnect-failed listener. */
  offReconnectFailed(handler: () => void): this {
    this.reconnectFailedHandlers.delete(handler);
    return this;
  }

  /** Remove all listeners for a specific message type, or all listeners if omitted. */
  removeAllListeners(type?: string): this {
    if (type !== undefined) {
      this.handlers.delete(type);
      return this;
    }
    this.handlers.clear();
    this.rawHandlers.clear();
    this.openHandlers.clear();
    this.closeHandlers.clear();
    this.errorHandlers.clear();
    this.reconnectHandlers.clear();
    this.reconnectFailedHandlers.clear();
    return this;
  }

  // ── State ──────────────────────────────────────────────────────────────────

  get readyState(): number {
    return this.ws?.readyState ?? ReadyState.CLOSED;
  }

  get isConnected(): boolean {
    return this.ws?.readyState === ReadyState.OPEN;
  }

  get queueSize(): number {
    return this.messageQueue.length;
  }

  get retryCount(): number {
    return this.retries;
  }

  // ── Internal ───────────────────────────────────────────────────────────────

  private _resolveWebSocketConstructor(): WebSocketConstructor {
    if (this.options.WebSocket) {
      return this.options.WebSocket;
    }
    const globalWs = (globalThis as { WebSocket?: WebSocketConstructor })
      .WebSocket;
    if (typeof globalWs === 'function') {
      return globalWs;
    }
    throw new Error(
      '[WaelioSocket] No global WebSocket implementation found. Pass a WebSocket constructor via options.WebSocket (e.g. from the "ws" package).'
    );
  }

  private _detachSocket(socket: WebSocketLike): void {
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = () => {};
    socket.onclose = null;
  }

  private _dispatch(type: string, msg: WsMessage): void {
    const map = this.handlers.get(type);
    if (!map) return;

    for (const [fn, isOnce] of [...map.entries()]) {
      if (isOnce) {
        map.delete(fn);
      }
      fn(msg);
    }

    if (map.size === 0) {
      this.handlers.delete(type);
    }
  }

  private _enqueue(data: WsRawData): void {
    if (
      this.options.maxQueueSize > 0 &&
      this.messageQueue.length >= this.options.maxQueueSize
    ) {
      this.messageQueue.shift();
      if (this.options.debug) {
        console.warn(
          `[WaelioSocket] queue full (${this.options.maxQueueSize}), dropped oldest message`
        );
      }
    }
    this.messageQueue.push(data);
  }

  private _flushQueue(): void {
    if (this.messageQueue.length === 0) return;
    while (
      this.messageQueue.length > 0 &&
      this.ws?.readyState === ReadyState.OPEN
    ) {
      const next = this.messageQueue.shift()!;
      this.ws.send(next);
    }
  }

  private _startHeartbeat(): void {
    if (!this.options.heartbeatInterval || this.options.heartbeatInterval <= 0) {
      return;
    }
    this._stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      if (this.ws?.readyState !== ReadyState.OPEN) return;

      const payload =
        typeof this.options.heartbeatMessage === 'function'
          ? this.options.heartbeatMessage()
          : this.options.heartbeatMessage;

      this.ws.send(JSON.stringify(payload));
      this._armHeartbeatTimeout();
    }, this.options.heartbeatInterval);
  }

  private _armHeartbeatTimeout(): void {
    if (!this.options.heartbeatTimeout || this.options.heartbeatTimeout <= 0) {
      return;
    }
    if (this.heartbeatTimeoutTimer !== null) return;

    this.heartbeatTimeoutTimer = setTimeout(() => {
      this.heartbeatTimeoutTimer = null;
      if (this.options.debug) {
        console.warn('[WaelioSocket] heartbeat timeout, closing stale socket');
      }
      if (this.ws && this.ws.readyState === ReadyState.OPEN) {
        this.ws.close(4000, 'Heartbeat timeout');
      }
    }, this.options.heartbeatTimeout);
  }

  private _clearHeartbeatTimeout(): void {
    if (this.heartbeatTimeoutTimer !== null) {
      clearTimeout(this.heartbeatTimeoutTimer);
      this.heartbeatTimeoutTimer = null;
    }
  }

  private _stopHeartbeat(): void {
    if (this.heartbeatTimer !== null) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this._clearHeartbeatTimeout();
  }

  private _computeBackoffDelay(attemptIndex: number): number {
    const exponential = this.options.retryDelay * Math.pow(2, attemptIndex);
    const capped = Math.min(exponential, this.options.maxRetryDelay);
    if (this.options.jitter <= 0) {
      return Math.round(capped);
    }
    const spread = capped * this.options.jitter;
    const jittered = capped + (Math.random() * 2 - 1) * spread;
    return Math.max(0, Math.round(jittered));
  }

  private _scheduleReconnect(): void {
    if (this.retries >= this.options.maxRetries) {
      if (this.options.debug) {
        console.warn('[WaelioSocket] max retries reached, giving up');
      }
      for (const fn of [...this.reconnectFailedHandlers]) fn();
      return;
    }

    const delay = this._computeBackoffDelay(this.retries);
    this.retries++;

    if (this.options.debug) {
      console.log(
        `[WaelioSocket] reconnecting in ${delay}ms (attempt ${this.retries})`
      );
    }

    const info: WsReconnectInfo = {
      attempt: this.retries,
      delay,
      maxRetries: this.options.maxRetries,
    };
    for (const fn of [...this.reconnectHandlers]) fn(info);

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.manualClose) {
        this.connect();
      }
    }, delay);
  }

  private _cancelReconnect(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}

// ─── Factory ──────────────────────────────────────────────────────────────────

/**
 * Convenience factory — creates and immediately connects a WaelioSocket.
 *
 * @example
 * ```ts
 * import { createSocket } from '@waelio/sockets';
 * const ws = createSocket('wss://example.com/ws');
 * ws.on('chat:message', console.log);
 * ws.send({ type: 'chat:message', text: 'Hello!' }); // queued until open
 * ```
 */
export function createSocket<TEvents extends WsEventMap = WsEventMap>(
  url: string,
  options?: WaelioSocketOptions
): WaelioSocket<TEvents> {
  return new WaelioSocket<TEvents>(url, options).connect();
}
