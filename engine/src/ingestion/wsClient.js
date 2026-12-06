// WebSocketClient + ReconnectManager.
// Chỉ nhận; KHÔNG gửi ACK hay bất kỳ bản tin nào (stream read-only).
import { EventEmitter } from "node:events";
import { backoffDelay } from "./backoff.js";

export class TrackWebSocketClient extends EventEmitter {
  /**
   * @param {object} opts
   * @param {string} opts.url
   * @param {object} opts.reconnect  { initialDelayMs, maxDelayMs, factor, jitter }
   * @param {number} opts.idleTimeoutMs
   * @param {typeof WebSocket} [opts.WebSocketImpl]
   */
  constructor({ url, reconnect, idleTimeoutMs, WebSocketImpl = globalThis.WebSocket }) {
    super();
    if (!WebSocketImpl) throw new Error("WebSocket không khả dụng – cần Node >= 22");
    this.url = url;
    this.reconnectOpts = reconnect;
    this.idleTimeoutMs = idleTimeoutMs;
    this.WebSocketImpl = WebSocketImpl;
    this.attempt = 0;
    this.socket = null;
    this.stopped = false;
    this.status = "idle"; // idle | connecting | open | reconnecting | stopped
    this.reconnectTimer = null;
    this.idleTimer = null;
  }

  start() {
    this.stopped = false;
    this.#connect();
  }

  stop() {
    this.stopped = true;
    clearTimeout(this.reconnectTimer);
    clearTimeout(this.idleTimer);
    this.#setStatus("stopped");
    if (this.socket && this.socket.readyState <= 1) this.socket.close(1000, "client stop");
  }

  #setStatus(s) {
    this.status = s;
    this.emit("status", s);
  }

  #connect() {
    this.#setStatus("connecting");
    let ws;
    try {
      ws = new this.WebSocketImpl(this.url);
    } catch (err) {
      this.emit("ws_error", err);
      this.#scheduleReconnect();
      return;
    }
    this.socket = ws;

    ws.onopen = () => {
      this.attempt = 0;
      this.#setStatus("open");
      this.#armIdle();
    };
    ws.onmessage = ({ data }) => {
      this.#armIdle();
      // Chỉ phát ra raw data; parse/lưu do tầng trên đảm nhiệm, tránh chặn luồng nhận.
      this.emit("message", data, Date.now());
    };
    ws.onerror = (e) => this.emit("ws_error", e?.error ?? new Error(e?.message ?? "WebSocket error"));
    ws.onclose = ({ code, reason }) => {
      clearTimeout(this.idleTimer);
      if (this.socket !== ws) return;
      this.socket = null;
      this.emit("closed", { code, reason });
      if (!this.stopped) this.#scheduleReconnect();
    };
  }

  #armIdle() {
    clearTimeout(this.idleTimer);
    if (!this.idleTimeoutMs) return;
    this.idleTimer = setTimeout(() => {
      this.emit("idle_timeout");
      this.socket?.close(4000, "idle timeout");
    }, this.idleTimeoutMs);
  }

  #scheduleReconnect() {
    const delay = backoffDelay(this.attempt++, this.reconnectOpts);
    this.#setStatus("reconnecting");
    this.emit("reconnect_scheduled", { attempt: this.attempt, delay });
    this.reconnectTimer = setTimeout(() => this.#connect(), delay);
  }
}
