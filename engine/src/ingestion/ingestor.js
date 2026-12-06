// Ghép nối: WS client → parse/validate → lưu bền vững (SQLite, 1 transaction/frame)
// → đánh thức hàng đợi bền vững. Không giữ dữ liệu chưa lưu trong RAM.
import fs from "node:fs";
import path from "node:path";
import { EventEmitter } from "node:events";
import { TrackWebSocketClient } from "./wsClient.js";
import { parseMessage, validateEvent, MessageKind } from "./parser.js";
import { IngestRepository } from "../storage/ingestRepository.js";

export class Ingestor extends EventEmitter {
  /**
   * @param {object} config
   * @param {object} deps
   * @param {import("node:sqlite").DatabaseSync} deps.db
   * @param {import("../storage/eventJobQueue.js").EventJobQueue} [deps.jobQueue]
   * @param {typeof WebSocket} [deps.WebSocketImpl]
   */
  constructor(config, { db, jobQueue = null, WebSocketImpl } = {}) {
    super();
    this.config = config;
    this.repo = new IngestRepository(db);
    this.jobQueue = jobQueue;
    this.fallbackFile = path.join(config.dataDir, "fallback_frames.jsonl");
    this.connectionId = null;
    this.connectionInfo = null;
    this.stats = {
      frames: 0,
      events_new: 0,
      events_duplicate: 0,
      events_rejected: 0,
      errors_from_server: 0,
      invalid_frames: 0,
      sequence_gaps: 0,
      reconnects: 0,
      storage_failures: 0,
      last_frame_at: null,
    };
    this.client = new TrackWebSocketClient({
      url: config.wsUrl,
      reconnect: config.reconnect,
      idleTimeoutMs: config.idleTimeoutMs,
      WebSocketImpl,
    });
    this.client.on("message", (data, receivedAt) => this.handleFrame(data, receivedAt));
    this.client.on("status", (s) => {
      if (s === "open") this.connectionId = this.#safe(() => this.repo.openConnection(config.wsUrl));
      this.emit("status", s);
    });
    this.client.on("closed", (info) => {
      this.#safe(() => this.repo.closeConnection(this.connectionId, info));
      this.connectionId = null;
      this.emit("closed", info);
    });
    this.client.on("ws_error", (err) => this.emit("ws_error", err));
    this.client.on("reconnect_scheduled", (info) => {
      this.stats.reconnects++;
      this.emit("reconnect_scheduled", info);
    });
    this.client.on("idle_timeout", () => this.emit("idle_timeout"));
  }

  start() {
    this.client.start();
  }

  stop() {
    const id = this.connectionId;
    this.client.stop();
    // onclose đến bất đồng bộ (có thể sau khi tiến trình thoát) nên ghi ngay tại đây.
    this.#safe(() => this.repo.closeConnection(id, { code: 1000, reason: "client stop" }));
  }

  handleFrame(data, receivedAt = Date.now()) {
    this.stats.frames++;
    this.stats.last_frame_at = receivedAt;
    const parsed = parseMessage(data);
    const frame = { connectionId: this.connectionId, receivedAt, kind: parsed.kind, raw: parsed.raw };

    let validated = null;
    if (parsed.kind === MessageKind.EVENT) {
      frame.eventId = typeof parsed.msg.event_id === "string" ? parsed.msg.event_id : null;
      validated = validateEvent(parsed.msg, { acceptedPipelineStage: this.config.acceptedPipelineStage });
      if (validated.ok) frame.event = validated.event;
      else frame.rejectReason = validated.reason;
    }

    let saved;
    try {
      saved = this.repo.saveFrame(frame);
    } catch (err) {
      // Không được mất frame: ghi đồng bộ ra file dự phòng để nạp lại sau (npm run import).
      this.stats.storage_failures++;
      fs.mkdirSync(path.dirname(this.fallbackFile), { recursive: true });
      fs.appendFileSync(this.fallbackFile, JSON.stringify({ received_at: receivedAt, data: parsed.raw }) + "\n");
      this.emit("storage_error", err, frame);
      return;
    }

    switch (parsed.kind) {
      case MessageKind.CONNECTION_ESTABLISHED:
        return this.#onConnected(parsed.msg);
      case MessageKind.EVENT:
        return this.#onEventSaved(parsed.msg, validated, saved);
      case MessageKind.ERROR:
        this.stats.errors_from_server++;
        return this.emit("server_error", parsed.msg);
      case MessageKind.INVALID_JSON:
        this.stats.invalid_frames++;
        return this.emit("invalid_frame", parsed);
      default:
        return this.emit("unknown_message", parsed.msg);
    }
  }

  #onConnected(msg) {
    this.connectionInfo = msg;
    this.#safe(() => this.repo.setConnectionInfo(this.connectionId, msg));
    const problems = [];
    if (msg.track_code !== this.config.expectedTrackCode) problems.push(`track_code=${msg.track_code}`);
    if (msg.environment !== this.config.expectedEnvironment) problems.push(`environment=${msg.environment}`);
    this.emit("connected", msg, problems);
  }

  #onEventSaved(msg, validated, saved) {
    if (!validated.ok) {
      this.stats.events_rejected++;
      return this.emit("event_rejected", validated.reason, msg);
    }
    if (saved.gap) {
      this.stats.sequence_gaps++;
      this.emit("sequence_gap", saved.gap);
    }
    if (saved.duplicate) {
      this.stats.events_duplicate++;
      return this.emit("event_duplicate", validated.event, saved.deliveryCount);
    }
    this.stats.events_new++;
    this.emit("event", validated.event);
    this.jobQueue?.notify();
  }

  #safe(fn) {
    try {
      return fn();
    } catch (err) {
      this.emit("storage_error", err);
      return null;
    }
  }

  snapshot() {
    return {
      ws_status: this.client.status,
      track: this.connectionInfo ? `${this.connectionInfo.track_code}/${this.connectionInfo.environment}` : null,
      jobs: this.jobQueue?.counts() ?? null,
      runs: Object.fromEntries(this.repo.lastSeqByRun),
      ...this.stats,
    };
  }
}
