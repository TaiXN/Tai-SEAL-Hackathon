import fs from "node:fs";
import os from "node:os";
import path from "node:path";

export const sample = (over = {}, payloadOver = {}) => ({
  type: "event",
  environment: "OFFICIAL",
  event_id: "EVT_1",
  business_event_id: "MSG007085",
  run_id: "SESSION_X_track_2",
  sequence_number: 1,
  event_time: "2026-09-21 02:12:18",
  is_replay: false,
  payload: {
    message_id: "MSG007085",
    pipeline_stage: "ANALYZED_ONLY",
    platform: "facebook",
    film_id: "FILM044",
    conversation_id: "POST00184",
    content: "Theo lịch thì khi nào mình mở xem được tập 1 của Bức thư Đồi Chè?",
    created_at: "2026-09-21 02:12:18",
    topic: "episode_availability",
    ...payloadOver,
  },
  ...over,
});

export const makeConfig = () => {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-"));
  return {
    wsUrl: "wss://fake",
    expectedTrackCode: "track_2",
    expectedEnvironment: "OFFICIAL",
    acceptedPipelineStage: "ANALYZED_ONLY",
    dataDir,
    dbPath: path.join(dataDir, "engine.db"),
    reconnect: { initialDelayMs: 5, maxDelayMs: 20, factor: 2, jitter: 0 },
    idleTimeoutMs: 0,
  };
};

export class FakeWS {
  static instances = [];
  constructor(url) {
    this.url = url;
    this.readyState = 0;
    FakeWS.instances.push(this);
    queueMicrotask(() => {
      this.readyState = 1;
      this.onopen?.();
    });
  }
  send() {
    throw new Error("client must never send on a read-only stream");
  }
  emit(obj) {
    this.onmessage?.({ data: typeof obj === "string" ? obj : JSON.stringify(obj) });
  }
  close(code = 1006, reason = "") {
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

export const tick = (ms = 0) => new Promise((r) => (ms ? setTimeout(r, ms) : setImmediate(r)));
