import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { parseMessage, validateEvent, MessageKind } from "../src/ingestion/parser.js";
import { backoffDelay } from "../src/ingestion/backoff.js";
import { Ingestor } from "../src/ingestion/ingestor.js";
import { openDatabase } from "../src/storage/db.js";
import { sample, makeConfig, FakeWS, tick } from "./helpers.js";

test("parseMessage phân loại đúng và không throw với JSON lỗi", () => {
  assert.equal(parseMessage('{"type":"connection_established"}').kind, MessageKind.CONNECTION_ESTABLISHED);
  assert.equal(parseMessage(JSON.stringify(sample())).kind, MessageKind.EVENT);
  assert.equal(parseMessage('{"type":"error","code":"READ_ONLY_STREAM"}').kind, MessageKind.ERROR);
  assert.equal(parseMessage('{"type":"weird"}').kind, MessageKind.UNKNOWN);
  assert.equal(parseMessage("not json").kind, MessageKind.INVALID_JSON);
});

test("validateEvent chỉ nhận ANALYZED_ONLY và đủ trường bắt buộc", () => {
  const ok = validateEvent(sample());
  assert.equal(ok.ok, true);
  assert.equal(ok.event.business_event_id, "MSG007085");
  assert.deepEqual(validateEvent(sample({}, { pipeline_stage: "RAW" })), { ok: false, reason: "pipeline_stage_RAW" });
  const noSeq = sample();
  delete noSeq.sequence_number;
  assert.equal(validateEvent(noSeq).reason, "missing_sequence_number");
  const noBiz = sample();
  delete noBiz.business_event_id;
  assert.equal(validateEvent(noBiz).event.business_event_id, "MSG007085");
});

test("backoff tăng dần và không vượt trần", () => {
  const o = { initialDelayMs: 1000, maxDelayMs: 30000, factor: 2, jitter: 0 };
  assert.deepEqual([0, 1, 2, 3, 4, 5, 10].map((a) => backoffDelay(a, o)), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
  const j = { ...o, jitter: 0.2 };
  assert.equal(backoffDelay(0, j, () => 0), 800);
  assert.equal(backoffDelay(0, j, () => 1), 1200);
});

test("Ingestor lưu mọi frame vào DB, lọc, đếm nhận lặp, ghi hụt sequence", async () => {
  FakeWS.instances = [];
  const c = makeConfig();
  const db = openDatabase(c.dbPath);
  const ing = new Ingestor(c, { db, WebSocketImpl: FakeWS });
  const seen = { event: [], dup: [], gap: [] };
  ing.on("event", (e) => seen.event.push(e.event_id));
  ing.on("event_duplicate", (e, n) => seen.dup.push([e.event_id, n]));
  ing.on("sequence_gap", (g) => seen.gap.push(g));

  ing.start();
  await tick();
  const ws = FakeWS.instances[0];
  ws.emit({ type: "connection_established", track_code: "track_2", environment: "OFFICIAL", stream_mode: "shared_track" });
  ws.emit(sample({ event_id: "E1", sequence_number: 10 }));
  ws.emit(sample({ event_id: "E1", sequence_number: 10 })); // retry
  ws.emit(sample({ event_id: "E2", sequence_number: 13 }, { conversation_id: "C2" })); // hụt 11,12
  ws.emit(sample({ event_id: "E3", sequence_number: 14 }, { pipeline_stage: "RAW" }));
  ws.emit({ type: "error", code: "READ_ONLY_STREAM", message: "x" });
  ws.emit("garbage");
  ing.stop();

  assert.deepEqual(seen.event, ["E1", "E2"]);
  assert.deepEqual(seen.dup, [["E1", 2]]);
  assert.deepEqual(seen.gap, [{ run_id: "SESSION_X_track_2", from: 10, to: 13, missing: 2 }]);

  const one = (sql) => db.prepare(sql).get();
  assert.equal(one("SELECT COUNT(*) n FROM raw_messages").n, 7, "mọi frame đều lưu nguyên bản");
  assert.equal(one("SELECT COUNT(*) n FROM raw_messages WHERE event_id='E1'").n, 2, "retry vẫn giữ trong raw");
  assert.equal(one("SELECT delivery_count d FROM events WHERE event_id='E1'").d, 2);
  assert.equal(one("SELECT COUNT(*) n FROM events").n, 2);
  assert.equal(one("SELECT COUNT(*) n FROM events WHERE status='pending'").n, 2);
  assert.equal(one("SELECT reason FROM rejected_events").reason, "pipeline_stage_RAW");
  assert.equal(one("SELECT missing FROM sequence_gaps").missing, 2);
  const conn = one("SELECT * FROM connections");
  assert.equal(conn.track_code, "track_2");
  assert.ok(conn.closed_at, "ghi lại thời điểm đóng kết nối");
  const e2 = one("SELECT conversation_id, topic, film_id, payload_json FROM events WHERE event_id='E2'");
  assert.equal(e2.conversation_id, "C2");
  assert.equal(e2.topic, "episode_availability");
  assert.equal(JSON.parse(e2.payload_json).content.includes("Bức thư"), true);
  db.close();
});

test("Khởi động lại: event đã lưu không tạo việc mới, sequence gap vẫn phát hiện được", async () => {
  FakeWS.instances = [];
  const c = makeConfig();
  let db = openDatabase(c.dbPath);
  let ing = new Ingestor(c, { db });
  ing.handleFrame(JSON.stringify(sample({ event_id: "E1", sequence_number: 5 })));
  db.close();

  db = openDatabase(c.dbPath);
  ing = new Ingestor(c, { db });
  const gaps = [];
  let newEvents = 0;
  ing.on("event", () => newEvents++);
  ing.on("sequence_gap", (g) => gaps.push(g));
  ing.handleFrame(JSON.stringify(sample({ event_id: "E1", sequence_number: 5 })));
  ing.handleFrame(JSON.stringify(sample({ event_id: "E9", sequence_number: 9 })));
  assert.equal(newEvents, 1);
  assert.equal(gaps[0].missing, 3);
  db.close();
});

test("DB lỗi khi ghi → frame được ghi đồng bộ ra fallback_frames.jsonl", () => {
  const c = makeConfig();
  const db = openDatabase(c.dbPath);
  const ing = new Ingestor(c, { db });
  let errors = 0;
  ing.on("storage_error", () => errors++);
  db.close(); // giả lập DB hỏng/không ghi được
  ing.handleFrame(JSON.stringify(sample({ event_id: "LOST?" })), 123);
  assert.equal(errors, 1);
  const lines = fs.readFileSync(ing.fallbackFile, "utf8").trim().split("\n").map(JSON.parse);
  assert.equal(lines.length, 1);
  assert.equal(lines[0].received_at, 123);
  assert.equal(JSON.parse(lines[0].data).event_id, "LOST?");
});

test("Ingestor cảnh báo khi sai track/môi trường", async () => {
  FakeWS.instances = [];
  const c = makeConfig();
  const db = openDatabase(c.dbPath);
  const ing = new Ingestor(c, { db, WebSocketImpl: FakeWS });
  let problems;
  ing.on("connected", (_m, p) => (problems = p));
  ing.start();
  await tick();
  FakeWS.instances[0].emit({ type: "connection_established", track_code: "track_1", environment: "TEST" });
  assert.deepEqual(problems, ["track_code=track_1", "environment=TEST"]);
  ing.stop();
  db.close();
});

test("WebSocket client tự reconnect, mỗi lần kết nối là một dòng connections", async () => {
  FakeWS.instances = [];
  const c = makeConfig();
  const db = openDatabase(c.dbPath);
  const ing = new Ingestor(c, { db, WebSocketImpl: FakeWS });
  ing.start();
  await tick();
  FakeWS.instances[0].close(1006);
  await tick(30);
  assert.equal(FakeWS.instances.length, 2);
  assert.equal(ing.snapshot().ws_status, "open");
  ing.stop();
  await tick(30);
  assert.equal(FakeWS.instances.length, 2, "không reconnect sau stop()");
  const rows = db.prepare("SELECT close_code FROM connections ORDER BY id").all();
  assert.deepEqual(rows.map((r) => r.close_code), [1006, 1000]);
  db.close();
});
