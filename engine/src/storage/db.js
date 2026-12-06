// Kho lưu trữ bền vững dùng SQLite có sẵn trong Node (node:sqlite).
// - WAL + synchronous=FULL: mỗi frame được commit + fsync trước khi xử lý tiếp,
//   tắt/crash tiến trình hay mất điện không làm mất bản tin đã nhận.
// - Bảng events vừa là dữ liệu đã chuẩn hóa vừa là hàng đợi bền vững (cột status).
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

const SCHEMA_VERSION = 1;

const MIGRATIONS = {
  1: `
    -- Mỗi lần kết nối WebSocket (truy vết mất kết nối).
    CREATE TABLE connections (
      id            INTEGER PRIMARY KEY,
      url           TEXT NOT NULL,
      opened_at     INTEGER NOT NULL,          -- epoch ms
      closed_at     INTEGER,
      close_code    INTEGER,
      close_reason  TEXT,
      track_code    TEXT,
      environment   TEXT,
      stream_mode   TEXT
    );

    -- Mọi frame nhận được, nguyên bản, append-only (giữ cả retry/replay/lỗi).
    CREATE TABLE raw_messages (
      id             INTEGER PRIMARY KEY,
      connection_id  INTEGER REFERENCES connections(id),
      received_at    INTEGER NOT NULL,
      kind           TEXT NOT NULL,            -- connection_established | event | error | unknown | invalid_json
      event_id       TEXT,
      data           TEXT NOT NULL
    );
    CREATE INDEX idx_raw_event_id ON raw_messages(event_id);

    -- Event hợp lệ (ANALYZED_ONLY), một dòng cho mỗi event_id.
    -- Lần nhận lặp lại tăng delivery_count; từng lần nhận vẫn còn trong raw_messages.
    CREATE TABLE events (
      event_id            TEXT PRIMARY KEY,
      business_event_id   TEXT,
      run_id              TEXT NOT NULL,
      parent_run_id       TEXT,
      cycle_id            INTEGER,
      sequence_number     INTEGER NOT NULL,
      event_time          TEXT,
      sent_at             REAL,
      source_event_id     TEXT,
      is_replay           INTEGER NOT NULL DEFAULT 0,
      scoring_eligible    INTEGER,
      environment         TEXT,
      -- các trường payload hay truy vấn
      message_id          TEXT,
      parent_message_id   TEXT,
      conversation_id     TEXT,
      social_user_id      TEXT,
      post_id             TEXT,
      film_id             TEXT,
      platform            TEXT,
      topic               TEXT,
      priority            TEXT,
      spam                INTEGER,
      created_at          TEXT,
      content             TEXT,
      payload_json        TEXT NOT NULL,
      -- theo dõi nhận
      first_raw_id        INTEGER NOT NULL REFERENCES raw_messages(id),
      first_received_at   INTEGER NOT NULL,
      last_received_at    INTEGER NOT NULL,
      delivery_count      INTEGER NOT NULL DEFAULT 1,
      -- hàng đợi xử lý bền vững
      status              TEXT NOT NULL DEFAULT 'pending',  -- pending | processing | done | failed
      attempts            INTEGER NOT NULL DEFAULT 0,
      last_error          TEXT,
      next_attempt_at     INTEGER,                         -- retry có backoff
      processing_started_at INTEGER,
      processed_at        INTEGER
    );
    CREATE INDEX idx_events_status        ON events(status, first_raw_id);
    CREATE INDEX idx_events_conversation  ON events(conversation_id, created_at);
    CREATE INDEX idx_events_business      ON events(business_event_id);
    CREATE INDEX idx_events_run_seq       ON events(run_id, sequence_number);
    CREATE INDEX idx_events_film          ON events(film_id);

    -- Event bị lọc (không phải ANALYZED_ONLY, thiếu trường…).
    CREATE TABLE rejected_events (
      id           INTEGER PRIMARY KEY,
      raw_id       INTEGER NOT NULL REFERENCES raw_messages(id),
      received_at  INTEGER NOT NULL,
      reason       TEXT NOT NULL,
      event_id     TEXT
    );

    -- Khoảng sequence bị hụt (server không đảm bảo phát bù sau reconnect).
    CREATE TABLE sequence_gaps (
      id           INTEGER PRIMARY KEY,
      run_id       TEXT NOT NULL,
      from_seq     INTEGER NOT NULL,           -- seq cuối đã có
      to_seq       INTEGER NOT NULL,           -- seq mới nhận
      missing      INTEGER NOT NULL,
      detected_at  INTEGER NOT NULL
    );
  `,
};

export function openDatabase(dbPath) {
  if (dbPath !== ":memory:") fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA synchronous = FULL;
    PRAGMA foreign_keys = ON;
    PRAGMA busy_timeout = 5000;
  `);
  migrate(db);
  return db;
}

function migrate(db) {
  const current = db.prepare("PRAGMA user_version").get().user_version;
  for (let v = current + 1; v <= SCHEMA_VERSION; v++) {
    db.exec("BEGIN IMMEDIATE");
    try {
      db.exec(MIGRATIONS[v]);
      db.exec(`PRAGMA user_version = ${v}`);
      db.exec("COMMIT");
    } catch (err) {
      db.exec("ROLLBACK");
      throw err;
    }
  }
}

/** Chạy fn trong một transaction (đồng bộ). */
export function transaction(db, fn) {
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = fn();
    db.exec("COMMIT");
    return result;
  } catch (err) {
    db.exec("ROLLBACK");
    throw err;
  }
}
