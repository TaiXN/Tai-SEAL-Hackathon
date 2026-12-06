import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Ingestor } from "../src/ingestion/ingestor.js";
import { openDatabase } from "../src/storage/db.js";
import { EventJobQueue } from "../src/storage/eventJobQueue.js";
import { sample, makeConfig, tick } from "./helpers.js";

const HERE = path.dirname(fileURLToPath(import.meta.url));

function setup(opts = {}) {
  const c = makeConfig();
  const db = openDatabase(c.dbPath);
  const q = new EventJobQueue(db, { pollIntervalMs: 10, retryBaseMs: 5, ...opts });
  const ing = new Ingestor(c, { db, jobQueue: q });
  const push = (id, conv, seq) =>
    ing.handleFrame(JSON.stringify(sample({ event_id: id, sequence_number: seq }, { conversation_id: conv })));
  return { c, db, q, ing, push };
}

test("Tuần tự trong cùng hội thoại, song song giữa các hội thoại", async () => {
  const { db, q, push } = setup();
  const log = [];
  q.start(async (e) => {
    log.push(`start ${e.event_id}`);
    await tick(10);
    log.push(`end ${e.event_id}`);
  });
  push("a1", "A", 1);
  push("a2", "A", 2);
  push("b1", "B", 3);
  await tick(60);
  assert.ok(log.indexOf("end a1") < log.indexOf("start a2"), "a2 chỉ chạy sau khi a1 xong");
  assert.ok(log.indexOf("start b1") < log.indexOf("end a1"), "B chạy song song với A");
  assert.deepEqual(q.counts(), { pending: 0, processing: 0, done: 3, failed: 0 });
  await q.stop();
  db.close();
});

test("Lỗi thì retry có backoff, quá maxAttempts thì failed; không chặn hội thoại khác", async () => {
  const { db, q, push } = setup({ maxAttempts: 2 });
  const calls = {};
  q.start(async (e) => {
    calls[e.event_id] = (calls[e.event_id] ?? 0) + 1;
    if (e.event_id === "bad") throw new Error("boom");
  });
  push("bad", "A", 1);
  push("ok", "B", 2);
  await tick(80);
  assert.equal(calls.bad, 2);
  assert.equal(calls.ok, 1);
  const bad = db.prepare("SELECT status, attempts, last_error FROM events WHERE event_id='bad'").get();
  assert.equal(bad.status, "failed");
  assert.equal(bad.attempts, 2);
  assert.match(bad.last_error, /boom/);
  await q.stop();
  db.close();
});

test("stop() chờ việc đang chạy xong rồi mới trả về", async () => {
  const { db, q, push } = setup();
  let finished = false;
  q.start(async () => {
    await tick(20);
    finished = true;
  });
  push("x", "A", 1);
  await tick();
  await q.stop();
  assert.equal(finished, true);
  assert.equal(q.counts().done, 1);
  db.close();
});

test("Kill tiến trình đột ngột: không mất frame, việc dở được xử lý tiếp khi chạy lại", async () => {
  const c = makeConfig();
  const child = spawn(process.execPath, [path.join(HERE, "fixtures", "crashWorker.js"), c.dbPath, c.dataDir], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  // Chờ child báo đã nhận 50 frame và đang kẹt giữa lúc xử lý, rồi kill -9.
  await new Promise((resolve, reject) => {
    child.stdout.on("data", (d) => d.toString().includes("READY") && resolve());
    child.on("exit", (code) => reject(new Error(`child thoát sớm: ${code}`)));
  });
  child.kill("SIGKILL");
  await new Promise((r) => child.on("exit", r));

  const db = openDatabase(c.dbPath);
  const one = (sql) => db.prepare(sql).get();
  assert.equal(one("SELECT COUNT(*) n FROM raw_messages").n, 50, "không mất frame nào");
  assert.equal(one("SELECT COUNT(*) n FROM events").n, 50);
  assert.ok(one("SELECT COUNT(*) n FROM events WHERE status='processing'").n > 0, "có việc đang dở lúc bị kill");

  const q = new EventJobQueue(db, { pollIntervalMs: 10 });
  let recovered = 0;
  q.on("recovered", (n) => (recovered = n));
  q.start(async () => {});
  await tick(100);
  assert.ok(recovered > 0);
  assert.deepEqual(q.counts(), { pending: 0, processing: 0, done: 50, failed: 0 });
  await q.stop();
  db.close();
});
