// Hàng đợi bền vững trên bảng events (thay hàng đợi trong RAM).
// Event chỉ rời trạng thái pending khi worker nhận; chỉ thành done khi xử lý xong.
// Crash giữa chừng → khởi động lại đưa 'processing' về 'pending' và xử lý tiếp.
// Tuần tự trong cùng conversation_id, song song giữa các hội thoại.
import { EventEmitter } from "node:events";

export class EventJobQueue extends EventEmitter {
  constructor(db, { concurrency = 4, maxAttempts = 3, pollIntervalMs = 1000, retryBaseMs = 2000 } = {}) {
    super();
    this.db = db;
    this.concurrency = concurrency;
    this.maxAttempts = maxAttempts;
    this.pollIntervalMs = pollIntervalMs;
    this.retryBaseMs = retryBaseMs;
    this.running = 0;
    this.handler = null;
    this.timer = null;
    this.stopped = true;
    this.idleWaiters = [];
    this.stmt = {
      recover: db.prepare(
        "UPDATE events SET status = 'pending', processing_started_at = NULL WHERE status = 'processing'",
      ),
      claim: db.prepare(`
        UPDATE events SET status = 'processing', attempts = attempts + 1, processing_started_at = ?1
        WHERE event_id = (
          SELECT e.event_id FROM events e
          WHERE e.status = 'pending'
            AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= ?1)
            AND NOT EXISTS (
              SELECT 1 FROM events o
              WHERE o.status = 'processing' AND o.conversation_id = e.conversation_id
            )
            AND NOT EXISTS (   -- giữ thứ tự: không vượt event cũ hơn cùng hội thoại đang chờ retry
              SELECT 1 FROM events o
              WHERE o.status = 'pending' AND o.conversation_id = e.conversation_id AND o.first_raw_id < e.first_raw_id
            )
          ORDER BY e.first_raw_id
          LIMIT 1
        )
        RETURNING *`),
      done: db.prepare(
        "UPDATE events SET status = 'done', processed_at = ?, last_error = NULL, next_attempt_at = NULL WHERE event_id = ?",
      ),
      fail: db.prepare(
        "UPDATE events SET status = ?, last_error = ?, next_attempt_at = ?, processing_started_at = NULL WHERE event_id = ?",
      ),
      counts: db.prepare("SELECT status, COUNT(*) AS n FROM events GROUP BY status"),
    };
  }

  /** @param {(event: object) => Promise<void>} handler nhận dòng events (payload đã parse) */
  start(handler) {
    this.handler = handler;
    this.stopped = false;
    const recovered = Number(this.stmt.recover.run().changes);
    if (recovered) this.emit("recovered", recovered);
    // Poll định kỳ làm lưới an toàn; notify() đánh thức ngay khi có event mới.
    this.timer = setInterval(() => this.notify(), this.pollIntervalMs);
    this.timer.unref?.();
    this.notify();
  }

  /** Dừng nhận việc mới và chờ các việc đang chạy xong. */
  async stop() {
    this.stopped = true;
    clearInterval(this.timer);
    if (this.running > 0) await new Promise((r) => this.idleWaiters.push(r));
  }

  notify() {
    if (this.stopped || !this.handler) return;
    while (this.running < this.concurrency) {
      const row = this.stmt.claim.get(Date.now());
      if (!row) return;
      this.running++;
      this.#run(row);
    }
  }

  async #run(row) {
    const event = { ...row, payload: JSON.parse(row.payload_json) };
    try {
      await this.handler(event);
      this.stmt.done.run(Date.now(), row.event_id);
      this.emit("done", event);
    } catch (err) {
      const status = row.attempts >= this.maxAttempts ? "failed" : "pending";
      const retryAt = status === "pending" ? Date.now() + this.retryBaseMs * 2 ** (row.attempts - 1) : null;
      this.stmt.fail.run(status, String(err?.stack ?? err), retryAt, row.event_id);
      this.emit("job_error", event, err, status);
    } finally {
      this.running--;
      if (this.running === 0 && this.stopped) this.idleWaiters.splice(0).forEach((r) => r());
      setImmediate(() => this.notify());
    }
  }

  counts() {
    const out = { pending: 0, processing: 0, done: 0, failed: 0 };
    for (const r of this.stmt.counts.all()) out[r.status] = r.n;
    return out;
  }
}
