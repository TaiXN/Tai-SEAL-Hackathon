// Ghi frame vào DB. Mỗi frame = một transaction: raw + event/rejected + gap
// cùng commit hoặc cùng không, nên không có trạng thái ghi dở.
import { transaction } from "./db.js";

const b = (v) => (v === null || v === undefined ? null : v ? 1 : 0);

export class IngestRepository {
  constructor(db) {
    this.db = db;
    this.stmt = {
      openConn: db.prepare("INSERT INTO connections(url, opened_at) VALUES (?, ?)"),
      connInfo: db.prepare(
        "UPDATE connections SET track_code = ?, environment = ?, stream_mode = ? WHERE id = ?",
      ),
      closeConn: db.prepare(
        "UPDATE connections SET closed_at = ?, close_code = ?, close_reason = ? WHERE id = ? AND closed_at IS NULL",
      ),
      closeDangling: db.prepare("UPDATE connections SET closed_at = opened_at, close_reason = 'process_exit' WHERE closed_at IS NULL"),
      raw: db.prepare(
        "INSERT INTO raw_messages(connection_id, received_at, kind, event_id, data) VALUES (?, ?, ?, ?, ?)",
      ),
      upsertEvent: db.prepare(`
        INSERT INTO events (
          event_id, business_event_id, run_id, parent_run_id, cycle_id, sequence_number,
          event_time, sent_at, source_event_id, is_replay, scoring_eligible, environment,
          message_id, parent_message_id, conversation_id, social_user_id, post_id, film_id,
          platform, topic, priority, spam, created_at, content, payload_json,
          first_raw_id, first_received_at, last_received_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(event_id) DO UPDATE SET
          delivery_count   = delivery_count + 1,
          last_received_at = excluded.last_received_at
        RETURNING delivery_count`),
      rejected: db.prepare(
        "INSERT INTO rejected_events(raw_id, received_at, reason, event_id) VALUES (?, ?, ?, ?)",
      ),
      gap: db.prepare(
        "INSERT INTO sequence_gaps(run_id, from_seq, to_seq, missing, detected_at) VALUES (?, ?, ?, ?, ?)",
      ),
      maxSeqByRun: db.prepare("SELECT run_id, MAX(sequence_number) AS seq FROM events GROUP BY run_id"),
    };
    this.stmt.closeDangling.run();
    // Khôi phục sequence cuối mỗi run để phát hiện hụt cả khi khởi động lại.
    this.lastSeqByRun = new Map(this.stmt.maxSeqByRun.all().map((r) => [r.run_id, r.seq]));
  }

  openConnection(url, at = Date.now()) {
    return Number(this.stmt.openConn.run(url, at).lastInsertRowid);
  }

  setConnectionInfo(connectionId, msg) {
    if (connectionId == null) return;
    this.stmt.connInfo.run(msg.track_code ?? null, msg.environment ?? null, msg.stream_mode ?? null, connectionId);
  }

  closeConnection(connectionId, { code, reason }, at = Date.now()) {
    if (connectionId == null) return;
    this.stmt.closeConn.run(at, code ?? null, reason || null, connectionId);
  }

  /**
   * Lưu một frame.
   * @param {object} f { connectionId, receivedAt, kind, raw, eventId?, event?, rejectReason? }
   * @returns {{ rawId, duplicate?, deliveryCount?, gap? }}
   */
  saveFrame(frame) {
    const result = transaction(this.db, () => this.#saveFrameTx(frame));
    // Chỉ cập nhật bộ nhớ sau khi commit thành công.
    const ev = frame.event;
    if (ev && !result.duplicate) {
      const last = this.lastSeqByRun.get(ev.run_id);
      if (last === undefined || ev.sequence_number > last) this.lastSeqByRun.set(ev.run_id, ev.sequence_number);
    }
    return result;
  }

  #saveFrameTx({ connectionId = null, receivedAt, kind, raw, eventId = null, event = null, rejectReason = null }) {
    const rawId = Number(this.stmt.raw.run(connectionId, receivedAt, kind, eventId, raw).lastInsertRowid);
    if (rejectReason) {
      this.stmt.rejected.run(rawId, receivedAt, rejectReason, eventId);
      return { rawId };
    }
    if (!event) return { rawId };

    const p = event.payload;
    const { delivery_count } = this.stmt.upsertEvent.get(
      event.event_id, event.business_event_id, event.run_id, event.parent_run_id, event.cycle_id,
      event.sequence_number, event.event_time, event.sent_at, event.source_event_id,
      b(event.is_replay) ?? 0, b(event.scoring_eligible), event.environment,
      p.message_id ?? null, p.parent_message_id ?? null, p.conversation_id ?? null,
      p.social_user_id ?? null, p.post_id ?? null, p.film_id ?? null, p.platform ?? null,
      p.topic ?? null, p.priority ?? null, b(p.spam), p.created_at ?? null, p.content ?? null,
      JSON.stringify(p), rawId, receivedAt, receivedAt,
    );
    const duplicate = delivery_count > 1;
    const gap = duplicate ? null : this.#checkSequence(event, receivedAt);
    return { rawId, duplicate, deliveryCount: delivery_count, gap };
  }

  #checkSequence(event, at) {
    const last = this.lastSeqByRun.get(event.run_id);
    if (last === undefined || event.sequence_number <= last + 1) return null;
    const gap = { run_id: event.run_id, from: last, to: event.sequence_number, missing: event.sequence_number - last - 1 };
    this.stmt.gap.run(gap.run_id, gap.from, gap.to, gap.missing, at);
    return gap;
  }
}
