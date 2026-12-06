// MessageParser + EventValidator.
// Không giả định thêm schema ngoài những trường đã quan sát trên stream thật
// (xem samples/ và docs). Trường lạ vẫn được giữ nguyên trong `raw`.

export const MessageKind = Object.freeze({
  CONNECTION_ESTABLISHED: "connection_established",
  EVENT: "event",
  ERROR: "error",
  UNKNOWN: "unknown",
  INVALID_JSON: "invalid_json",
});

/** Parse một frame text. Không bao giờ throw. */
export function parseMessage(data) {
  const text = typeof data === "string" ? data : Buffer.from(data).toString("utf8");
  let msg;
  try {
    msg = JSON.parse(text);
  } catch (err) {
    return { kind: MessageKind.INVALID_JSON, raw: text, error: err.message };
  }
  if (msg === null || typeof msg !== "object" || Array.isArray(msg)) {
    return { kind: MessageKind.UNKNOWN, raw: text, msg };
  }
  const kind = Object.values(MessageKind).includes(msg.type) ? msg.type : MessageKind.UNKNOWN;
  return { kind, raw: text, msg };
}

const REQUIRED_EVENT_FIELDS = ["event_id", "run_id", "sequence_number", "payload"];

/**
 * Kiểm tra một message type=event.
 * @returns {{ ok: true, event: object } | { ok: false, reason: string }}
 */
export function validateEvent(msg, { acceptedPipelineStage = "ANALYZED_ONLY" } = {}) {
  for (const f of REQUIRED_EVENT_FIELDS) {
    if (msg[f] === undefined || msg[f] === null) return { ok: false, reason: `missing_${f}` };
  }
  const p = msg.payload;
  if (typeof p !== "object" || Array.isArray(p)) return { ok: false, reason: "payload_not_object" };
  if (p.pipeline_stage !== acceptedPipelineStage) {
    return { ok: false, reason: `pipeline_stage_${p.pipeline_stage ?? "missing"}` };
  }
  return { ok: true, event: normalizeEvent(msg) };
}

/** Rút gọn các trường cần lưu theo tài liệu BTC + các trường thực tế quan sát được. */
export function normalizeEvent(msg) {
  const p = msg.payload;
  return {
    event_id: msg.event_id,
    business_event_id: msg.business_event_id ?? p.message_id ?? null,
    run_id: msg.run_id,
    parent_run_id: msg.parent_run_id ?? null,
    cycle_id: msg.cycle_id ?? null,
    sequence_number: msg.sequence_number,
    event_time: msg.event_time ?? p.created_at ?? null,
    sent_at: msg.sent_at ?? null,
    source_event_id: msg.source_event_id ?? null,
    is_replay: msg.is_replay ?? false,
    scoring_eligible: msg.scoring_eligible ?? null,
    environment: msg.environment ?? null,
    payload: p,
  };
}
