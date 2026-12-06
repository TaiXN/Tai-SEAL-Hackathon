// Chạy độc lập: node src/ingestion/run.js
// Kết nối WSS production, lưu bền vững vào data/engine.db, in log ngắn gọn.
import { config } from "../config.js";
import { openDatabase } from "../storage/db.js";
import { EventJobQueue } from "../storage/eventJobQueue.js";
import { Ingestor } from "./ingestor.js";

const db = openDatabase(config.dbPath);
const jobQueue = new EventJobQueue(db, config.worker);
const ingestor = new Ingestor(config, { db, jobQueue });
const short = (s, n = 70) => (s && s.length > n ? s.slice(0, n) + "…" : s);

ingestor.on("status", (s) => console.log(`[ws] ${s}`));
ingestor.on("connected", (msg, problems) => {
  console.log(`[ws] connection_established track=${msg.track_code} env=${msg.environment} mode=${msg.stream_mode}`);
  if (problems.length) console.warn(`[ws] CẢNH BÁO: sai track/môi trường: ${problems.join(", ")}`);
});
ingestor.on("event", (e) => {
  const p = e.payload;
  console.log(
    `[evt] #${e.sequence_number} ${e.business_event_id} ${p.topic}/${p.platform} conv=${p.conversation_id}` +
      `${e.is_replay ? " (replay)" : ""} | ${short(p.content)}`,
  );
});
ingestor.on("event_duplicate", (e, n) => console.log(`[evt] nhận lại ${e.event_id} (lần ${n}) – đã lưu, không xử lý lại`));
ingestor.on("event_rejected", (reason, msg) => console.log(`[evt] bỏ qua ${msg.event_id}: ${reason}`));
ingestor.on("sequence_gap", (g) => console.warn(`[seq] hụt ${g.missing} bản tin run=${g.run_id}: ${g.from} → ${g.to}`));
ingestor.on("server_error", (m) => console.error(`[server] ${m.code}: ${m.message}`));
ingestor.on("storage_error", (err) => console.error(`[db] LỖI GHI – frame đã ghi ra fallback_frames.jsonl: ${err.message}`));
ingestor.on("ws_error", (err) => console.error(`[ws] lỗi: ${err?.message ?? err}`));
ingestor.on("closed", ({ code, reason }) => console.log(`[ws] đóng code=${code} ${reason ?? ""}`));
ingestor.on("reconnect_scheduled", ({ attempt, delay }) => console.log(`[ws] reconnect lần ${attempt} sau ${delay}ms`));
ingestor.on("idle_timeout", () => console.warn("[ws] quá lâu không có dữ liệu – reconnect"));
jobQueue.on("recovered", (n) => console.log(`[queue] khôi phục ${n} event đang xử lý dở từ lần chạy trước`));
jobQueue.on("job_error", (e, err, status) => console.error(`[queue] ${e.event_id} lỗi (${status}): ${err.message}`));

// Tạm thời: chưa có AI engine, worker chỉ đánh dấu đã xử lý.
jobQueue.start(async () => {});

const statsTimer = setInterval(() => console.log("[stats]", JSON.stringify(ingestor.snapshot())), 60_000);

let shuttingDown = false;
async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  clearInterval(statsTimer);
  ingestor.stop(); // ngừng nhận
  await jobQueue.stop(); // chờ việc đang chạy xong
  console.log("[stats]", JSON.stringify(ingestor.snapshot()));
  db.close();
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

const runFor = Number(process.env.RUN_SECONDS ?? 0);
if (runFor > 0) setTimeout(shutdown, runFor * 1000);

console.log(`[ws] kết nối ${config.wsUrl}`);
console.log(`[db] ${config.dbPath}`);
ingestor.start();
