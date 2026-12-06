// Nạp lại frame từ file JSONL dạng {received_at, data} vào DB, đi qua đúng luồng
// parse/validate/lưu như khi nhận từ WebSocket. Dùng cho:
//  - data/fallback_frames.jsonl (frame ghi dự phòng khi DB lỗi)
//  - file raw_messages.jsonl cũ / bộ dữ liệu mẫu để chạy offline
// Event trùng event_id chỉ tăng delivery_count, không tạo việc xử lý mới.
// Cách dùng: node src/ingestion/importJsonl.js <file.jsonl> [...]
import fs from "node:fs";
import readline from "node:readline";
import { config } from "../config.js";
import { openDatabase } from "../storage/db.js";
import { Ingestor } from "./ingestor.js";

const files = process.argv.slice(2);
if (!files.length) {
  console.error("Cách dùng: node src/ingestion/importJsonl.js <file.jsonl> [...]");
  process.exit(1);
}

const db = openDatabase(config.dbPath);
const ingestor = new Ingestor(config, { db });
ingestor.on("storage_error", (err) => console.error("[db] lỗi:", err.message));

for (const file of files) {
  const rl = readline.createInterface({ input: fs.createReadStream(file, "utf8"), crlfDelay: Infinity });
  let n = 0;
  for await (const line of rl) {
    if (!line.trim()) continue;
    const rec = JSON.parse(line);
    ingestor.handleFrame(rec.data, rec.received_at ?? Date.now());
    n++;
  }
  console.log(`[import] ${file}: ${n} frame`);
}
const { frames, events_new, events_duplicate, events_rejected } = ingestor.snapshot();
console.log("[import]", { frames, events_new, events_duplicate, events_rejected });
db.close();
