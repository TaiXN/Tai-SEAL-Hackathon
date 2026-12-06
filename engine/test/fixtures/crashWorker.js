// Tiến trình con cho test crash: nhận 50 frame, worker kẹt mãi ở việc đang xử lý,
// báo READY rồi chờ bị kill -9. Không đóng DB, không flush gì thêm.
import { Ingestor } from "../../src/ingestion/ingestor.js";
import { openDatabase } from "../../src/storage/db.js";
import { EventJobQueue } from "../../src/storage/eventJobQueue.js";
import { sample } from "../helpers.js";

const [dbPath, dataDir] = process.argv.slice(2);
const config = { ...makeCfg(), dbPath, dataDir };
const db = openDatabase(dbPath);
const q = new EventJobQueue(db, { concurrency: 4, pollIntervalMs: 10 });
const ing = new Ingestor(config, { db, jobQueue: q });

q.start(() => new Promise(() => {})); // không bao giờ xong
for (let i = 1; i <= 50; i++) {
  ing.handleFrame(JSON.stringify(sample({ event_id: `E${i}`, sequence_number: i }, { conversation_id: `C${i % 7}` })));
}
process.stdout.write("READY\n");
setInterval(() => {}, 1000);

function makeCfg() {
  return {
    wsUrl: "wss://fake",
    expectedTrackCode: "track_2",
    expectedEnvironment: "OFFICIAL",
    acceptedPipelineStage: "ANALYZED_ONLY",
    reconnect: { initialDelayMs: 5, maxDelayMs: 20, factor: 2, jitter: 0 },
    idleTimeoutMs: 0,
  };
}
