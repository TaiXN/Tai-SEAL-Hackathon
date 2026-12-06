import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

export const TRACK_ID = process.env.TRACK_ID ?? "abb9378b-0c79-4cc0-a379-8c8ab8cf8ffe";

export const config = {
  wsUrl: process.env.WS_URL ?? `wss://hackathon.devcare.io.vn/api/v1/ws/tracks/${TRACK_ID}`,
  expectedTrackCode: "track_2",
  expectedEnvironment: "OFFICIAL",
  acceptedPipelineStage: "ANALYZED_ONLY",
  dataDir: process.env.DATA_DIR ?? path.join(ROOT, "data"),
  dbPath: process.env.DB_PATH ?? path.join(process.env.DATA_DIR ?? path.join(ROOT, "data"), "engine.db"),
  worker: {
    concurrency: Number(process.env.WORKER_CONCURRENCY ?? 4),
    maxAttempts: 3,
    pollIntervalMs: 1_000,
    retryBaseMs: 2_000,
  },
  reconnect: {
    initialDelayMs: 1_000,
    maxDelayMs: 30_000,
    factor: 2,
    jitter: 0.2,
  },
  // Nếu không nhận được bất kỳ message nào trong khoảng này thì chủ động reconnect.
  idleTimeoutMs: Number(process.env.WS_IDLE_TIMEOUT_MS ?? 120_000),
};
