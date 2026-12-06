# AI Response Engine – Track 2

Yêu cầu: Node.js >= 22 (dùng WebSocket có sẵn của Node, không cần cài thư viện).

## Bước 1 – WebSocket Event Ingestion

```bash
npm run ingest                 # chạy liên tục, Ctrl+C để dừng
RUN_SECONDS=60 npm run ingest  # chạy 60 giây rồi dừng
npm test                       # bộ kiểm thử
npm run import -- <file.jsonl> # nạp lại frame từ file JSONL
```

Biến môi trường tùy chọn: `WS_URL`, `TRACK_ID`, `DATA_DIR`, `DB_PATH`, `WS_IDLE_TIMEOUT_MS`, `WORKER_CONCURRENCY`.

Xem nhanh dữ liệu: mở `data/engine.db` bằng DB Browser for SQLite / DBeaver, hoặc
`node -e "const {DatabaseSync}=require('node:sqlite');console.table(new DatabaseSync('data/engine.db').prepare('SELECT topic,COUNT(*) n FROM events GROUP BY topic').all())"`

### Luồng xử lý & lưu trữ bền vững

```
WSS ─▶ TrackWebSocketClient ─▶ parse + validate (ANALYZED_ONLY)
                                   │
                                   ▼  1 transaction / frame, fsync (WAL + synchronous=FULL)
               SQLite data/engine.db: raw_messages + events | rejected_events + sequence_gaps
                                   │            └─ DB lỗi ─▶ data/fallback_frames.jsonl (ghi đồng bộ)
                                   ▼
               EventJobQueue (hàng đợi bền vững = cột events.status) ─▶ AI engine (bước sau)
```

Vì sao không mất dữ liệu:
- Frame được commit và fsync xuống đĩa **trước** khi làm gì khác; không có bộ đệm RAM.
  Đo được ~0,3 ms/frame (~3.500 frame/s), trong khi stream chỉ khoảng 5 frame/s.
- Hàng đợi xử lý nằm trong DB: `pending → processing → done | failed`. Bị kill giữa chừng thì lần chạy
  sau đưa `processing` về `pending` và xử lý tiếp (có test kill -9 thật).
- Lỗi xử lý → retry có backoff (tối đa 3 lần) rồi `failed`, lưu `last_error`; không chặn hội thoại khác.
- Tuần tự trong cùng `conversation_id`, song song giữa các hội thoại.
- Nhận lặp (retry) giữ đủ trong `raw_messages`; `events` một dòng/`event_id` + `delivery_count`,
  nên không xử lý hai lần.
- Server không phát bù sau khi rớt mạng → `sequence_gaps` ghi rõ đoạn bị hụt; `connections` ghi từng lần kết nối.
- Nếu DB không ghi được → frame ghi đồng bộ ra `fallback_frames.jsonl`, nạp lại bằng
  `npm run import -- data/fallback_frames.jsonl`.

Rủi ro mất dữ liệu còn lại: **khi tiến trình không chạy**. Cần chạy liên tục trong suốt phiên phát.

| Bảng | Nội dung |
|---|---|
| `raw_messages` | mọi frame nguyên bản, append-only |
| `events` | event hợp lệ đã tách cột (topic, film_id, conversation_id, created_at, content…) + `payload_json` + trạng thái xử lý |
| `rejected_events` | event bị lọc và lý do |
| `sequence_gaps` | khoảng sequence bị hụt |
| `connections` | từng lần kết nối/ngắt |

| Module | File |
|---|---|
| WebSocketClient + reconnect | `src/ingestion/wsClient.js`, `backoff.js` |
| Parser + validator | `src/ingestion/parser.js` |
| Schema, migration | `src/storage/db.js` |
| Ghi frame (transaction) | `src/storage/ingestRepository.js` |
| Hàng đợi bền vững | `src/storage/eventJobQueue.js` |
| Ghép nối, thống kê | `src/ingestion/ingestor.js` |
| Nạp lại JSONL | `src/ingestion/importJsonl.js` |

### Schema bản tin `type = event` (quan sát thực tế 06/12/2026)

Envelope: `event_id`, `business_event_id`, `run_id`, `parent_run_id`, `track_id`,
`sequence_number`, `event_time`, `sent_at` (epoch giây), `source_event_id`, `cycle_id`,
`is_replay`, `scoring_eligible`, `environment`, `payload`.

Payload: `message_id`, `pipeline_stage`, `platform` (facebook/tiktok/youtube),
`social_user_id`, `post_id`, `film_id`, `parent_message_id`, `conversation_id`
(= post_id), `content`, `conversation_history` (chuỗi "Trước đó: …" hoặc null),
`created_at`, `source_id`, `topic`, `sentiment`, `priority`, `spam`,
`sentiment_score`, `ai_response`, `response_confidence`.

Topic đã gặp: pricing, subscription, release_schedule, episode_availability,
general_question, other, legal, payment, refund, security, technical_issue,
complaint, content_request, feedback, spoiler, promotion, spam.

Lưu ý: khi kết nối lúc 06/12, stream đang phát lại (`is_replay: true`,
`scoring_eligible: false`). Mẫu bản tin: `samples/ws_messages_sample.jsonl`.
