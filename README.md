# Tai SEAL Hackathon – Bảng 2: AI Response Engine

Trợ lý trả lời người xem LumaPlay về giá gói xem và lịch phát sóng, có trích nguồn,
hiểu hội thoại nối tiếp và tôn trọng thời điểm câu hỏi.

Stack: **C# / .NET 10**, ASP.NET Core, SQLite (`Microsoft.Data.Sqlite`), xUnit, pm2.

## Cấu trúc

```
TaiSealHackathon.slnx
src/ResponseEngine/           ứng dụng (API + dịch vụ nền)
  Ingestion/                  WebSocket client, parser, validator, Ingestor
  Storage/                    SQLite: schema/migration, ghi frame, hàng đợi bền vững
  Processing/                 worker xử lý event (AI engine sẽ cắm vào IEventProcessor)
  Dataset/                    đọc Excel BTC → bảng ref_*
  Api/                        truy vấn cho API/dashboard
tests/ResponseEngine.Tests/   20 test
dataset/                      bộ Excel của BTC (Films, Users)
docs/DATA_NOTES.md            ghi chú dữ liệu + bẫy thời điểm
samples/                      bản tin WebSocket mẫu
data/ , logs/                 sinh khi chạy (không đưa lên git)
```

Tài liệu đề: `Bang_2_AI_Response_Engine.docx`, `Hướng dẫn kết nối WebSocket – … .docx`,
`AI_Response_Engine_Design_Skeleton.docx`.

## Chạy

```bash
dotnet test                                    # chạy test
dotnet run --project src/ResponseEngine        # chạy trực tiếp → http://localhost:5080

# chạy liên tục bằng pm2 (npm i -g pm2)
dotnet build src/ResponseEngine -c Release
pm2 start ecosystem.config.cjs                 # pm2 logs engine | pm2 restart engine
```

Lệnh phụ:

```bash
dotnet run --project src/ResponseEngine -- import-dataset [--force]     # nạp lại Excel
dotnet run --project src/ResponseEngine -- import-jsonl data/fallback_frames.jsonl
```

Cấu hình trong `src/ResponseEngine/appsettings.json` mục `Engine` (hoặc biến môi trường `Engine__...`).
Đường dẫn tương đối tính từ thư mục gốc repo.

## API

| Method | Endpoint | Mô tả |
|---|---|---|
| GET | `/api/health` | trạng thái ứng dụng |
| GET | `/api/ingestion/status` | WebSocket, hàng đợi, thống kê nhận |
| GET | `/api/ingestion/gaps` | các đoạn sequence bị hụt |
| GET | `/api/events?topic=&status=&conversation_id=&limit=` | event đã nhận |
| GET | `/api/events/{eventId}` | chi tiết event |
| GET | `/api/events/topics` | số event theo topic |
| GET | `/api/dataset/summary` | số dòng các bảng tra cứu, lần nạp gần nhất |

## Lưu trữ bền vững – không mất dữ liệu stream

- Mỗi frame được ghi trong **một transaction + fsync** (WAL, `synchronous=FULL`) trước khi nhận frame kế tiếp.
- Hàng đợi xử lý nằm trong DB (`events.status`: pending → processing → done | failed). Crash giữa chừng
  thì lần chạy sau đưa `processing` về `pending` và xử lý tiếp. Lỗi → retry có backoff, tối đa 3 lần.
- Tuần tự trong cùng `conversation_id`, song song giữa các hội thoại.
- Nhận lặp giữ đủ trong `raw_messages`; `events` 1 dòng/`event_id` + `delivery_count` → không xử lý 2 lần.
- Server không phát bù → `sequence_gaps` ghi đoạn bị hụt; `connections` ghi từng lần kết nối.
- DB không ghi được → frame ghi đồng bộ ra `data/fallback_frames.jsonl`, nạp lại bằng `import-jsonl`.
- Tự reconnect (backoff 1s → 30s, có jitter), tự reconnect nếu 120s không có dữ liệu. Không gửi ACK.
- pm2 tự khởi động lại khi crash; Windows: khóa `HKCU\...\Run\PM2Resurrect` chạy `pm2 resurrect` khi đăng nhập.

Rủi ro còn lại: dữ liệu phát ra **lúc tiến trình không chạy** sẽ không được phát bù.

## Nhánh

| Nhánh | Mục đích |
|---|---|
| `master` | bản ổn định để demo/nộp |
| `dev` | nhánh chung, gộp code của cả nhóm |
| `tai-dev` | nhánh làm việc của Tài |
| `huy-dev` | nhánh làm việc của Huy |

Quy trình: code trên nhánh cá nhân → PR vào `dev` → kiểm thử → PR `dev` vào `master`.
