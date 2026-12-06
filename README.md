# Tai SEAL Hackathon – Bảng 2: AI Response Engine

Trợ lý trả lời người xem LumaPlay về giá gói xem và lịch phát sóng, có trích nguồn,
hiểu hội thoại nối tiếp và tôn trọng thời điểm câu hỏi.

- Đề bài: `Bang_2_AI_Response_Engine.docx`
- Hướng dẫn WebSocket: `Hướng dẫn kết nối WebSocket – Bảng 2 – AI Response Engine.docx`
- Sườn thiết kế: `AI_Response_Engine_Design_Skeleton.docx`
- Mã nguồn: [`engine/`](engine/README.md)

## Chạy nhanh

```bash
cd engine
npm test
npm run ingest                      # chạy trực tiếp
pm2 start ecosystem.config.cjs      # chạy liên tục bằng pm2 (npm i -g pm2)
```

## Nhánh

| Nhánh | Mục đích |
|---|---|
| `master` | bản ổn định để demo/nộp |
| `dev` | nhánh chung, gộp code của cả nhóm |
| `tai-dev` | nhánh làm việc của Tài |
| `huy-dev` | nhánh làm việc của Huy |

Quy trình: code trên nhánh cá nhân → PR vào `dev` → kiểm thử → PR `dev` vào `master`.
