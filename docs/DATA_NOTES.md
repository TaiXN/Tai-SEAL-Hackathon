# Ghi chú dữ liệu (khảo sát 06/12/2026)

## Nguồn

| Nguồn | Nội dung | Bảng trong DB |
|---|---|---|
| WebSocket track_2 | Social_Events, chỉ `pipeline_stage = ANALYZED_ONLY` | `raw_messages`, `events` |
| `dataset/Social_Responder_02_Films.xlsm` | Films 540, Episodes 3.097, Schedule_History 3.098, Knowledge 3.663, QA 18, Brand_Policy 12, Automation_Policy 12 | `ref_*` |
| `dataset/Social_Responder_01_Users.xlsm` | Social_Profiles 5.900 (Users không dùng cho Track 2) | `ref_social_profiles` |

- Thời gian: text `YYYY-MM-DD HH:MM:SS`, **GMT+7**, cả dataset lẫn `payload.created_at` → so sánh chuỗi được.
- Khóa nối: `film_id` (Films ↔ Episodes/Schedule_History/Knowledge/event), `episode_id`, `social_user_id`.
- `Social_Profiles` **không** ánh xạ với `Users.user_id` (quy định riêng tư của BTC).
- Mã nguồn để trích dẫn: `Knowledge.source_id` (`KBxxxx`, URI `kb://lumaplay/KBxxxx`), `Schedule_History.schedule_id`
  (`SCHxxxx`), `QA` (`QAxx`), `Brand_Policy.policy_id` (`POLxxx`).

## Bẫy thời điểm (quan trọng)

- `Episodes.available_from` là lịch **cuối cùng** → KHÔNG dùng để trả lời theo thời điểm hỏi.
- Dùng `Schedule_History` / `Knowledge` với điều kiện: `valid_from <= created_at AND (valid_to IS NULL OR valid_to > created_at)`.
- Ví dụ: Frost & Glow (FILM001) tập 3 (EP001-03)
  - hỏi trước 2026-10-06 18:00 → SCH0003 / KB0068: 19:00 09/10/2026
  - hỏi từ 2026-10-06 18:00 → SCH0004 / KB0069: 19:00 10/10/2026
- Khuyến mãi THU20: KB0007 hiệu lực 15/09–30/09/2026; từ 01/10 là KB0008 (không còn chương trình).
- Brand_Policy POL012: không trích nguồn hết hiệu lực làm câu trả lời hiện tại.

## Knowledge

- `category`: general (25 dòng: gói, giá, khuyến mãi, thanh toán, hỗ trợ, chính sách) / catalog (3.638).
- `topic`: film_information (540, 1/phim, có "Gói tối thiểu"), release_schedule (3.098, 1/dòng lịch),
  subscription, pricing, promotion, payment, payment_policy, technical_support, account,
  customer_service_policy, content_policy, brand_guideline, platform_information.
- Giá gói (KB0002–KB0005): FREE 0đ, CINE 79.000đ, PLUS 129.000đ, PREMIUM 179.000đ / tháng.

## Event từ WebSocket

- `topic` đã có sẵn: pricing, subscription, release_schedule, episode_availability, general_question, other,
  technical_issue, payment, refund, security, legal, complaint, content_request, feedback, spoiler, promotion, spam.
- `conversation_id` = `post_id`; câu nối tiếp có `parent_message_id`, đôi khi có `conversation_history` ("Trước đó: …").
- Có câu rất mơ hồ ("Vậy còn cái kia thì thế nào ạ?") → phải dùng ngữ cảnh hội thoại hoặc hỏi lại (POL010).
- `film_id` có trong payload → hỗ trợ xác định phim, nhưng vẫn cần đối chiếu tên phim trong câu hỏi.

## Automation_Policy (định hướng suggested_action)

- AUTO001: confidence ≥ 0.90, rủi ro thấp, topic cho phép → AUTO_REPLY
- AUTO002: complaint/payment/refund → HUMAN_REVIEW
- AUTO003: legal/security/lộ dữ liệu cá nhân → ESCALATE
- AUTO004: spam/không liên quan → IGNORE
- AUTO005: confidence < 0.90 hoặc nguồn hết hạn/thiếu → HUMAN_REVIEW
- AUTO008: cùng message_id + action đã đăng → IGNORE_DUPLICATE (idempotency)
