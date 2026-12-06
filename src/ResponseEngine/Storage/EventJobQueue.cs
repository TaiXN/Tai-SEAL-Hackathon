using Microsoft.Data.Sqlite;

namespace ResponseEngine.Storage;

/// <summary>Một event đã nhận ra khỏi hàng đợi để xử lý.</summary>
public sealed record QueuedEvent(
    string EventId,
    string? BusinessEventId,
    string? MessageId,
    string? ParentMessageId,
    string? ConversationId,
    string? SocialUserId,
    string? FilmId,
    string? Platform,
    string? Topic,
    string? Priority,
    bool? Spam,
    string? CreatedAt,
    string? Content,
    bool IsReplay,
    long SequenceNumber,
    long Attempts,
    string PayloadJson);

/// <summary>
/// Hàng đợi bền vững trên bảng events (cột status): pending → processing → done | failed.
/// Tuần tự trong cùng conversation_id, song song giữa các hội thoại.
/// </summary>
public sealed class EventJobQueue(Db db)
{
    private const string ClaimSql = """
        UPDATE events SET status = 'processing', attempts = attempts + 1, processing_started_at = @now
        WHERE event_id = (
          SELECT e.event_id FROM events e
          WHERE e.status = 'pending'
            AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= @now)
            AND NOT EXISTS (
              SELECT 1 FROM events o
              WHERE o.status = 'processing' AND o.conversation_id = e.conversation_id
            )
            AND NOT EXISTS (   -- giữ thứ tự: không vượt event cũ hơn cùng hội thoại đang chờ retry
              SELECT 1 FROM events o
              WHERE o.status = 'pending' AND o.conversation_id = e.conversation_id AND o.first_raw_id < e.first_raw_id
            )
          ORDER BY e.first_raw_id
          LIMIT 1
        )
        RETURNING event_id, business_event_id, message_id, parent_message_id, conversation_id, social_user_id,
                  film_id, platform, topic, priority, spam, created_at, content, is_replay, sequence_number,
                  attempts, payload_json
        """;

    /// <summary>Đưa các event 'processing' bị bỏ dở (do crash) về 'pending'. Gọi khi khởi động.</summary>
    public int RecoverInterrupted() =>
        db.Write((c, tx) => c.Cmd(tx,
            "UPDATE events SET status = 'pending', processing_started_at = NULL WHERE status = 'processing'")
            .ExecuteNonQuery());

    public QueuedEvent? TryClaim(long now) =>
        db.Write((c, tx) =>
        {
            using var r = c.Cmd(tx, ClaimSql, ("@now", now)).ExecuteReader();
            return r.Read() ? Map(r) : null;
        });

    public void Complete(string eventId, long now) =>
        db.Write((c, tx) => c.Cmd(tx,
            "UPDATE events SET status = 'done', processed_at = @now, last_error = NULL, next_attempt_at = NULL WHERE event_id = @id",
            ("@now", now), ("@id", eventId)).ExecuteNonQuery());

    /// <summary>Ghi lỗi; còn lượt thì về pending kèm thời điểm retry (backoff), hết lượt thì failed.</summary>
    public string Fail(QueuedEvent job, string error, int maxAttempts, int retryBaseMs, long now)
    {
        var status = job.Attempts >= maxAttempts ? "failed" : "pending";
        long? retryAt = status == "pending" ? now + retryBaseMs * (1L << (int)Math.Min(job.Attempts - 1, 20)) : null;
        db.Write((c, tx) => c.Cmd(tx,
            "UPDATE events SET status = @s, last_error = @err, next_attempt_at = @retry, processing_started_at = NULL WHERE event_id = @id",
            ("@s", status), ("@err", error), ("@retry", retryAt), ("@id", job.EventId)).ExecuteNonQuery());
        return status;
    }

    public Dictionary<string, long> Counts() =>
        db.Read(c =>
        {
            var d = new Dictionary<string, long> { ["pending"] = 0, ["processing"] = 0, ["done"] = 0, ["failed"] = 0 };
            using var r = c.Cmd(null, "SELECT status, COUNT(*) FROM events GROUP BY status").ExecuteReader();
            while (r.Read()) d[r.GetString(0)] = r.GetInt64(1);
            return d;
        });

    private static QueuedEvent Map(SqliteDataReader r) => new(
        r.GetString(r.GetOrdinal("event_id")),
        r.GetStringOrNull("business_event_id"),
        r.GetStringOrNull("message_id"),
        r.GetStringOrNull("parent_message_id"),
        r.GetStringOrNull("conversation_id"),
        r.GetStringOrNull("social_user_id"),
        r.GetStringOrNull("film_id"),
        r.GetStringOrNull("platform"),
        r.GetStringOrNull("topic"),
        r.GetStringOrNull("priority"),
        r.GetInt64OrNull("spam") is { } s ? s != 0 : null,
        r.GetStringOrNull("created_at"),
        r.GetStringOrNull("content"),
        r.GetInt64(r.GetOrdinal("is_replay")) != 0,
        r.GetInt64(r.GetOrdinal("sequence_number")),
        r.GetInt64(r.GetOrdinal("attempts")),
        r.GetString(r.GetOrdinal("payload_json")));
}
