using System.Collections.Concurrent;
using ResponseEngine.Ingestion;

namespace ResponseEngine.Storage;

public sealed record Frame(
    long? ConnectionId,
    long ReceivedAt,
    string Kind,
    string Raw,
    string? EventId = null,
    NormalizedEvent? Event = null,
    string? RejectReason = null);

public sealed record SequenceGap(string RunId, long From, long To, long Missing);

public sealed record SaveResult(long RawId, bool Duplicate = false, long DeliveryCount = 0, SequenceGap? Gap = null);

/// <summary>
/// Ghi frame vào DB. Mỗi frame là một transaction: raw + event/rejected + gap
/// cùng commit hoặc cùng không, không có trạng thái ghi dở.
/// </summary>
public sealed class IngestRepository
{
    private readonly Db _db;
    private readonly ConcurrentDictionary<string, long> _lastSeqByRun = new();

    public IReadOnlyDictionary<string, long> LastSeqByRun => _lastSeqByRun;

    public IngestRepository(Db db)
    {
        _db = db;
        _db.Write((c, tx) => c.Cmd(tx,
            "UPDATE connections SET closed_at = opened_at, close_reason = 'process_exit' WHERE closed_at IS NULL")
            .ExecuteNonQuery());
        // Khôi phục sequence cuối mỗi run để phát hiện hụt cả sau khi khởi động lại.
        _db.Read(c =>
        {
            using var r = c.Cmd(null, "SELECT run_id, MAX(sequence_number) FROM events GROUP BY run_id").ExecuteReader();
            while (r.Read()) _lastSeqByRun[r.GetString(0)] = r.GetInt64(1);
            return 0;
        });
    }

    public long OpenConnection(string url, long at) =>
        _db.Write((c, tx) => (long)c.Cmd(tx,
            "INSERT INTO connections(url, opened_at) VALUES (@url, @at) RETURNING id",
            ("@url", url), ("@at", at)).ExecuteScalar()!);

    public void SetConnectionInfo(long? connectionId, string? trackCode, string? environment, string? streamMode)
    {
        if (connectionId is null) return;
        _db.Write((c, tx) => c.Cmd(tx,
            "UPDATE connections SET track_code = @t, environment = @e, stream_mode = @m WHERE id = @id",
            ("@t", trackCode), ("@e", environment), ("@m", streamMode), ("@id", connectionId)).ExecuteNonQuery());
    }

    public void CloseConnection(long? connectionId, int? code, string? reason, long at)
    {
        if (connectionId is null) return;
        _db.Write((c, tx) => c.Cmd(tx,
            "UPDATE connections SET closed_at = @at, close_code = @code, close_reason = @reason WHERE id = @id AND closed_at IS NULL",
            ("@at", at), ("@code", code), ("@reason", string.IsNullOrEmpty(reason) ? null : reason), ("@id", connectionId))
            .ExecuteNonQuery());
    }

    public SaveResult SaveFrame(Frame f)
    {
        var result = _db.Write((c, tx) =>
        {
            var rawId = (long)c.Cmd(tx,
                "INSERT INTO raw_messages(connection_id, received_at, kind, event_id, data) VALUES (@c, @at, @k, @e, @d) RETURNING id",
                ("@c", f.ConnectionId), ("@at", f.ReceivedAt), ("@k", f.Kind), ("@e", f.EventId), ("@d", f.Raw))
                .ExecuteScalar()!;

            if (f.RejectReason is not null)
            {
                c.Cmd(tx, "INSERT INTO rejected_events(raw_id, received_at, reason, event_id) VALUES (@r, @at, @reason, @e)",
                    ("@r", rawId), ("@at", f.ReceivedAt), ("@reason", f.RejectReason), ("@e", f.EventId)).ExecuteNonQuery();
                return new SaveResult(rawId);
            }
            if (f.Event is not { } e) return new SaveResult(rawId);

            var deliveryCount = (long)c.Cmd(tx, """
                INSERT INTO events (
                  event_id, business_event_id, run_id, parent_run_id, cycle_id, sequence_number,
                  event_time, sent_at, source_event_id, is_replay, scoring_eligible, environment,
                  message_id, parent_message_id, conversation_id, social_user_id, post_id, film_id,
                  platform, topic, priority, spam, created_at, content, payload_json,
                  first_raw_id, first_received_at, last_received_at
                ) VALUES (
                  @event_id, @business_event_id, @run_id, @parent_run_id, @cycle_id, @sequence_number,
                  @event_time, @sent_at, @source_event_id, @is_replay, @scoring_eligible, @environment,
                  @message_id, @parent_message_id, @conversation_id, @social_user_id, @post_id, @film_id,
                  @platform, @topic, @priority, @spam, @created_at, @content, @payload_json,
                  @raw_id, @at, @at
                )
                ON CONFLICT(event_id) DO UPDATE SET
                  delivery_count   = delivery_count + 1,
                  last_received_at = excluded.last_received_at
                RETURNING delivery_count
                """,
                ("@event_id", e.EventId), ("@business_event_id", e.BusinessEventId), ("@run_id", e.RunId),
                ("@parent_run_id", e.ParentRunId), ("@cycle_id", e.CycleId), ("@sequence_number", e.SequenceNumber),
                ("@event_time", e.EventTime), ("@sent_at", e.SentAt), ("@source_event_id", e.SourceEventId),
                ("@is_replay", e.IsReplay ? 1 : 0), ("@scoring_eligible", ToInt(e.ScoringEligible)),
                ("@environment", e.Environment), ("@message_id", e.MessageId), ("@parent_message_id", e.ParentMessageId),
                ("@conversation_id", e.ConversationId), ("@social_user_id", e.SocialUserId), ("@post_id", e.PostId),
                ("@film_id", e.FilmId), ("@platform", e.Platform), ("@topic", e.Topic), ("@priority", e.Priority),
                ("@spam", ToInt(e.Spam)), ("@created_at", e.CreatedAt), ("@content", e.Content),
                ("@payload_json", e.PayloadJson), ("@raw_id", rawId), ("@at", f.ReceivedAt)).ExecuteScalar()!;

            var duplicate = deliveryCount > 1;
            SequenceGap? gap = null;
            if (!duplicate && _lastSeqByRun.TryGetValue(e.RunId, out var last) && e.SequenceNumber > last + 1)
            {
                gap = new SequenceGap(e.RunId, last, e.SequenceNumber, e.SequenceNumber - last - 1);
                c.Cmd(tx, "INSERT INTO sequence_gaps(run_id, from_seq, to_seq, missing, detected_at) VALUES (@r, @f, @t, @m, @at)",
                    ("@r", gap.RunId), ("@f", gap.From), ("@t", gap.To), ("@m", gap.Missing), ("@at", f.ReceivedAt))
                    .ExecuteNonQuery();
            }
            return new SaveResult(rawId, duplicate, deliveryCount, gap);
        });

        // Chỉ cập nhật bộ nhớ sau khi commit thành công.
        if (f.Event is { } ev && !result.Duplicate)
            _lastSeqByRun.AddOrUpdate(ev.RunId, ev.SequenceNumber, (_, old) => Math.Max(old, ev.SequenceNumber));
        return result;
    }

    private static int? ToInt(bool? b) => b is null ? null : b.Value ? 1 : 0;
}
