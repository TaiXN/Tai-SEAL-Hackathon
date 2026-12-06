using System.Text.Json.Nodes;

namespace ResponseEngine.Ingestion;

/// <summary>Event đã chuẩn hóa: envelope + các trường payload hay truy vấn + payload gốc.</summary>
public sealed record NormalizedEvent
{
    public required string EventId { get; init; }
    public string? BusinessEventId { get; init; }
    public required string RunId { get; init; }
    public string? ParentRunId { get; init; }
    public long? CycleId { get; init; }
    public required long SequenceNumber { get; init; }
    public string? EventTime { get; init; }
    public double? SentAt { get; init; }
    public string? SourceEventId { get; init; }
    public bool IsReplay { get; init; }
    public bool? ScoringEligible { get; init; }
    public string? Environment { get; init; }

    public string? MessageId { get; init; }
    public string? ParentMessageId { get; init; }
    public string? ConversationId { get; init; }
    public string? SocialUserId { get; init; }
    public string? PostId { get; init; }
    public string? FilmId { get; init; }
    public string? Platform { get; init; }
    public string? Topic { get; init; }
    public string? Priority { get; init; }
    public bool? Spam { get; init; }
    public string? CreatedAt { get; init; }
    public string? Content { get; init; }
    public required string PayloadJson { get; init; }
}

public sealed record ValidationResult(bool Ok, NormalizedEvent? Event, string? Reason)
{
    public static ValidationResult Fail(string reason) => new(false, null, reason);
}

/// <summary>
/// Kiểm tra message type=event. Không giả định thêm schema ngoài các trường
/// đã quan sát trên stream thật; trường lạ vẫn nằm trong PayloadJson.
/// </summary>
public static class EventValidator
{
    private static readonly string[] Required = ["event_id", "run_id", "sequence_number", "payload"];

    public static ValidationResult Validate(JsonObject msg, string acceptedPipelineStage = "ANALYZED_ONLY")
    {
        foreach (var f in Required)
            if (msg.IsMissingOrNull(f)) return ValidationResult.Fail($"missing_{f}");

        if (msg["payload"] is not JsonObject p) return ValidationResult.Fail("payload_not_object");

        var stage = p.GetString("pipeline_stage");
        if (stage != acceptedPipelineStage) return ValidationResult.Fail($"pipeline_stage_{stage ?? "missing"}");

        var eventId = msg.GetString("event_id");
        var runId = msg.GetString("run_id");
        var seq = msg.GetInt64("sequence_number");
        if (eventId is null) return ValidationResult.Fail("invalid_event_id");
        if (runId is null) return ValidationResult.Fail("invalid_run_id");
        if (seq is null) return ValidationResult.Fail("invalid_sequence_number");

        return new ValidationResult(true, new NormalizedEvent
        {
            EventId = eventId,
            BusinessEventId = msg.GetString("business_event_id") ?? p.GetString("message_id"),
            RunId = runId,
            ParentRunId = msg.GetString("parent_run_id"),
            CycleId = msg.GetInt64("cycle_id"),
            SequenceNumber = seq.Value,
            EventTime = msg.GetString("event_time") ?? p.GetString("created_at"),
            SentAt = msg.GetDouble("sent_at"),
            SourceEventId = msg.GetString("source_event_id"),
            IsReplay = msg.GetBool("is_replay") ?? false,
            ScoringEligible = msg.GetBool("scoring_eligible"),
            Environment = msg.GetString("environment"),
            MessageId = p.GetString("message_id"),
            ParentMessageId = p.GetString("parent_message_id"),
            ConversationId = p.GetString("conversation_id"),
            SocialUserId = p.GetString("social_user_id"),
            PostId = p.GetString("post_id"),
            FilmId = p.GetString("film_id"),
            Platform = p.GetString("platform"),
            Topic = p.GetString("topic"),
            Priority = p.GetString("priority"),
            Spam = p.GetBool("spam"),
            CreatedAt = p.GetString("created_at"),
            Content = p.GetString("content"),
            PayloadJson = p.ToJsonString(),
        }, null);
    }
}
