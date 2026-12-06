using ResponseEngine.Storage;

namespace ResponseEngine.Api;

/// <summary>Truy vấn chỉ-đọc phục vụ API/dashboard.</summary>
public sealed class QueryService(Db db)
{
    private static readonly string[] RefTables =
    [
        "ref_films", "ref_episodes", "ref_schedule_history", "ref_knowledge", "ref_qa",
        "ref_brand_policy", "ref_automation_policy", "ref_social_profiles",
    ];

    public List<Dictionary<string, object?>> ListEvents(string? topic, string? status, string? conversationId, int limit) =>
        db.Read(c =>
        {
            var cmd = c.Cmd(null, """
                SELECT event_id, business_event_id, sequence_number, run_id, is_replay, created_at, platform, topic,
                       priority, spam, film_id, conversation_id, parent_message_id, content, status, attempts,
                       delivery_count, last_error, processed_at
                FROM events
                WHERE (@topic IS NULL OR topic = @topic)
                  AND (@status IS NULL OR status = @status)
                  AND (@conv IS NULL OR conversation_id = @conv)
                ORDER BY first_raw_id DESC
                LIMIT @limit
                """, ("@topic", topic), ("@status", status), ("@conv", conversationId), ("@limit", Math.Clamp(limit, 1, 500)));
            return ReadAll(cmd);
        });

    public Dictionary<string, object?>? GetEvent(string eventId) =>
        db.Read(c => ReadAll(c.Cmd(null, "SELECT * FROM events WHERE event_id = @id", ("@id", eventId))).FirstOrDefault());

    public object DatasetSummary() =>
        db.Read(c => new
        {
            tables = RefTables.ToDictionary(t => t, t => (long)c.Cmd(null, $"SELECT COUNT(*) FROM {t}").ExecuteScalar()!),
            imports = ReadAll(c.Cmd(null, "SELECT workbook, file_name, sha256, imported_at, row_counts FROM dataset_imports")),
        });

    public Dictionary<string, long> TopicCounts() =>
        db.Read(c =>
        {
            var d = new Dictionary<string, long>();
            using var r = c.Cmd(null, "SELECT COALESCE(topic, '(null)'), COUNT(*) FROM events GROUP BY topic ORDER BY 2 DESC").ExecuteReader();
            while (r.Read()) d[r.GetString(0)] = r.GetInt64(1);
            return d;
        });

    public List<Dictionary<string, object?>> SequenceGaps(int limit) =>
        db.Read(c => ReadAll(c.Cmd(null, "SELECT * FROM sequence_gaps ORDER BY id DESC LIMIT @l", ("@l", limit))));

    private static List<Dictionary<string, object?>> ReadAll(Microsoft.Data.Sqlite.SqliteCommand cmd)
    {
        using (cmd)
        using (var r = cmd.ExecuteReader())
        {
            var list = new List<Dictionary<string, object?>>();
            while (r.Read())
            {
                var row = new Dictionary<string, object?>(r.FieldCount);
                for (var i = 0; i < r.FieldCount; i++) row[r.GetName(i)] = r.GetValueOrNull(i);
                list.Add(row);
            }
            return list;
        }
    }
}
