using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using ResponseEngine.Storage;

namespace ResponseEngine.Dataset;

public enum ColType
{
    Text,
    Int,
    Bool,
}

public sealed record ColumnMap(string Header, string Column, ColType Type = ColType.Text, bool Required = false);

public sealed record SheetMap(string Sheet, string Table, ColumnMap[] Columns);

public sealed record ImportResult(string Workbook, string FileName, bool Skipped, Dictionary<string, int> RowCounts);

/// <summary>
/// Nạp bộ dữ liệu Excel của BTC vào các bảng ref_* (thay toàn bộ, trong 1 transaction).
/// Bỏ qua nếu file không đổi (so SHA-256). Chỉ đọc giá trị ô, không chạy macro.
/// </summary>
public sealed class DatasetImporter(Db db, IOptions<EngineOptions> options, ILogger<DatasetImporter> log)
{
    public static readonly SheetMap[] FilmsSheets =
    [
        new("Films", "ref_films",
        [
            new("film_id", "film_id", Required: true), new("title", "title", Required: true),
            new("content_type", "content_type"), new("genre", "genre"), new("subgenre", "subgenre"),
            new("language", "language"), new("origin_country", "origin_country"), new("age_rating", "age_rating"),
            new("release_at", "release_at"), new("runtime_minutes", "runtime_minutes", ColType.Int),
            new("synopsis", "synopsis"), new("access_tier", "access_tier"), new("status", "status"),
        ]),
        new("Episodes", "ref_episodes",
        [
            new("episode_id", "episode_id", Required: true), new("film_id", "film_id", Required: true),
            new("season", "season", ColType.Int), new("episode_number", "episode_number", ColType.Int),
            new("episode_title", "episode_title"), new("runtime_minutes", "runtime_minutes", ColType.Int),
            new("available_from", "available_from"), new("is_finale", "is_finale", ColType.Bool),
        ]),
        new("Schedule_History", "ref_schedule_history",
        [
            new("schedule_id", "schedule_id", Required: true), new("film_id", "film_id", Required: true),
            new("episode_id", "episode_id"), new("announced_at", "announced_at"),
            new("scheduled_release_at", "scheduled_release_at"), new("valid_from", "valid_from", Required: true),
            new("valid_to", "valid_to"), new("channel", "channel"), new("note", "note"),
        ]),
        new("Knowledge", "ref_knowledge",
        [
            new("source_id", "source_id", Required: true), new("category", "category"), new("topic", "topic"),
            new("title", "title"), new("sub_title", "sub_title"), new("content", "content"), new("text", "text"),
            new("urls", "urls"), new("film_id", "film_id"), new("valid_from", "valid_from", Required: true),
            new("valid_to", "valid_to"), new("updated_at", "updated_at"),
        ]),
        new("Brand_Policy", "ref_brand_policy",
        [
            new("policy_id", "policy_id", Required: true), new("policy_group", "policy_group"), new("rule", "rule"),
            new("severity", "severity"), new("example", "example"), new("effective_from", "effective_from"),
        ]),
        new("Automation_Policy", "ref_automation_policy",
        [
            new("rule_id", "rule_id", Required: true), new("rule_type", "rule_type"), new("condition", "condition"),
            new("action", "action"), new("setting_value", "setting_value"), new("comment", "comment"),
        ]),
    ];

    public static readonly SheetMap[] UsersSheets =
    [
        new("Social_Profiles", "ref_social_profiles",
        [
            new("social_user_id", "social_user_id", Required: true), new("platform", "platform"),
            new("display_alias", "display_alias"), new("profile_created_at", "profile_created_at"),
            new("is_brand_account", "is_brand_account", ColType.Bool), new("moderation_note", "moderation_note"),
        ]),
    ];

    /// <summary>Nạp các workbook đã cấu hình; file không tồn tại thì cảnh báo và bỏ qua.</summary>
    public List<ImportResult> ImportConfigured(bool force = false)
    {
        var opt = options.Value;
        var results = new List<ImportResult>();
        foreach (var (workbook, path) in new[] { ("films", opt.FilmsWorkbookPath), ("users", opt.UsersWorkbookPath) })
        {
            if (!File.Exists(path))
            {
                log.LogWarning("Không thấy file dữ liệu {Workbook}: {Path}", workbook, path);
                continue;
            }
            var r = Import(workbook, path, force);
            log.LogInformation(r.Skipped
                ? "Dữ liệu {Workbook} không đổi – bỏ qua ({File})"
                : "Đã nạp {Workbook} từ {File}: {Counts}", r.Workbook, r.FileName, JsonSerializer.Serialize(r.RowCounts));
            results.Add(r);
        }
        return results;
    }

    public ImportResult Import(string workbook, string path, bool force = false)
    {
        var sheets = workbook switch
        {
            "films" => FilmsSheets,
            "users" => UsersSheets,
            _ => throw new ArgumentException($"Workbook không hỗ trợ: {workbook}"),
        };
        var fileName = Path.GetFileName(path);
        var sha = System.Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(path)));

        var previous = db.Read(c => c.Cmd(null, "SELECT sha256 FROM dataset_imports WHERE workbook = @w", ("@w", workbook))
            .ExecuteScalar() as string);
        if (!force && previous == sha) return new ImportResult(workbook, fileName, true, []);

        var wanted = sheets.Select(s => s.Sheet).ToHashSet();
        if (workbook == "films") wanted.Add("QA");
        var data = XlsxReader.Read(path, wanted);

        var counts = db.Write((c, tx) =>
        {
            var counts = new Dictionary<string, int>();
            foreach (var map in sheets)
            {
                if (!data.TryGetValue(map.Sheet, out var rows))
                    throw new InvalidDataException($"{fileName}: thiếu sheet {map.Sheet}");
                counts[map.Table] = LoadSheet(c, tx, map, rows, fileName);
            }
            if (workbook == "films")
            {
                if (!data.TryGetValue("QA", out var qa)) throw new InvalidDataException($"{fileName}: thiếu sheet QA");
                counts["ref_qa"] = LoadQa(c, tx, qa);
            }
            c.Cmd(tx, """
                INSERT INTO dataset_imports(workbook, file_name, sha256, imported_at, row_counts)
                VALUES (@w, @f, @s, @at, @rc)
                ON CONFLICT(workbook) DO UPDATE SET file_name = excluded.file_name, sha256 = excluded.sha256,
                  imported_at = excluded.imported_at, row_counts = excluded.row_counts
                """,
                ("@w", workbook), ("@f", fileName), ("@s", sha), ("@at", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
                ("@rc", JsonSerializer.Serialize(counts))).ExecuteNonQuery();
            return counts;
        });
        return new ImportResult(workbook, fileName, false, counts);
    }

    private static int LoadSheet(SqliteConnection c, SqliteTransaction tx, SheetMap map, List<string?[]> rows, string fileName)
    {
        if (rows.Count == 0) throw new InvalidDataException($"{fileName}/{map.Sheet}: sheet rỗng");
        var header = rows[0].Select(h => h?.Trim()).ToList();
        var idx = map.Columns.Select(col =>
        {
            var i = header.IndexOf(col.Header);
            if (i < 0) throw new InvalidDataException($"{fileName}/{map.Sheet}: thiếu cột {col.Header}");
            return i;
        }).ToArray();

        c.Cmd(tx, $"DELETE FROM {map.Table}").ExecuteNonQuery();
        var cols = string.Join(", ", map.Columns.Select(x => x.Column));
        var pars = string.Join(", ", map.Columns.Select((_, i) => $"@p{i}"));
        using var cmd = c.Cmd(tx, $"INSERT INTO {map.Table} ({cols}) VALUES ({pars})");
        for (var i = 0; i < map.Columns.Length; i++) cmd.Parameters.Add(new SqliteParameter($"@p{i}", null));

        var n = 0;
        for (var r = 1; r < rows.Count; r++)
        {
            var row = rows[r];
            if (row.All(string.IsNullOrWhiteSpace)) continue;
            for (var i = 0; i < map.Columns.Length; i++)
            {
                var col = map.Columns[i];
                var raw = idx[i] < row.Length ? row[idx[i]] : null;
                var value = ConvertCell(raw, col.Type, $"{map.Sheet} dòng {r + 1} cột {col.Header}");
                if (col.Required && value is null)
                    throw new InvalidDataException($"{fileName}/{map.Sheet} dòng {r + 1}: cột {col.Header} bắt buộc nhưng trống");
                cmd.Parameters[i].Value = value ?? DBNull.Value;
            }
            cmd.ExecuteNonQuery();
            n++;
        }
        return n;
    }

    /// <summary>Sheet QA có dòng tiêu đề nhóm ("I. Tổng quan…") xen giữa các câu hỏi.</summary>
    private static int LoadQa(SqliteConnection c, SqliteTransaction tx, List<string?[]> rows)
    {
        c.Cmd(tx, "DELETE FROM ref_qa").ExecuteNonQuery();
        string? section = null;
        var n = 0;
        foreach (var row in rows.Skip(1))
        {
            var stt = Cell(row, 0);
            var q = Cell(row, 1);
            var a = Cell(row, 2);
            if (stt is null) continue;
            if (q is null && a is null)
            {
                section = stt;
                continue;
            }
            var num = (long)ParseNumber(stt, "QA STT");
            c.Cmd(tx, "INSERT INTO ref_qa(qa_id, stt, section, question, answer) VALUES (@id, @stt, @sec, @q, @a)",
                ("@id", $"QA{num:00}"), ("@stt", num), ("@sec", section), ("@q", q), ("@a", a)).ExecuteNonQuery();
            n++;
        }
        return n;
    }

    private static string? Cell(string?[] row, int i) =>
        i < row.Length && !string.IsNullOrWhiteSpace(row[i]) ? row[i]!.Trim() : null;

    private static object? ConvertCell(string? raw, ColType type, string where)
    {
        if (string.IsNullOrWhiteSpace(raw)) return null;
        var s = raw.Trim();
        return type switch
        {
            ColType.Int => (long)ParseNumber(s, where),
            ColType.Bool => s.ToLowerInvariant() switch
            {
                "1" or "1.0" or "true" => 1L,
                "0" or "0.0" or "false" => 0L,
                _ => throw new InvalidDataException($"{where}: giá trị boolean không hợp lệ '{s}'"),
            },
            _ => s,
        };
    }

    private static double ParseNumber(string s, string where)
    {
        if (!double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out var d))
            throw new InvalidDataException($"{where}: không phải số '{s}'");
        if (d != Math.Floor(d)) throw new InvalidDataException($"{where}: không phải số nguyên '{s}'");
        return d;
    }
}
