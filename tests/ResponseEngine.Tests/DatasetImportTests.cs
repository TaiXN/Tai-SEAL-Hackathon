using Microsoft.Extensions.Logging.Abstractions;
using ResponseEngine;
using ResponseEngine.Dataset;

namespace ResponseEngine.Tests;

/// <summary>Kiểm thử trên đúng file Excel của BTC trong thư mục dataset/.</summary>
public class DatasetImportTests
{
    private static string FilmsPath => RepoPaths.Resolve("dataset/Social_Responder_02_Films.xlsm");
    private static string UsersPath => RepoPaths.Resolve("dataset/Social_Responder_01_Users.xlsm");

    [Fact]
    public void Column_index_from_cell_ref()
    {
        Assert.Equal(0, XlsxReader.ColumnIndex("A1"));
        Assert.Equal(25, XlsxReader.ColumnIndex("Z9"));
        Assert.Equal(26, XlsxReader.ColumnIndex("AA10"));
    }

    [Fact]
    public void Imports_films_workbook_with_expected_counts_and_temporal_rows()
    {
        Assert.True(File.Exists(FilmsPath), $"Thiếu {FilmsPath}");
        using var env = new TestEnv();
        var importer = new DatasetImporter(env.Db, env.Opt, NullLogger<DatasetImporter>.Instance);

        var r = importer.Import("films", FilmsPath);
        Assert.False(r.Skipped);
        // Số dòng theo sheet Dataset_Profile của BTC; QA có 18 câu (bỏ 3 dòng tiêu đề nhóm).
        Assert.Equal(540, r.RowCounts["ref_films"]);
        Assert.Equal(3097, r.RowCounts["ref_episodes"]);
        Assert.Equal(3098, r.RowCounts["ref_schedule_history"]);
        Assert.Equal(3663, r.RowCounts["ref_knowledge"]);
        Assert.Equal(12, r.RowCounts["ref_brand_policy"]);
        Assert.Equal(12, r.RowCounts["ref_automation_policy"]);
        Assert.Equal(18, r.RowCounts["ref_qa"]);

        // Kiểu dữ liệu đã chuyển đúng (Excel lưu "1.0").
        Assert.Equal(3, env.Scalar("SELECT episode_number FROM ref_episodes WHERE episode_id = 'EP001-03'"));
        Assert.Equal("Gói CINE bao nhiêu tiền?", env.ScalarText("SELECT question FROM ref_qa WHERE qa_id = 'QA05'"));
        Assert.Equal("II. Gói cước và thanh toán", env.ScalarText("SELECT section FROM ref_qa WHERE qa_id = 'QA05'"));

        // Lịch Frost & Glow tập 3 theo thời điểm hỏi (bẫy của đề).
        const string sql = """
            SELECT scheduled_release_at FROM ref_schedule_history
            WHERE episode_id = 'EP001-03' AND valid_from <= '{0}' AND (valid_to IS NULL OR valid_to > '{0}')
            """;
        Assert.Equal("2026-10-09 19:00:00", env.ScalarText(string.Format(sql, "2026-10-05 12:00:00")));
        Assert.Equal("2026-10-10 19:00:00", env.ScalarText(string.Format(sql, "2026-10-07 09:00:00")));

        // Lần 2 file không đổi → bỏ qua.
        Assert.True(importer.Import("films", FilmsPath).Skipped);
        Assert.False(importer.Import("films", FilmsPath, force: true).Skipped);
        Assert.Equal(540, env.Scalar("SELECT COUNT(*) FROM ref_films"));
    }

    [Fact]
    public void Imports_social_profiles_from_users_workbook()
    {
        Assert.True(File.Exists(UsersPath), $"Thiếu {UsersPath}");
        using var env = new TestEnv();
        var r = new DatasetImporter(env.Db, env.Opt, NullLogger<DatasetImporter>.Instance).Import("users", UsersPath);
        Assert.Equal(5900, r.RowCounts["ref_social_profiles"]);
        Assert.Equal(0, env.Scalar("SELECT is_brand_account FROM ref_social_profiles WHERE social_user_id = 'SOC0001'"));
    }
}
