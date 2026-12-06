namespace ResponseEngine;

/// <summary>Cấu hình, đọc từ appsettings.json (mục "Engine") hoặc biến môi trường Engine__...</summary>
public sealed class EngineOptions
{
    public const string Section = "Engine";

    public string TrackId { get; set; } = "abb9378b-0c79-4cc0-a379-8c8ab8cf8ffe";
    public string? WsUrl { get; set; }
    public string ExpectedTrackCode { get; set; } = "track_2";
    public string ExpectedEnvironment { get; set; } = "OFFICIAL";
    public string AcceptedPipelineStage { get; set; } = "ANALYZED_ONLY";

    /// <summary>Thư mục dữ liệu (DB, file dự phòng). Đường dẫn tương đối tính từ thư mục gốc repo.</summary>
    public string DataDir { get; set; } = "data";
    public string DbFileName { get; set; } = "engine.db";

    /// <summary>Bộ dữ liệu Excel của BTC (tương đối từ thư mục gốc repo).</summary>
    public string FilmsWorkbook { get; set; } = "dataset/Social_Responder_02_Films.xlsm";
    public string UsersWorkbook { get; set; } = "dataset/Social_Responder_01_Users.xlsm";

    /// <summary>Tự nạp lại dataset khi khởi động nếu file thay đổi.</summary>
    public bool ImportDatasetOnStartup { get; set; } = true;

    /// <summary>Bật/tắt nhận WebSocket (tắt khi chỉ muốn chạy API trên dữ liệu đã lưu).</summary>
    public bool IngestionEnabled { get; set; } = true;

    /// <summary>Không nhận được message nào trong khoảng này thì chủ động reconnect. 0 = tắt.</summary>
    public int IdleTimeoutMs { get; set; } = 120_000;

    public ReconnectOptions Reconnect { get; set; } = new();
    public WorkerOptions Worker { get; set; } = new();

    public string ResolvedWsUrl => WsUrl ?? $"wss://hackathon.devcare.io.vn/api/v1/ws/tracks/{TrackId}";
    public string ResolvedDataDir => RepoPaths.Resolve(DataDir);
    public string FilmsWorkbookPath => RepoPaths.Resolve(FilmsWorkbook);
    public string UsersWorkbookPath => RepoPaths.Resolve(UsersWorkbook);
    public string DbPath => Path.Combine(ResolvedDataDir, DbFileName);
    public string FallbackFile => Path.Combine(ResolvedDataDir, "fallback_frames.jsonl");
}

public sealed class ReconnectOptions
{
    public int InitialDelayMs { get; set; } = 1_000;
    public int MaxDelayMs { get; set; } = 30_000;
    public double Factor { get; set; } = 2;
    public double Jitter { get; set; } = 0.2;
}

public sealed class WorkerOptions
{
    public int Concurrency { get; set; } = 4;
    public int MaxAttempts { get; set; } = 3;
    public int PollIntervalMs { get; set; } = 1_000;
    public int RetryBaseMs { get; set; } = 2_000;
}

/// <summary>Tìm thư mục gốc repo (chứa TaiSealHackathon.slnx) để đường dẫn tương đối ổn định dù chạy từ đâu.</summary>
public static class RepoPaths
{
    private static readonly Lazy<string> RootLazy = new(FindRoot);

    public static string Root => RootLazy.Value;

    public static string Resolve(string path) => Path.GetFullPath(Path.IsPathRooted(path) ? path : Path.Combine(Root, path));

    private static string FindRoot()
    {
        foreach (var start in new[] { Directory.GetCurrentDirectory(), AppContext.BaseDirectory })
        {
            for (var d = new DirectoryInfo(start); d is not null; d = d.Parent)
                if (File.Exists(Path.Combine(d.FullName, "TaiSealHackathon.slnx"))) return d.FullName;
        }
        return Directory.GetCurrentDirectory();
    }
}
