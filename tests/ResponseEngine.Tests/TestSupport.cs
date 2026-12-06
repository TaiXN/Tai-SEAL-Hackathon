using System.Text.Json.Nodes;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ResponseEngine;
using ResponseEngine.Ingestion;
using ResponseEngine.Processing;
using ResponseEngine.Storage;

namespace ResponseEngine.Tests;

/// <summary>Thư mục tạm + DB riêng cho mỗi test.</summary>
public sealed class TestEnv : IDisposable
{
    public string Dir { get; } = Directory.CreateTempSubdirectory("engine-test-").FullName;
    public EngineOptions Options { get; }
    public Db Db { get; private set; }
    public JobSignal Signal { get; } = new();

    public TestEnv()
    {
        Options = new EngineOptions
        {
            DataDir = Dir,
            WsUrl = "wss://fake/track",
            Reconnect = new ReconnectOptions { InitialDelayMs = 5, MaxDelayMs = 20, Factor = 2, Jitter = 0 },
            IdleTimeoutMs = 0,
            Worker = new WorkerOptions { Concurrency = 4, MaxAttempts = 3, PollIntervalMs = 20, RetryBaseMs = 5 },
        };
        Db = new Db(Options.DbPath);
    }

    public IOptions<EngineOptions> Opt => Microsoft.Extensions.Options.Options.Create(Options);

    public Ingestor NewIngestor() =>
        new(Opt, new IngestRepository(Db), Signal, NullLogger<Ingestor>.Instance);

    /// <summary>Đóng rồi mở lại DB (giả lập khởi động lại tiến trình).</summary>
    public void Reopen()
    {
        Db.Dispose();
        Db = new Db(Options.DbPath);
    }

    public long Scalar(string sql) => Db.Read(c => Convert.ToInt64(c.Cmd(null, sql).ExecuteScalar()));

    public string? ScalarText(string sql) => Db.Read(c => c.Cmd(null, sql).ExecuteScalar() as string);

    public void Dispose()
    {
        Db.Dispose();
        try
        {
            Directory.Delete(Dir, recursive: true);
        }
        catch
        {
            // file có thể còn bị giữ trên Windows – bỏ qua
        }
    }
}

public static class Samples
{
    public static string Event(string eventId = "EVT_1", long seq = 1, string conversationId = "POST00184",
        string stage = "ANALYZED_ONLY", Action<JsonObject>? tweak = null)
    {
        var o = new JsonObject
        {
            ["type"] = "event",
            ["environment"] = "OFFICIAL",
            ["event_id"] = eventId,
            ["business_event_id"] = "MSG007085",
            ["run_id"] = "SESSION_X_track_2",
            ["sequence_number"] = seq,
            ["event_time"] = "2026-09-21 02:12:18",
            ["is_replay"] = false,
            ["payload"] = new JsonObject
            {
                ["message_id"] = "MSG007085",
                ["pipeline_stage"] = stage,
                ["platform"] = "facebook",
                ["film_id"] = "FILM044",
                ["conversation_id"] = conversationId,
                ["content"] = "Theo lịch thì khi nào mình mở xem được tập 1 của Bức thư Đồi Chè?",
                ["created_at"] = "2026-09-21 02:12:18",
                ["topic"] = "episode_availability",
                ["spam"] = false,
            },
        };
        tweak?.Invoke(o);
        return o.ToJsonString();
    }

    public const string Connected =
        """{"type":"connection_established","track_code":"track_2","environment":"OFFICIAL","stream_mode":"shared_track"}""";
}

/// <summary>Kết nối WebSocket giả: test đẩy message vào, null = server đóng.</summary>
public sealed class FakeConnection : IWebSocketConnection
{
    public Channel<string?> Incoming { get; } = Channel.CreateUnbounded<string?>();
    public bool Connected { get; private set; }

    public Task ConnectAsync(Uri uri, CancellationToken ct)
    {
        Connected = true;
        return Task.CompletedTask;
    }

    public async Task<string?> ReceiveTextAsync(CancellationToken ct) => await Incoming.Reader.ReadAsync(ct);

    public int? CloseCode => 1006;
    public string? CloseReason => "test close";
    public Task CloseAsync(CancellationToken ct) => Task.CompletedTask;
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

public static class Wait
{
    public static async Task Until(Func<bool> cond, int timeoutMs = 5000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!cond())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Điều kiện không thỏa trong thời gian chờ");
            await Task.Delay(10);
        }
    }
}
