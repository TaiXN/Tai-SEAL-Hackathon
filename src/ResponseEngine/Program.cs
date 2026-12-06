using System.Text.Json;
using Microsoft.Extensions.Options;
using ResponseEngine;
using ResponseEngine.Api;
using ResponseEngine.Dataset;
using ResponseEngine.Ingestion;
using ResponseEngine.Processing;
using ResponseEngine.Storage;

// Chế độ dòng lệnh:
//   dotnet run -- import-jsonl <file.jsonl> [...]   nạp lại frame (vd. data/fallback_frames.jsonl)
//   dotnet run -- import-dataset [--force]          nạp lại bộ Excel của BTC
Console.OutputEncoding = System.Text.Encoding.UTF8;

var command = args.FirstOrDefault(a => !a.StartsWith('-') && !a.Contains('='));
var commandArgs = command is null ? [] : args.SkipWhile(a => a != command).Skip(1).ToArray();

var builder = WebApplication.CreateBuilder(command is null ? args : []);
builder.Services.Configure<EngineOptions>(builder.Configuration.GetSection(EngineOptions.Section));
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(sp => new Db(sp.GetRequiredService<IOptions<EngineOptions>>().Value.DbPath));
builder.Services.AddSingleton<IngestRepository>();
builder.Services.AddSingleton<EventJobQueue>();
builder.Services.AddSingleton<JobSignal>();
builder.Services.AddSingleton<Ingestor>();
builder.Services.AddSingleton<DatasetImporter>();
builder.Services.AddSingleton<QueryService>();
builder.Services.AddSingleton<IEventProcessor, NoopEventProcessor>();
builder.Services.AddSingleton<Func<IWebSocketConnection>>(() => new ClientWebSocketConnection());
if (command is null)
{
    builder.Services.AddHostedService<IngestionService>();
    builder.Services.AddHostedService<EventProcessingService>();
}
builder.Services.ConfigureHttpJsonOptions(o =>
{
    o.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower;
    o.SerializerOptions.DictionaryKeyPolicy = null;
});
builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(20));

var app = builder.Build();
var opt = app.Services.GetRequiredService<IOptions<EngineOptions>>().Value;
app.Logger.LogInformation("Repo root: {Root} | DB: {Db}", RepoPaths.Root, opt.DbPath);

switch (command)
{
    case "import-jsonl":
        return ImportJsonl(app, commandArgs);
    case "import-dataset":
        app.Services.GetRequiredService<DatasetImporter>().ImportConfigured(force: commandArgs.Contains("--force"));
        return 0;
    case not null:
        Console.Error.WriteLine($"Lệnh không hỗ trợ: {command}. Dùng: import-jsonl <file>… | import-dataset [--force]");
        return 1;
}

if (opt.ImportDatasetOnStartup)
{
    try
    {
        app.Services.GetRequiredService<DatasetImporter>().ImportConfigured();
    }
    catch (Exception ex)
    {
        // Không để lỗi dataset làm dừng việc nhận WebSocket.
        app.Logger.LogError(ex, "Nạp dataset thất bại");
    }
}

app.MapGet("/api/health", () => Results.Ok(new { status = "ok", time = DateTimeOffset.Now }));

app.MapGet("/api/ingestion/status", (Ingestor ing, EventJobQueue queue) => new
{
    ws_status = ing.WsStatus,
    track = ing.TrackCode is null ? null : $"{ing.TrackCode}/{ing.Environment}",
    jobs = queue.Counts(),
    runs = ing.LastSeqByRun,
    stats = new
    {
        frames = Interlocked.Read(ref ing.Stats.Frames),
        events_new = Interlocked.Read(ref ing.Stats.EventsNew),
        events_duplicate = Interlocked.Read(ref ing.Stats.EventsDuplicate),
        events_rejected = Interlocked.Read(ref ing.Stats.EventsRejected),
        server_errors = Interlocked.Read(ref ing.Stats.ServerErrors),
        invalid_frames = Interlocked.Read(ref ing.Stats.InvalidFrames),
        sequence_gaps = Interlocked.Read(ref ing.Stats.SequenceGaps),
        reconnects = Interlocked.Read(ref ing.Stats.Reconnects),
        storage_failures = Interlocked.Read(ref ing.Stats.StorageFailures),
        last_frame_at = ing.Stats.LastFrameAt,
    },
});

app.MapGet("/api/events", (QueryService q, string? topic, string? status, string? conversation_id, int? limit) =>
    q.ListEvents(topic, status, conversation_id, limit ?? 50));
app.MapGet("/api/events/{eventId}", (QueryService q, string eventId) =>
    q.GetEvent(eventId) is { } e ? Results.Ok(e) : Results.NotFound());
app.MapGet("/api/events/topics", (QueryService q) => q.TopicCounts());
app.MapGet("/api/ingestion/gaps", (QueryService q, int? limit) => q.SequenceGaps(limit ?? 50));
app.MapGet("/api/dataset/summary", (QueryService q) => q.DatasetSummary());

app.Run();
return 0;

static int ImportJsonl(WebApplication app, string[] files)
{
    if (files.Length == 0)
    {
        Console.Error.WriteLine("Cách dùng: dotnet run -- import-jsonl <file.jsonl> [...]");
        return 1;
    }
    var ingestor = app.Services.GetRequiredService<Ingestor>();
    foreach (var file in files)
    {
        var n = 0;
        foreach (var line in File.ReadLines(file))
        {
            if (string.IsNullOrWhiteSpace(line)) continue;
            using var doc = JsonDocument.Parse(line);
            var data = doc.RootElement.GetProperty("data").GetString()!;
            var at = doc.RootElement.TryGetProperty("received_at", out var r) && r.ValueKind == JsonValueKind.Number
                ? r.GetInt64()
                : DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            ingestor.HandleFrame(data, at);
            n++;
        }
        Console.WriteLine($"[import] {file}: {n} frame");
    }
    var s = ingestor.Stats;
    Console.WriteLine($"[import] frames={s.Frames} new={s.EventsNew} duplicate={s.EventsDuplicate} rejected={s.EventsRejected}");
    return 0;
}

public partial class Program;
