using System.Text.Json;
using Microsoft.Extensions.Options;
using ResponseEngine.Processing;
using ResponseEngine.Storage;

namespace ResponseEngine.Ingestion;

/// <summary>
/// Xử lý từng frame: parse → validate → lưu bền vững (1 transaction) → đánh thức hàng đợi.
/// Không giữ dữ liệu chưa lưu trong RAM. Nếu DB lỗi, frame được ghi đồng bộ ra file dự phòng.
/// </summary>
public sealed class Ingestor
{
    private readonly EngineOptions _opt;
    private readonly IngestRepository _repo;
    private readonly JobSignal _signal;
    private readonly ILogger<Ingestor> _log;
    private readonly Lock _fallbackGate = new();

    public IngestionStats Stats { get; } = new();
    public string WsStatus { get; set; } = "idle";
    public long? ConnectionId { get; private set; }
    public string? TrackCode { get; private set; }
    public string? Environment { get; private set; }

    /// <summary>Phát ra khi có event mới (không trùng) đã lưu.</summary>
    public event Action<NormalizedEvent>? NewEvent;

    public Ingestor(IOptions<EngineOptions> opt, IngestRepository repo, JobSignal signal, ILogger<Ingestor> log)
    {
        _opt = opt.Value;
        _repo = repo;
        _signal = signal;
        _log = log;
    }

    public IReadOnlyDictionary<string, long> LastSeqByRun => _repo.LastSeqByRun;

    public void OnConnectionOpened(long at)
    {
        ConnectionId = Safe(() => _repo.OpenConnection(_opt.ResolvedWsUrl, at));
    }

    public void OnConnectionClosed(int? code, string? reason, long at)
    {
        var id = ConnectionId;
        ConnectionId = null;
        Safe(() =>
        {
            _repo.CloseConnection(id, code, reason, at);
            return 0;
        });
    }

    public void HandleFrame(string raw, long receivedAt)
    {
        Stats.Inc(ref Stats.Frames);
        Stats.LastFrameAt = receivedAt;
        var parsed = MessageParser.Parse(raw);

        ValidationResult? validated = null;
        var frame = new Frame(ConnectionId, receivedAt, parsed.KindName, raw);
        if (parsed.Kind == MessageKind.Event)
        {
            validated = EventValidator.Validate(parsed.Message!, _opt.AcceptedPipelineStage);
            frame = frame with
            {
                EventId = parsed.Message!.GetString("event_id"),
                Event = validated.Event,
                RejectReason = validated.Reason,
            };
        }

        SaveResult saved;
        try
        {
            saved = _repo.SaveFrame(frame);
        }
        catch (Exception ex)
        {
            // Không được mất frame: ghi đồng bộ ra file dự phòng để nạp lại sau (import-jsonl).
            Stats.Inc(ref Stats.StorageFailures);
            WriteFallback(raw, receivedAt);
            _log.LogError(ex, "Lỗi ghi DB – frame đã ghi ra {File}", _opt.FallbackFile);
            return;
        }

        switch (parsed.Kind)
        {
            case MessageKind.ConnectionEstablished:
                OnConnectionEstablished(parsed);
                break;
            case MessageKind.Event:
                OnEventSaved(validated!, saved);
                break;
            case MessageKind.Error:
                Stats.Inc(ref Stats.ServerErrors);
                _log.LogWarning("Server error {Code}: {Message}",
                    parsed.Message!.GetString("code"), parsed.Message!.GetString("message"));
                break;
            case MessageKind.InvalidJson:
                Stats.Inc(ref Stats.InvalidFrames);
                _log.LogWarning("Frame không phải JSON hợp lệ: {Error}", parsed.Error);
                break;
            default:
                _log.LogInformation("Message không rõ loại: {Raw}", Truncate(raw, 200));
                break;
        }
    }

    private void OnConnectionEstablished(ParsedMessage parsed)
    {
        var m = parsed.Message!;
        TrackCode = m.GetString("track_code");
        Environment = m.GetString("environment");
        Safe(() =>
        {
            _repo.SetConnectionInfo(ConnectionId, TrackCode, Environment, m.GetString("stream_mode"));
            return 0;
        });
        _log.LogInformation("connection_established track={Track} env={Env} mode={Mode}",
            TrackCode, Environment, m.GetString("stream_mode"));
        if (TrackCode != _opt.ExpectedTrackCode || Environment != _opt.ExpectedEnvironment)
            _log.LogWarning("SAI track/môi trường: track={Track} env={Env} (mong đợi {ET}/{EE})",
                TrackCode, Environment, _opt.ExpectedTrackCode, _opt.ExpectedEnvironment);
    }

    private void OnEventSaved(ValidationResult validated, SaveResult saved)
    {
        if (!validated.Ok)
        {
            Stats.Inc(ref Stats.EventsRejected);
            _log.LogDebug("Bỏ qua event: {Reason}", validated.Reason);
            return;
        }
        var e = validated.Event!;
        if (saved.Gap is { } g)
        {
            Stats.Inc(ref Stats.SequenceGaps);
            _log.LogWarning("Hụt {Missing} bản tin run={Run}: {From} → {To}", g.Missing, g.RunId, g.From, g.To);
        }
        if (saved.Duplicate)
        {
            Stats.Inc(ref Stats.EventsDuplicate);
            _log.LogInformation("Nhận lại {EventId} (lần {N}) – đã lưu, không xử lý lại", e.EventId, saved.DeliveryCount);
            return;
        }
        Stats.Inc(ref Stats.EventsNew);
        _log.LogInformation("#{Seq} {Biz} {Topic}/{Platform} conv={Conv}{Replay} | {Content}",
            e.SequenceNumber, e.BusinessEventId, e.Topic, e.Platform, e.ConversationId,
            e.IsReplay ? " (replay)" : "", Truncate(e.Content, 70));
        NewEvent?.Invoke(e);
        _signal.Notify();
    }

    private void WriteFallback(string raw, long receivedAt)
    {
        lock (_fallbackGate)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_opt.FallbackFile)!);
            var line = JsonSerializer.Serialize(new { received_at = receivedAt, data = raw });
            using var fs = new FileStream(_opt.FallbackFile, FileMode.Append, FileAccess.Write, FileShare.Read);
            using var w = new StreamWriter(fs);
            w.WriteLine(line);
            w.Flush();
            fs.Flush(flushToDisk: true);
        }
    }

    private T? Safe<T>(Func<T> fn)
    {
        try
        {
            return fn();
        }
        catch (Exception ex)
        {
            Stats.Inc(ref Stats.StorageFailures);
            _log.LogError(ex, "Lỗi ghi DB (metadata kết nối)");
            return default;
        }
    }

    private static string? Truncate(string? s, int n) => s is { Length: > 0 } && s.Length > n ? s[..n] + "…" : s;
}

public sealed class IngestionStats
{
    public long Frames;
    public long EventsNew;
    public long EventsDuplicate;
    public long EventsRejected;
    public long ServerErrors;
    public long InvalidFrames;
    public long SequenceGaps;
    public long Reconnects;
    public long StorageFailures;
    public long? LastFrameAt;

    public void Inc(ref long field) => Interlocked.Increment(ref field);
}
