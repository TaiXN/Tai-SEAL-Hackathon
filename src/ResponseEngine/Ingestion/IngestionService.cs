using Microsoft.Extensions.Options;

namespace ResponseEngine.Ingestion;

/// <summary>Dịch vụ nền: giữ kết nối WebSocket và chuyển từng frame cho Ingestor.</summary>
public sealed class IngestionService(
    IOptions<EngineOptions> options,
    Ingestor ingestor,
    Func<IWebSocketConnection> connectionFactory,
    ILogger<IngestionService> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var opt = options.Value;
        if (!opt.IngestionEnabled)
        {
            log.LogInformation("Ingestion đang tắt (Engine:IngestionEnabled=false)");
            return;
        }
        await Task.Yield();

        var client = new TrackWebSocketClient(new Uri(opt.ResolvedWsUrl), opt.Reconnect, opt.IdleTimeoutMs, connectionFactory);
        client.StatusChanged += s =>
        {
            ingestor.WsStatus = s;
            log.LogInformation("[ws] {Status}", s);
        };
        client.Opened += at => ingestor.OnConnectionOpened(at);
        client.MessageReceived += (raw, at) => ingestor.HandleFrame(raw, at);
        client.Closed += (code, reason, at) =>
        {
            ingestor.OnConnectionClosed(code, reason, at);
            log.LogInformation("[ws] đóng code={Code} {Reason}", code, reason);
        };
        client.Error += ex => log.LogWarning("[ws] lỗi: {Message}", ex.Message);
        client.ReconnectScheduled += (attempt, delay) =>
        {
            ingestor.Stats.Inc(ref ingestor.Stats.Reconnects);
            log.LogInformation("[ws] reconnect lần {Attempt} sau {Delay}ms", attempt, delay);
        };
        client.IdleTimeout += () => log.LogWarning("[ws] quá lâu không có dữ liệu – reconnect");

        log.LogInformation("[ws] kết nối {Url}", opt.ResolvedWsUrl);
        await client.RunAsync(stoppingToken);
    }
}
