using System.Net.WebSockets;
using System.Text;

namespace ResponseEngine.Ingestion;

/// <summary>Trừu tượng hóa một kết nối WebSocket (để test bằng kết nối giả).</summary>
public interface IWebSocketConnection : IAsyncDisposable
{
    Task ConnectAsync(Uri uri, CancellationToken ct);

    /// <summary>Trả về message text kế tiếp, hoặc null khi server đóng kết nối.</summary>
    Task<string?> ReceiveTextAsync(CancellationToken ct);

    int? CloseCode { get; }
    string? CloseReason { get; }
    Task CloseAsync(CancellationToken ct);
}

public sealed class ClientWebSocketConnection : IWebSocketConnection
{
    private readonly ClientWebSocket _ws = new();
    private readonly byte[] _buffer = new byte[16 * 1024];

    public ClientWebSocketConnection() => _ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(30);

    public int? CloseCode { get; private set; }
    public string? CloseReason { get; private set; }

    public Task ConnectAsync(Uri uri, CancellationToken ct) => _ws.ConnectAsync(uri, ct);

    public async Task<string?> ReceiveTextAsync(CancellationToken ct)
    {
        using var ms = new MemoryStream();
        while (true)
        {
            var r = await _ws.ReceiveAsync(_buffer, ct);
            if (r.MessageType == WebSocketMessageType.Close)
            {
                CloseCode = (int?)_ws.CloseStatus;
                CloseReason = _ws.CloseStatusDescription;
                try
                {
                    await _ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);
                }
                catch
                {
                    // kết nối đã hỏng – bỏ qua
                }
                return null;
            }
            ms.Write(_buffer, 0, r.Count);
            if (r.EndOfMessage) return Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
        }
    }

    public async Task CloseAsync(CancellationToken ct)
    {
        if (_ws.State is WebSocketState.Open or WebSocketState.CloseReceived)
            await _ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "client stop", ct);
    }

    public ValueTask DisposeAsync()
    {
        _ws.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Giữ kết nối tới track: nhận message, tự reconnect với backoff có trần,
/// chủ động reconnect nếu quá lâu không có dữ liệu. Chỉ nhận – không gửi ACK hay bản tin nào.
/// </summary>
public sealed class TrackWebSocketClient(
    Uri uri,
    ReconnectOptions reconnect,
    int idleTimeoutMs,
    Func<IWebSocketConnection> connectionFactory,
    TimeProvider? time = null)
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;

    public event Action<string>? StatusChanged;
    public event Action<long>? Opened;
    public event Action<string, long>? MessageReceived;
    public event Action<int?, string?, long>? Closed;
    public event Action<Exception>? Error;
    public event Action<int, int>? ReconnectScheduled; // attempt, delayMs
    public event Action? IdleTimeout;

    private long Now => _time.GetUtcNow().ToUnixTimeMilliseconds();

    public async Task RunAsync(CancellationToken ct)
    {
        var attempt = 0;
        while (!ct.IsCancellationRequested)
        {
            StatusChanged?.Invoke("connecting");
            var opened = false;
            int? closeCode = null;
            string? closeReason = null;

            await using (var conn = connectionFactory())
            {
                try
                {
                    await conn.ConnectAsync(uri, ct);
                    opened = true;
                    attempt = 0;
                    StatusChanged?.Invoke("open");
                    Opened?.Invoke(Now);

                    while (true)
                    {
                        using var idle = CancellationTokenSource.CreateLinkedTokenSource(ct);
                        if (idleTimeoutMs > 0) idle.CancelAfter(idleTimeoutMs);
                        string? msg;
                        try
                        {
                            msg = await conn.ReceiveTextAsync(idle.Token);
                        }
                        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                        {
                            IdleTimeout?.Invoke();
                            (closeCode, closeReason) = (4000, "idle timeout");
                            break;
                        }
                        if (msg is null)
                        {
                            (closeCode, closeReason) = (conn.CloseCode, conn.CloseReason);
                            break;
                        }
                        // Lưu ngay (đồng bộ, ~ms) trước khi nhận message tiếp theo.
                        MessageReceived?.Invoke(msg, Now);
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    (closeCode, closeReason) = (1000, "client stop");
                    try
                    {
                        using var t = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                        await conn.CloseAsync(t.Token);
                    }
                    catch
                    {
                        // bỏ qua – đang dừng
                    }
                }
                catch (Exception ex)
                {
                    Error?.Invoke(ex);
                    (closeCode, closeReason) = (1006, ex.Message);
                }
            }

            if (opened) Closed?.Invoke(closeCode, closeReason, Now);
            if (ct.IsCancellationRequested) break;

            var delay = Backoff.Delay(attempt++, reconnect);
            StatusChanged?.Invoke("reconnecting");
            ReconnectScheduled?.Invoke(attempt, delay);
            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(delay), _time, ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
        StatusChanged?.Invoke("stopped");
    }
}
