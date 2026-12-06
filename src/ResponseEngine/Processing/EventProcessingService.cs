using Microsoft.Extensions.Options;
using ResponseEngine.Storage;

namespace ResponseEngine.Processing;

/// <summary>Tín hiệu "có việc mới" từ ingestion sang worker (không mang dữ liệu – dữ liệu nằm trong DB).</summary>
public sealed class JobSignal
{
    private readonly SemaphoreSlim _sem = new(0, 1);

    public void Notify()
    {
        try
        {
            _sem.Release();
        }
        catch (SemaphoreFullException)
        {
            // đã có tín hiệu đang chờ
        }
    }

    public Task<bool> WaitAsync(int timeoutMs, CancellationToken ct) => _sem.WaitAsync(timeoutMs, ct);
}

/// <summary>Bước xử lý một event (AI engine sẽ cài đặt interface này).</summary>
public interface IEventProcessor
{
    Task ProcessAsync(QueuedEvent job, CancellationToken ct);
}

/// <summary>Tạm thời: chưa có AI engine, chỉ đánh dấu đã xử lý.</summary>
public sealed class NoopEventProcessor : IEventProcessor
{
    public Task ProcessAsync(QueuedEvent job, CancellationToken ct) => Task.CompletedTask;
}

/// <summary>
/// Worker lấy việc từ hàng đợi bền vững. Khi khởi động, đưa việc dở dang (do crash) về pending.
/// Khi dừng, ngừng nhận việc mới và chờ việc đang chạy xong.
/// </summary>
public sealed class EventProcessingService(
    EventJobQueue queue,
    IEventProcessor processor,
    JobSignal signal,
    IOptions<EngineOptions> options,
    TimeProvider time,
    ILogger<EventProcessingService> log) : BackgroundService
{
    private readonly WorkerOptions _opt = options.Value.Worker;
    private readonly HashSet<Task> _running = [];

    private long Now => time.GetUtcNow().ToUnixTimeMilliseconds();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        var recovered = queue.RecoverInterrupted();
        if (recovered > 0) log.LogInformation("[queue] khôi phục {N} event đang xử lý dở từ lần chạy trước", recovered);

        while (!stoppingToken.IsCancellationRequested)
        {
            _running.RemoveWhere(t => t.IsCompleted);
            while (_running.Count < _opt.Concurrency && queue.TryClaim(Now) is { } job)
                _running.Add(RunJobAsync(job));

            try
            {
                var wake = signal.WaitAsync(_opt.PollIntervalMs, stoppingToken);
                if (_running.Count > 0) await Task.WhenAny(wake, Task.WhenAny(_running));
                else await wake;
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        // Dừng êm: chờ việc đang chạy xong để không để lại trạng thái 'processing'.
        await Task.WhenAll(_running);
    }

    private async Task RunJobAsync(QueuedEvent job)
    {
        try
        {
            await processor.ProcessAsync(job, CancellationToken.None);
            queue.Complete(job.EventId, Now);
        }
        catch (Exception ex)
        {
            var status = queue.Fail(job, ex.ToString(), _opt.MaxAttempts, _opt.RetryBaseMs, Now);
            log.LogError("[queue] {EventId} lỗi lần {Attempt} → {Status}: {Message}", job.EventId, job.Attempts, status, ex.Message);
        }
        finally
        {
            signal.Notify();
        }
    }
}
