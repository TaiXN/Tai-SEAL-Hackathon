using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using ResponseEngine.Processing;
using ResponseEngine.Storage;

namespace ResponseEngine.Tests;

public class JobQueueTests
{
    private sealed class FuncProcessor(Func<QueuedEvent, Task> fn) : IEventProcessor
    {
        public Task ProcessAsync(QueuedEvent job, CancellationToken ct) => fn(job);
    }

    private static EventProcessingService Service(TestEnv env, Func<QueuedEvent, Task> fn) =>
        new(new EventJobQueue(env.Db), new FuncProcessor(fn), env.Signal, env.Opt, TimeProvider.System,
            NullLogger<EventProcessingService>.Instance);

    [Fact]
    public async Task Serial_within_conversation_parallel_across_conversations()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        var log = new ConcurrentQueue<string>();
        var svc = Service(env, async j =>
        {
            log.Enqueue($"start {j.EventId}");
            await Task.Delay(50);
            log.Enqueue($"end {j.EventId}");
        });
        ing.HandleFrame(Samples.Event("a1", 1, "A"), 1);
        ing.HandleFrame(Samples.Event("a2", 2, "A"), 2);
        ing.HandleFrame(Samples.Event("b1", 3, "B"), 3);

        await svc.StartAsync(CancellationToken.None);
        var queue = new EventJobQueue(env.Db);
        await Wait.Until(() => queue.Counts()["done"] == 3);
        await svc.StopAsync(CancellationToken.None);

        var l = log.ToList();
        Assert.True(l.IndexOf("end a1") < l.IndexOf("start a2"), "a2 chỉ chạy sau khi a1 xong");
        Assert.True(l.IndexOf("start b1") < l.IndexOf("end a1"), "B chạy song song với A");
    }

    [Fact]
    public async Task Failing_job_retries_with_backoff_then_fails_without_blocking_others()
    {
        using var env = new TestEnv();
        env.Options.Worker.MaxAttempts = 2;
        var ing = env.NewIngestor();
        var calls = new ConcurrentDictionary<string, int>();
        var svc = Service(env, j =>
        {
            calls.AddOrUpdate(j.EventId, 1, (_, n) => n + 1);
            return j.EventId == "bad" ? throw new InvalidOperationException("boom") : Task.CompletedTask;
        });
        ing.HandleFrame(Samples.Event("bad", 1, "A"), 1);
        ing.HandleFrame(Samples.Event("ok", 2, "B"), 2);

        await svc.StartAsync(CancellationToken.None);
        var queue = new EventJobQueue(env.Db);
        await Wait.Until(() => queue.Counts() is { } c && c["failed"] == 1 && c["done"] == 1);
        await svc.StopAsync(CancellationToken.None);

        Assert.Equal(2, calls["bad"]);
        Assert.Equal(1, calls["ok"]);
        Assert.Equal(2, env.Scalar("SELECT attempts FROM events WHERE event_id = 'bad'"));
        Assert.Contains("boom", env.ScalarText("SELECT last_error FROM events WHERE event_id = 'bad'"));
    }

    [Fact]
    public async Task Interrupted_jobs_are_recovered_and_finished_after_restart()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        for (var i = 1; i <= 20; i++) ing.HandleFrame(Samples.Event($"E{i}", i, $"C{i % 5}"), i);

        // "Crash" giữa lúc xử lý: nhận việc rồi bỏ đó, đóng DB không dọn dẹp.
        var q1 = new EventJobQueue(env.Db);
        Assert.NotNull(q1.TryClaim(100));
        Assert.NotNull(q1.TryClaim(100));
        Assert.Equal(2, env.Scalar("SELECT COUNT(*) FROM events WHERE status = 'processing'"));
        env.Reopen();

        var svc = Service(env, _ => Task.CompletedTask);
        await svc.StartAsync(CancellationToken.None);
        var queue = new EventJobQueue(env.Db);
        await Wait.Until(() => queue.Counts()["done"] == 20);
        await svc.StopAsync(CancellationToken.None);
        Assert.Equal(0, env.Scalar("SELECT COUNT(*) FROM events WHERE status <> 'done'"));
    }

    [Fact]
    public async Task Stop_waits_for_running_job()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        var started = new TaskCompletionSource();
        var finished = false;
        var svc = Service(env, async _ =>
        {
            started.TrySetResult();
            await Task.Delay(150);
            finished = true;
        });
        ing.HandleFrame(Samples.Event("x", 1), 1);
        await svc.StartAsync(CancellationToken.None);
        await started.Task;
        await svc.StopAsync(CancellationToken.None);
        Assert.True(finished);
        Assert.Equal("done", env.ScalarText("SELECT status FROM events WHERE event_id = 'x'"));
    }
}
