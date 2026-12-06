namespace ResponseEngine.Ingestion;

public static class Backoff
{
    /// <summary>Exponential backoff có jitter và trần tối đa. attempt bắt đầu từ 0.</summary>
    public static int Delay(int attempt, ReconnectOptions o, Func<double>? rand = null)
    {
        rand ??= Random.Shared.NextDouble;
        var baseMs = Math.Min(o.MaxDelayMs, o.InitialDelayMs * Math.Pow(o.Factor, Math.Min(attempt, 30)));
        var spread = baseMs * o.Jitter;
        var delay = baseMs - spread + rand() * 2 * spread;
        return (int)Math.Clamp(Math.Round(delay), 0, o.MaxDelayMs);
    }
}
