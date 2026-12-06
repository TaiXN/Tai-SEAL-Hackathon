using System.Text.Json;
using System.Text.Json.Nodes;
using ResponseEngine;
using ResponseEngine.Ingestion;
using ResponseEngine.Storage;

namespace ResponseEngine.Tests;

public class ParserAndValidatorTests
{
    [Theory]
    [InlineData("""{"type":"connection_established"}""", MessageKind.ConnectionEstablished)]
    [InlineData("""{"type":"error","code":"READ_ONLY_STREAM"}""", MessageKind.Error)]
    [InlineData("""{"type":"weird"}""", MessageKind.Unknown)]
    [InlineData("""[1,2]""", MessageKind.Unknown)]
    [InlineData("not json", MessageKind.InvalidJson)]
    public void Parse_classifies_without_throwing(string raw, MessageKind kind) =>
        Assert.Equal(kind, MessageParser.Parse(raw).Kind);

    [Fact]
    public void Validate_accepts_analyzed_only_and_normalizes()
    {
        var msg = (JsonObject)JsonNode.Parse(Samples.Event())!;
        var r = EventValidator.Validate(msg);
        Assert.True(r.Ok);
        Assert.Equal("MSG007085", r.Event!.BusinessEventId);
        Assert.Equal("POST00184", r.Event.ConversationId);
        Assert.Equal("episode_availability", r.Event.Topic);
        Assert.Equal(false, r.Event.Spam);
        Assert.Contains("Bức thư Đồi Chè", JsonNode.Parse(r.Event.PayloadJson)!["content"]!.GetValue<string>());
    }

    [Fact]
    public void Validate_rejects_other_stage_and_missing_fields()
    {
        Assert.Equal("pipeline_stage_RAW",
            EventValidator.Validate((JsonObject)JsonNode.Parse(Samples.Event(stage: "RAW"))!).Reason);
        var noSeq = (JsonObject)JsonNode.Parse(Samples.Event(tweak: o => o.Remove("sequence_number")))!;
        Assert.Equal("missing_sequence_number", EventValidator.Validate(noSeq).Reason);
    }

    [Fact]
    public void Business_id_falls_back_to_payload_message_id()
    {
        var msg = (JsonObject)JsonNode.Parse(Samples.Event(tweak: o => o.Remove("business_event_id")))!;
        Assert.Equal("MSG007085", EventValidator.Validate(msg).Event!.BusinessEventId);
    }

    [Fact]
    public void Backoff_grows_and_caps()
    {
        var o = new ReconnectOptions { InitialDelayMs = 1000, MaxDelayMs = 30000, Factor = 2, Jitter = 0 };
        Assert.Equal([1000, 2000, 4000, 8000, 16000, 30000, 30000],
            new[] { 0, 1, 2, 3, 4, 5, 10 }.Select(a => Backoff.Delay(a, o)));
        var j = new ReconnectOptions { InitialDelayMs = 1000, MaxDelayMs = 30000, Factor = 2, Jitter = 0.2 };
        Assert.Equal(800, Backoff.Delay(0, j, () => 0));
        Assert.Equal(1200, Backoff.Delay(0, j, () => 1));
        Assert.True(Backoff.Delay(100, j, () => 1) <= 30000);
    }
}

public class IngestorTests
{
    [Fact]
    public void Saves_every_frame_filters_counts_redelivery_and_records_gaps()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        var notified = new List<string>();
        ing.NewEvent += e => notified.Add(e.EventId);

        ing.OnConnectionOpened(1);
        ing.HandleFrame(Samples.Connected, 1);
        ing.HandleFrame(Samples.Event("E1", 10), 2);
        ing.HandleFrame(Samples.Event("E1", 10), 3); // retry
        ing.HandleFrame(Samples.Event("E2", 13, "C2"), 4); // hụt 11, 12
        ing.HandleFrame(Samples.Event("E3", 14, stage: "RAW"), 5);
        ing.HandleFrame("""{"type":"error","code":"READ_ONLY_STREAM","message":"x"}""", 6);
        ing.HandleFrame("garbage", 7);
        ing.OnConnectionClosed(1006, "lost", 8);

        Assert.Equal(["E1", "E2"], notified);
        Assert.Equal(7, ing.Stats.Frames);
        Assert.Equal(2, ing.Stats.EventsNew);
        Assert.Equal(1, ing.Stats.EventsDuplicate);
        Assert.Equal(1, ing.Stats.EventsRejected);
        Assert.Equal(1, ing.Stats.ServerErrors);
        Assert.Equal(1, ing.Stats.InvalidFrames);
        Assert.Equal(1, ing.Stats.SequenceGaps);

        Assert.Equal(7, env.Scalar("SELECT COUNT(*) FROM raw_messages"));
        Assert.Equal(2, env.Scalar("SELECT COUNT(*) FROM raw_messages WHERE event_id = 'E1'"));
        Assert.Equal(2, env.Scalar("SELECT delivery_count FROM events WHERE event_id = 'E1'"));
        Assert.Equal(2, env.Scalar("SELECT COUNT(*) FROM events WHERE status = 'pending'"));
        Assert.Equal("pipeline_stage_RAW", env.ScalarText("SELECT reason FROM rejected_events"));
        Assert.Equal(2, env.Scalar("SELECT missing FROM sequence_gaps"));
        Assert.Equal("track_2", env.ScalarText("SELECT track_code FROM connections"));
        Assert.Equal(1006, env.Scalar("SELECT close_code FROM connections"));
        Assert.Equal("C2", env.ScalarText("SELECT conversation_id FROM events WHERE event_id = 'E2'"));
    }

    [Fact]
    public void After_restart_saved_events_are_not_requeued_and_gaps_still_detected()
    {
        using var env = new TestEnv();
        env.NewIngestor().HandleFrame(Samples.Event("E1", 5), 1);
        env.Reopen();

        var ing = env.NewIngestor();
        ing.HandleFrame(Samples.Event("E1", 5), 2);
        ing.HandleFrame(Samples.Event("E9", 9), 3);
        Assert.Equal(1, ing.Stats.EventsNew);
        Assert.Equal(1, ing.Stats.EventsDuplicate);
        Assert.Equal(3, env.Scalar("SELECT missing FROM sequence_gaps"));
    }

    [Fact]
    public void When_db_fails_frame_is_written_to_fallback_file()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        env.Db.Dispose(); // giả lập DB không ghi được
        ing.HandleFrame(Samples.Event("LOST?"), 123);

        Assert.Equal(1, ing.Stats.StorageFailures);
        var lines = File.ReadAllLines(env.Options.FallbackFile);
        Assert.Single(lines);
        using var doc = JsonDocument.Parse(lines[0]);
        Assert.Equal(123, doc.RootElement.GetProperty("received_at").GetInt64());
        Assert.Contains("LOST?", doc.RootElement.GetProperty("data").GetString());
    }

    [Fact]
    public async Task Client_reconnects_after_drop_and_stops_cleanly()
    {
        using var env = new TestEnv();
        var ing = env.NewIngestor();
        var conns = new List<FakeConnection>();
        var client = new TrackWebSocketClient(new Uri("wss://fake"), env.Options.Reconnect, 0, () =>
        {
            var c = new FakeConnection();
            lock (conns) conns.Add(c);
            return c;
        });
        client.Opened += ing.OnConnectionOpened;
        client.MessageReceived += ing.HandleFrame;
        client.Closed += ing.OnConnectionClosed;

        using var cts = new CancellationTokenSource();
        var run = client.RunAsync(cts.Token);

        await Wait.Until(() => conns.Count == 1 && conns[0].Connected);
        await conns[0].Incoming.Writer.WriteAsync(Samples.Event("A", 1));
        await conns[0].Incoming.Writer.WriteAsync(null); // server đóng
        await Wait.Until(() => conns.Count == 2 && conns[1].Connected);
        await conns[1].Incoming.Writer.WriteAsync(Samples.Event("B", 2));
        await Wait.Until(() => ing.Stats.EventsNew == 2);

        cts.Cancel();
        await run;
        Assert.Equal(2, conns.Count);
        Assert.Equal([1006L, 1000L], env.Db.Read(c =>
        {
            var list = new List<long>();
            using var r = c.Cmd(null, "SELECT close_code FROM connections ORDER BY id").ExecuteReader();
            while (r.Read()) list.Add(r.GetInt64(0));
            return list;
        }));
    }
}
