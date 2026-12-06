using System.Text.Json;
using System.Text.Json.Nodes;

namespace ResponseEngine.Ingestion;

public enum MessageKind
{
    ConnectionEstablished,
    Event,
    Error,
    Unknown,
    InvalidJson,
}

public sealed record ParsedMessage(MessageKind Kind, string Raw, JsonObject? Message, string? Error = null)
{
    public string KindName => Kind switch
    {
        MessageKind.ConnectionEstablished => "connection_established",
        MessageKind.Event => "event",
        MessageKind.Error => "error",
        MessageKind.InvalidJson => "invalid_json",
        _ => "unknown",
    };
}

/// <summary>Parse một frame text. Không bao giờ throw.</summary>
public static class MessageParser
{
    public static ParsedMessage Parse(string raw)
    {
        JsonNode? node;
        try
        {
            node = JsonNode.Parse(raw);
        }
        catch (JsonException ex)
        {
            return new ParsedMessage(MessageKind.InvalidJson, raw, null, ex.Message);
        }

        if (node is not JsonObject obj)
            return new ParsedMessage(MessageKind.Unknown, raw, null);

        var kind = obj.GetString("type") switch
        {
            "connection_established" => MessageKind.ConnectionEstablished,
            "event" => MessageKind.Event,
            "error" => MessageKind.Error,
            _ => MessageKind.Unknown,
        };
        return new ParsedMessage(kind, raw, obj);
    }
}

internal static class JsonNodeExtensions
{
    public static string? GetString(this JsonObject obj, string name) =>
        obj.TryGetPropertyValue(name, out var v) && v is JsonValue jv && jv.GetValueKind() == JsonValueKind.String
            ? jv.GetValue<string>()
            : null;

    public static long? GetInt64(this JsonObject obj, string name) =>
        obj.TryGetPropertyValue(name, out var v) && v is JsonValue jv && jv.GetValueKind() == JsonValueKind.Number
            ? (jv.TryGetValue<long>(out var l) ? l : (long)jv.GetValue<double>())
            : null;

    public static double? GetDouble(this JsonObject obj, string name) =>
        obj.TryGetPropertyValue(name, out var v) && v is JsonValue jv && jv.GetValueKind() == JsonValueKind.Number
            ? jv.GetValue<double>()
            : null;

    public static bool? GetBool(this JsonObject obj, string name) =>
        obj.TryGetPropertyValue(name, out var v) && v is JsonValue jv
            ? jv.GetValueKind() switch
            {
                JsonValueKind.True => true,
                JsonValueKind.False => false,
                _ => null,
            }
            : null;

    public static bool IsMissingOrNull(this JsonObject obj, string name) =>
        !obj.TryGetPropertyValue(name, out var v) || v is null;
}
