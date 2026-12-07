using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Blip.Ai.Bot.Monitoring.Logging.Serialization;

/// <summary>
/// Reproduces, over the serialized JSON event, the columns that the Flink statement
/// <c>silver-monitoring/02_populate_silver_monitoring_logs.sql</c> derives for
/// <c>monitoring.silver.monitoring_logs</c>. Keep both in sync.
/// </summary>
internal static class SilverLogMapper
{
    internal const string UnknownTenant = "unknown";

    internal readonly record struct Required(string Title, string To, string From, string StateId, string Datetime);

    /// <summary>The fields the Flink WHERE clause requires to be non-null.</summary>
    internal static bool TryReadRequired(JsonElement root, out Required required)
    {
        var title = Scalar(root, "Title");
        var to = Scalar(root, "To");
        var from = Scalar(root, "From");
        var stateId = Scalar(root, "StateId");
        var datetime = Scalar(root, "Datetime");
        if (title == null || to == null || from == null || stateId == null || datetime == null)
        {
            required = default;
            return false;
        }
        required = new Required(title, to, from, stateId, datetime);
        return true;
    }

    internal static bool IsExcludedTitle(string title) =>
        title == "Input Processing" || title == "InputProcessing";

    internal static bool HasInputTrace(JsonElement root) =>
        root.ValueKind == JsonValueKind.Object
        && root.TryGetProperty("Data", out var data) && data.ValueKind == JsonValueKind.Object
        && data.TryGetProperty("inputTrace", out var trace) && trace.ValueKind != JsonValueKind.Null;

    internal static Dictionary<string, object?> Map(JsonElement root, Required required, string? tenantId, DateTime now)
    {
        var tenant = tenantId?.ToLowerInvariant() ?? UnknownTenant;
        return new Dictionary<string, object?>
        {
            ["tenant_id"] = tenant,
            ["bot_id"] = required.To,
            ["title"] = required.Title,
            ["tag_source"] = Scalar(root, "TagSource") ?? "unknown",
            ["event_id"] = EventId(tenant, required),
            ["event_time"] = ToEpochMilliseconds(now),
            ["contact_id"] = required.From,
            ["created_at"] = ParseCreatedAt(required.Datetime),
            ["category"] = TryInt(Scalar(root, "Category")),
            ["channel"] = Scalar(root, "Channel"),
            ["cluster"] = Scalar(root, "Cluster"),
            ["flow_id"] = Scalar(root, "Data", "flowId"),
            ["state_id"] = required.StateId,
            ["state_name"] = Scalar(root, "Data", "stateName"),
            ["previous_state_id"] = Scalar(root, "Data", "previousStateId"),
            ["previous_state_name"] = Scalar(root, "Data", "previousStateName"),
            ["id_message"] = Scalar(root, "IdMessage"),
            ["tag"] = Scalar(root, "Tag"),
            ["event_type"] = Scalar(root, "EventType"),
            ["exception"] = Scalar(root, "Exception"),
            ["ticket_id"] = Scalar(root, "Data", "ticket", "id"),
            ["original_from"] = Scalar(root, "OriginalFrom"),
            ["original_to"] = Scalar(root, "OriginalTo"),
            ["is_agent_time_filter"] = Scalar(root, "Data", "isAgent"),
            ["elapsed_milliseconds"] = TryDouble(Scalar(root, "Data", "elapsedMilliseconds")),
            ["is_default_output"] = Scalar(root, "Data", "isDefaultOutput"),
            ["type"] = Scalar(root, "Data", "type"),
            ["type_name"] = Scalar(root, "Data", "typeName"),
            ["properties"] = Query(root, "Data"),
        };
    }

    /// <summary>MD5(CONCAT_WS('|', tenant, Title, To, From, StateId, Datetime)), lower-case hex.</summary>
    internal static string EventId(string tenant, Required r) =>
        Convert.ToHexString(MD5.HashData(Encoding.UTF8.GetBytes(
            string.Join('|', tenant, r.Title, r.To, r.From, r.StateId, r.Datetime)))).ToLowerInvariant();

    /// <summary>Flink JSON_VALUE: scalars as text; objects, arrays, null and missing paths as null.</summary>
    internal static string? Scalar(JsonElement element, params string[] path)
    {
        foreach (var segment in path)
        {
            if (element.ValueKind != JsonValueKind.Object || !element.TryGetProperty(segment, out element))
                return null;
        }
        return element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => element.GetRawText(),
            JsonValueKind.True => "true",
            JsonValueKind.False => "false",
            _ => null,
        };
    }

    /// <summary>Flink JSON_QUERY: the JSON text of an object or array; scalars, null and missing as null.</summary>
    internal static string? Query(JsonElement element, string property) =>
        element.ValueKind == JsonValueKind.Object && element.TryGetProperty(property, out var value)
        && value.ValueKind is JsonValueKind.Object or JsonValueKind.Array
            ? value.GetRawText()
            : null;

    private static readonly string[] CreatedAtFormats =
        ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.FFFFFFF"];

    /// <summary>
    /// TRY_CAST(REPLACE(REPLACE(Datetime,'T',' '),'Z','') AS TIMESTAMP_LTZ(6)) stored with millisecond precision.
    /// The wall-clock value is read as UTC, which is the Flink session time zone.
    /// </summary>
    internal static long? ParseCreatedAt(string datetime)
    {
        var text = datetime.Replace('T', ' ').Replace("Z", string.Empty, StringComparison.Ordinal);
        return DateTime.TryParseExact(text, CreatedAtFormats, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed)
            ? ToEpochMilliseconds(parsed)
            : null;
    }

    internal static long ToEpochMilliseconds(DateTime utc) =>
        (utc.Ticks - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond;

    private static int? TryInt(string? text) =>
        int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value : null;

    private static double? TryDouble(string? text) =>
        double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var value) ? value : null;
}
