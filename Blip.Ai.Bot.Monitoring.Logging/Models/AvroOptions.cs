namespace Blip.Ai.Bot.Monitoring.Logging.Models;

/// <summary>
/// Opt-in settings to publish monitoring events as Avro records, registered in a Confluent Schema Registry.
/// Schemas are never registered by this library: the configured subjects must already exist.
/// </summary>
public class AvroOptions
{
    /// <summary>Gets or sets whether events are published as Avro. When false, everything stays JSON.</summary>
    public bool Enabled { get; set; }

    /// <summary>Gets or sets the Schema Registry service URL.</summary>
    public string? SchemaRegistryUrl { get; set; }

    /// <summary>Gets or sets the Schema Registry basic auth user name (the API key).</summary>
    public string? SchemaRegistryUsername { get; set; }

    /// <summary>Gets or sets the Schema Registry basic auth password (the API secret).</summary>
    public string? SchemaRegistryPassword { get; set; }

    /// <summary>
    /// Gets or sets the subject holding the value schema (for example <c>prod.monitoring.silver.monitoring_logs-value</c>).
    /// It is used as is and is never derived from the topic name.
    /// </summary>
    public string? ValueSubject { get; set; }

    /// <summary>
    /// Gets or sets the subject holding the key schema. When empty, the value subject with its
    /// <c>-value</c> suffix replaced by <c>-key</c> is used.
    /// </summary>
    public string? KeySubject { get; set; }

    /// <summary>Gets or sets the initial delay before retrying a failed schema load.</summary>
    public int SchemaLoadRetryMilliseconds { get; set; } = 2000;

    /// <summary>Gets or sets the maximum delay between schema load retries.</summary>
    public int SchemaLoadMaxRetryMilliseconds { get; set; } = 30000;

    /// <summary>Gets the key subject, deriving it from the value subject when not configured.</summary>
    public string? ResolveKeySubject()
    {
        if (!string.IsNullOrWhiteSpace(KeySubject)) return KeySubject;
        const string suffix = "-value";
        return ValueSubject != null && ValueSubject.EndsWith(suffix, StringComparison.Ordinal)
            ? ValueSubject[..^suffix.Length] + "-key"
            : null;
    }

    /// <summary>Determines whether the Avro settings are complete.</summary>
    public bool IsValid() =>
        Uri.TryCreate(SchemaRegistryUrl, UriKind.Absolute, out var url)
        && (url.Scheme == Uri.UriSchemeHttps || url.Scheme == Uri.UriSchemeHttp)
        && !string.IsNullOrWhiteSpace(SchemaRegistryUsername)
        && !string.IsNullOrWhiteSpace(SchemaRegistryPassword)
        && !string.IsNullOrWhiteSpace(ValueSubject)
        && !string.IsNullOrWhiteSpace(ResolveKeySubject())
        && SchemaLoadRetryMilliseconds > 0
        && SchemaLoadMaxRetryMilliseconds >= SchemaLoadRetryMilliseconds;
}
