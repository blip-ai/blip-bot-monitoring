namespace Blip.Ai.Bot.Monitoring.Logging.Models;

public sealed class KafkaLogBatch
{
    public byte[][] Events { get; init; } = [];

    /// <summary>Optional record keys, parallel to <see cref="Events"/>. A null item sends no key.</summary>
    public byte[]?[]? Keys { get; init; }

    /// <summary>Optional destination topics, parallel to <see cref="Events"/>. A null item uses the default topic.</summary>
    public string?[]? Topics { get; init; }

    public DateTime Datetime { get; init; } = DateTime.UtcNow;
}
