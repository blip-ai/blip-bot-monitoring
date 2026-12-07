namespace Blip.Ai.Bot.Monitoring.Logging.Interface;

/// <summary>
/// Non-blocking tenant lookup used to enrich events published as Avro. Implementations are expected to be
/// backed by a cache and to refresh it in the background.
/// </summary>
public interface IMonitoringTenantLookup
{
    /// <summary>
    /// Tries to resolve the tenant of a bot identity without waiting.
    /// </summary>
    /// <param name="identity">The bot identity (the event <c>To</c> value).</param>
    /// <param name="tenantId">The tenant, or null when the identity definitively has no tenant.</param>
    /// <returns>
    /// True when the answer is known (including "no tenant"). False when it is not available right now
    /// (cold cache, timeout, error); the event is then dropped instead of being published with a wrong tenant.
    /// </returns>
    bool TryGetTenant(string identity, out string? tenantId);
}
