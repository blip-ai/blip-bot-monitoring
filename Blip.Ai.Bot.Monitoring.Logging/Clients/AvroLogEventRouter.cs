using System.Text.Json;
using Blip.Ai.Bot.Monitoring.Logging.Interface;
using Blip.Ai.Bot.Monitoring.Logging.Models;
using Blip.Ai.Bot.Monitoring.Logging.Serialization;
using Serilog;

namespace Blip.Ai.Bot.Monitoring.Logging.Clients;

/// <summary>A serialized event with the destination the client must send it to.</summary>
internal readonly record struct RoutedEvent(string? Topic, byte[]? Key, byte[] Value);

/// <summary>Decides where an already JSON-serialized event goes, and in which format.</summary>
internal interface ILogEventRouter : IDisposable
{
    bool TryRoute(byte[] json, out RoutedEvent routed, out MonitoringOutcome declined);
}

/// <summary>
/// Avro mode routing:
/// events carrying <c>Data.inputTrace</c> stay JSON and go to the trace topic;
/// the other events become Avro records of the monitoring_logs schema (the same row and key the Flink
/// statement used to produce) and go to the default topic.
/// </summary>
internal sealed class AvroLogEventRouter : ILogEventRouter
{
    private readonly string _inputTraceTopic;
    private readonly IMonitoringTenantLookup _tenants;
    private readonly IAvroSchemaSource _source;
    private readonly ILogger? _logger;
    private readonly TimeProvider _clock;
    private readonly AvroOptions _options;
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _loading;
    private AvroSchemaSet? _schemas;

    public AvroLogEventRouter(KafkaOptions options, IMonitoringTenantLookup tenants, ILogger? logger = null,
        IAvroSchemaSource? source = null, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(tenants);
        if (!options.IsAvroEnabled) throw new ArgumentException("Avro publishing is not enabled.", nameof(options));
        _options = options.Avro!;
        _inputTraceTopic = options.InputTraceTopic!;
        _tenants = tenants;
        _logger = logger;
        _clock = clock ?? TimeProvider.System;
        _source = source ?? new SchemaRegistryAvroSource(_options);
        _loading = Task.Run(LoadSchemasAsync);
    }

    internal bool SchemasLoaded => Volatile.Read(ref _schemas) != null;

    private async Task LoadSchemasAsync()
    {
        var delay = TimeSpan.FromMilliseconds(_options.SchemaLoadRetryMilliseconds);
        var maximum = TimeSpan.FromMilliseconds(_options.SchemaLoadMaxRetryMilliseconds);
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                var loaded = await _source.LoadAsync(_stop.Token).ConfigureAwait(false);
                Volatile.Write(ref _schemas, loaded);
                _logger?.Information(
                    "[{Source}] Monitoring Avro schemas loaded. Value id {ValueId}, key id {KeyId}",
                    nameof(AvroLogEventRouter), loaded.ValueId, loaded.KeyId);
                return;
            }
            catch (OperationCanceledException) when (_stop.IsCancellationRequested) { return; }
            catch (Exception exception)
            {
                _logger?.Warning(exception,
                    "[{Source}] Could not load the monitoring Avro schemas. Retrying in {Delay}",
                    nameof(AvroLogEventRouter), delay);
            }
            try { await Task.Delay(delay, _stop.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, maximum.Ticks));
        }
    }

    public bool TryRoute(byte[] json, out RoutedEvent routed, out MonitoringOutcome declined)
    {
        routed = default;
        declined = MonitoringOutcome.SerializationError;
        try
        {
            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            if (SilverLogMapper.HasInputTrace(root))
            {
                routed = new RoutedEvent(_inputTraceTopic, null, json);
                return true;
            }
            if (!SilverLogMapper.TryReadRequired(root, out var required) || SilverLogMapper.IsExcludedTitle(required.Title))
            {
                declined = MonitoringOutcome.Filtered;
                return false;
            }
            var schemas = Volatile.Read(ref _schemas);
            if (schemas == null)
            {
                declined = MonitoringOutcome.SchemaUnavailable;
                return false;
            }
            if (!_tenants.TryGetTenant(required.To, out var tenantId))
            {
                declined = MonitoringOutcome.TenantUnavailable;
                return false;
            }
            var columns = SilverLogMapper.Map(root, required, tenantId, _clock.GetUtcNow().UtcDateTime);
            var key = AvroWireWriter.Write(schemas.KeyId, schemas.Key,
                new Dictionary<string, object?> { ["event_id"] = columns["event_id"] });
            routed = new RoutedEvent(null, key, AvroWireWriter.Write(schemas.ValueId, schemas.Value, columns));
            return true;
        }
        catch (Exception exception)
        {
            _logger?.Debug(exception, "[{Source}] Could not route a monitoring event", nameof(AvroLogEventRouter));
            return false;
        }
    }

    public void Dispose()
    {
        _stop.Cancel();
        _ = _loading.ContinueWith(t => { _ = t.Exception; _stop.Dispose(); },
            CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
    }
}
