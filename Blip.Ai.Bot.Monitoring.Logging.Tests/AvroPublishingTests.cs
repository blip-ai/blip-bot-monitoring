using System.Text;
using System.Text.Json;
using Avro.Generic;
using Avro.IO;
using Blip.Ai.Bot.Monitoring.Logging.Clients;
using Blip.Ai.Bot.Monitoring.Logging.Interface;
using Blip.Ai.Bot.Monitoring.Logging.Models;
using Blip.Ai.Bot.Monitoring.Logging.Serialization;

namespace Blip.Ai.Bot.Monitoring.Logging.Tests;

public class AvroPublishingTests
{
    // Copy of schemas/monitoring.silver.monitoring_logs-{key,value}.avsc in analytics-confluent-gitops.
    private const string KeySchema =
        """{"name":"monitoring_silver_monitoring_logs_key","namespace":"org.apache.flink.avro.generated.record","type":"record","fields":[{"name":"event_id","type":"string"}]}""";

    private const string ValueSchema = """
        {"name":"monitoring_silver_monitoring_logs_value","namespace":"org.apache.flink.avro.generated.record","type":"record","fields":[
        {"name":"tenant_id","type":"string"},{"name":"bot_id","type":"string"},{"name":"title","type":"string"},
        {"name":"tag_source","type":"string"},{"name":"event_id","type":"string"},
        {"name":"event_time","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"contact_id","type":["null","string"],"default":null},
        {"name":"created_at","type":["null",{"type":"long","logicalType":"timestamp-millis"}],"default":null},
        {"name":"category","type":["null","int"],"default":null},
        {"name":"channel","type":["null","string"],"default":null},
        {"name":"cluster","type":["null","string"],"default":null},
        {"name":"flow_id","type":["null","string"],"default":null},
        {"name":"state_id","type":["null","string"],"default":null},
        {"name":"state_name","type":["null","string"],"default":null},
        {"name":"previous_state_id","type":["null","string"],"default":null},
        {"name":"previous_state_name","type":["null","string"],"default":null},
        {"name":"id_message","type":["null","string"],"default":null},
        {"name":"tag","type":["null","string"],"default":null},
        {"name":"event_type","type":["null","string"],"default":null},
        {"name":"exception","type":["null","string"],"default":null},
        {"name":"ticket_id","type":["null","string"],"default":null},
        {"name":"original_from","type":["null","string"],"default":null},
        {"name":"original_to","type":["null","string"],"default":null},
        {"name":"is_agent_time_filter","type":["null","string"],"default":null},
        {"name":"elapsed_milliseconds","type":["null","double"],"default":null},
        {"name":"is_default_output","type":["null","string"],"default":null},
        {"name":"type","type":["null","string"],"default":null},
        {"name":"type_name","type":["null","string"],"default":null},
        {"name":"properties","type":["null","string"],"default":null}]}
        """;

    private const int ValueId = 101;
    private const int KeyId = 102;
    private static readonly DateTime Now = new(2025, 4, 15, 15, 0, 0, DateTimeKind.Utc);

    private const string Event =
        """
        {"FlowId":"f1","Channel":"wa","Tag":"BlipMonitoring","Cluster":"prod","TagSource":"ConversationalFlow","Category":3,
        "Title":"Flow state","IdMessage":"m-1","Datetime":"2025-04-15T14:12:30.1234567Z",
        "From":"5511999999999@wa.gw.msging.net","OriginalFrom":"of@wa.gw.msging.net","To":"bot@msging.net","OriginalTo":"ot@msging.net",
        "Data":{"flowId":"flow-9","stateName":"Start","previousStateId":"s0","isAgent":false,"elapsedMilliseconds":12.5,"ticket":{"id":"t-7"},"typeName":"Msg"},
        "Exception":null,"StateId":"state-1","EventType":"Builder"}
        """;

    [Fact]
    public void EventId_MatchesTheFlinkMd5OfTheConcatenatedFields()
    {
        SilverLogMapper.TryReadRequired(Parse(Event), out var required);

        Assert.Equal("2d3ff96c141b7f5391ba0274ae0dc1b0", SilverLogMapper.EventId("acme", required));
    }

    [Fact]
    public void Map_MirrorsTheFlinkColumns()
    {
        var root = Parse(Event);
        SilverLogMapper.TryReadRequired(root, out var required);

        var row = SilverLogMapper.Map(root, required, "ACME", Now);

        Assert.Equal("acme", row["tenant_id"]);
        Assert.Equal("bot@msging.net", row["bot_id"]);
        Assert.Equal("5511999999999@wa.gw.msging.net", row["contact_id"]);
        Assert.Equal("ConversationalFlow", row["tag_source"]);
        Assert.Equal(3, row["category"]);
        Assert.Equal("flow-9", row["flow_id"]);
        Assert.Equal("state-1", row["state_id"]);
        Assert.Equal("Start", row["state_name"]);
        Assert.Equal("t-7", row["ticket_id"]);
        Assert.Equal("false", row["is_agent_time_filter"]);
        Assert.Equal(12.5, row["elapsed_milliseconds"]);
        Assert.Null(row["exception"]);
        Assert.Null(row["type"]);
        Assert.Equal(1744726350123L, row["created_at"]);
        Assert.Equal(1744729200000L, row["event_time"]);
        Assert.StartsWith("{\"flowId\":\"flow-9\"", (string)row["properties"]!);
    }

    [Fact]
    public void Map_UsesUnknownTenantWhenThereIsNone()
    {
        var root = Parse(Event);
        SilverLogMapper.TryReadRequired(root, out var required);

        Assert.Equal("unknown", SilverLogMapper.Map(root, required, null, Now)["tenant_id"]);
    }

    [Theory]
    [InlineData("""{"Title":"t","To":"b","From":"f","StateId":null,"Datetime":"2025-04-15T14:12:30Z"}""")]
    [InlineData("""{"Title":"t","To":"b","From":"f","StateId":"s"}""")]
    [InlineData("""{"Title":null,"To":"b","From":"f","StateId":"s","Datetime":"2025-04-15T14:12:30Z"}""")]
    public void TryReadRequired_RejectsEventsWithMissingKeyFields(string json) =>
        Assert.False(SilverLogMapper.TryReadRequired(Parse(json), out _));

    [Theory]
    [InlineData("2025-04-15T14:12:30Z", 1744726350000L)]
    [InlineData("2025-04-15T14:12:30.9999999Z", 1744726350999L)]
    [InlineData("2025-04-15T14:12:30", 1744726350000L)]
    public void ParseCreatedAt_TruncatesToMilliseconds(string datetime, long expected) =>
        Assert.Equal(expected, SilverLogMapper.ParseCreatedAt(datetime));

    [Fact]
    public void ParseCreatedAt_ReturnsNullWhenUnparseable() =>
        Assert.Null(SilverLogMapper.ParseCreatedAt("not a date"));

    [Fact]
    public void Route_InputTraceEventsStayJsonOnTheTraceTopic()
    {
        using var router = CreateRouter(out _);
        var json = Encoding.UTF8.GetBytes(
            """{"Title":"InputProcessing","To":"b","From":"f","StateId":"s","Datetime":"2025-04-15T14:12:30Z","Data":{"inputTrace":{"id":"1"}}}""");

        Assert.True(router.TryRoute(json, out var routed, out _));

        Assert.Equal("th-monitoring-traces", routed.Topic);
        Assert.Null(routed.Key);
        Assert.Same(json, routed.Value);
    }

    [Fact]
    public void Route_DeclinesInputProcessingTitlesWithoutTrace()
    {
        using var router = CreateRouter(out _);
        var json = Encoding.UTF8.GetBytes(
            """{"Title":"Input Processing","To":"b","From":"f","StateId":"s","Datetime":"2025-04-15T14:12:30Z"}""");

        Assert.False(router.TryRoute(json, out _, out var declined));
        Assert.Equal(MonitoringOutcome.Filtered, declined);
    }

    [Fact]
    public void Route_WritesTheConfluentWireFormatForTheLogsTopic()
    {
        using var router = CreateRouter(out var tenants);
        tenants.Known["bot@msging.net"] = "ACME";

        Assert.True(router.TryRoute(Encoding.UTF8.GetBytes(Event), out var routed, out _));

        Assert.Null(routed.Topic);
        var key = Decode(routed.Key!, KeyId, KeySchema);
        var value = Decode(routed.Value, ValueId, ValueSchema);
        Assert.Equal("2d3ff96c141b7f5391ba0274ae0dc1b0", key["event_id"]);
        Assert.Equal("2d3ff96c141b7f5391ba0274ae0dc1b0", value["event_id"]);
        Assert.Equal("acme", value["tenant_id"]);
        Assert.Equal("bot@msging.net", value["bot_id"]);
        Assert.Equal(3, value["category"]);
        Assert.Equal(12.5, value["elapsed_milliseconds"]);
        Assert.Null(value["exception"]);
        Assert.Equal(new DateTime(2025, 4, 15, 14, 12, 30, 123, DateTimeKind.Utc), value["created_at"]);
        Assert.Equal(Now, value["event_time"]);
    }

    [Fact]
    public void Route_DeclinesWhenTheTenantIsNotAvailable()
    {
        using var router = CreateRouter(out _);

        Assert.False(router.TryRoute(Encoding.UTF8.GetBytes(Event), out _, out var declined));
        Assert.Equal(MonitoringOutcome.TenantUnavailable, declined);
    }

    [Fact]
    public void Route_DeclinesWhileSchemasAreNotLoaded()
    {
        using var router = new AvroLogEventRouter(AvroOptions(), new FakeTenants(),
            source: new FakeSchemaSource(failures: int.MaxValue), clock: new FixedClock());

        Assert.False(router.TryRoute(Encoding.UTF8.GetBytes(Event), out _, out var declined));
        Assert.Equal(MonitoringOutcome.SchemaUnavailable, declined);
    }

    [Fact]
    public void Route_LoadsTheSchemasAfterTransientFailures()
    {
        var options = AvroOptions();
        options.Avro!.SchemaLoadRetryMilliseconds = 1;
        options.Avro.SchemaLoadMaxRetryMilliseconds = 5;
        using var router = new AvroLogEventRouter(options, new FakeTenants(),
            source: new FakeSchemaSource(failures: 2), clock: new FixedClock());

        SpinWait.SpinUntil(() => router.SchemasLoaded, TimeSpan.FromSeconds(5));

        Assert.True(router.SchemasLoaded);
    }

    [Fact]
    public void Route_DeclinesUnparseableJson()
    {
        using var router = CreateRouter(out _);

        Assert.False(router.TryRoute(Encoding.UTF8.GetBytes("{not json"), out _, out var declined));
        Assert.Equal(MonitoringOutcome.SerializationError, declined);
    }

    [Fact]
    public async Task Client_SendsKeysAndTopicsPerEvent()
    {
        var tenants = new FakeTenants();
        tenants.Known["bot@msging.net"] = "acme";
        var publisher = new CapturingPublisher();
        var options = KafkaOptions();
        await using (var client = new KafkaLogClient(options, publisher, router: CreateRouter(out _, tenants)))
        {
            Assert.True(client.TrySendLog(() => Payload("bot@msging.net", data: null)));
            Assert.True(client.TrySendLog(() => Payload("bot@msging.net", data: new { inputTrace = new { id = "1" } })));
        }

        var batch = Assert.Single(publisher.Batches);
        Assert.Equal(2, batch.Events.Length);
        Assert.NotNull(batch.Keys![0]);
        Assert.Null(batch.Keys[1]);
        Assert.Null(batch.Topics![0]);
        Assert.Equal("th-monitoring-traces", batch.Topics[1]);
    }

    [Fact]
    public async Task Client_MapsTheRealSerializedPayloadToTheFlinkColumns()
    {
        var tenants = new FakeTenants();
        tenants.Known["bot@msging.net"] = "ACME";
        var publisher = new CapturingPublisher();
        await using (var client = new KafkaLogClient(KafkaOptions(), publisher, router: CreateRouter(out _, tenants)))
        {
            var payload = KafkaLogPayload.FromInput(new LogInput
            {
                FlowId = "f1", Title = "Flow state", IdMessage = "m-1", From = "contact@wa.gw.msging.net",
                OriginalFrom = "of@wa.gw.msging.net", To = "bot@msging.net", OriginalTo = "ot@msging.net",
                Operation = "op", EventType = "Builder", StateId = "state-1", Channel = "wa",
                Data = new Dictionary<string, object?> { ["flowId"] = "flow-9", ["isAgent"] = false, ["elapsedMilliseconds"] = 12.5 },
            }, Enums.LogCategory.ConversationalFlow, "prod");
            Assert.True(client.TrySendLog(() => payload));
        }

        var batch = Assert.Single(publisher.Batches);
        var value = Decode(batch.Events[0], ValueId, ValueSchema);
        Assert.Equal("acme", value["tenant_id"]);
        Assert.Equal("bot@msging.net", value["bot_id"]);
        Assert.Equal("ConversationalFlow", value["tag_source"]);
        Assert.Equal((int)Enums.LogCategory.ConversationalFlow, value["category"]);
        Assert.Equal("prod", value["cluster"]);
        Assert.Equal("wa", value["channel"]);
        Assert.Equal("flow-9", value["flow_id"]);
        Assert.Equal("false", value["is_agent_time_filter"]);
        Assert.Equal(12.5, value["elapsed_milliseconds"]);
        Assert.Equal("state-1", value["state_id"]);
        Assert.Equal("Builder", value["event_type"]);
        Assert.Null(value["exception"]);
        Assert.Equal(Decode(batch.Keys![0]!, KeyId, KeySchema)["event_id"], value["event_id"]);
    }

    [Fact]
    public async Task Client_RoutesARealInputTraceTokenToTheTraceTopicAsJson()
    {
        var publisher = new CapturingPublisher();
        await using (var client = new KafkaLogClient(KafkaOptions(), publisher, router: CreateRouter(out _)))
        {
            var trace = Newtonsoft.Json.Linq.JToken.FromObject(new { id = "1", states = new[] { new { id = "s" } } });
            Assert.True(client.TrySendLog(() => Payload("bot@msging.net",
                new Dictionary<string, object?> { ["inputTrace"] = trace, ["error"] = null })));
        }

        var batch = Assert.Single(publisher.Batches);
        Assert.Equal("th-monitoring-traces", batch.Topics![0]);
        Assert.Null(batch.Keys);
        using var json = JsonDocument.Parse(batch.Events[0]);
        Assert.Equal("s", json.RootElement.GetProperty("Data").GetProperty("inputTrace")
            .GetProperty("states")[0].GetProperty("id").GetString());
        Assert.Equal("bot@msging.net", json.RootElement.GetProperty("To").GetString());
    }

    [Fact]
    public async Task Client_RecordsWhyAnEventWasDeclined()
    {
        var publisher = new CapturingPublisher();
        await using var client = new KafkaLogClient(KafkaOptions(), publisher, router: CreateRouter(out _));

        Assert.False(client.TrySendLog(() => Payload("bot@msging.net", data: null)));

        Assert.Equal(1, client.Diagnostics[MonitoringOutcome.TenantUnavailable]);
        Assert.Equal(0, client.RetainedCount);
    }

    [Fact]
    public void Options_RequireCompleteAvroSettingsWhenEnabled()
    {
        Assert.True(KafkaOptions().IsValid());

        var noTraceTopic = KafkaOptions();
        noTraceTopic.InputTraceTopic = null;
        Assert.False(noTraceTopic.IsValid());

        var sameTopic = KafkaOptions();
        sameTopic.InputTraceTopic = sameTopic.Topic;
        Assert.False(sameTopic.IsValid());

        var noSubject = KafkaOptions();
        noSubject.Avro!.ValueSubject = "";
        Assert.False(noSubject.IsValid());

        var noPassword = KafkaOptions();
        noPassword.Avro!.SchemaRegistryPassword = null;
        Assert.False(noPassword.IsValid());
    }

    [Fact]
    public void Options_DeriveTheKeySubjectFromTheValueSubject()
    {
        var avro = KafkaOptions().Avro!;
        Assert.Equal("t.monitoring_logs-key", avro.ResolveKeySubject());

        avro.KeySubject = "custom-key";
        Assert.Equal("custom-key", avro.ResolveKeySubject());

        avro.KeySubject = null;
        avro.ValueSubject = "unconventional";
        Assert.Null(avro.ResolveKeySubject());
    }

    [Fact]
    public void Options_AvroDisabledIgnoresTheAvroSettings()
    {
        var options = KafkaOptions();
        options.Avro = new AvroOptions { Enabled = false };
        options.InputTraceTopic = null;

        Assert.True(options.IsValid());
        Assert.False(options.IsAvroEnabled);
    }

    [Fact]
    public void Client_RequiresATenantLookupWhenAvroIsEnabled() =>
        Assert.Throws<ArgumentException>(() => new KafkaLogClient(KafkaOptions()));

    private static AvroLogEventRouter CreateRouter(out FakeTenants tenants, FakeTenants? existing = null)
    {
        tenants = existing ?? new FakeTenants();
        var router = new AvroLogEventRouter(KafkaOptions(), tenants, source: new FakeSchemaSource(),
            clock: new FixedClock());
        Assert.True(SpinWait.SpinUntil(() => router.SchemasLoaded, TimeSpan.FromSeconds(5)));
        return router;
    }

    private static AvroLogEventRouter CreateRouter(out FakeTenants tenants) => CreateRouter(out tenants, null);

    private static KafkaOptions AvroOptions() => KafkaOptions();

    private static KafkaOptions KafkaOptions() => new()
    {
        BootstrapServers = "localhost:9092",
        SaslUsername = "u",
        SaslPassword = "p",
        Topic = "t.monitoring_logs",
        InputTraceTopic = "th-monitoring-traces",
        Avro = new AvroOptions
        {
            Enabled = true,
            SchemaRegistryUrl = "https://sr.example.com",
            SchemaRegistryUsername = "key",
            SchemaRegistryPassword = "secret",
            ValueSubject = "t.monitoring_logs-value",
        },
    };

    private static KafkaLogPayload Payload(string to, object? data) => new()
    {
        FlowId = "f1",
        Title = "Flow state",
        IdMessage = "m-1",
        From = "contact@wa.gw.msging.net",
        To = to,
        StateId = "state-1",
        Cluster = "prod",
        Data = data,
    };

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private static Dictionary<string, object?> Decode(byte[] bytes, int expectedId, string schema)
    {
        Assert.Equal(0, bytes[0]);
        Assert.Equal(expectedId, (bytes[1] << 24) | (bytes[2] << 16) | (bytes[3] << 8) | bytes[4]);
        var parsed = (Avro.RecordSchema)Avro.Schema.Parse(schema);
        var reader = new GenericReader<GenericRecord>(parsed, parsed);
        var record = reader.Read(null!, new BinaryDecoder(new MemoryStream(bytes, 5, bytes.Length - 5)));
        return parsed.Fields.ToDictionary(f => f.Name, f => record.TryGetValue(f.Name, out var v) ? v : null);
    }

    private sealed class FakeTenants : IMonitoringTenantLookup
    {
        public Dictionary<string, string?> Known { get; } = new();

        public bool TryGetTenant(string identity, out string? tenantId) => Known.TryGetValue(identity, out tenantId);
    }

    private sealed class FakeSchemaSource(int failures = 0) : IAvroSchemaSource
    {
        private int _failures = failures;

        public Task<AvroSchemaSet> LoadAsync(CancellationToken cancellationToken)
        {
            if (_failures-- > 0) throw new InvalidOperationException("registry unavailable");
            return Task.FromResult(new AvroSchemaSet(ValueId, SchemaRegistryAvroSource.ParseRecord(ValueSchema, "v"),
                KeyId, SchemaRegistryAvroSource.ParseRecord(KeySchema, "k")));
        }
    }

    private sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(Now);
    }

    private sealed class CapturingPublisher : IKafkaLogBatchPublisher
    {
        public List<KafkaLogBatch> Batches { get; } = new();

        public Task PublishAsync(KafkaLogBatch batch, CancellationToken cancellationToken)
        {
            Batches.Add(batch);
            return Task.CompletedTask;
        }

        public void Dispose() { }
    }
}
