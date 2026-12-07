using Avro;
using Blip.Ai.Bot.Monitoring.Logging.Models;
using Confluent.SchemaRegistry;

namespace Blip.Ai.Bot.Monitoring.Logging.Serialization;

/// <summary>The registered key and value schemas, with the ids that go in the Confluent wire format.</summary>
internal sealed record AvroSchemaSet(int ValueId, RecordSchema Value, int KeyId, RecordSchema Key);

internal interface IAvroSchemaSource
{
    Task<AvroSchemaSet> LoadAsync(CancellationToken cancellationToken);
}

/// <summary>Loads the latest version of the configured subjects. It never registers anything.</summary>
internal sealed class SchemaRegistryAvroSource(AvroOptions options) : IAvroSchemaSource
{
    public async Task<AvroSchemaSet> LoadAsync(CancellationToken cancellationToken)
    {
        using var client = new CachedSchemaRegistryClient(new SchemaRegistryConfig
        {
            Url = options.SchemaRegistryUrl,
            BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo,
            BasicAuthUserInfo = $"{options.SchemaRegistryUsername}:{options.SchemaRegistryPassword}",
        });
        var value = await client.GetLatestSchemaAsync(options.ValueSubject).WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        var key = await client.GetLatestSchemaAsync(options.ResolveKeySubject()).WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        return new AvroSchemaSet(value.Id, ParseRecord(value.SchemaString, options.ValueSubject!),
            key.Id, ParseRecord(key.SchemaString, options.ResolveKeySubject()!));
    }

    internal static RecordSchema ParseRecord(string schema, string subject) =>
        Avro.Schema.Parse(schema) as RecordSchema
        ?? throw new InvalidOperationException($"The schema of subject '{subject}' is not an Avro record.");
}
