using Avro;
using Avro.IO;

namespace Blip.Ai.Bot.Monitoring.Logging.Serialization;

/// <summary>
/// Writes a record in the Confluent wire format (magic byte, big-endian schema id, Avro binary) driven by the
/// registered schema, with no Schema Registry call per event. Fields the caller does not provide are written
/// as null when the schema allows it, so adding optional columns to the schema does not require a deploy.
/// </summary>
internal static class AvroWireWriter
{
    public static byte[] Write(int schemaId, RecordSchema schema, IReadOnlyDictionary<string, object?> values)
    {
        using var stream = new MemoryStream();
        stream.WriteByte(0);
        stream.WriteByte((byte)(schemaId >> 24));
        stream.WriteByte((byte)(schemaId >> 16));
        stream.WriteByte((byte)(schemaId >> 8));
        stream.WriteByte((byte)schemaId);
        var encoder = new BinaryEncoder(stream);
        foreach (var field in schema.Fields)
        {
            values.TryGetValue(field.Name, out var value);
            WriteValue(encoder, field.Schema, value, field.Name);
        }
        encoder.Flush();
        return stream.ToArray();
    }

    private static void WriteValue(BinaryEncoder encoder, Schema schema, object? value, string field)
    {
        if (schema is LogicalSchema logical)
        {
            WriteValue(encoder, logical.BaseSchema, value, field);
            return;
        }
        if (schema is UnionSchema union)
        {
            var nullIndex = union.Schemas.ToList().FindIndex(s => s.Tag == Schema.Type.Null);
            if (value == null)
            {
                if (nullIndex < 0) throw new InvalidOperationException($"Field '{field}' is required but has no value.");
                encoder.WriteUnionIndex(nullIndex);
                return;
            }
            var index = union.Schemas.ToList().FindIndex(s => s.Tag != Schema.Type.Null);
            if (index < 0) throw new InvalidOperationException($"Field '{field}' has no writable union branch.");
            encoder.WriteUnionIndex(index);
            WriteValue(encoder, union.Schemas[index], value, field);
            return;
        }
        if (value == null && schema.Tag != Schema.Type.Null)
            throw new InvalidOperationException($"Field '{field}' is required but has no value.");
        switch (schema.Tag)
        {
            case Schema.Type.Null: break;
            case Schema.Type.String: encoder.WriteString((string)value!); break;
            case Schema.Type.Int: encoder.WriteInt(Convert.ToInt32(value)); break;
            case Schema.Type.Long: encoder.WriteLong(Convert.ToInt64(value)); break;
            case Schema.Type.Float: encoder.WriteFloat(Convert.ToSingle(value)); break;
            case Schema.Type.Double: encoder.WriteDouble(Convert.ToDouble(value)); break;
            case Schema.Type.Boolean: encoder.WriteBoolean(Convert.ToBoolean(value)); break;
            default: throw new NotSupportedException($"Field '{field}' uses unsupported Avro type {schema.Tag}.");
        }
    }
}
