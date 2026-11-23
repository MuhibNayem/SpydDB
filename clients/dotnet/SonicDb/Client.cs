using System.Buffers.Binary;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace SonicDb;

/// <summary>What a statement or a connection reported.</summary>
public sealed class SonicException : Exception
{
    public SonicException(string message) : base(message) { }
}

/// <summary>How a value is typed on the wire.</summary>
public enum ValueKind
{
    Null,
    Bool,
    Integer,
    Unsigned,
    Float,
    Decimal,
    Text,
    Bytes,
    Timestamp,
    Date,
    Uuid,
    Json,
    Other,
}

/// <summary>
/// One cell of a result.
///
/// The value keeps the engine's type and the digits the engine sent. A number is
/// never turned into a <see cref="double"/> on the way in, because a u64 above
/// 2^53 does not survive one: <see cref="Text"/> is always the engine's own
/// digits, and the typed accessors parse from those.
/// </summary>
public readonly struct SonicValue
{
    public ValueKind Kind { get; }

    /// <summary>The engine's own text for the value, or null for SQL NULL.</summary>
    public string? Text { get; }

    internal SonicValue(ValueKind kind, string? text)
    {
        Kind = kind;
        Text = text;
    }

    public static SonicValue Null => new(ValueKind.Null, null);

    public bool IsNull => Kind == ValueKind.Null;

    /// <summary>The value as a bool, when its kind is <see cref="ValueKind.Bool"/>.</summary>
    public bool? AsBool() => Kind == ValueKind.Bool ? Text == "true" : null;

    /// <summary>
    /// The value as a signed 64-bit integer, when it fits. A u64 above
    /// <see cref="long.MaxValue"/> answers null rather than wrapping.
    /// </summary>
    public long? AsInt64() =>
        Text is not null && long.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>The value as an unsigned 64-bit integer, when it is one.</summary>
    public ulong? AsUInt64() =>
        Text is not null && ulong.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>
    /// The value as a 128-bit integer, which is what a u64 above
    /// <see cref="ulong.MaxValue"/> would need and what a decimal mantissa is.
    /// </summary>
    public Int128? AsInt128() =>
        Text is not null && Int128.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>The value as a double, when its kind is a float.</summary>
    public double? AsDouble() =>
        Kind is ValueKind.Float or ValueKind.Integer or ValueKind.Unsigned
        && Text is not null
        && double.TryParse(Text, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>
    /// The value as a <see cref="decimal"/>, when it fits one. A decimal wider
    /// than 128 bits answers null rather than rounding.
    /// </summary>
    public decimal? AsDecimal() =>
        Text is not null
        && decimal.TryParse(Text, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>The value as a string, when it is a text kind.</summary>
    public string? AsString() => IsNull ? null : Text;

    /// <summary>The value as bytes, from its base64 text.</summary>
    public byte[]? AsBytes() =>
        Kind == ValueKind.Bytes && Text is not null ? Convert.FromBase64String(Text) : null;

    /// <summary>A <see cref="ValueKind.Timestamp"/> as a UTC instant, from microseconds.</summary>
    public DateTimeOffset? AsDateTime()
    {
        if (Kind != ValueKind.Timestamp || Text is null)
        {
            return null;
        }
        if (!long.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var micros))
        {
            return null;
        }
        return DateTimeOffset.UnixEpoch.AddTicks(micros * 10);
    }

    /// <summary>A <see cref="ValueKind.Date"/> as a date, from days since the epoch.</summary>
    public DateOnly? AsDate() =>
        Kind == ValueKind.Date
        && Text is not null
        && int.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var days)
            ? DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + days)
            : null;

    /// <summary>The parsed document, when the kind is <see cref="ValueKind.Json"/>.</summary>
    public JsonNode? AsJson() => Kind == ValueKind.Json && Text is not null ? JsonNode.Parse(Text) : null;

    public override string ToString() => IsNull ? "NULL" : Text ?? string.Empty;
}

/// <summary>One row, addressed by position or by column name.</summary>
public sealed class SonicRow
{
    private readonly SonicValue[] _values;
    private readonly Dictionary<string, int> _byName;

    internal SonicRow(SonicValue[] values, Dictionary<string, int> byName)
    {
        _values = values;
        _byName = byName;
    }

    public int Count => _values.Length;

    public SonicValue this[int column] =>
        column >= 0 && column < _values.Length ? _values[column] : SonicValue.Null;

    public SonicValue this[string column] =>
        _byName.TryGetValue(column, out var at) ? _values[at] : SonicValue.Null;

    public IReadOnlyList<SonicValue> Values => _values;
}

/// <summary>A result: the rows, the columns they were read with, and the affected count.</summary>
public sealed class SonicResult
{
    public IReadOnlyList<string> ColumnNames { get; }
    public IReadOnlyList<string> ColumnTypes { get; }
    public IReadOnlyList<SonicRow> Rows { get; }

    /// <summary>The rows the statement changed, for a statement that writes.</summary>
    public long Affected { get; }

    internal SonicResult(
        IReadOnlyList<string> columnNames,
        IReadOnlyList<string> columnTypes,
        IReadOnlyList<SonicRow> rows,
        long affected)
    {
        ColumnNames = columnNames;
        ColumnTypes = columnTypes;
        Rows = rows;
        Affected = affected;
    }

    /// <summary>The value of the first row and first column, which is what <c>count()</c> answers.</summary>
    public SonicValue Scalar => Rows.Count > 0 ? Rows[0][0] : SonicValue.Null;
}

/// <summary>
/// A connection over SonicWire: a 12-byte header of magic, body length and
/// CRC32C, then a JSON body.
/// </summary>
public sealed class SonicClient : IDisposable
{
    private const int HeaderBytes = 12;
    private const int DefaultPort = 5433;
    private const int DefaultMaxFrameBytes = 8 * 1024 * 1024;

    private readonly TcpClient _socket;
    private readonly NetworkStream _stream;
    private readonly int _maxFrameBytes;
    private long _nextId = 1;
    private bool _disposed;

    public string? Error { get; private set; }

    public SonicClient(string dsn, int timeoutMilliseconds = 30000, int maxFrameBytes = DefaultMaxFrameBytes)
    {
        var options = ParseDsn(dsn);
        _maxFrameBytes = maxFrameBytes;
        var socket = new TcpClient
        {
            NoDelay = true,
            ReceiveTimeout = timeoutMilliseconds,
            SendTimeout = timeoutMilliseconds,
        };
        socket.Connect(options.Host, options.Port);
        _socket = socket;
        _stream = socket.GetStream();
        var request = options.User.Length > 0
            ? new JsonObject
            {
                ["type"] = "authenticate_password",
                ["user"] = options.User,
                ["password"] = options.Password,
            }
            : new JsonObject
            {
                ["type"] = "authenticate",
                ["token"] = options.Password,
            };
        var response = Exchange(request);
        if (response["type"]?.GetValue<string>() == "error")
        {
            throw new SonicException("authentication refused: " + (response["message"]?.GetValue<string>() ?? string.Empty));
        }
    }

    /// <summary>A connection string, read the way it is written.</summary>
    public static (string Host, int Port, string User, string Password, string Database) ParseDsn(string dsn)
    {
        var text = dsn.StartsWith("sonicdb://", StringComparison.Ordinal) ? dsn[10..] : dsn;
        var host = "127.0.0.1";
        var port = DefaultPort;
        var user = string.Empty;
        var password = string.Empty;
        var database = string.Empty;
        // The credentials end at the last `@`, so a password holding one parses.
        var at = text.LastIndexOf('@');
        var authority = text;
        if (at >= 0)
        {
            var credentials = text[..at];
            authority = text[(at + 1)..];
            var colon = credentials.IndexOf(':');
            if (colon >= 0)
            {
                user = credentials[..colon];
                password = credentials[(colon + 1)..];
            }
            else
            {
                password = credentials;
            }
        }
        var slash = authority.IndexOf('/');
        if (slash >= 0)
        {
            database = authority[(slash + 1)..];
            authority = authority[..slash];
        }
        var lastColon = authority.LastIndexOf(':');
        if (lastColon >= 0 && int.TryParse(authority[(lastColon + 1)..], out var parsed))
        {
            host = authority[..lastColon];
            port = parsed;
        }
        else if (authority.Length > 0)
        {
            host = authority;
        }
        return (host, port <= 0 ? DefaultPort : port, user, password, database);
    }

    /// <summary>Run a statement and answer its rows.</summary>
    public SonicResult Query(string sql, params object?[] parameters)
    {
        var request = new JsonObject
        {
            ["type"] = "query",
            ["id"] = _nextId++,
            ["sql"] = sql,
            ["parameters"] = new JsonArray(parameters.Select(Encode).ToArray()),
        };
        var response = Exchange(request);
        var type = response["type"]?.GetValue<string>();
        if (type == "error")
        {
            Error = response["message"]?.GetValue<string>() ?? "the statement failed";
            throw new SonicException(Error);
        }
        return ToResult(response);
    }

    /// <summary>Run a statement and answer how many rows it changed.</summary>
    public long Execute(string sql, params object?[] parameters) => Query(sql, parameters).Affected;

    /// <summary>Check that the server is alive.</summary>
    public void Ping()
    {
        var response = Exchange(new JsonObject { ["type"] = "ping" });
        if (response["type"]?.GetValue<string>() != "pong")
        {
            throw new SonicException("ping answered " + response["type"]?.GetValue<string>());
        }
    }

    /// <summary>Ask the server to stop the statement with this identifier.</summary>
    public bool Cancel(long id) =>
        Exchange(new JsonObject { ["type"] = "cancel", ["id"] = id })["found"]?.GetValue<bool>() ?? false;

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _stream.Dispose();
        _socket.Dispose();
    }

    private JsonObject Exchange(JsonObject request)
    {
        var body = Encoding.UTF8.GetBytes(request.ToJsonString());
        WriteFrame(body);
        var frame = ReadFrame();
        var decoded = JsonNode.Parse(frame) as JsonObject
            ?? throw new SonicException("a response is not an object");
        return decoded;
    }

    private void WriteFrame(byte[] body)
    {
        var header = new byte[HeaderBytes];
        header[0] = (byte)'S';
        header[1] = (byte)'N';
        header[2] = (byte)'C';
        header[3] = (byte)'1';
        BinaryPrimitives.WriteUInt32BigEndian(header.AsSpan(4, 4), (uint)body.Length);
        BinaryPrimitives.WriteUInt32BigEndian(header.AsSpan(8, 4), Crc32C(body));
        _stream.Write(header, 0, HeaderBytes);
        _stream.Write(body, 0, body.Length);
        _stream.Flush();
    }

    private byte[] ReadFrame()
    {
        var header = ReadExactly(HeaderBytes);
        if (header[0] != (byte)'S' || header[1] != (byte)'N' || header[2] != (byte)'C' || header[3] != (byte)'1')
        {
            throw new SonicException("the server did not send a SonicWire frame");
        }
        var length = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(4, 4));
        var expected = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(8, 4));
        if (length > (uint)_maxFrameBytes)
        {
            throw new SonicException($"a frame of {length} bytes is over the {_maxFrameBytes} limit");
        }
        var body = ReadExactly((int)length);
        var actual = Crc32C(body);
        if (actual != expected)
        {
            throw new SonicException($"a frame's checksum is {actual:x8} and its header says {expected:x8}");
        }
        return body;
    }

    private byte[] ReadExactly(int length)
    {
        var buffer = new byte[length];
        var filled = 0;
        while (filled < length)
        {
            var read = _stream.Read(buffer, filled, length - filled);
            if (read <= 0)
            {
                throw new SonicException("the server closed the connection");
            }
            filled += read;
        }
        return buffer;
    }

    /// <summary>CRC32C, which is what the frame header carries.</summary>
    public static uint Crc32C(ReadOnlySpan<byte> data)
    {
        var crc = 0xFFFFFFFFu;
        foreach (var value in data)
        {
            crc = Table[(crc ^ value) & 0xFF] ^ (crc >> 8);
        }
        return crc ^ 0xFFFFFFFFu;
    }

    private static readonly uint[] Table = BuildTable();

    private static uint[] BuildTable()
    {
        var table = new uint[256];
        for (uint index = 0; index < 256; index++)
        {
            var value = index;
            for (var bit = 0; bit < 8; bit++)
            {
                value = (value & 1) != 0 ? (value >> 1) ^ 0x82F63B78u : value >> 1;
            }
            table[index] = value;
        }
        return table;
    }

    /// <summary>
    /// One parameter, as the one-key object the wire carries.
    ///
    /// An unsigned integer above <see cref="long.MaxValue"/> is written as a JSON
    /// *number*, which System.Text.Json holds exactly as a <see cref="ulong"/>;
    /// writing it as a string would arrive as a text and be refused by a u64
    /// column, which is a different value rather than a lossy one.
    /// </summary>
    private static JsonNode Encode(object? value) => value switch
    {
        null => new JsonObject { ["Null"] = null },
        SonicValue typed when typed.IsNull => new JsonObject { ["Null"] = null },
        SonicValue typed => new JsonObject { [TagOf(typed.Kind)] = JsonNode.Parse(JsonSerializer.Serialize(typed.Text)) },
        bool flag => new JsonObject { ["Bool"] = flag },
        sbyte number => new JsonObject { ["U64"] = number >= 0 ? (ulong)number : (JsonNode)number },
        byte number => new JsonObject { ["U64"] = number },
        short number => new JsonObject { [number >= 0 ? "U64" : "I64"] = number >= 0 ? (ulong)number : (JsonNode)number },
        ushort number => new JsonObject { ["U64"] = number },
        int number => new JsonObject { [number >= 0 ? "U64" : "I64"] = number >= 0 ? (ulong)number : (JsonNode)number },
        uint number => new JsonObject { ["U64"] = number },
        long number => new JsonObject { [number >= 0 ? "U64" : "I64"] = number >= 0 ? (ulong)number : (JsonNode)number },
        ulong number => new JsonObject { ["U64"] = number },
        Int128 number => number >= 0
            ? new JsonObject { ["U64"] = (ulong)number }
            : new JsonObject { ["I64"] = (long)number },
        float number => new JsonObject { ["F64"] = (double)number },
        double number => new JsonObject { ["F64"] = number },
        decimal number => new JsonObject { ["Decimal"] = new JsonObject { ["mantissa"] = number.ToString(CultureInfo.InvariantCulture), ["scale"] = (byte)ScaleOf(number) } },
        string text => new JsonObject { ["Text"] = text },
        byte[] bytes => new JsonObject { ["Bytes"] = Convert.ToBase64String(bytes) },
        DateTimeOffset instant => new JsonObject { ["Timestamp"] = instant.ToUnixTimeMilliseconds() * 1000 + instant.Millisecond % 1000 * 1000 },
        DateTime instant => new JsonObject { ["Timestamp"] = new DateTimeOffset(DateTime.SpecifyKind(instant, DateTimeKind.Utc)).ToUnixTimeMilliseconds() * 1000 },
        DateOnly day => new JsonObject { ["Date"] = day.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber },
        Guid uuid => new JsonObject { ["Uuid"] = ToHex(uuid.ToByteArray(bigEndian: true)) },
        JsonNode document => new JsonObject { ["Json"] = document.DeepClone() },
        _ => throw new SonicException("cannot bind a " + value.GetType().Name),
    };

    private static int ScaleOf(decimal number) =>
        (decimal.GetBits(number)[3] >> 16) & 0x7F;

    private static string ToHex(byte[] bytes) => Convert.ToHexString(bytes).ToLowerInvariant();

    private static string TagOf(ValueKind kind) => kind switch
    {
        ValueKind.Bool => "Bool",
        ValueKind.Integer => "I64",
        ValueKind.Unsigned => "U64",
        ValueKind.Float => "F64",
        ValueKind.Decimal => "Decimal",
        ValueKind.Text => "Text",
        ValueKind.Bytes => "Bytes",
        ValueKind.Timestamp => "Timestamp",
        ValueKind.Date => "Date",
        ValueKind.Uuid => "Uuid",
        ValueKind.Json => "Json",
        _ => "Text",
    };

    private static SonicResult ToResult(JsonObject response)
    {
        var names = new List<string>();
        var types = new List<string>();
        foreach (var column in response["columns"] as JsonArray ?? new JsonArray())
        {
            names.Add(column?["name"]?.GetValue<string>() ?? string.Empty);
            types.Add(column?["data_type"]?.GetValue<string>() ?? string.Empty);
        }
        var byName = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var at = 0; at < names.Count; at++)
        {
            byName[names[at]] = at;
        }
        var rows = new List<SonicRow>();
        foreach (var cells in response["rows"] as JsonArray ?? new JsonArray())
        {
            var values = new SonicValue[(cells as JsonArray)?.Count ?? 0];
            var index = 0;
            foreach (var cell in cells as JsonArray ?? new JsonArray())
            {
                values[index++] = Decode(cell);
            }
            rows.Add(new SonicRow(values, byName));
        }
        return new SonicResult(names, types, rows, response["affected"]?.GetValue<long>() ?? 0);
    }

    private static SonicValue Decode(JsonNode? cell)
    {
        if (cell is JsonValue scalar)
        {
            if (scalar.TryGetValue<string>(out var text))
            {
                return text == "Null" ? SonicValue.Null : new SonicValue(ValueKind.Text, text);
            }
            if (scalar.TryGetValue<bool>(out var flag))
            {
                return new SonicValue(ValueKind.Bool, flag ? "true" : "false");
            }
            // A bare JSON number: the digits as System.Text.Json read them.
            var raw = scalar.ToJsonString();
            return new SonicValue(ValueKind.Other, raw);
        }
        if (cell is not JsonObject tagged || tagged.Count != 1)
        {
            return SonicValue.Null;
        }
        foreach (var (tag, payload) in tagged)
        {
            var kind = tag switch
            {
                "U8" or "U16" or "U32" or "U64" => ValueKind.Unsigned,
                "I8" or "I16" or "I32" or "I64" => ValueKind.Integer,
                "F32" or "F64" => ValueKind.Float,
                "Decimal" => ValueKind.Decimal,
                "Bool" => ValueKind.Bool,
                "Text" or "String" or "Xml" => ValueKind.Text,
                "Bytes" => ValueKind.Bytes,
                "Timestamp" => ValueKind.Timestamp,
                "Date" => ValueKind.Date,
                "Uuid" => ValueKind.Uuid,
                "Json" => ValueKind.Json,
                _ => ValueKind.Other,
            };
            // A decimal arrives as `{mantissa, scale}` and its digits are the
            // mantissa; the text is the exact value at its scale.
            if (tag == "Decimal" && payload is JsonObject decimalParts)
            {
                var mantissa = decimalParts["mantissa"]?.ToJsonString() ?? "0";
                var scale = decimalParts["scale"]?.GetValue<int>() ?? 0;
                return new SonicValue(ValueKind.Decimal, mantissa + "@" + scale);
            }
            var text = payload switch
            {
                null => null,
                JsonValue value when value.TryGetValue<string>(out var textValue) => textValue,
                _ => payload.ToJsonString(),
            };
            return new SonicValue(kind, text);
        }
        return SonicValue.Null;
    }
}

/// <summary>A pool of connections, for a caller that runs statements concurrently.</summary>
public sealed class SonicPool : IDisposable
{
    private readonly string _dsn;
    private readonly int _maxOpen;
    private readonly int _maxIdle;
    private readonly Stack<SonicClient> _idle = new();
    private readonly object _lock = new();
    private int _open;

    public SonicPool(string dsn, int maxOpen = 8, int maxIdle = 4)
    {
        _dsn = dsn;
        _maxOpen = maxOpen;
        _maxIdle = maxIdle;
    }

    public int IdleCount
    {
        get { lock (_lock) { return _idle.Count; } }
    }

    public int OpenCount
    {
        get { lock (_lock) { return _open; } }
    }

    public SonicResult Query(string sql, params object?[] parameters)
    {
        var client = Acquire();
        try
        {
            return client.Query(sql, parameters);
        }
        finally
        {
            Release(client);
        }
    }

    public long Execute(string sql, params object?[] parameters)
    {
        var client = Acquire();
        try
        {
            return client.Execute(sql, parameters);
        }
        finally
        {
            Release(client);
        }
    }

    private SonicClient Acquire()
    {
        lock (_lock)
        {
            if (_idle.Count > 0)
            {
                return _idle.Pop();
            }
            if (_maxOpen > 0 && _open >= _maxOpen)
            {
                throw new SonicException($"the pool is full at {_maxOpen} connections");
            }
            _open++;
        }
        try
        {
            return new SonicClient(_dsn);
        }
        catch
        {
            lock (_lock)
            {
                _open--;
            }
            throw;
        }
    }

    private void Release(SonicClient client)
    {
        lock (_lock)
        {
            if (_idle.Count < _maxIdle)
            {
                _idle.Push(client);
                return;
            }
            _open--;
        }
        client.Dispose();
    }

    public void Dispose()
    {
        lock (_lock)
        {
            while (_idle.Count > 0)
            {
                _idle.Pop().Dispose();
            }
            _open = 0;
        }
    }
}
