using System.Buffers.Binary;
using System.Globalization;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Numerics;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace SpydDb;

/// <summary>What a statement or a connection reported.</summary>
public sealed class SpydException : Exception
{
    public string? Code { get; }

    public SpydException(string message, string? code = null) : base(message)
    {
        Code = code;
    }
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
    Vector,
    GeoPoint,
    Enum,
    Other,
}

/// <summary>
/// One cell of a result.
///
/// The value keeps the engine's type and exact digits so a u64 above 2^53 or
/// 128-bit decimal never loses precision.
/// </summary>
public readonly struct SpydValue
{
    public ValueKind Kind { get; }

    /// <summary>The engine's own text for the value, or null for SQL NULL.</summary>
    public string? Text { get; }

    internal SpydValue(ValueKind kind, string? text)
    {
        Kind = kind;
        Text = text;
    }

    public static SpydValue Null => new(ValueKind.Null, null);

    public bool IsNull => Kind == ValueKind.Null;

    public bool? AsBool() => Kind == ValueKind.Bool ? Text == "true" : null;

    public long? AsInt64() =>
        Text is not null && long.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    public ulong? AsUInt64() =>
        Text is not null && ulong.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    public Int128? AsInt128() =>
        Text is not null && Int128.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    public double? AsDouble() =>
        Kind is ValueKind.Float or ValueKind.Integer or ValueKind.Unsigned
        && Text is not null
        && double.TryParse(Text, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    public decimal? AsDecimal() =>
        Text is not null
        && decimal.TryParse(Text, NumberStyles.Float, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    public string? AsString() => IsNull ? null : Text;

    public byte[]? AsBytes() =>
        Kind == ValueKind.Bytes && Text is not null ? Convert.FromBase64String(Text) : null;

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

    public DateOnly? AsDate() =>
        Kind == ValueKind.Date
        && Text is not null
        && int.TryParse(Text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var days)
            ? DateOnly.FromDayNumber(DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber + days)
            : null;

    public JsonNode? AsJson() => Kind == ValueKind.Json && Text is not null ? JsonNode.Parse(Text) : null;

    public override string ToString() => IsNull ? "NULL" : Text ?? string.Empty;
}

public sealed record SpydColumn(string Name, string DataType);

public sealed record SpydPreparedStatement(
    long Id,
    bool ReadOnly,
    IReadOnlyList<SpydColumn> Columns,
    string Sql);

/// <summary>One row, addressed by position or by column name.</summary>
public sealed class SpydRow
{
    private readonly SpydValue[] _values;
    private readonly Dictionary<string, int> _byName;

    internal SpydRow(SpydValue[] values, Dictionary<string, int> byName)
    {
        _values = values;
        _byName = byName;
    }

    public int Count => _values.Length;

    public SpydValue this[int column] =>
        column >= 0 && column < _values.Length ? _values[column] : SpydValue.Null;

    public SpydValue this[string column] =>
        _byName.TryGetValue(column, out var at) ? _values[at] : SpydValue.Null;

    public IReadOnlyList<SpydValue> Values => _values;
}

/// <summary>A result: the rows, the columns they were read with, and the affected count.</summary>
public sealed class SpydResult
{
    public IReadOnlyList<string> ColumnNames { get; }
    public IReadOnlyList<string> ColumnTypes { get; }
    public IReadOnlyList<SpydRow> Rows { get; }

    public long Affected { get; }

    internal SpydResult(
        IReadOnlyList<string> columnNames,
        IReadOnlyList<string> columnTypes,
        IReadOnlyList<SpydRow> rows,
        long affected)
    {
        ColumnNames = columnNames;
        ColumnTypes = columnTypes;
        Rows = rows;
        Affected = affected;
    }

    public SpydValue Scalar => Rows.Count > 0 ? Rows[0][0] : SpydValue.Null;
}

/// <summary>
/// High-speed SpydWire v2 (`SPD2` binary fast path with `SPD1` JSON fallback)
/// client supporting TLS 1.2+, CA & hostname verification, coalesced writes,
/// prepared statements, and interactive transactions.
/// </summary>
public sealed class SpydClient : IDisposable
{
    private const int HeaderBytes = 12;
    private const int DefaultPort = 5433;
    private const int DefaultMaxFrameBytes = 64 * 1024 * 1024;
    private const int MaxBinaryDepth = 32;
    private const int MaxDecimalScale = 38;

    private const byte ReqAuthenticate = 0x01;
    private const byte ReqAuthenticatePassword = 0x02;
    private const byte ReqPing = 0x10;
    private const byte ReqCancel = 0x11;
    private const byte ReqQuery = 0x12;
    private const byte ReqPrepareStatement = 0x13;
    private const byte ReqExecutePrepared = 0x14;
    private const byte ReqClosePrepared = 0x15;
    private const byte ReqUseDatabase = 0x16;
    private const byte ReqBeginTransaction = 0x17;
    private const byte ReqCommitTransaction = 0x18;
    private const byte ReqRollbackTransaction = 0x19;

    private const byte RespAuthenticated = 0x81;
    private const byte RespScramChallenge = 0x82;
    private const byte RespScramAuthenticated = 0x83;
    private const byte RespPong = 0x84;
    private const byte RespCancelled = 0x85;
    private const byte RespError = 0x86;
    private const byte RespResult = 0x87;
    private const byte RespStatementPrepared = 0x88;
    private const byte RespStatementClosed = 0x89;
    private const byte RespDatabaseSelected = 0x8A;
    private const byte RespTransactionState = 0x8B;

    private const byte ValNull = 0x00;
    private const byte ValBool = 0x01;
    private const byte ValU8 = 0x02;
    private const byte ValU16 = 0x03;
    private const byte ValU32 = 0x04;
    private const byte ValU64 = 0x05;
    private const byte ValI8 = 0x06;
    private const byte ValI16 = 0x07;
    private const byte ValI32 = 0x08;
    private const byte ValI64 = 0x09;
    private const byte ValF32 = 0x0A;
    private const byte ValF64 = 0x0B;
    private const byte ValDecimal = 0x0C;
    private const byte ValString = 0x0D;
    private const byte ValText = 0x0E;
    private const byte ValBytes = 0x0F;
    private const byte ValTimestamp = 0x10;
    private const byte ValDate = 0x11;
    private const byte ValUuid = 0x12;
    private const byte ValJson = 0x13;
    private const byte ValVector = 0x14;
    private const byte ValGeoPoint = 0x15;
    private const byte ValEnum = 0x16;
    private const byte ValArray = 0x17;
    private const byte ValJsonFallback = 0x18;

    private readonly TcpClient _socket;
    private readonly Stream _stream;
    private readonly BufferedStream _bufferedRead;
    private readonly int _maxFrameBytes;
    private byte[] _outBuf = new byte[512];
    private long _nextId = 1;
    private bool _disposed;
    internal bool IsBroken { get; private set; }

    public string? Error { get; private set; }

    internal sealed record DsnOptions(
        string Host,
        int Port,
        string User,
        string Password,
        string Database,
        bool UseTls,
        string? CaPath,
        string? ServerName,
        int TimeoutMs);

    public SpydClient(string dsn, int timeoutMilliseconds = 30000, int maxFrameBytes = DefaultMaxFrameBytes)
    {
        var options = ParseFullDsn(dsn, timeoutMilliseconds);
        _maxFrameBytes = maxFrameBytes;
        var socket = new TcpClient
        {
            NoDelay = true,
            ReceiveTimeout = options.TimeoutMs,
            SendTimeout = options.TimeoutMs,
        };
        try
        {
            socket.Connect(options.Host, options.Port);
            _socket = socket;
            Stream wire = socket.GetStream();
            if (options.UseTls || options.CaPath is not null)
            {
                wire = OpenTlsStream(wire, options);
            }
            _stream = wire;
            _bufferedRead = new BufferedStream(_stream, 65536);

            var len = EncodeAuth(options.User, options.Password);
            var rep = ExchangeBinary(len);
            if (rep.Opcode == RespError)
            {
                throw new SpydException("authentication refused: " + (rep.Message ?? string.Empty), rep.Code);
            }
            if (rep.Opcode != RespAuthenticated && rep.Opcode != RespScramAuthenticated)
            {
                throw new SpydException($"unexpected authentication opcode 0x{rep.Opcode:x2}");
            }
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private static SslStream OpenTlsStream(Stream inner, DsnOptions options)
    {
        X509Certificate2Collection? customRoots = null;
        if (options.CaPath is not null)
        {
            if (!File.Exists(options.CaPath))
            {
                throw new SpydException($"CA certificate not found: {options.CaPath}");
            }
            customRoots = new X509Certificate2Collection();
            customRoots.ImportFromPemFile(options.CaPath);
            if (customRoots.Count == 0)
            {
                throw new SpydException($"no PEM certificates found in {options.CaPath}");
            }
        }
        var targetHost = !string.IsNullOrEmpty(options.ServerName) ? options.ServerName : options.Host;
        var ssl = new SslStream(
            inner,
            leaveInnerStreamOpen: false,
            userCertificateValidationCallback: (_, certificate, chain, policyErrors) =>
            {
                if (policyErrors == SslPolicyErrors.None)
                {
                    return true;
                }
                if (customRoots is null || policyErrors != SslPolicyErrors.RemoteCertificateChainErrors)
                {
                    return false;
                }
                if (certificate is null)
                {
                    return false;
                }
                using var cert2 = certificate as X509Certificate2 ?? new X509Certificate2(certificate);
                using var customChain = new X509Chain();
                customChain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                customChain.ChainPolicy.CustomTrustStore.AddRange(customRoots);
                customChain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                if (chain is not null)
                {
                    foreach (var el in chain.ChainElements)
                    {
                        customChain.ChainPolicy.ExtraStore.Add(el.Certificate);
                    }
                }
                return customChain.Build(cert2);
            });
        var authOptions = new SslClientAuthenticationOptions
        {
            TargetHost = targetHost,
            EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
        };
        ssl.AuthenticateAsClient(authOptions);
        return ssl;
    }

    /// <summary>A connection string, read the way it is written (legacy 5-tuple).</summary>
    public static (string Host, int Port, string User, string Password, string Database) ParseDsn(string dsn)
    {
        var full = ParseFullDsn(dsn, 30000);
        return (full.Host, full.Port, full.User, full.Password, full.Database);
    }

    internal static DsnOptions ParseFullDsn(string dsn, int defaultTimeoutMs)
    {
        if (string.IsNullOrWhiteSpace(dsn))
        {
            throw new SpydException("connection string cannot be empty");
        }
        string text;
        if (dsn.StartsWith("spyddb://", StringComparison.Ordinal))
        {
            text = dsn[9..];
        }
        else if (dsn.StartsWith("spydwire://", StringComparison.Ordinal))
        {
            text = dsn[11..];
        }
        else
        {
            text = dsn;
        }

        var host = "127.0.0.1";
        var port = DefaultPort;
        var user = string.Empty;
        var password = string.Empty;
        var database = string.Empty;
        var useTls = false;
        var explicitTlsFalse = false;
        string? caPath = null;
        string? serverName = null;
        var timeoutMs = defaultTimeoutMs;

        var qIdx = text.IndexOf('?');
        var endpoint = qIdx >= 0 ? text[..qIdx] : text;
        var queryStr = qIdx >= 0 ? text[(qIdx + 1)..] : null;

        var firstSlash = endpoint.IndexOf('/');
        var beforeSlash = firstSlash >= 0 ? endpoint[..firstSlash] : endpoint;
        var at = beforeSlash.LastIndexOf('@');
        var authority = endpoint;
        if (at >= 0)
        {
            var credentials = endpoint[..at];
            authority = endpoint[(at + 1)..];
            var colon = credentials.IndexOf(':');
            if (colon >= 0)
            {
                user = Uri.UnescapeDataString(credentials[..colon]);
                password = Uri.UnescapeDataString(credentials[(colon + 1)..]);
            }
            else
            {
                password = Uri.UnescapeDataString(credentials);
            }
        }
        var slash = authority.IndexOf('/');
        if (slash >= 0)
        {
            database = Uri.UnescapeDataString(authority[(slash + 1)..]);
            authority = authority[..slash];
        }
        if (authority.StartsWith('['))
        {
            var endBracket = authority.IndexOf(']');
            if (endBracket < 0) throw new SpydException("invalid IPv6 host in DSN");
            host = authority[1..endBracket];
            if (endBracket + 1 < authority.Length && authority[endBracket + 1] == ':' &&
                int.TryParse(authority[(endBracket + 2)..], out var parsed6))
            {
                port = parsed6;
            }
        }
        else
        {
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
        }

        if (!string.IsNullOrEmpty(queryStr))
        {
            foreach (var pair in queryStr.Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var eq = pair.IndexOf('=');
                if (eq <= 0) throw new SpydException($"malformed DSN query parameter: {pair}");
                var key = Uri.UnescapeDataString(pair[..eq]);
                var val = Uri.UnescapeDataString(pair[(eq + 1)..]);
                switch (key)
                {
                    case "tls":
                        var lower = val.ToLowerInvariant();
                        if (lower is "true" or "1" or "yes" or "require") useTls = true;
                        else if (lower is "false" or "0" or "no") explicitTlsFalse = true;
                        else throw new SpydException($"invalid tls option `{val}`");
                        break;
                    case "ca":
                    case "ca_cert":
                        if (string.IsNullOrEmpty(val)) throw new SpydException("`ca` cannot be empty");
                        caPath = val;
                        useTls = true;
                        break;
                    case "server_name":
                        if (string.IsNullOrEmpty(val)) throw new SpydException("`server_name` cannot be empty");
                        serverName = val;
                        break;
                    case "token":
                        user = string.Empty;
                        password = val;
                        break;
                    case "user":
                        user = val;
                        break;
                    case "password":
                        password = val;
                        break;
                    case "timeout":
                        if (double.TryParse(val, CultureInfo.InvariantCulture, out var sec) && sec >= 0)
                        {
                            timeoutMs = (int)(sec * 1000.0);
                        }
                        break;
                    default:
                        throw new SpydException($"unknown DSN query option `{key}`");
                }
            }
        }
        if (explicitTlsFalse && (caPath is not null || serverName is not null))
        {
            throw new SpydException("cannot set ca or server_name when tls=false");
        }
        return new DsnOptions(host, port <= 0 ? DefaultPort : port, user, password, database, useTls, caPath, serverName, timeoutMs);
    }

    public SpydResult Query(string sql, params object?[] parameters)
    {
        var id = _nextId++;
        var len = EncodeQuery(id, sql, parameters);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "the statement failed";
            throw new SpydException(Error, rep.Code);
        }
        return rep.Result ?? throw new SpydException($"unexpected response opcode 0x{rep.Opcode:x2}");
    }

    public long Execute(string sql, params object?[] parameters) => Query(sql, parameters).Affected;

    public SpydPreparedStatement Prepare(string sql)
    {
        var id = _nextId++;
        var len = EncodePrepare(id, sql);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "prepare failed";
            throw new SpydException(Error, rep.Code);
        }
        if (rep.Opcode != RespStatementPrepared)
        {
            throw new SpydException($"unexpected response opcode 0x{rep.Opcode:x2}");
        }
        return new SpydPreparedStatement(rep.StatementId, rep.ReadOnly, rep.Columns ?? Array.Empty<SpydColumn>(), sql);
    }

    public SpydResult QueryPrepared(SpydPreparedStatement stmt, params object?[] parameters)
    {
        var id = _nextId++;
        var len = EncodeExecutePrepared(id, stmt.Id, parameters);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "execute_prepared failed";
            throw new SpydException(Error, rep.Code);
        }
        return rep.Result ?? throw new SpydException($"unexpected response opcode 0x{rep.Opcode:x2}");
    }

    public long ExecutePrepared(SpydPreparedStatement stmt, params object?[] parameters) =>
        QueryPrepared(stmt, parameters).Affected;

    public bool ClosePrepared(SpydPreparedStatement stmt)
    {
        var id = _nextId++;
        var len = EncodeClosePrepared(id, stmt.Id);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "close_prepared failed";
            throw new SpydException(Error, rep.Code);
        }
        return rep.Opcode == RespStatementClosed && rep.BoolFlag;
    }

    public string UseDatabase(string database)
    {
        var id = _nextId++;
        var len = EncodeUseDatabase(id, database);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "use_database failed";
            throw new SpydException(Error, rep.Code);
        }
        return rep.Message ?? database;
    }

    public void Begin() => TxOp(ReqBeginTransaction, 1);
    public void Commit() => TxOp(ReqCommitTransaction, 2);
    public void Rollback() => TxOp(ReqRollbackTransaction, 3);

    private void TxOp(byte opcode, byte expectedState)
    {
        var id = _nextId++;
        var len = EncodeTx(opcode, id);
        var rep = ExchangeBinary(len);
        if (rep.Opcode == RespError)
        {
            Error = rep.Message ?? "transaction op failed";
            throw new SpydException(Error, rep.Code);
        }
        if (rep.Opcode != RespTransactionState || rep.TxState != expectedState)
        {
            throw new SpydException($"unexpected tx response opcode 0x{rep.Opcode:x2}");
        }
    }

    public void Ping()
    {
        var pos = HeaderBytes;
        EnsureOut(1, pos);
        _outBuf[pos++] = ReqPing;
        var rep = ExchangeBinary(pos);
        if (rep.Opcode != RespPong)
        {
            throw new SpydException($"ping answered opcode 0x{rep.Opcode:x2}");
        }
    }

    public bool Cancel(long id)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqCancel);
        pos = WriteU64(pos, (ulong)id);
        var rep = ExchangeBinary(pos);
        return rep.Opcode == RespCancelled && rep.BoolFlag;
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _bufferedRead.Dispose();
        _stream.Dispose();
        _socket.Dispose();
    }

    private void EnsureOut(int extra, int pos)
    {
        var needed = pos + extra;
        if (needed <= _outBuf.Length) return;
        var next = _outBuf.Length;
        while (next < needed) next *= 2;
        Array.Resize(ref _outBuf, next);
    }

    private int WriteU8(int pos, byte v)
    {
        EnsureOut(1, pos);
        _outBuf[pos++] = v;
        return pos;
    }

    private int WriteU16(int pos, ushort v)
    {
        EnsureOut(2, pos);
        BinaryPrimitives.WriteUInt16BigEndian(_outBuf.AsSpan(pos, 2), v);
        return pos + 2;
    }

    private int WriteU32(int pos, uint v)
    {
        EnsureOut(4, pos);
        BinaryPrimitives.WriteUInt32BigEndian(_outBuf.AsSpan(pos, 4), v);
        return pos + 4;
    }

    private int WriteU64(int pos, ulong v)
    {
        EnsureOut(8, pos);
        BinaryPrimitives.WriteUInt64BigEndian(_outBuf.AsSpan(pos, 8), v);
        return pos + 8;
    }

    private int WriteI64(int pos, long v)
    {
        EnsureOut(8, pos);
        BinaryPrimitives.WriteInt64BigEndian(_outBuf.AsSpan(pos, 8), v);
        return pos + 8;
    }

    private int WriteStr(int pos, string s)
    {
        var byteCount = Encoding.UTF8.GetByteCount(s);
        pos = WriteU32(pos, (uint)byteCount);
        EnsureOut(byteCount, pos);
        Encoding.UTF8.GetBytes(s, _outBuf.AsSpan(pos, byteCount));
        return pos + byteCount;
    }

    private int WriteBytes(int pos, byte[] raw)
    {
        pos = WriteU32(pos, (uint)raw.Length);
        EnsureOut(raw.Length, pos);
        raw.CopyTo(_outBuf.AsSpan(pos));
        return pos + raw.Length;
    }

    private int WriteValue(int pos, object? value, int depth = 0)
    {
        if (depth > MaxBinaryDepth) throw new SpydException($"nesting exceeds {MaxBinaryDepth}");
        switch (value)
        {
            case null:
                return WriteU8(pos, ValNull);
            case SpydValue typed when typed.IsNull:
                return WriteU8(pos, ValNull);
            case SpydValue typed:
                return typed.Kind switch
                {
                    ValueKind.Bool => WriteValue(pos, typed.AsBool() ?? false, depth + 1),
                    ValueKind.Unsigned when ulong.TryParse(typed.Text, out var u) => WriteU64Val(pos, u),
                    ValueKind.Integer when long.TryParse(typed.Text, out var i) => WriteI64Val(pos, i),
                    ValueKind.Float when double.TryParse(typed.Text, CultureInfo.InvariantCulture, out var d) => WriteValue(pos, d, depth + 1),
                    ValueKind.Bytes => WriteBytesVal(pos, typed.AsBytes() ?? Array.Empty<byte>()),
                    ValueKind.Json => WriteJsonStr(pos, typed.Text ?? "null"),
                    _ => WriteStrVal(pos, ValText, typed.Text ?? string.Empty),
                };
            case bool b:
                pos = WriteU8(pos, ValBool);
                return WriteU8(pos, b ? (byte)1 : (byte)0);
            case sbyte n:
                pos = WriteU8(pos, ValI8);
                return WriteU8(pos, (byte)n);
            case byte n:
                pos = WriteU8(pos, ValU8);
                return WriteU8(pos, n);
            case short n:
                pos = WriteU8(pos, ValI16);
                return WriteU16(pos, (ushort)n);
            case ushort n:
                pos = WriteU8(pos, ValU16);
                return WriteU16(pos, n);
            case int n:
                pos = WriteU8(pos, ValI32);
                return WriteU32(pos, (uint)n);
            case uint n:
                pos = WriteU8(pos, ValU32);
                return WriteU32(pos, n);
            case long n:
                return WriteI64Val(pos, n);
            case ulong n:
                return WriteU64Val(pos, n);
            case float f:
                pos = WriteU8(pos, ValF32);
                return WriteU32(pos, (uint)BitConverter.SingleToInt32Bits(f));
            case double d:
                pos = WriteU8(pos, ValF64);
                return WriteU64(pos, (ulong)BitConverter.DoubleToInt64Bits(d));
            case decimal dec:
                return WriteDecimalVal(pos, dec);
            case string s:
                return WriteStrVal(pos, ValText, s);
            case byte[] bytes:
                return WriteBytesVal(pos, bytes);
            case DateTimeOffset dto:
                pos = WriteU8(pos, ValTimestamp);
                return WriteI64(pos, dto.ToUnixTimeMilliseconds() * 1000L + (dto.Ticks % 10000L) / 10L);
            case DateTime dt:
                var utc = new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc));
                pos = WriteU8(pos, ValTimestamp);
                return WriteI64(pos, utc.ToUnixTimeMilliseconds() * 1000L);
            case DateOnly dOnly:
                pos = WriteU8(pos, ValDate);
                return WriteU32(pos, (uint)(dOnly.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber));
            case Guid guid:
                pos = WriteU8(pos, ValUuid);
                EnsureOut(16, pos);
                guid.TryWriteBytes(_outBuf.AsSpan(pos, 16), bigEndian: true, out _);
                return pos + 16;
            case JsonNode node:
                return WriteJsonStr(pos, node.ToJsonString());
            default:
                throw new SpydException("cannot bind a " + value.GetType().Name);
        }
    }

    private int WriteU64Val(int pos, ulong v) { pos = WriteU8(pos, ValU64); return WriteU64(pos, v); }
    private int WriteI64Val(int pos, long v) { pos = WriteU8(pos, ValI64); return WriteI64(pos, v); }
    private int WriteStrVal(int pos, byte tag, string s) { pos = WriteU8(pos, tag); return WriteStr(pos, s); }
    private int WriteJsonStr(int pos, string json) { pos = WriteU8(pos, ValJson); return WriteStr(pos, json); }
    private int WriteBytesVal(int pos, byte[] b) { pos = WriteU8(pos, ValBytes); return WriteBytes(pos, b); }

    private int WriteDecimalVal(int pos, decimal value)
    {
        Span<int> bits = stackalloc int[4];
        decimal.GetBits(value, bits);
        var scale = (byte)((bits[3] >> 16) & 0x7F);
        if (scale > MaxDecimalScale) throw new SpydException($"decimal scale {scale} exceeds {MaxDecimalScale}");
        bool neg = (bits[3] & unchecked((int)0x80000000)) != 0;
        var mag = ((BigInteger)(uint)bits[2] << 64) | ((BigInteger)(uint)bits[1] << 32) | (uint)bits[0];
        if (neg) mag = -mag;
        pos = WriteU8(pos, ValDecimal);
        EnsureOut(17, pos);
        Span<byte> target = _outBuf.AsSpan(pos, 16);
        var signedBytes = mag.ToByteArray(isUnsigned: false, isBigEndian: true);
        byte pad = (byte)(neg ? 0xFF : 0x00);
        int padCount = 16 - signedBytes.Length;
        if (padCount >= 0)
        {
            target[..padCount].Fill(pad);
            signedBytes.CopyTo(target[padCount..]);
        }
        else
        {
            signedBytes.AsSpan(signedBytes.Length - 16, 16).CopyTo(target);
        }
        _outBuf[pos + 16] = scale;
        return pos + 17;
    }

    private int EncodeAuth(string user, string password)
    {
        var pos = HeaderBytes;
        if (user.Length > 0)
        {
            pos = WriteU8(pos, ReqAuthenticatePassword);
            pos = WriteStr(pos, user);
            pos = WriteStr(pos, password);
        }
        else
        {
            pos = WriteU8(pos, ReqAuthenticate);
            pos = WriteStr(pos, password);
        }
        return pos;
    }

    private int EncodeQuery(long id, string sql, object?[] parameters)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqQuery);
        pos = WriteU64(pos, (ulong)id);
        pos = WriteStr(pos, sql);
        pos = WriteU32(pos, (uint)parameters.Length);
        foreach (var p in parameters) pos = WriteValue(pos, p);
        return pos;
    }

    private int EncodePrepare(long id, string sql)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqPrepareStatement);
        pos = WriteU64(pos, (ulong)id);
        return WriteStr(pos, sql);
    }

    private int EncodeExecutePrepared(long id, long stmtId, object?[] parameters)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqExecutePrepared);
        pos = WriteU64(pos, (ulong)id);
        pos = WriteU64(pos, (ulong)stmtId);
        pos = WriteU32(pos, (uint)parameters.Length);
        foreach (var p in parameters) pos = WriteValue(pos, p);
        return pos;
    }

    private int EncodeClosePrepared(long id, long stmtId)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqClosePrepared);
        pos = WriteU64(pos, (ulong)id);
        return WriteU64(pos, (ulong)stmtId);
    }

    private int EncodeUseDatabase(long id, string db)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, ReqUseDatabase);
        pos = WriteU64(pos, (ulong)id);
        return WriteStr(pos, db);
    }

    private int EncodeTx(byte opcode, long id)
    {
        var pos = HeaderBytes;
        pos = WriteU8(pos, opcode);
        return WriteU64(pos, (ulong)id);
    }

    private readonly struct WireReply
    {
        public byte Opcode { get; init; }
        public long StatementId { get; init; }
        public bool ReadOnly { get; init; }
        public bool BoolFlag { get; init; }
        public byte TxState { get; init; }
        public string? Code { get; init; }
        public string? Message { get; init; }
        public IReadOnlyList<SpydColumn>? Columns { get; init; }
        public SpydResult? Result { get; init; }
    }

    private WireReply ExchangeBinary(int totalLen)
    {
        try
        {
            var bodyLen = totalLen - HeaderBytes;
            _outBuf[0] = (byte)'S';
            _outBuf[1] = (byte)'P';
            _outBuf[2] = (byte)'D';
            _outBuf[3] = (byte)'2';
            BinaryPrimitives.WriteUInt32BigEndian(_outBuf.AsSpan(4, 4), (uint)bodyLen);
            BinaryPrimitives.WriteUInt32BigEndian(_outBuf.AsSpan(8, 4), Crc32C(_outBuf.AsSpan(HeaderBytes, bodyLen)));
            _stream.Write(_outBuf, 0, totalLen);
            _stream.Flush();

            var header = ReadExactly(HeaderBytes);
            bool isV2 = header[0] == (byte)'S' && header[1] == (byte)'P' && header[2] == (byte)'D' && header[3] == (byte)'2';
            bool isV1 = !isV2 && header[0] == (byte)'S' && header[1] == (byte)'P' && header[2] == (byte)'D' && header[3] == (byte)'1';
            if (!isV2 && !isV1)
            {
                IsBroken = true;
                throw new SpydException("the server did not send a SpydWire frame");
            }
            var length = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(4, 4));
            var expected = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(8, 4));
            if (length > (uint)_maxFrameBytes)
            {
                IsBroken = true;
                throw new SpydException($"a frame of {length} bytes is over the {_maxFrameBytes} limit");
            }
            var body = ReadExactly((int)length);
            var actual = Crc32C(body);
            if (actual != expected)
            {
                IsBroken = true;
                throw new SpydException($"a frame's checksum is {actual:x8} and its header says {expected:x8}");
            }
            if (isV2)
            {
                return DecodeReplyBinary(body);
            }
            var decoded = JsonNode.Parse(body) as JsonObject
                ?? throw new SpydException("a response is not an object");
            var kind = decoded["type"]?.GetValue<string>() ?? string.Empty;
            if (kind == "error")
            {
                return new WireReply { Opcode = RespError, Message = decoded["message"]?.GetValue<string>() };
            }
            if (kind is "authenticated" or "scram_authenticated") return new WireReply { Opcode = RespAuthenticated };
            if (kind == "pong") return new WireReply { Opcode = RespPong };
            if (kind == "cancelled") return new WireReply { Opcode = RespCancelled, BoolFlag = decoded["found"]?.GetValue<bool>() ?? false };
            return new WireReply { Opcode = RespResult, Result = ToResultJson(decoded) };
        }
        catch (IOException)
        {
            IsBroken = true;
            throw;
        }
    }

    private byte[] ReadExactly(int length)
    {
        if (length == 0) return Array.Empty<byte>();
        var buffer = new byte[length];
        var filled = 0;
        while (filled < length)
        {
            var read = _bufferedRead.Read(buffer, filled, length - filled);
            if (read <= 0)
            {
                IsBroken = true;
                throw new SpydException("the server closed the connection");
            }
            filled += read;
        }
        return buffer;
    }

    private WireReply DecodeReplyBinary(byte[] body)
    {
        var r = new BinReader(body);
        var opcode = r.U8();
        WireReply reply;
        switch (opcode)
        {
            case RespAuthenticated:
                reply = new WireReply { Opcode = opcode, Message = r.Str() };
                break;
            case RespScramChallenge:
                reply = new WireReply { Opcode = opcode, Message = r.Str() };
                break;
            case RespScramAuthenticated:
                var user = r.Str();
                _ = r.Str();
                reply = new WireReply { Opcode = opcode, Message = user };
                break;
            case RespPong:
                reply = new WireReply { Opcode = opcode };
                break;
            case RespCancelled:
                _ = r.U64();
                reply = new WireReply { Opcode = opcode, BoolFlag = r.Bool() };
                break;
            case RespError:
                var hasId = r.Bool();
                if (hasId) _ = r.U64();
                var code = r.Str();
                var msg = r.Str();
                reply = new WireReply
                {
                    Opcode = opcode,
                    Code = code.Length > 0 ? code : null,
                    Message = msg,
                };
                break;
            case RespResult:
                _ = r.U64();
                var affected = (long)r.U64();
                if (r.Bool()) _ = r.Str();
                var cols = r.ReadColumns();
                var names = new List<string>(cols.Count);
                var types = new List<string>(cols.Count);
                var byName = new Dictionary<string, int>(StringComparer.Ordinal);
                for (int i = 0; i < cols.Count; i++)
                {
                    names.Add(cols[i].Name);
                    types.Add(cols[i].DataType);
                    byName[cols[i].Name] = i;
                }
                var rowCount = r.ReadCount(4);
                var rows = new List<SpydRow>(rowCount);
                for (int i = 0; i < rowCount; i++)
                {
                    var cellCount = r.ReadCount(1);
                    var vals = new SpydValue[cellCount];
                    for (int c = 0; c < cellCount; c++)
                    {
                        vals[c] = r.ReadValue(0);
                    }
                    rows.Add(new SpydRow(vals, byName));
                }
                reply = new WireReply
                {
                    Opcode = opcode,
                    Result = new SpydResult(names, types, rows, affected),
                };
                break;
            case RespStatementPrepared:
                _ = r.U64();
                var stmtId = (long)r.U64();
                var readOnly = r.Bool();
                var prepCols = r.ReadColumns();
                reply = new WireReply
                {
                    Opcode = opcode,
                    StatementId = stmtId,
                    ReadOnly = readOnly,
                    Columns = prepCols,
                };
                break;
            case RespStatementClosed:
                _ = r.U64();
                reply = new WireReply { Opcode = opcode, BoolFlag = r.Bool() };
                break;
            case RespDatabaseSelected:
                _ = r.U64();
                reply = new WireReply { Opcode = opcode, Message = r.Str() };
                break;
            case RespTransactionState:
                _ = r.U64();
                reply = new WireReply { Opcode = opcode, TxState = r.U8() };
                break;
            default:
                throw new SpydException($"unknown SPD2 response opcode 0x{opcode:x2}");
        }
        r.EnsureEof();
        return reply;
    }

    private struct BinReader
    {
        private readonly byte[] _buf;
        private int _pos;

        public BinReader(byte[] buf) { _buf = buf; _pos = 0; }
        public int Remaining => _buf.Length - _pos;

        private ReadOnlySpan<byte> Take(int n)
        {
            if (n < 0 || _pos + n > _buf.Length)
            {
                throw new SpydException($"truncated SPD2 frame: need {n} bytes, have {Remaining}");
            }
            var span = _buf.AsSpan(_pos, n);
            _pos += n;
            return span;
        }

        public byte U8() => Take(1)[0];
        public bool Bool() => U8() switch { 0 => false, 1 => true, var b => throw new SpydException($"invalid bool byte {b}") };
        public ushort U16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));
        public short I16() => BinaryPrimitives.ReadInt16BigEndian(Take(2));
        public uint U32() => BinaryPrimitives.ReadUInt32BigEndian(Take(4));
        public int I32() => BinaryPrimitives.ReadInt32BigEndian(Take(4));
        public ulong U64() => BinaryPrimitives.ReadUInt64BigEndian(Take(8));
        public long I64() => BinaryPrimitives.ReadInt64BigEndian(Take(8));
        public float F32() => BinaryPrimitives.ReadSingleBigEndian(Take(4));
        public double F64() => BinaryPrimitives.ReadDoubleBigEndian(Take(8));

        public int ReadCount(int minBytes)
        {
            var c = U32();
            if ((ulong)c * (ulong)minBytes > (ulong)Remaining || c > int.MaxValue)
            {
                throw new SpydException($"declared count {c} exceeds remaining {Remaining} bytes");
            }
            return (int)c;
        }

        public string Str()
        {
            var n = ReadCount(1);
            return Encoding.UTF8.GetString(Take(n));
        }

        public byte[] Bytes() => Take(ReadCount(1)).ToArray();

        public List<SpydColumn> ReadColumns()
        {
            var n = ReadCount(8);
            var list = new List<SpydColumn>(n);
            for (int i = 0; i < n; i++) list.Add(new SpydColumn(Str(), Str()));
            return list;
        }

        public SpydValue ReadValue(int depth)
        {
            if (depth > MaxBinaryDepth) throw new SpydException($"nesting exceeds depth {MaxBinaryDepth}");
            var tag = U8();
            return tag switch
            {
                ValNull => SpydValue.Null,
                ValBool => new SpydValue(ValueKind.Bool, Bool() ? "true" : "false"),
                ValU8 => new SpydValue(ValueKind.Unsigned, U8().ToString(CultureInfo.InvariantCulture)),
                ValU16 => new SpydValue(ValueKind.Unsigned, U16().ToString(CultureInfo.InvariantCulture)),
                ValU32 => new SpydValue(ValueKind.Unsigned, U32().ToString(CultureInfo.InvariantCulture)),
                ValU64 => new SpydValue(ValueKind.Unsigned, U64().ToString(CultureInfo.InvariantCulture)),
                ValI8 => new SpydValue(ValueKind.Integer, ((sbyte)U8()).ToString(CultureInfo.InvariantCulture)),
                ValI16 => new SpydValue(ValueKind.Integer, I16().ToString(CultureInfo.InvariantCulture)),
                ValI32 => new SpydValue(ValueKind.Integer, I32().ToString(CultureInfo.InvariantCulture)),
                ValI64 => new SpydValue(ValueKind.Integer, I64().ToString(CultureInfo.InvariantCulture)),
                ValF32 => new SpydValue(ValueKind.Float, F32().ToString("G9", CultureInfo.InvariantCulture)),
                ValF64 => new SpydValue(ValueKind.Float, F64().ToString("G17", CultureInfo.InvariantCulture)),
                ValDecimal => ReadDecimal(),
                ValString or ValText => new SpydValue(ValueKind.Text, Str()),
                ValBytes => new SpydValue(ValueKind.Bytes, Convert.ToBase64String(Bytes())),
                ValTimestamp => new SpydValue(ValueKind.Timestamp, I64().ToString(CultureInfo.InvariantCulture)),
                ValDate => new SpydValue(ValueKind.Date, I32().ToString(CultureInfo.InvariantCulture)),
                ValUuid => new SpydValue(ValueKind.Uuid, new Guid(Take(16), bigEndian: true).ToString("D")),
                ValJson or ValJsonFallback => new SpydValue(ValueKind.Json, Str()),
                ValVector => ReadVector(),
                ValGeoPoint => new SpydValue(ValueKind.GeoPoint, $"{F64().ToString("G17", CultureInfo.InvariantCulture)},{F64().ToString("G17", CultureInfo.InvariantCulture)}"),
                ValEnum => new SpydValue(ValueKind.Enum, U16().ToString(CultureInfo.InvariantCulture)),
                ValArray => ReadArray(depth),
                _ => throw new SpydException($"unknown SPD2 value tag 0x{tag:x2}"),
            };
        }

        private SpydValue ReadDecimal()
        {
            var raw16 = Take(16);
            var scale = U8();
            if (scale > MaxDecimalScale) throw new SpydException($"decimal scale {scale} exceeds {MaxDecimalScale}");
            var mag = new BigInteger(raw16, isUnsigned: false, isBigEndian: true);
            bool neg = mag < 0;
            var absDigits = (neg ? -mag : mag).ToString(CultureInfo.InvariantCulture);
            if (scale == 0) return new SpydValue(ValueKind.Decimal, (neg ? "-" : "") + absDigits);
            if (absDigits.Length <= scale) absDigits = absDigits.PadLeft(scale + 1, '0');
            var cut = absDigits.Length - scale;
            return new SpydValue(ValueKind.Decimal, $"{(neg ? "-" : "")}{absDigits[..cut]}.{absDigits[cut..]}");
        }

        private SpydValue ReadVector()
        {
            var dims = ReadCount(4);
            var sb = new StringBuilder("[");
            for (int i = 0; i < dims; i++)
            {
                if (i > 0) sb.Append(',');
                sb.Append(F32().ToString("G9", CultureInfo.InvariantCulture));
            }
            sb.Append(']');
            return new SpydValue(ValueKind.Vector, sb.ToString());
        }

        private SpydValue ReadArray(int depth)
        {
            var count = ReadCount(1);
            var sb = new StringBuilder("[");
            for (int i = 0; i < count; i++)
            {
                if (i > 0) sb.Append(',');
                var elem = ReadValue(depth + 1);
                sb.Append(elem.IsNull ? "null" : elem.Text);
            }
            sb.Append(']');
            return new SpydValue(ValueKind.Other, sb.ToString());
        }

        public void EnsureEof()
        {
            if (Remaining != 0) throw new SpydException($"trailing {Remaining} bytes in SPD2 frame");
        }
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

    private static SpydResult ToResultJson(JsonObject response)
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
        var rows = new List<SpydRow>();
        foreach (var cells in response["rows"] as JsonArray ?? new JsonArray())
        {
            var values = new SpydValue[(cells as JsonArray)?.Count ?? 0];
            var index = 0;
            foreach (var cell in cells as JsonArray ?? new JsonArray())
            {
                values[index++] = DecodeJson(cell);
            }
            rows.Add(new SpydRow(values, byName));
        }
        return new SpydResult(names, types, rows, response["affected"]?.GetValue<long>() ?? 0);
    }

    private static SpydValue DecodeJson(JsonNode? cell)
    {
        if (cell is JsonValue scalar)
        {
            if (scalar.TryGetValue<string>(out var text))
            {
                return text == "Null" ? SpydValue.Null : new SpydValue(ValueKind.Text, text);
            }
            if (scalar.TryGetValue<bool>(out var flag))
            {
                return new SpydValue(ValueKind.Bool, flag ? "true" : "false");
            }
            return new SpydValue(ValueKind.Other, scalar.ToJsonString());
        }
        if (cell is not JsonObject tagged || tagged.Count != 1)
        {
            return SpydValue.Null;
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
            if (tag == "Decimal" && payload is JsonObject decimalParts)
            {
                var mantissa = decimalParts["mantissa"]?.ToJsonString() ?? "0";
                var scale = decimalParts["scale"]?.GetValue<int>() ?? 0;
                return new SpydValue(ValueKind.Decimal, mantissa + "@" + scale);
            }
            var text = payload switch
            {
                null => null,
                JsonValue value when value.TryGetValue<string>(out var textValue) => textValue,
                _ => payload.ToJsonString(),
            };
            return new SpydValue(kind, text);
        }
        return SpydValue.Null;
    }
}

/// <summary>A pool of connections, for a caller that runs statements concurrently.</summary>
public sealed class SpydPool : IDisposable
{
    private readonly string _dsn;
    private readonly int _maxOpen;
    private readonly int _maxIdle;
    private readonly Stack<SpydClient> _idle = new();
    private readonly object _lock = new();
    private int _open;

    public SpydPool(string dsn, int maxOpen = 8, int maxIdle = 4)
    {
        _dsn = dsn;
        _maxOpen = maxOpen;
        _maxIdle = maxIdle;
    }

    public int IdleCount { get { lock (_lock) { return _idle.Count; } } }
    public int OpenCount { get { lock (_lock) { return _open; } } }

    public SpydResult Query(string sql, params object?[] parameters)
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

    private SpydClient Acquire()
    {
        lock (_lock)
        {
            if (_idle.Count > 0) return _idle.Pop();
            if (_maxOpen > 0 && _open >= _maxOpen) throw new SpydException($"the pool is full at {_maxOpen} connections");
            _open++;
        }
        try
        {
            return new SpydClient(_dsn);
        }
        catch
        {
            lock (_lock) { _open--; }
            throw;
        }
    }

    private void Release(SpydClient client)
    {
        lock (_lock)
        {
            if (!client.IsBroken && _idle.Count < _maxIdle)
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
            while (_idle.Count > 0) _idle.Pop().Dispose();
            _open = 0;
        }
    }
}
