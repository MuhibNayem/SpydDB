<?php

/**
 * The official PHP driver for SpydDB: SpydWire v2 (`SPD2` canonical big-endian
 * binary fast path) with transparent `SPD1` JSON fallback, TLS 1.2+ with CA &
 * hostname verification, prepared statements, and interactive transactions.
 */

declare(strict_types=1);

namespace SpydDB;

/** What a statement or a connection reported. */
class Error extends \RuntimeException
{
}

/** One cell of a result. */
final class Value
{
    public function __construct(
        public readonly string $kind,
        public readonly ?string $text,
    ) {
    }

    public function isNull(): bool
    {
        return $this->kind === 'Null' || $this->text === null;
    }

    /** The value as text, which is the engine's own digits. */
    public function text(): string
    {
        return $this->text ?? '';
    }

    /** The value as an int, when it fits one. */
    public function int(): ?int
    {
        if ($this->isNull()) {
            return null;
        }
        if (preg_match('/^-?\d+$/', $this->text()) !== 1) {
            return null;
        }
        $value = (int) $this->text();
        return (string) $value === $this->text() || (string) $value === ltrim($this->text(), '+')
            ? $value
            : null;
    }

    /** The value as a float, when the kind is one. */
    public function float(): ?float
    {
        if ($this->isNull() || !in_array($this->kind, ['F32', 'F64'], true)) {
            return null;
        }
        return (float) $this->text();
    }

    /** The value as a bool, when the kind is `Bool`. */
    public function bool(): ?bool
    {
        if ($this->kind !== 'Bool') {
            return null;
        }
        return $this->text() === 'true';
    }

    /** The value as a string, when it is a text kind. */
    public function string(): ?string
    {
        if ($this->isNull()) {
            return null;
        }
        return $this->text();
    }

    /** A `Timestamp` as a `DateTimeImmutable`, from microseconds. */
    public function dateTime(): ?\DateTimeImmutable
    {
        if ($this->kind !== 'Timestamp' || $this->isNull()) {
            return null;
        }
        $micros = (int) $this->text();
        $seconds = intdiv($micros, 1_000_000);
        $remainder = $micros % 1_000_000;
        if ($remainder < 0) {
            $seconds--;
            $remainder += 1_000_000;
        }
        $at = \DateTimeImmutable::createFromFormat('U', (string) $seconds, new \DateTimeZone('UTC'));
        return $at === false ? null : $at->modify(sprintf('+%d microseconds', $remainder));
    }
}

final class PreparedStatement
{
    /** @param list<array{name: string, data_type: string}> $columns */
    public function __construct(
        public readonly int $id,
        public readonly bool $readOnly,
        public readonly array $columns,
        public readonly string $sql,
    ) {
    }
}

/** One row, addressed by position or by column name. */
final class Row
{
    /**
     * @param list<Value> $values
     * @param array<string, int> $byName
     */
    public function __construct(
        private readonly array $values,
        private readonly array $byName,
    ) {
    }

    public function at(int $column): Value
    {
        return $this->values[$column] ?? new Value('Null', null);
    }

    public function __get(string $name): Value
    {
        return $this->at($this->byName[$name] ?? -1);
    }

    /** The columns this row has, in order. */
    public function columns(): array
    {
        return array_keys($this->byName);
    }
}

/** A result: the rows, the columns they were read with, and the affected count. */
final class Result implements \IteratorAggregate, \Countable
{
    /** @param list<string> $columnNames @param list<string> $columnTypes @param list<Row> $rows */
    public function __construct(
        public readonly array $columnNames,
        public readonly array $columnTypes,
        private readonly array $rows,
        public readonly int $affected,
    ) {
    }

    /** @return \Traversable<int, Row> */
    public function getIterator(): \Traversable
    {
        return new \ArrayIterator($this->rows);
    }

    public function count(): int
    {
        return count($this->rows);
    }

    /** @return list<Row> */
    public function rows(): array
    {
        return $this->rows;
    }

    public function first(): ?Row
    {
        return $this->rows[0] ?? null;
    }

    public function scalar(): ?Value
    {
        return $this->rows[0]?->at(0);
    }
}

/** One connection. */
final class Client
{
    private const MAX_BINARY_DEPTH = 32;
    private const MAX_DECIMAL_SCALE = 38;

    private const REQ_AUTH = 0x01;
    private const REQ_AUTH_PASS = 0x02;
    private const REQ_PING = 0x10;
    private const REQ_CANCEL = 0x11;
    private const REQ_QUERY = 0x12;
    private const REQ_PREPARE = 0x13;
    private const REQ_EXEC_PREPARED = 0x14;
    private const REQ_CLOSE_PREPARED = 0x15;
    private const REQ_USE_DB = 0x16;
    private const REQ_BEGIN_TX = 0x17;
    private const REQ_COMMIT_TX = 0x18;
    private const REQ_ROLLBACK_TX = 0x19;

    private const RESP_AUTHENTICATED = 0x81;
    private const RESP_SCRAM_CHALLENGE = 0x82;
    private const RESP_SCRAM_AUTHENTICATED = 0x83;
    private const RESP_PONG = 0x84;
    private const RESP_CANCELLED = 0x85;
    private const RESP_ERROR = 0x86;
    private const RESP_RESULT = 0x87;
    private const RESP_STMT_PREPARED = 0x88;
    private const RESP_STMT_CLOSED = 0x89;
    private const RESP_DB_SELECTED = 0x8A;
    private const RESP_TX_STATE = 0x8B;

    private const VAL_NULL = 0x00;
    private const VAL_BOOL = 0x01;
    private const VAL_U8 = 0x02;
    private const VAL_U16 = 0x03;
    private const VAL_U32 = 0x04;
    private const VAL_U64 = 0x05;
    private const VAL_I8 = 0x06;
    private const VAL_I16 = 0x07;
    private const VAL_I32 = 0x08;
    private const VAL_I64 = 0x09;
    private const VAL_F32 = 0x0A;
    private const VAL_F64 = 0x0B;
    private const VAL_DECIMAL = 0x0C;
    private const VAL_STRING = 0x0D;
    private const VAL_TEXT = 0x0E;
    private const VAL_BYTES = 0x0F;
    private const VAL_TIMESTAMP = 0x10;
    private const VAL_DATE = 0x11;
    private const VAL_UUID = 0x12;
    private const VAL_JSON = 0x13;
    private const VAL_VECTOR = 0x14;
    private const VAL_GEO_POINT = 0x15;
    private const VAL_ENUM = 0x16;
    private const VAL_ARRAY = 0x17;
    private const VAL_JSON_FALLBACK = 0x18;

    /** @var resource|null */
    private $socket = null;
    private int $nextId = 1;
    private string $error = '';
    private int $maxFrame;
    private string $readBuffer = '';
    public bool $broken = false;

    public function __construct(
        private readonly string $dsn,
        private readonly int $timeoutMs = 30000,
        int $maxFrameBytes = 64 * 1024 * 1024,
    ) {
        $this->maxFrame = $maxFrameBytes;
        $this->connect();
    }

    public function __destruct()
    {
        $this->close();
    }

    public function error(): string
    {
        return $this->error;
    }

    private function connect(): void
    {
        $options = self::parseDsn($this->dsn, $this->timeoutMs);
        $useTls = $options['tls'] || $options['ca'] !== null;
        $scheme = $useTls ? 'tls' : 'tcp';
        $target = sprintf('%s://%s:%d', $scheme, $options['host'], $options['port']);

        $ctxOptions = [];
        if ($useTls) {
            if ($options['ca'] !== null && !is_file($options['ca'])) {
                throw new Error("CA certificate file does not exist: {$options['ca']}");
            }
            $sslOpts = [
                'verify_peer' => true,
                'verify_peer_name' => true,
                'peer_name' => $options['server_name'] ?? $options['host'],
                'crypto_method' => STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT | STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT,
            ];
            if ($options['ca'] !== null) {
                $sslOpts['cafile'] = $options['ca'];
            }
            $ctxOptions['ssl'] = $sslOpts;
        }
        $context = stream_context_create($ctxOptions);
        $socket = @stream_socket_client(
            $target,
            $errno,
            $errstr,
            $options['timeout_ms'] / 1000.0,
            STREAM_CLIENT_CONNECT,
            $context
        );
        if ($socket === false) {
            throw new Error("cannot connect to {$target}: {$errstr}");
        }
        if (function_exists('socket_import_stream') && defined('TCP_NODELAY')) {
            $rawSock = @socket_import_stream($socket);
            if ($rawSock !== false) {
                @socket_set_option($rawSock, SOL_TCP, TCP_NODELAY, 1);
            }
        }
        $timeout = max(1, $options['timeout_ms']);
        stream_set_timeout($socket, intdiv($timeout, 1000), ($timeout % 1000) * 1000);
        $this->socket = $socket;

        $payload = $options['user'] !== ''
            ? chr(self::REQ_AUTH_PASS) . self::packStr($options['user']) . self::packStr($options['password'])
            : chr(self::REQ_AUTH) . self::packStr($options['password']);
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->close();
            throw new Error('authentication refused: ' . ($response['message'] ?? ''));
        }
    }

    /**
     * @return array{host: string, port: int, user: string, password: string, database: string, tls: bool, ca: ?string, server_name: ?string, timeout_ms: int}
     */
    public static function parseDsn(string $dsn, int $defaultTimeoutMs = 30000): array
    {
        if (str_starts_with($dsn, 'spyddb://')) {
            $trimmed = substr($dsn, 9);
        } elseif (str_starts_with($dsn, 'spydwire://')) {
            $trimmed = substr($dsn, 11);
        } else {
            $trimmed = $dsn;
        }

        $options = [
            'host' => '127.0.0.1',
            'port' => 5433,
            'user' => '',
            'password' => '',
            'database' => '',
            'tls' => false,
            'ca' => null,
            'server_name' => null,
            'timeout_ms' => $defaultTimeoutMs,
        ];

        $qPos = strpos($trimmed, '?');
        $endpoint = $qPos !== false ? substr($trimmed, 0, $qPos) : $trimmed;
        $queryStr = $qPos !== false ? substr($trimmed, $qPos + 1) : '';

        $slashBeforeAuth = strpos($endpoint, '/');
        $authSearch = $slashBeforeAuth !== false ? substr($endpoint, 0, $slashBeforeAuth) : $endpoint;
        $at = strrpos($authSearch, '@');
        $authority = $endpoint;
        if ($at !== false) {
            $credentials = substr($endpoint, 0, $at);
            $authority = substr($endpoint, $at + 1);
            $colon = strpos($credentials, ':');
            if ($colon !== false) {
                $options['user'] = rawurldecode(substr($credentials, 0, $colon));
                $options['password'] = rawurldecode(substr($credentials, $colon + 1));
            } else {
                $options['password'] = rawurldecode($credentials);
            }
        }
        $slash = strpos($authority, '/');
        if ($slash !== false) {
            $options['database'] = rawurldecode(substr($authority, $slash + 1));
            $authority = substr($authority, 0, $slash);
        }
        if (str_starts_with($authority, '[')) {
            $endBracket = strpos($authority, ']');
            if ($endBracket === false) {
                throw new Error('invalid IPv6 literal in DSN');
            }
            $options['host'] = substr($authority, 1, $endBracket - 1);
            if (strlen($authority) > $endBracket + 1 && $authority[$endBracket + 1] === ':') {
                $options['port'] = (int) substr($authority, $endBracket + 2);
            }
        } else {
            $colon = strrpos($authority, ':');
            if ($colon !== false) {
                $options['host'] = substr($authority, 0, $colon);
                $options['port'] = (int) substr($authority, $colon + 1);
            } elseif ($authority !== '') {
                $options['host'] = $authority;
            }
        }
        if ($options['port'] <= 0) {
            $options['port'] = 5433;
        }

        $explicitTlsFalse = false;
        if ($queryStr !== '') {
            foreach (explode('&', $queryStr) as $pair) {
                if ($pair === '') {
                    continue;
                }
                $eq = strpos($pair, '=');
                if ($eq === false || $eq === 0) {
                    throw new Error("malformed DSN query parameter `{$pair}`");
                }
                $key = rawurldecode(substr($pair, 0, $eq));
                $val = rawurldecode(substr($pair, $eq + 1));
                switch ($key) {
                    case 'tls':
                        $low = strtolower($val);
                        if (in_array($low, ['true', '1', 'yes', 'require'], true)) {
                            $options['tls'] = true;
                        } elseif (in_array($low, ['false', '0', 'no'], true)) {
                            $explicitTlsFalse = true;
                            $options['tls'] = false;
                        } else {
                            throw new Error("invalid tls option `{$val}`");
                        }
                        break;
                    case 'ca':
                    case 'ca_cert':
                        if ($val === '') {
                            throw new Error('ca query option cannot be empty');
                        }
                        $options['ca'] = $val;
                        $options['tls'] = true;
                        break;
                    case 'server_name':
                        if ($val === '') {
                            throw new Error('server_name query option cannot be empty');
                        }
                        $options['server_name'] = $val;
                        break;
                    case 'token':
                        $options['user'] = '';
                        $options['password'] = $val;
                        break;
                    case 'user':
                        $options['user'] = $val;
                        break;
                    case 'password':
                        $options['password'] = $val;
                        break;
                    case 'timeout':
                        $options['timeout_ms'] = (int) ((float) $val * 1000.0);
                        break;
                    default:
                        throw new Error("unknown DSN query option `{$key}`");
                }
            }
        }
        if ($explicitTlsFalse && ($options['ca'] !== null || $options['server_name'] !== null)) {
            throw new Error('cannot set ca or server_name when tls=false');
        }
        return $options;
    }

    public function query(string $sql, array $parameters = []): Result
    {
        $payload = chr(self::REQ_QUERY)
            . pack('J', $this->nextId++)
            . self::packStr($sql)
            . pack('N', count($parameters));
        foreach ($parameters as $param) {
            $payload .= self::encodeBinaryValue($param);
        }
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'the statement failed');
            throw new Error($this->error);
        }
        return $response['result'];
    }

    public function execute(string $sql, array $parameters = []): int
    {
        return $this->query($sql, $parameters)->affected;
    }

    public function prepare(string $sql): PreparedStatement
    {
        $payload = chr(self::REQ_PREPARE)
            . pack('J', $this->nextId++)
            . self::packStr($sql);
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'prepare failed');
            throw new Error($this->error);
        }
        return new PreparedStatement(
            $response['statement_id'],
            $response['read_only'],
            $response['columns'],
            $sql,
        );
    }

    public function queryPrepared(PreparedStatement $stmt, array $parameters = []): Result
    {
        $payload = chr(self::REQ_EXEC_PREPARED)
            . pack('J', $this->nextId++)
            . pack('J', $stmt->id)
            . pack('N', count($parameters));
        foreach ($parameters as $param) {
            $payload .= self::encodeBinaryValue($param);
        }
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'execute_prepared failed');
            throw new Error($this->error);
        }
        return $response['result'];
    }

    public function executePrepared(PreparedStatement $stmt, array $parameters = []): int
    {
        return $this->queryPrepared($stmt, $parameters)->affected;
    }

    public function closePrepared(PreparedStatement $stmt): bool
    {
        $payload = chr(self::REQ_CLOSE_PREPARED)
            . pack('J', $this->nextId++)
            . pack('J', $stmt->id);
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'close_prepared failed');
            throw new Error($this->error);
        }
        return (bool) ($response['closed'] ?? false);
    }

    public function useDatabase(string $database): string
    {
        $payload = chr(self::REQ_USE_DB)
            . pack('J', $this->nextId++)
            . self::packStr($database);
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'use_database failed');
            throw new Error($this->error);
        }
        return (string) ($response['database'] ?? $database);
    }

    public function begin(): void { $this->txCmd(self::REQ_BEGIN_TX, 1); }
    public function commit(): void { $this->txCmd(self::REQ_COMMIT_TX, 2); }
    public function rollback(): void { $this->txCmd(self::REQ_ROLLBACK_TX, 3); }

    private function txCmd(int $opcode, int $expectedState): void
    {
        $payload = chr($opcode) . pack('J', $this->nextId++);
        $response = $this->exchangeBinary($payload);
        if (($response['type'] ?? '') === 'error') {
            $this->error = (string) ($response['message'] ?? 'tx error');
            throw new Error($this->error);
        }
        if (($response['state'] ?? -1) !== $expectedState) {
            throw new Error('unexpected transaction state reply');
        }
    }

    public function ping(): void
    {
        $response = $this->exchangeBinary(chr(self::REQ_PING));
        if (($response['type'] ?? '') !== 'pong') {
            throw new Error('ping answered ' . ($response['type'] ?? 'unknown'));
        }
    }

    public function cancel(int $id): bool
    {
        $response = $this->exchangeBinary(chr(self::REQ_CANCEL) . pack('J', $id));
        return (bool) ($response['found'] ?? false);
    }

    public function close(): void
    {
        if ($this->socket !== null) {
            @fclose($this->socket);
            $this->socket = null;
        }
    }

    /** @return array<string, mixed> */
    private function exchangeBinary(string $body): array
    {
        $this->writeBinaryFrame($body);
        [$isV2, $frame] = $this->readFrameVersioned();
        if ($isV2) {
            return self::decodeBinaryResponse($frame);
        }
        $decoded = json_decode($frame, true, 64, JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
        if (!is_array($decoded)) {
            $this->broken = true;
            throw new Error('a response is not an object');
        }
        if (($decoded['type'] ?? '') === 'result') {
            return ['type' => 'result', 'result' => self::toResultJson($decoded)];
        }
        return $decoded;
    }

    private function writeBinaryFrame(string $body): void
    {
        $frame = 'SPD2' . pack('N', strlen($body)) . pack('N', self::crc32c($body)) . $body;
        $total = strlen($frame);
        $sent = 0;
        while ($sent < $total) {
            $written = @fwrite($this->socket, $sent === 0 ? $frame : substr($frame, $sent));
            if ($written === false || $written === 0) {
                $this->broken = true;
                throw new Error('the frame could not be sent');
            }
            $sent += $written;
        }
        @fflush($this->socket);
    }

    /** @return array{0: bool, 1: string} */
    private function readFrameVersioned(): array
    {
        $header = $this->readExactly(12);
        $magic = substr($header, 0, 4);
        $isV2 = $magic === 'SPD2';
        $isV1 = !$isV2 && $magic === 'SPD1';
        if (!$isV2 && !$isV1) {
            $this->broken = true;
            throw new Error('the server did not send a SpydWire frame');
        }
        $parts = unpack('Nlength/Ncrc', substr($header, 4));
        $length = (int) $parts['length'];
        if ($length > $this->maxFrame) {
            $this->broken = true;
            throw new Error("a frame of {$length} bytes is over the {$this->maxFrame} limit");
        }
        $body = $length > 0 ? $this->readExactly($length) : '';
        $actual = self::crc32c($body);
        if ($actual !== (int) $parts['crc']) {
            $this->broken = true;
            throw new Error(sprintf('checksum mismatch: %08x vs %08x', $actual, $parts['crc']));
        }
        return [$isV2, $body];
    }

    private function readExactly(int $length): string
    {
        while (strlen($this->readBuffer) < $length) {
            $chunk = @fread($this->socket, 65536);
            if ($chunk === false || $chunk === '') {
                $this->broken = true;
                throw new Error('the server closed the connection');
            }
            $this->readBuffer .= $chunk;
        }
        $out = substr($this->readBuffer, 0, $length);
        $this->readBuffer = strlen($this->readBuffer) === $length ? '' : substr($this->readBuffer, $length);
        return $out;
    }

    private static function packStr(string $s): string
    {
        return pack('N', strlen($s)) . $s;
    }

    private static function encodeBinaryValue(mixed $value): string
    {
        if ($value === null) {
            return chr(self::VAL_NULL);
        }
        if ($value instanceof Value) {
            if ($value->isNull()) return chr(self::VAL_NULL);
            return chr(self::VAL_TEXT) . self::packStr($value->text());
        }
        if ($value instanceof \DateTimeInterface) {
            $micros = (int) $value->format('U') * 1_000_000 + (int) $value->format('u');
            return chr(self::VAL_TIMESTAMP) . pack('J', $micros);
        }
        return match (true) {
            is_bool($value) => chr(self::VAL_BOOL) . chr($value ? 1 : 0),
            is_int($value) => $value >= 0
                ? chr(self::VAL_U64) . pack('J', $value)
                : chr(self::VAL_I64) . pack('J', $value),
            is_float($value) => chr(self::VAL_F64) . pack('E', $value),
            is_string($value) => chr(self::VAL_TEXT) . self::packStr($value),
            default => throw new Error('cannot bind a ' . get_debug_type($value)),
        };
    }

    /** @return array<string, mixed> */
    private static function decodeBinaryResponse(string $body): array
    {
        $len = strlen($body);
        $pos = 0;

        $need = static function (int $n) use (&$pos, $len): void {
            if ($n < 0 || $pos + $n > $len) {
                throw new Error('truncated SPD2 binary frame');
            }
        };
        $u8 = static function () use ($body, &$pos, $need): int {
            $need(1);
            return ord($body[$pos++]);
        };
        $bool = static function () use ($u8): bool {
            $b = $u8();
            if ($b !== 0 && $b !== 1) throw new Error("invalid boolean byte {$b}");
            return $b === 1;
        };
        $u16 = static function () use ($body, &$pos, $need): int {
            $need(2);
            $v = unpack('n', substr($body, $pos, 2))[1];
            $pos += 2;
            return $v;
        };
        $i16 = static function () use ($u16): int {
            $v = $u16();
            return ($v & 0x8000) !== 0 ? $v - 0x10000 : $v;
        };
        $u32 = static function () use ($body, &$pos, $need): int {
            $need(4);
            $v = unpack('N', substr($body, $pos, 4))[1];
            $pos += 4;
            return $v;
        };
        $i32 = static function () use ($u32): int {
            $v = $u32();
            return ($v & 0x80000000) !== 0 ? $v - 0x100000000 : $v;
        };
        $u64Str = static function () use ($body, &$pos, $need): string {
            $need(8);
            $hi = unpack('N', substr($body, $pos, 4))[1];
            $lo = unpack('N', substr($body, $pos + 4, 4))[1];
            $pos += 8;
            if (($hi & 0x80000000) === 0) {
                return (string) (($hi << 32) | $lo);
            }
            return sprintf('%u', ($hi << 32) | $lo);
        };
        $i64 = static function () use ($body, &$pos, $need): int {
            $need(8);
            $hi = unpack('N', substr($body, $pos, 4))[1];
            $lo = unpack('N', substr($body, $pos + 4, 4))[1];
            $pos += 8;
            return ($hi << 32) | $lo;
        };
        $count = static function (int $minBytes) use ($u32, &$pos, $len): int {
            $c = $u32();
            if ($c * $minBytes > ($len - $pos)) {
                throw new Error("declared count {$c} exceeds remaining bytes");
            }
            return $c;
        };
        $str = static function () use ($body, &$pos, $count, $need): string {
            $n = $count(1);
            $need($n);
            $s = substr($body, $pos, $n);
            $pos += $n;
            return $s;
        };
        $readCols = static function () use ($count, $str): array {
            $n = $count(8);
            $cols = [];
            for ($i = 0; $i < $n; $i++) {
                $cols[] = ['name' => $str(), 'data_type' => $str()];
            }
            return $cols;
        };

        $f32 = static function () use ($body, &$pos, $need): float {
            $need(4);
            $v = unpack('G', substr($body, $pos, 4))[1];
            $pos += 4;
            return (float) $v;
        };
        $f64 = static function () use ($body, &$pos, $need): float {
            $need(8);
            $v = unpack('E', substr($body, $pos, 8))[1];
            $pos += 8;
            return (float) $v;
        };

        $readVal = null;
        $readVal = static function (int $depth) use (
            &$readVal, $body, &$pos, $need, $u8, $bool, $u16, $i16, $u32, $i32,
            $u64Str, $i64, $f32, $f64, $count, $str
        ): Value {
            if ($depth > self::MAX_BINARY_DEPTH) {
                throw new Error('binary value depth exceeds maximum ' . self::MAX_BINARY_DEPTH);
            }
            $tag = $u8();
            return match ($tag) {
                self::VAL_NULL => new Value('Null', null),
                self::VAL_BOOL => new Value('Bool', $bool() ? 'true' : 'false'),
                self::VAL_U8 => new Value('U8', (string) $u8()),
                self::VAL_U16 => new Value('U16', (string) $u16()),
                self::VAL_U32 => new Value('U32', (string) $u32()),
                self::VAL_U64 => new Value('U64', $u64Str()),
                self::VAL_I8 => new Value('I8', (string) (($b = $u8()) >= 128 ? $b - 256 : $b)),
                self::VAL_I16 => new Value('I16', (string) $i16()),
                self::VAL_I32 => new Value('I32', (string) $i32()),
                self::VAL_I64 => new Value('I64', (string) $i64()),
                self::VAL_F32 => new Value('F32', (string) $f32()),
                self::VAL_F64 => new Value('F64', (string) $f64()),
                self::VAL_DECIMAL => (static function () use ($body, &$pos, $need, $u8): Value {
                    $need(16);
                    $raw16 = substr($body, $pos, 16);
                    $pos += 16;
                    $scale = $u8();
                    if ($scale > self::MAX_DECIMAL_SCALE) {
                        throw new Error("decimal scale {$scale} exceeds maximum");
                    }
                    return new Value('Decimal', self::formatI128Decimal($raw16, $scale));
                })(),
                self::VAL_STRING => new Value('String', $str()),
                self::VAL_TEXT => new Value('Text', $str()),
                self::VAL_BYTES => new Value('Bytes', base64_encode($str())),
                self::VAL_TIMESTAMP => new Value('Timestamp', (string) $i64()),
                self::VAL_DATE => new Value('Date', (string) $i32()),
                self::VAL_UUID => (static function () use ($body, &$pos, $need): Value {
                    $need(16);
                    $h = bin2hex(substr($body, $pos, 16));
                    $pos += 16;
                    return new Value('UUID', sprintf('%s-%s-%s-%s-%s', substr($h, 0, 8), substr($h, 8, 4), substr($h, 12, 4), substr($h, 16, 4), substr($h, 20, 12)));
                })(),
                self::VAL_JSON, self::VAL_JSON_FALLBACK => new Value('Json', $str()),
                self::VAL_VECTOR => (static function () use ($body, &$pos, $need, $count): Value {
                    $dims = $count(4);
                    $need($dims * 4);
                    $vals = [];
                    for ($i = 0; $i < $dims; $i++) {
                        $vals[] = unpack('G', substr($body, $pos, 4))[1];
                        $pos += 4;
                    }
                    return new Value('Vector', json_encode($vals) ?: '[]');
                })(),
                self::VAL_GEO_POINT => (static function () use ($body, &$pos, $need): Value {
                    $need(16);
                    $lat = unpack('E', substr($body, $pos, 8))[1];
                    $lng = unpack('E', substr($body, $pos + 8, 8))[1];
                    $pos += 16;
                    return new Value('GeoPoint', json_encode(['lat' => $lat, 'lng' => $lng]) ?: '{}');
                })(),
                self::VAL_ENUM => new Value('Enum', (string) $u16()),
                self::VAL_ARRAY => (static function () use (&$readVal, $depth, $count): Value {
                    $c = $count(1);
                    $parts = [];
                    for ($i = 0; $i < $c; $i++) {
                        $elem = $readVal($depth + 1);
                        $parts[] = $elem->isNull() ? 'null' : $elem->text();
                    }
                    return new Value('Array', '[' . implode(',', $parts) . ']');
                })(),
                default => throw new Error(sprintf('unknown binary tag 0x%02x', $tag)),
            };
        };

        $opcode = $u8();
        $out = [];
        switch ($opcode) {
            case self::RESP_AUTHENTICATED:
                $out = ['type' => 'authenticated', 'user' => $str()];
                break;
            case self::RESP_SCRAM_CHALLENGE:
                $out = ['type' => 'scram_challenge', 'server_first' => $str()];
                break;
            case self::RESP_SCRAM_AUTHENTICATED:
                $out = ['type' => 'scram_authenticated', 'user' => $str(), 'server_final' => $str()];
                break;
            case self::RESP_PONG:
                $out = ['type' => 'pong'];
                break;
            case self::RESP_CANCELLED:
                $out = ['type' => 'cancelled', 'id' => $i64(), 'found' => $bool()];
                break;
            case self::RESP_ERROR:
                $hasId = $bool();
                if ($hasId) $i64();
                $code = $str();
                $msg = $str();
                $out = ['type' => 'error', 'code' => $code, 'message' => $msg];
                break;
            case self::RESP_RESULT:
                $i64();
                $affected = $i64();
                if ($bool()) $str();
                $cols = $readCols();
                $names = [];
                $types = [];
                foreach ($cols as $c) {
                    $names[] = $c['name'];
                    $types[] = $c['data_type'];
                }
                $byName = array_flip($names);
                $rowCount = $count(4);
                $rows = [];
                for ($i = 0; $i < $rowCount; $i++) {
                    $cellCount = $count(1);
                    $vals = [];
                    for ($c = 0; $c < $cellCount; $c++) {
                        $vals[] = $readVal(0);
                    }
                    $rows[] = new Row($vals, $byName);
                }
                $out = ['type' => 'result', 'result' => new Result($names, $types, $rows, $affected)];
                break;
            case self::RESP_STMT_PREPARED:
                $i64();
                $out = [
                    'type' => 'statement_prepared',
                    'statement_id' => $i64(),
                    'read_only' => $bool(),
                    'columns' => $readCols(),
                ];
                break;
            case self::RESP_STMT_CLOSED:
                $i64();
                $out = ['type' => 'statement_closed', 'closed' => $bool()];
                break;
            case self::RESP_DB_SELECTED:
                $i64();
                $out = ['type' => 'database_selected', 'database' => $str()];
                break;
            case self::RESP_TX_STATE:
                $i64();
                $out = ['type' => 'transaction_state', 'state' => $u8()];
                break;
            default:
                throw new Error(sprintf('unknown binary response opcode 0x%02x', $opcode));
        }
        if ($pos !== $len) {
            throw new Error('trailing bytes at end of SPD2 frame');
        }
        return $out;
    }

    private static function formatI128Decimal(string $raw16, int $scale): string
    {
        $limbs = array_values(unpack('N4', $raw16));
        $neg = ($limbs[0] & 0x80000000) !== 0;
        if ($neg) {
            $carry = 1;
            for ($i = 3; $i >= 0; $i--) {
                $inv = ((~$limbs[$i]) & 0xFFFFFFFF) + $carry;
                $limbs[$i] = $inv & 0xFFFFFFFF;
                $carry = $inv >> 32;
            }
        }
        $digits = '';
        do {
            $rem = 0;
            for ($i = 0; $i < 4; $i++) {
                $cur = ($rem << 32) | $limbs[$i];
                $limbs[$i] = intdiv($cur, 10);
                $rem = $cur % 10;
            }
            $digits = (string) $rem . $digits;
        } while (($limbs[0] | $limbs[1] | $limbs[2] | $limbs[3]) !== 0);
        if ($scale === 0) {
            return ($neg ? '-' : '') . $digits;
        }
        if (strlen($digits) <= $scale) {
            $digits = str_pad($digits, $scale + 1, '0', STR_PAD_LEFT);
        }
        $cut = strlen($digits) - $scale;
        return ($neg ? '-' : '') . substr($digits, 0, $cut) . '.' . substr($digits, $cut);
    }

    public static function crc32c(string $data): int
    {
        static $table = null;
        if ($table === null) {
            $table = [];
            for ($index = 0; $index < 256; $index++) {
                $value = $index;
                for ($bit = 0; $bit < 8; $bit++) {
                    $value = ($value & 1) ? (($value >> 1) ^ 0x82f63b78) : ($value >> 1);
                }
                $table[$index] = $value;
            }
        }
        $crc = 0xFFFFFFFF;
        $length = strlen($data);
        for ($at = 0; $at < $length; $at++) {
            $crc = $table[($crc ^ ord($data[$at])) & 0xFF] ^ ($crc >> 8);
        }
        return $crc ^ 0xFFFFFFFF;
    }

    /** @param array<string, mixed> $response */
    private static function toResultJson(array $response): Result
    {
        $names = [];
        $types = [];
        foreach ($response['columns'] ?? [] as $column) {
            $names[] = (string) $column['name'];
            $types[] = (string) $column['data_type'];
        }
        $byName = array_flip($names);
        $rows = [];
        foreach ($response['rows'] ?? [] as $cells) {
            $values = [];
            foreach ($cells as $cell) {
                $values[] = self::decodeJsonValue($cell);
            }
            $rows[] = new Row($values, $byName);
        }
        return new Result($names, $types, $rows, (int) ($response['affected'] ?? 0));
    }

    private static function decodeJsonValue(mixed $cell): Value
    {
        if ($cell === 'Null') {
            return new Value('Null', null);
        }
        if (!is_array($cell) || count($cell) !== 1) {
            return new Value('Text', is_scalar($cell) ? (string) $cell : '');
        }
        $kind = (string) array_key_first($cell);
        $payload = $cell[$kind];
        if (in_array($kind, ['U64', 'I64', 'U8', 'U16', 'U32', 'I8', 'I16', 'I32'], true)) {
            return new Value($kind, is_string($payload) ? $payload : (string) $payload);
        }
        if (is_array($payload)) {
            return new Value($kind, json_encode($payload, JSON_UNESCAPED_SLASHES) ?: '');
        }
        if (is_bool($payload)) {
            return new Value($kind, $payload ? 'true' : 'false');
        }
        return new Value($kind, (string) $payload);
    }
}

/** A pool of connections, for a caller that runs statements concurrently. */
final class Pool
{
    /** @var list<Client> */
    private array $idle = [];
    private int $open = 0;

    public function __construct(
        private readonly string $dsn,
        private readonly int $maxOpen = 8,
        private readonly int $maxIdle = 4,
    ) {
    }

    private function acquire(): Client
    {
        $client = array_pop($this->idle);
        if ($client !== null) {
            return $client;
        }
        if ($this->maxOpen > 0 && $this->open >= $this->maxOpen) {
            throw new Error('the pool is full');
        }
        $this->open++;
        try {
            return new Client($this->dsn);
        } catch (\Throwable $e) {
            $this->open--;
            throw $e;
        }
    }

    private function release(Client $client): void
    {
        if (!$client->broken && count($this->idle) < $this->maxIdle) {
            $this->idle[] = $client;
        } else {
            $this->open--;
            $client->close();
        }
    }

    public function query(string $sql, array $parameters = []): Result
    {
        $client = $this->acquire();
        try {
            return $client->query($sql, $parameters);
        } finally {
            $this->release($client);
        }
    }

    public function execute(string $sql, array $parameters = []): int
    {
        $client = $this->acquire();
        try {
            return $client->execute($sql, $parameters);
        } finally {
            $this->release($client);
        }
    }

    public function idleCount(): int
    {
        return count($this->idle);
    }
}
