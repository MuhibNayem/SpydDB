<?php

/**
 * The official PHP driver for SonicDB.
 *
 * It speaks the SonicWire frame protocol directly: a 12-byte header of magic,
 * body length and CRC32C, then a JSON body. It needs no extension beyond the
 * sockets PHP ships with, so `composer require sonicdb/sonicdb` is the whole
 * installation.
 *
 *     $client = new SonicDB\Client("sonicdb://bench:token@127.0.0.1:5433/bench");
 *     $rows = $client->query("users | where age > ?", [30]);
 *     foreach ($rows as $row) {
 *         echo $row->string('name'), "\n";
 *     }
 *
 * A value keeps the type the engine reported. `u64` is a string when it is
 * above PHP_INT_MAX and an int when it is not, because a PHP float would round
 * a 64-bit integer.
 */

declare(strict_types=1);

namespace SonicDB;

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
        // A u64 above PHP_INT_MAX does not fit, and casting it would wrap.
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
        $at = \DateTimeImmutable::createFromFormat('U', (string) $seconds, new \DateTimeZone('UTC'));
        return $at === false ? null : $at->modify(sprintf('+%d microseconds', $remainder));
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

    /** One value from the first row, which is what `select count(*)` answers. */
    public function scalar(): ?Value
    {
        return $this->rows[0]?->at(0);
    }
}

/** One connection. */
final class Client
{
    /** @var resource|null */
    private $socket = null;
    private int $nextId = 1;
    private string $error = '';
    private int $maxFrame;

    public function __construct(
        private readonly string $dsn,
        private readonly int $timeoutMs = 30000,
        int $maxFrameBytes = 8 * 1024 * 1024,
    ) {
        $this->maxFrame = $maxFrameBytes;
        $this->connect();
    }

    public function __destruct()
    {
        $this->close();
    }

    /** The last error, which is empty when there is none. */
    public function error(): string
    {
        return $this->error;
    }

    private function connect(): void
    {
        $options = self::parseDsn($this->dsn);
        $target = sprintf('tcp://%s:%d', $options['host'], $options['port']);
        $socket = @stream_socket_client($target, $errno, $errstr, $this->timeoutMs / 1000.0);
        if ($socket === false) {
            throw new Error("cannot connect to {$target}: {$errstr}");
        }
        stream_set_timeout($socket, intdiv($this->timeoutMs, 1000), ($this->timeoutMs % 1000) * 1000);
        $this->socket = $socket;
        $request = $options['user'] !== ''
            ? ['type' => 'authenticate_password', 'user' => $options['user'], 'password' => $options['password']]
            : ['type' => 'authenticate', 'token' => $options['password']];
        $response = $this->exchange($request);
        if ($response['type'] === 'error') {
            throw new Error('authentication refused: ' . ($response['message'] ?? ''));
        }
    }

    /** @return array{host: string, port: int, user: string, password: string, database: string} */
    public static function parseDsn(string $dsn): array
    {
        $trimmed = str_starts_with($dsn, 'sonicdb://') ? substr($dsn, 10) : $dsn;
        $options = ['host' => '127.0.0.1', 'port' => 5433, 'user' => '', 'password' => '', 'database' => ''];
        // The credentials end at the last `@`, so a password holding one parses.
        $at = strrpos($trimmed, '@');
        $authority = $trimmed;
        if ($at !== false) {
            $credentials = substr($trimmed, 0, $at);
            $authority = substr($trimmed, $at + 1);
            $colon = strpos($credentials, ':');
            if ($colon !== false) {
                $options['user'] = substr($credentials, 0, $colon);
                $options['password'] = substr($credentials, $colon + 1);
            } else {
                $options['password'] = $credentials;
            }
        }
        $slash = strpos($authority, '/');
        if ($slash !== false) {
            $options['database'] = substr($authority, $slash + 1);
            $authority = substr($authority, 0, $slash);
        }
        $colon = strrpos($authority, ':');
        if ($colon !== false) {
            $options['host'] = substr($authority, 0, $colon);
            $options['port'] = (int) substr($authority, $colon + 1);
        } elseif ($authority !== '') {
            $options['host'] = $authority;
        }
        if ($options['port'] <= 0) {
            $options['port'] = 5433;
        }
        return $options;
    }

    /** Run a statement and answer its rows. */
    public function query(string $sql, array $parameters = []): Result
    {
        $response = $this->exchange([
            'type' => 'query',
            'id' => $this->nextId++,
            'sql' => $sql,
            'parameters' => array_map([self::class, 'encodeValue'], $parameters),
        ]);
        if ($response['type'] === 'error') {
            $this->error = $response['message'] ?? 'the statement failed';
            throw new Error($this->error);
        }
        return self::toResult($response);
    }

    /** Run a statement and answer how many rows it changed. */
    public function execute(string $sql, array $parameters = []): int
    {
        return $this->query($sql, $parameters)->affected;
    }

    /** Check that the server is alive. */
    public function ping(): void
    {
        $response = $this->exchange(['type' => 'ping']);
        if ($response['type'] !== 'pong') {
            throw new Error('ping answered ' . $response['type']);
        }
    }

    /** Ask the server to stop the statement with this identifier. */
    public function cancel(int $id): bool
    {
        $response = $this->exchange(['type' => 'cancel', 'id' => $id]);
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
    private function exchange(array $request): array
    {
        $body = json_encode($request, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
        $this->writeFrame($body);
        $frame = $this->readFrame();
        // JSON_BIGINT_AS_STRING is what keeps a u64 above PHP_INT_MAX: without
        // it json_decode makes the number a float and the digits are gone.
        $decoded = json_decode($frame, true, 64, JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
        if (!is_array($decoded)) {
            throw new Error('a response is not an object');
        }
        return $decoded;
    }

    private function writeFrame(string $body): void
    {
        $header = 'SNC1'
            . pack('N', strlen($body))
            . pack('N', self::crc32c($body));
        if (@fwrite($this->socket, $header . $body) === false) {
            throw new Error('the frame could not be sent');
        }
        @fflush($this->socket);
    }

    private function readFrame(): string
    {
        $header = $this->readExactly(12);
        if (substr($header, 0, 4) !== 'SNC1') {
            throw new Error('the server did not send a SonicWire frame');
        }
        $parts = unpack('Nlength/Ncrc', substr($header, 4));
        $length = (int) $parts['length'];
        if ($length > $this->maxFrame) {
            throw new Error("a frame of {$length} bytes is over the {$this->maxFrame} limit");
        }
        $body = $this->readExactly($length);
        $actual = self::crc32c($body);
        if ($actual !== (int) $parts['crc']) {
            throw new Error(sprintf(
                'a frame\'s checksum is %08x and its header says %08x',
                $actual,
                $parts['crc']
            ));
        }
        return $body;
    }

    private function readExactly(int $length): string
    {
        $buffer = '';
        while (strlen($buffer) < $length) {
            $chunk = @fread($this->socket, $length - strlen($buffer));
            if ($chunk === false || $chunk === '') {
                throw new Error('the server closed the connection');
            }
            $buffer .= $chunk;
        }
        return $buffer;
    }

    /**
     * CRC32C, which is what the frame header carries.
     *
     * PHP's `crc32` is the other polynomial, so the table is built here: it is
     * 256 entries and the frames are small.
     */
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

    /**
     * One parameter, as the one-key object the wire carries.
     *
     * A PHP array with two elements encodes as `[...]`, which the server
     * refuses: the value is `{"U64": 1}`, an object whose key is the type.
     *
     * @return array<string, mixed>
     */
    private static function encodeValue(mixed $value): array
    {
        if ($value === null) {
            return ['Null' => null];
        }
        if ($value instanceof Value) {
            return [$value->kind => $value->text];
        }
        if ($value instanceof \DateTimeInterface) {
            $micros = (int) $value->format('U') * 1_000_000 + (int) $value->format('u');
            return ['Timestamp' => $micros];
        }
        return match (true) {
            is_bool($value) => ['Bool' => $value],
            is_int($value) => $value >= 0 ? ['U64' => $value] : ['I64' => $value],
            is_float($value) => ['F64' => $value],
            is_string($value) => ['Text' => $value],
            default => throw new Error('cannot bind a ' . get_debug_type($value)),
        };
    }

    /** @param array<string, mixed> $response */
    private static function toResult(array $response): Result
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
                $values[] = self::decodeValue($cell);
            }
            $rows[] = new Row($values, $byName);
        }
        return new Result($names, $types, $rows, (int) ($response['affected'] ?? 0));
    }

    private static function decodeValue(mixed $cell): Value
    {
        if ($cell === 'Null') {
            return new Value('Null', null);
        }
        if (!is_array($cell) || count($cell) !== 1) {
            return new Value('Text', is_scalar($cell) ? (string) $cell : '');
        }
        $kind = (string) array_key_first($cell);
        $payload = $cell[$kind];
        // A 64-bit integer above PHP_INT_MAX arrives as a JSON number, which
        // json_decode turned into a float. Reading the body again as text is
        // what keeps the digits; `JSON_BIGINT_AS_STRING` does it in one step.
        if (in_array($kind, ['U64', 'I64', 'U8', 'U16', 'U32', 'I8', 'I16', 'I32'], true)) {
            return new Value($kind, is_string($payload) ? $payload : (string) $payload);
        }
        if (is_array($payload)) {
            // A Decimal and an Array both arrive as structures; their text is
            // their JSON, which a caller that needs the parts can read.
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
        if (count($this->idle) >= $this->maxOpen) {
            throw new Error('the pool is full');
        }
        return new Client($this->dsn);
    }

    private function release(Client $client): void
    {
        if (count($this->idle) < $this->maxIdle) {
            $this->idle[] = $client;
        } else {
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
