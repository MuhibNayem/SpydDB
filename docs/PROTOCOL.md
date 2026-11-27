# SpydWire protocol

SpydWire is the framed TCP/TLS protocol implemented by `spyd-server`, `spyd-cli`,
and the official client drivers. TLS wraps the same 12-byte header and payload
frames (`TCP_NODELAY`, single-buffer coalesced frame writes, 64 KiB read
buffering). There is no HTTP compatibility in this frame protocol; a separate
PostgreSQL-wire listener is documented in [PGWIRE.md](./PGWIRE.md).

The authenticated HTTP/1.1 query API is a separate surface, documented in
[HTTP_API.md](./HTTP_API.md). It accepts the same SpydQL statements and the
same values, but its framing, auth, limits, and cancellation route differ.

## Frame format (`SPD2` and `SPD1`)

Every message is one frame with a 12-byte big-endian header:

```text
 offset  size  field
      0     4  magic: "SPD2" (canonical binary) or "SPD1" (UTF-8 JSON)
      4     4  body length n, unsigned big-endian
      8     4  CRC32C (Castagnoli) of the body only, unsigned big-endian
     12     n  payload bytes (binary codec for SPD2, UTF-8 JSON for SPD1)
```

- `DEFAULT_MAX_FRAME_BYTES` is `8 MiB` (`8 * 1024 * 1024` bytes). A receiver must
  check `length <= max_frame_bytes` from the 12-byte header before allocating
  the payload buffer, then verify the CRC32C checksum over the body.
- Connections default to sending `SPD2` binary requests. The server replies in the
  same frame version (`SPD2` for `SPD2` requests, `SPD1` for `SPD1` requests),
  giving full zero-downtime compatibility with legacy JSON clients.
- A frame is processed only when the complete body has arrived; a timeout or I/O
  error mid-frame closes the connection rather than resynchronizing mid-stream.

## `SPD2` binary opcodes and payload layout

All multi-byte integers and IEEE-754 floats in `SPD2` are big-endian. Strings
and byte slices are length-prefixed as `u32` length followed by UTF-8/raw bytes.

### Request opcodes

| Opcode | Request | Payload fields |
|--------|---------|----------------|
| `0x01` | `Authenticate` | `str token` |
| `0x02` | `AuthenticatePassword` | `str user`, `str password` |
| `0x03` | `AuthenticateKerberos` | `str ap_req` |
| `0x04` | `StartScram` | `str user`, `str client_first` |
| `0x05` | `ScramProof` | `str proof`, `str client_final` |
| `0x10` | `Ping` | *(empty)* |
| `0x11` | `Cancel` | `u64 id` |
| `0x12` | `Query` | `u64 id`, `str sql`, `u32 param_count`, `Value...` |
| `0x13` | `PrepareStatement` | `u64 id`, `str sql` |
| `0x14` | `ExecutePrepared` | `u64 id`, `u64 statement_id`, `u32 param_count`, `Value...` |
| `0x15` | `ClosePrepared` | `u64 id`, `u64 statement_id` |
| `0x16` | `UseDatabase` | `u64 id`, `str database` |
| `0x17` | `BeginTransaction` | `u64 id` |
| `0x18` | `CommitTransaction` | `u64 id` |
| `0x19` | `RollbackTransaction` | `u64 id` |
| `0x1A` | `Catalog` | `u64 id` |
| `0x20` | `Prepare` (2PC) | `u64 transaction`, `str participant`, `str intent` |
| `0x21` | `Decide` (2PC) | `u64 transaction`, `str record` |
| `0x22` | `ApplyPrepared` (2PC) | `u64 transaction` |
| `0x23` | `DiscardPrepared` (2PC) | `u64 transaction` |

### Response opcodes

| Opcode | Response | Payload fields |
|--------|----------|----------------|
| `0x81` | `Authenticated` | `str user` |
| `0x82` | `ScramChallenge` | `str server_first` |
| `0x83` | `ScramAuthenticated` | `str user`, `str server_final` |
| `0x84` | `Pong` | *(empty)* |
| `0x85` | `Cancelled` | `u64 id`, `bool found` (`0` or `1`) |
| `0x86` | `Error` | `u8 has_id`, `[u64 id]`, `str code`, `str message` |
| `0x87` | `Result` | `u64 id`, `u64 affected`, `u8 has_msg`, `[str message]`, `u32 col_count`, `(str name, str data_type)...`, `u32 row_count`, `(u32 cell_count, Value...)...` |
| `0x88` | `StatementPrepared` | `u64 id`, `u64 statement_id`, `bool read_only`, `u32 col_count`, `(str name, str data_type)...` |
| `0x89` | `StatementClosed` | `u64 id`, `bool closed` |
| `0x8A` | `DatabaseSelected` | `u64 id`, `str database` |
| `0x8B` | `TransactionState` | `u64 id`, `u8 state` (`1` = Begun, `2` = Committed, `3` = RolledBack) |
| `0x8C` | `Catalog` | `u64 id`, `str document` (the JSON of `GET /v1/catalog`) |
| `0x90` | `Prepared` (2PC) | `u64 transaction` |
| `0x91` | `Decided` (2PC) | `u64 transaction` |
| `0x92` | `Applied` (2PC) | `u64 transaction` |

### `SPD2` value tags

Every cell or bound parameter starts with a 1-byte type tag:

| Tag | Variant | Payload |
|-----|---------|---------|
| `0x00` | `Null` | *(empty)* |
| `0x01` | `Bool` | `u8` (`0` = false, `1` = true; any other byte fails closed) |
| `0x02` | `U8` | `u8` |
| `0x03` | `U16` | `u16` |
| `0x04` | `U32` | `u32` |
| `0x05` | `U64` | `u64` |
| `0x06` | `I8` | `i8` |
| `0x07` | `I16` | `i16` |
| `0x08` | `I32` | `i32` |
| `0x09` | `I64` | `i64` |
| `0x0A` | `F32` | `u32` (`f32` IEEE-754 bits) |
| `0x0B` | `F64` | `u64` (`f64` IEEE-754 bits) |
| `0x0C` | `Decimal` | `i128` mantissa (16B big-endian two's complement), `u8` scale (`<= 38`) |
| `0x0D` | `String` | `str` (`u32` len + UTF-8) |
| `0x0E` | `Text` | `str` (`u32` len + UTF-8) |
| `0x0F` | `Bytes` | `bytes` (`u32` len + raw bytes) |
| `0x10` | `Timestamp` | `i64` microseconds since Unix epoch |
| `0x11` | `Date` | `i32` days since Unix epoch |
| `0x12` | `Uuid` | 16 raw bytes |
| `0x13` | `Json` | `str` JSON UTF-8 |
| `0x14` | `Vector` | `u32` dim count, `f32` elements |
| `0x15` | `GeoPoint` | `f64` lat bits, `f64` lng bits |
| `0x16` | `Enum` | `u32` ordinal index |
| `0x17` | `Array` | `u32` len, `Value...` (max nesting depth `MAX_BINARY_DEPTH = 32`) |
| `0x18` | `JsonFallback` | `bytes` JSON UTF-8 fallback |

## Decoder invariants and fail-closed validation

Both server and client `SPD2` decoders enforce:
- Trailing-byte rejection: payload consumption must end at the exact frame end.
- Pre-allocation bounds check: encoded byte/column/row/element counts are verified
  against remaining frame bytes (with minimum byte stride per element) before
  allocating buffers.
- Recursion guard: nested `Array` decoding enforces `MAX_BINARY_DEPTH = 32`.
- Scale guard: `Decimal` decoding rejects `scale > 38` (`MAX_DECIMAL_SCALE`).
- Strict boolean check: `VAL_BOOL` and response boolean flags accept only `0` or `1`.
- Interactive transactions: a connection's `BeginTransaction` opens an interactive
  `WireTxHandle` guarded by connection RAII so dropping/closing the socket rolls
  back any uncommitted transaction cleanly.

## Legacy `SPD1` JSON messages and values

Authentication is mandatory before queries, prepared statements, database switching,
transactions, or cancellation.

```json
{"type":"authenticate","token":"..."}
{"type":"authenticate_password","user":"alice","password":"..."}
{"type":"start_scram","user":"alice","client_first":"n=alice,r=<nonce>"}
{"type":"scram_proof","proof":"<base64>","client_final":"c=biws,r=<combined>"}

{"type":"query","id":42,"sql":"items | count","parameters":[]}
{"type":"prepare_statement","id":43,"sql":"items | where id == $1"}
{"type":"execute_prepared","id":44,"statement_id":1,"parameters":[{"U64":42}]}
{"type":"close_prepared","id":45,"statement_id":1}
{"type":"use_database","id":46,"database":"spyddb"}
{"type":"begin_transaction","id":47}
{"type":"commit_transaction","id":48}
{"type":"rollback_transaction","id":49}
{"type":"cancel","id":42}
{"type":"catalog","id":50}
{"type":"ping"}
```

Responses:

```json
{"type":"authenticated","user":"alice"}
{"type":"scram_challenge","server_first":"r=<combined>,s=<salt>,i=4096"}
{"type":"scram_authenticated","user":"alice","server_final":"v=<signature>"}
{"type":"result","id":42,"columns":[{"name":"count","data_type":"U64"}],"rows":[[{"U64":2}]],"affected":0,"message":null}
{"type":"statement_prepared","id":43,"statement_id":1,"read_only":true,"columns":[{"name":"id","data_type":"U64"}]}
{"type":"statement_closed","id":45,"closed":true}
{"type":"database_selected","id":46,"database":"spyddb"}
{"type":"transaction_state","id":47,"state":"begun"}
{"type":"error","id":42,"code":"query_error","message":"..."}
{"type":"cancelled","id":42,"found":true}
{"type":"catalog","id":50,"document":"{\"collections\":[...]}"}
{"type":"pong"}
```

### Cancelling a running statement

A connection reads its next request only after the statement it runs has
finished, so a `Cancel` on that connection arrives too late to stop it. Send
the `Cancel` on a second connection, authenticated as the same user and
tenant. The server first looks for the id among the second connection's own
statements. Otherwise it stops the one statement with that id that the same
user and tenant runs on another connection. An id that matches statements on
several connections stops none of them, and another user's statement is never
found. Choose a random 63-bit id for each statement you may cancel.

### Catalog

`Catalog` returns the collections, views, roles, policies and streams the
session may see. This is the document `GET /v1/catalog` returns, with the same
privilege filtering.

`SPD1` values use tagged JSON representations (`"Null"`, `{"Bool":true}`,
`{"U8":1}` .. `{"I64":-1}`, `{"F64":1.5}`, `{"Decimal":{"mantissa":1234,"scale":2}}`,
`{"String":"Ada"}`, `{"Text":"Ada"}`, `{"Bytes":[0,1,2]}`,
`{"Timestamp":1700000000000000}`, `{"Date":19700}`, `{"Json":{...}}`,
`{"Vector":[0.1,0.2]}`, `{"GeoPoint":{"lat":51.5,"lng":-0.12}}`, `{"Enum":1}`).

`columns[].data_type` is the Rust `Debug` rendering of the column type:
`U64`, `String { max_len: Some(40) }`, `Decimal { precision: 12, scale: 2 }`,
`Enum { variants: ["a", "b"] }`.

SCRAM follows RFC 5802 with SHA-256 (`n=<user>,r=<client-nonce>`, proof via
`base64(ClientKey XOR HMAC(StoredKey, AuthMessage))`, server signature
verified by the client).

## Limits and failures

- Authentication failures are bounded per peer and per connection.
- Per-tenant connection and active-query quotas are checked before work.
- Workload classes admit by the authenticated session's `workload` attribute;
  connection, active-query, memory, wall-clock, and result-row quotas are
  enforced across SpydWire, pgwire, and HTTP.
- Frames above `max_frame_bytes` are rejected before payload allocation.
- Query and prepare errors return an `error` response (`statement_expired` when a
  cached statement is invalidated by DDL); the connection remains usable.
- The listener is loopback-only for plaintext; non-loopback requires TLS.

## Official client

`crates/spyd-cli` and `crates/spyd-rust-driver` speak `SPD2` natively:

```text
spydwire://host:port?token_env=SPYD_TOKEN
spydwire://host:port?token=...&ca=/path/ca.pem&server_name=db.internal
```

`ClientPool` reuses authenticated connections lazily across workloads.
