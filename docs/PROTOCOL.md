# SonicWire protocol

SonicWire is the framed TCP protocol implemented by `sonic-server` and the
official `sonic-cli` client library. TLS wraps the same frames. There is no
HTTP or PostgreSQL-wire compatibility.

## Frame format

Every message is one frame:

```text
 offset  size  field
      0     4  magic "SNC1"
      4     4  body length, unsigned big-endian
      8     4  CRC32C of the body, unsigned big-endian
     12     n  UTF-8 JSON body
```

The default maximum body is 8 MiB. A receiver must reject a length above its
configured bound before allocating the body. The checksum covers the body only.
A frame is processed only when the complete body has arrived; a timeout after
a partial frame closes the connection rather than resynchronising in the
middle of the stream.

## Messages

Authentication is mandatory before a query or cancellation.

```json
{"type":"authenticate","token":"..."}

{"type":"start_scram","user":"alice","client_first":"n=alice,r=<nonce>"}
{"type":"scram_proof","proof":"<base64>","client_final":"c=biws,r=<combined>"}

{"type":"query","id":42,"sql":"items | count","parameters":[]}
{"type":"cancel","id":42}
{"type":"ping"}
```

Responses:

```json
{"type":"authenticated","user":"alice"}
{"type":"scram_challenge","server_first":"r=<combined>,s=<salt>,i=4096"}
{"type":"scram_authenticated","user":"alice","server_final":"v=<signature>"}
{"type":"result","id":42,"columns":[{"name":"count","data_type":"U64"}],"rows":[[2]],"affected":0,"message":null}
{"type":"error","id":42,"message":"..."}
{"type":"cancelled","id":42,"found":true}
{"type":"pong"}
```

SCRAM follows RFC 5802 with SHA-256. The client-first message is the bare
`n=<user>,r=<client-nonce>` form. The server-first salt and iteration count
are what it stores in `ScramVerifier`; the client proof is
`base64(ClientKey XOR HMAC(StoredKey, AuthMessage))`. The server returns
`server_final = "v=" + base64(HMAC(ServerKey, AuthMessage))`, which the client
must verify. A connection-scoped query identifier is used for cancellation;
another connection cannot cancel a query without an operator-side
`ServerHandle::cancel` call.

## Limits and failures

- Authentication failures are bounded per peer and per connection.
- Per-tenant connection and active-query quotas are checked before work.
- A frame larger than the configured bound is refused.
- A query error is one `error` response; the connection remains usable.
- A cancelled query returns the normal error shape with the engine's
  cancellation message.
- The listener is loopback-only for plaintext; non-loopback requires TLS.

## Official client

`crates/sonic-cli` contains the official client. The connection string form is:

```text
sonicwire://host:port?token_env=SONIC_TOKEN
sonicwire://host:port?token=...&ca=/path/ca.pem&server_name=db.internal
```

`ClientPool` reuses authenticated clients and is lazy: a pool creates a
connection when the first checkout finds no idle client. A pooled client
returns to the pool on drop. It is a small application-side pool, not a
server-side scheduler.
