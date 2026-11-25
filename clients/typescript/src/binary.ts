/** Canonical SpydWire v2 (`SPD2`) binary codec. */

import { crc32c } from "./crc32c.ts";
import { SpydProtocolError } from "./errors.ts";
import {
  DateValue,
  Decimal,
  DecimalParam,
  EnumName,
  Float32Value,
  GeoPoint,
  IntValue,
  TextValue,
  UIntValue,
  VectorValue,
} from "./value.ts";

export const MAGIC_V2 = Buffer.from("SPD2", "ascii");
export const HEADER_BYTES = 12;
export const MAX_BINARY_DEPTH = 32;
const MAX_DECIMAL_SCALE = 38;

// Request opcodes.
export const REQ_AUTHENTICATE = 0x01;
export const REQ_AUTHENTICATE_PASSWORD = 0x02;
export const REQ_AUTHENTICATE_KERBEROS = 0x03;
export const REQ_START_SCRAM = 0x04;
export const REQ_SCRAM_PROOF = 0x05;
export const REQ_PING = 0x10;
export const REQ_CANCEL = 0x11;
export const REQ_QUERY = 0x12;
export const REQ_PREPARE_STATEMENT = 0x13;
export const REQ_EXECUTE_PREPARED = 0x14;
export const REQ_CLOSE_PREPARED = 0x15;
export const REQ_USE_DATABASE = 0x16;
export const REQ_BEGIN_TRANSACTION = 0x17;
export const REQ_COMMIT_TRANSACTION = 0x18;
export const REQ_ROLLBACK_TRANSACTION = 0x19;

// Response opcodes.
export const RESP_AUTHENTICATED = 0x81;
export const RESP_SCRAM_CHALLENGE = 0x82;
export const RESP_SCRAM_AUTHENTICATED = 0x83;
export const RESP_PONG = 0x84;
export const RESP_CANCELLED = 0x85;
export const RESP_ERROR = 0x86;
export const RESP_RESULT = 0x87;
export const RESP_STATEMENT_PREPARED = 0x88;
export const RESP_STATEMENT_CLOSED = 0x89;
export const RESP_DATABASE_SELECTED = 0x8a;
export const RESP_TRANSACTION_STATE = 0x8b;
export const RESP_PREPARED_2PC = 0x90;
export const RESP_DECIDED_2PC = 0x91;
export const RESP_APPLIED_2PC = 0x92;

// Value tags.
export const VAL_NULL = 0x00;
export const VAL_BOOL = 0x01;
export const VAL_U8 = 0x02;
export const VAL_U16 = 0x03;
export const VAL_U32 = 0x04;
export const VAL_U64 = 0x05;
export const VAL_I8 = 0x06;
export const VAL_I16 = 0x07;
export const VAL_I32 = 0x08;
export const VAL_I64 = 0x09;
export const VAL_F32 = 0x0a;
export const VAL_F64 = 0x0b;
export const VAL_DECIMAL = 0x0c;
export const VAL_STRING = 0x0d;
export const VAL_TEXT = 0x0e;
export const VAL_BYTES = 0x0f;
export const VAL_TIMESTAMP = 0x10;
export const VAL_DATE = 0x11;
export const VAL_UUID = 0x12;
export const VAL_JSON = 0x13;
export const VAL_VECTOR = 0x14;
export const VAL_GEO_POINT = 0x15;
export const VAL_ENUM = 0x16;
export const VAL_ARRAY = 0x17;
export const VAL_JSON_FALLBACK = 0x18;

const MIN_INT8 = -0x80n;
const MAX_INT8 = 0x7fn;
const MIN_INT16 = -0x8000n;
const MAX_INT16 = 0x7fffn;
const MIN_INT32 = -0x80000000n;
const MAX_INT32 = 0x7fffffffn;
const MIN_INT64 = -0x8000000000000000n;
const MAX_INT64 = 0x7fffffffffffffffn;
const MAX_UINT64 = 0xffffffffffffffffn;
const MIN_INT128 = -(1n << 127n);
const MAX_INT128 = (1n << 127n) - 1n;

class Writer {
  private buf: Buffer;
  private pos = HEADER_BYTES;

  constructor(initialCapacity = 256) {
    this.buf = Buffer.allocUnsafe(Math.max(HEADER_BYTES + 64, initialCapacity));
  }

  private ensure(extra: number): void {
    const needed = this.pos + extra;
    if (needed <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < needed) next *= 2;
    const grown = Buffer.allocUnsafe(next);
    this.buf.copy(grown, 0, 0, this.pos);
    this.buf = grown;
  }

  u8(value: number): void {
    this.ensure(1);
    this.buf[this.pos++] = value & 0xff;
  }

  u16(value: number): void {
    this.ensure(2);
    this.buf.writeUInt16BE(value >>> 0, this.pos);
    this.pos += 2;
  }

  i16(value: number): void {
    this.ensure(2);
    this.buf.writeInt16BE(value, this.pos);
    this.pos += 2;
  }

  u32(value: number): void {
    this.ensure(4);
    this.buf.writeUInt32BE(value >>> 0, this.pos);
    this.pos += 4;
  }

  i32(value: number): void {
    this.ensure(4);
    this.buf.writeInt32BE(value, this.pos);
    this.pos += 4;
  }

  u64(value: number | bigint): void {
    this.ensure(8);
    const big = typeof value === "bigint" ? value : BigInt(value);
    if (big < 0n || big > MAX_UINT64) {
      throw new SpydProtocolError(`integer ${big.toString()} does not fit unsigned u64`);
    }
    this.buf.writeBigUInt64BE(big, this.pos);
    this.pos += 8;
  }

  i64(value: number | bigint): void {
    this.ensure(8);
    const big = typeof value === "bigint" ? value : BigInt(value);
    if (big < MIN_INT64 || big > MAX_INT64) {
      throw new SpydProtocolError(`integer ${big.toString()} does not fit signed i64`);
    }
    this.buf.writeBigInt64BE(big, this.pos);
    this.pos += 8;
  }

  i128(value: bigint): void {
    if (value < MIN_INT128 || value > MAX_INT128) {
      throw new SpydProtocolError(`decimal mantissa exceeds i128 bounds`);
    }
    this.ensure(16);
    const unsigned = value < 0n ? (1n << 128n) + value : value;
    const high = unsigned >> 64n;
    const low = unsigned & 0xffffffffffffffffn;
    this.buf.writeBigUInt64BE(high, this.pos);
    this.buf.writeBigUInt64BE(low, this.pos + 8);
    this.pos += 16;
  }

  f32(value: number): void {
    this.ensure(4);
    this.buf.writeFloatBE(value, this.pos);
    this.pos += 4;
  }

  f64(value: number): void {
    this.ensure(8);
    this.buf.writeDoubleBE(value, this.pos);
    this.pos += 8;
  }

  bytes(data: Uint8Array): void {
    this.u32(data.length);
    this.ensure(data.length);
    Buffer.from(data).copy(this.buf, this.pos);
    this.pos += data.length;
  }

  str(value: string): void {
    const byteLen = Buffer.byteLength(value, "utf8");
    this.u32(byteLen);
    this.ensure(byteLen);
    this.buf.write(value, this.pos, byteLen, "utf8");
    this.pos += byteLen;
  }

  rawBytes(data: Uint8Array): void {
    this.ensure(data.length);
    Buffer.from(data).copy(this.buf, this.pos);
    this.pos += data.length;
  }

  finishFrame(): Buffer {
    const bodyLen = this.pos - HEADER_BYTES;
    if (bodyLen > 0xffffffff) {
      throw new SpydProtocolError("a binary frame body exceeds u32 maximum");
    }
    MAGIC_V2.copy(this.buf, 0);
    this.buf.writeUInt32BE(bodyLen, 4);
    const body = this.buf.subarray(HEADER_BYTES, this.pos);
    this.buf.writeUInt32BE(crc32c(body), 8);
    return this.buf.subarray(0, this.pos);
  }
}

export function encodeBinaryValue(writer: Writer, value: unknown, depth = 0): void {
  if (depth > MAX_BINARY_DEPTH) {
    throw new SpydProtocolError(`value nesting exceeds maximum depth ${MAX_BINARY_DEPTH}`);
  }
  if (value === null || value === undefined) {
    writer.u8(VAL_NULL);
    return;
  }
  if (typeof value === "boolean") {
    writer.u8(VAL_BOOL);
    writer.u8(value ? 1 : 0);
    return;
  }
  if (value instanceof UIntValue) {
    switch (value.bits) {
      case 8:
        writer.u8(VAL_U8);
        writer.u8(Number(value.value));
        return;
      case 16:
        writer.u8(VAL_U16);
        writer.u16(Number(value.value));
        return;
      case 32:
        writer.u8(VAL_U32);
        writer.u32(Number(value.value));
        return;
      case 64:
        writer.u8(VAL_U64);
        writer.u64(value.value);
        return;
    }
  }
  if (value instanceof IntValue) {
    switch (value.bits) {
      case 8:
        writer.u8(VAL_I8);
        writer.u8(Number(value.value));
        return;
      case 16:
        writer.u8(VAL_I16);
        writer.i16(Number(value.value));
        return;
      case 32:
        writer.u8(VAL_I32);
        writer.i32(Number(value.value));
        return;
      case 64:
        writer.u8(VAL_I64);
        writer.i64(value.value);
        return;
    }
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new SpydProtocolError("JSON/SpydWire does not allow NaN or Infinity");
    }
    if (Number.isInteger(value) && Number.isSafeInteger(value)) {
      writer.u8(VAL_I64);
      writer.i64(value);
      return;
    }
    writer.u8(VAL_F64);
    writer.f64(value);
    return;
  }
  if (typeof value === "bigint") {
    if (value >= 0n && value <= MAX_UINT64) {
      if (value <= MAX_INT64) {
        writer.u8(VAL_I64);
        writer.i64(value);
      } else {
        writer.u8(VAL_U64);
        writer.u64(value);
      }
      return;
    }
    if (value >= MIN_INT64 && value <= MAX_INT64) {
      writer.u8(VAL_I64);
      writer.i64(value);
      return;
    }
    throw new SpydProtocolError(`integer ${value.toString()} does not fit in 64 bits`);
  }
  if (value instanceof Float32Value) {
    writer.u8(VAL_F32);
    writer.f32(value.value);
    return;
  }
  if (value instanceof TextValue) {
    writer.u8(VAL_TEXT);
    writer.str(value.value);
    return;
  }
  if (typeof value === "string") {
    writer.u8(VAL_STRING);
    writer.str(value);
    return;
  }
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    writer.u8(VAL_BYTES);
    writer.bytes(value);
    return;
  }
  if (value instanceof Date) {
    writer.u8(VAL_TIMESTAMP);
    writer.i64(BigInt(Math.trunc(value.getTime())) * 1000n);
    return;
  }
  if (value instanceof DateValue) {
    writer.u8(VAL_DATE);
    writer.i32(value.days);
    return;
  }
  if (value instanceof DecimalParam) {
    writer.u8(VAL_STRING);
    writer.str(value.asText());
    return;
  }
  if (value instanceof Decimal) {
    if (value.scale < 0 || value.scale > MAX_DECIMAL_SCALE) {
      throw new SpydProtocolError(`decimal scale ${value.scale} exceeds ${MAX_DECIMAL_SCALE}`);
    }
    writer.u8(VAL_DECIMAL);
    writer.i128(value.mantissa);
    writer.u8(value.scale);
    return;
  }
  if (value instanceof VectorValue) {
    writer.u8(VAL_VECTOR);
    writer.u32(value.values.length);
    for (const item of value.values) writer.f32(item);
    return;
  }
  if (value instanceof GeoPoint) {
    writer.u8(VAL_GEO_POINT);
    writer.f64(value.lat);
    writer.f64(value.lng);
    return;
  }
  if (value instanceof EnumName) {
    writer.u8(VAL_STRING);
    writer.str(value.name);
    return;
  }
  if (Array.isArray(value)) {
    writer.u8(VAL_ARRAY);
    writer.u32(value.length);
    for (const item of value) encodeBinaryValue(writer, item, depth + 1);
    return;
  }
  if (typeof value === "object") {
    writer.u8(VAL_JSON);
    writer.str(JSON.stringify(value));
    return;
  }
  throw new SpydProtocolError(`unsupported parameter type ${typeof value}`);
}

export type BinaryRequest =
  | { type: "authenticate"; token: string }
  | { type: "authenticate_password"; user: string; password: string }
  | { type: "start_scram"; user: string; client_first: string }
  | { type: "scram_proof"; proof: string; client_final: string }
  | { type: "ping" }
  | { type: "cancel"; id: number }
  | { type: "query"; id: number; sql: string; parameters: unknown[] }
  | { type: "prepare_statement"; id: number; sql: string }
  | { type: "execute_prepared"; id: number; statement_id: number | bigint; parameters: unknown[] }
  | { type: "close_prepared"; id: number; statement_id: number | bigint }
  | { type: "use_database"; id: number; database: string }
  | { type: "begin_transaction"; id: number }
  | { type: "commit_transaction"; id: number }
  | { type: "rollback_transaction"; id: number };

export function encodeBinaryRequestFrame(request: BinaryRequest): Buffer {
  const w = new Writer(256);
  switch (request.type) {
    case "authenticate":
      w.u8(REQ_AUTHENTICATE);
      w.str(request.token);
      break;
    case "authenticate_password":
      w.u8(REQ_AUTHENTICATE_PASSWORD);
      w.str(request.user);
      w.str(request.password);
      break;
    case "start_scram":
      w.u8(REQ_START_SCRAM);
      w.str(request.user);
      w.str(request.client_first);
      break;
    case "scram_proof":
      w.u8(REQ_SCRAM_PROOF);
      w.str(request.proof);
      w.str(request.client_final);
      break;
    case "ping":
      w.u8(REQ_PING);
      break;
    case "cancel":
      w.u8(REQ_CANCEL);
      w.u64(request.id);
      break;
    case "query":
      w.u8(REQ_QUERY);
      w.u64(request.id);
      w.str(request.sql);
      w.u32(request.parameters.length);
      for (const param of request.parameters) encodeBinaryValue(w, param);
      break;
    case "prepare_statement":
      w.u8(REQ_PREPARE_STATEMENT);
      w.u64(request.id);
      w.str(request.sql);
      break;
    case "execute_prepared":
      w.u8(REQ_EXECUTE_PREPARED);
      w.u64(request.id);
      w.u64(request.statement_id);
      w.u32(request.parameters.length);
      for (const param of request.parameters) encodeBinaryValue(w, param);
      break;
    case "close_prepared":
      w.u8(REQ_CLOSE_PREPARED);
      w.u64(request.id);
      w.u64(request.statement_id);
      break;
    case "use_database":
      w.u8(REQ_USE_DATABASE);
      w.u64(request.id);
      w.str(request.database);
      break;
    case "begin_transaction":
      w.u8(REQ_BEGIN_TRANSACTION);
      w.u64(request.id);
      break;
    case "commit_transaction":
      w.u8(REQ_COMMIT_TRANSACTION);
      w.u64(request.id);
      break;
    case "rollback_transaction":
      w.u8(REQ_ROLLBACK_TRANSACTION);
      w.u64(request.id);
      break;
  }
  return w.finishFrame();
}

class Reader {
  private pos = 0;
  private readonly buf: Buffer;

  constructor(buf: Buffer) {
    this.buf = buf;
  }

  get remaining(): number {
    return this.buf.length - this.pos;
  }

  private need(bytes: number): number {
    if (this.pos + bytes > this.buf.length) {
      throw new SpydProtocolError(
        `truncated binary frame: need ${bytes} bytes, have ${this.remaining}`,
      );
    }
    const at = this.pos;
    this.pos += bytes;
    return at;
  }

  u8(): number {
    return this.buf[this.need(1)];
  }

  i8(): number {
    return this.buf.readInt8(this.need(1));
  }

  bool(): boolean {
    const b = this.u8();
    if (b === 0) return false;
    if (b === 1) return true;
    throw new SpydProtocolError(`invalid binary bool byte ${b}`);
  }

  u16(): number {
    return this.buf.readUInt16BE(this.need(2));
  }

  i16(): number {
    return this.buf.readInt16BE(this.need(2));
  }

  u32(): number {
    return this.buf.readUInt32BE(this.need(4));
  }

  i32(): number {
    return this.buf.readInt32BE(this.need(4));
  }

  u64(): bigint {
    return this.buf.readBigUInt64BE(this.need(8));
  }

  i64(): bigint {
    return this.buf.readBigInt64BE(this.need(8));
  }

  i128(): bigint {
    const at = this.need(16);
    const high = this.buf.readBigInt64BE(at);
    const low = this.buf.readBigUInt64BE(at + 8);
    return (high << 64n) | low;
  }

  f32(): number {
    return this.buf.readFloatBE(this.need(4));
  }

  f64(): number {
    return this.buf.readDoubleBE(this.need(8));
  }

  bytes(): Buffer {
    const len = this.u32();
    const at = this.need(len);
    return Buffer.from(this.buf.subarray(at, at + len));
  }

  slice(len: number): Buffer {
    const at = this.need(len);
    return this.buf.subarray(at, at + len);
  }

  str(): string {
    const len = this.u32();
    const at = this.need(len);
    return this.buf.toString("utf8", at, at + len);
  }

  count(minItemBytes: number): number {
    const n = this.u32();
    if (n * minItemBytes > this.remaining) {
      throw new SpydProtocolError(
        `declared count ${n} exceeds remaining ${this.remaining} bytes`,
      );
    }
    return n;
  }

  eof(): void {
    if (this.remaining !== 0) {
      throw new SpydProtocolError(
        `trailing ${this.remaining} bytes at end of binary response`,
      );
    }
  }
}

function toJsNumber(v: bigint): number {
  return v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER)
    ? Number(v)
    : Number(v);
}

function decodeBinaryValue(r: Reader, depth = 0): unknown {
  if (depth > MAX_BINARY_DEPTH) {
    throw new SpydProtocolError(`binary nesting exceeds maximum depth ${MAX_BINARY_DEPTH}`);
  }
  const tag = r.u8();
  switch (tag) {
    case VAL_NULL:
      return null;
    case VAL_BOOL:
      return r.bool();
    case VAL_U8:
      return r.u8();
    case VAL_U16:
      return r.u16();
    case VAL_U32:
      return r.u32();
    case VAL_U64: {
      const big = r.u64();
      return big <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(big) : big;
    }
    case VAL_I8:
      return r.i8();
    case VAL_I16:
      return r.i16();
    case VAL_I32:
      return r.i32();
    case VAL_I64: {
      const big = r.i64();
      return big >= BigInt(Number.MIN_SAFE_INTEGER) && big <= BigInt(Number.MAX_SAFE_INTEGER)
        ? Number(big)
        : big;
    }
    case VAL_F32:
      return r.f32();
    case VAL_F64:
      return r.f64();
    case VAL_DECIMAL: {
      const mantissa = r.i128();
      const scale = r.u8();
      if (scale > MAX_DECIMAL_SCALE) {
        throw new SpydProtocolError(`decimal scale ${scale} exceeds ${MAX_DECIMAL_SCALE}`);
      }
      return new Decimal(mantissa, scale);
    }
    case VAL_STRING:
    case VAL_TEXT:
      return r.str();
    case VAL_BYTES:
      return r.bytes();
    case VAL_TIMESTAMP: {
      const micros = r.i64();
      const millis = micros / 1000n;
      return new Date(Number(millis));
    }
    case VAL_DATE:
      return new Date(r.i32() * 86_400_000);
    case VAL_UUID: {
      const b = r.slice(16);
      const hex = b.toString("hex");
      return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
    }
    case VAL_JSON:
      return JSON.parse(r.str());
    case VAL_VECTOR: {
      const dims = r.count(4);
      const arr = new Array<number>(dims);
      for (let i = 0; i < dims; i++) arr[i] = r.f32();
      return arr;
    }
    case VAL_GEO_POINT:
      return new GeoPoint(r.f64(), r.f64());
    case VAL_ENUM:
      return r.u16();
    case VAL_ARRAY: {
      const len = r.count(1);
      const arr = new Array<unknown>(len);
      for (let i = 0; i < len; i++) arr[i] = decodeBinaryValue(r, depth + 1);
      return arr;
    }
    case VAL_JSON_FALLBACK:
      return JSON.parse(r.str());
    default:
      throw new SpydProtocolError(`unknown binary value tag 0x${tag.toString(16)}`);
  }
}

export function decodeBinaryResponse(body: Buffer): Record<string, unknown> {
  const r = new Reader(body);
  const opcode = r.u8();
  let message: Record<string, unknown>;
  switch (opcode) {
    case RESP_AUTHENTICATED:
      message = { type: "authenticated", user: r.str() };
      break;
    case RESP_SCRAM_CHALLENGE:
      message = { type: "scram_challenge", server_first: r.str() };
      break;
    case RESP_SCRAM_AUTHENTICATED:
      message = { type: "scram_authenticated", user: r.str(), server_final: r.str() };
      break;
    case RESP_PONG:
      message = { type: "pong" };
      break;
    case RESP_CANCELLED:
      message = { type: "cancelled", id: toJsNumber(r.u64()), found: r.bool() };
      break;
    case RESP_ERROR: {
      const hasId = r.bool();
      const id = hasId ? toJsNumber(r.u64()) : null;
      const code = r.str();
      const text = r.str();
      message = { type: "error", id, code: code || null, message: text };
      break;
    }
    case RESP_RESULT: {
      const id = toJsNumber(r.u64());
      const affected = toJsNumber(r.u64());
      const hasMsg = r.bool();
      const msgText = hasMsg ? r.str() : null;
      const colCount = r.count(8);
      const columns = new Array<{ name: string; data_type: string }>(colCount);
      for (let i = 0; i < colCount; i++) {
        columns[i] = { name: r.str(), data_type: r.str() };
      }
      const rowCount = r.count(4);
      const rows = new Array<unknown[]>(rowCount);
      for (let i = 0; i < rowCount; i++) {
        const cellCount = r.count(1);
        const cells = new Array<unknown>(cellCount);
        for (let c = 0; c < cellCount; c++) {
          cells[c] = decodeBinaryValue(r, 0);
        }
        rows[i] = cells;
      }
      message = {
        type: "result",
        id,
        affected,
        message: msgText,
        columns,
        rows,
        binaryDecoded: true,
      };
      break;
    }
    case RESP_STATEMENT_PREPARED: {
      const id = toJsNumber(r.u64());
      const statement_id = r.u64();
      const read_only = r.bool();
      const colCount = r.count(8);
      const columns = new Array<{ name: string; data_type: string }>(colCount);
      for (let i = 0; i < colCount; i++) {
        columns[i] = { name: r.str(), data_type: r.str() };
      }
      message = {
        type: "statement_prepared",
        id,
        statement_id,
        read_only,
        columns,
      };
      break;
    }
    case RESP_STATEMENT_CLOSED:
      message = { type: "statement_closed", id: toJsNumber(r.u64()), closed: r.bool() };
      break;
    case RESP_DATABASE_SELECTED:
      message = { type: "database_selected", id: toJsNumber(r.u64()), database: r.str() };
      break;
    case RESP_TRANSACTION_STATE: {
      const id = toJsNumber(r.u64());
      const rawState = r.u8();
      const state =
        rawState === 1
          ? "begun"
          : rawState === 2
            ? "committed"
            : rawState === 3
              ? "rolled_back"
              : (() => {
                  throw new SpydProtocolError(`unknown transaction state ${rawState}`);
                })();
      message = { type: "transaction_state", id, state };
      break;
    }
    case RESP_PREPARED_2PC:
      message = { type: "prepared", transaction: toJsNumber(r.u64()) };
      break;
    case RESP_DECIDED_2PC:
      message = { type: "decided", transaction: toJsNumber(r.u64()) };
      break;
    case RESP_APPLIED_2PC:
      message = { type: "applied", transaction: toJsNumber(r.u64()) };
      break;
    default:
      throw new SpydProtocolError(`unknown binary response opcode 0x${opcode.toString(16)}`);
  }
  r.eof();
  return message;
}
