/** The SonicDB value model, big integers included. */

import {
  SonicProtocolError,
  SonicUnsupportedError,
  SonicValueError,
} from "./errors.ts";

export type JsonValue =
  | null
  | boolean
  | number
  | string
  | bigint
  | JsonValue[]
  | { [key: string]: JsonValue };

export type WireValue =
  | "Null"
  | { Bool: boolean }
  | { U8: number }
  | { U16: number }
  | { U32: number }
  | { U64: number | bigint }
  | { I8: number }
  | { I16: number }
  | { I32: number }
  | { I64: number | bigint }
  | { F32: number }
  | { F64: number }
  | { Decimal: { mantissa: number | bigint | string; scale: number } }
  | { String: string }
  | { Text: string }
  | { Bytes: number[] }
  | { Timestamp: number | bigint }
  | { Date: number }
  | { Json: unknown }
  | { Vector: number[] }
  | { GeoPoint: { lat: number; lng: number } }
  | { Enum: number };

const U64_MAX = 2n ** 64n - 1n;
const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);

export class Decimal {
  readonly mantissa: bigint;
  readonly scale: number;

  constructor(mantissa: bigint | number | string, scale?: number) {
    if (scale === undefined) {
      const parsed = Decimal.parse(String(mantissa));
      this.mantissa = parsed.mantissa;
      this.scale = parsed.scale;
      return;
    }
    if (!Number.isInteger(scale) || scale < 0 || scale > 38) {
      throw new SonicValueError("a decimal scale is 0..38");
    }
    this.mantissa = BigInt(mantissa);
    this.scale = scale;
  }

  static parse(text: string): Decimal {
    const match = /^([+-]?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text.trim());
    if (!match) throw new SonicValueError(`\`${text}\` is not a decimal`);
    const [, sign, whole, fraction = "", exponent = "0"] = match;
    let mantissa = BigInt(`${sign}${whole}${fraction}`);
    let scale = fraction.length - Number(exponent);
    if (scale < 0) {
      mantissa *= 10n ** BigInt(-scale);
      scale = 0;
    }
    return new Decimal(mantissa, scale);
  }

  static from(value: number | string | bigint): Decimal {
    if (typeof value === "string") return Decimal.parse(value);
    if (typeof value === "bigint") return new Decimal(value, 0);
    if (!Number.isFinite(value)) {
      throw new SonicValueError("a decimal cannot be NaN or infinity");
    }
    return Decimal.parse(value.toString());
  }

  toString(): string {
    const negative = this.mantissa < 0n;
    let digits = (negative ? -this.mantissa : this.mantissa).toString();
    if (this.scale === 0) return `${negative ? "-" : ""}${digits}`;
    digits = digits.padStart(this.scale + 1, "0");
    const cut = digits.length - this.scale;
    return `${negative ? "-" : ""}${digits.slice(0, cut)}.${digits.slice(cut)}`;
  }

  toNumber(): number {
    return Number(this.toString());
  }

  toFixed(scale: number): string {
    if (scale < this.scale) {
      const divisor = 10n ** BigInt(this.scale - scale);
      if (this.mantissa % divisor !== 0n) {
        throw new SonicValueError(
          `the decimal does not fit ${scale} digits after the point`,
        );
      }
      return new Decimal(this.mantissa / divisor, scale).toString();
    }
    return new Decimal(
      this.mantissa * 10n ** BigInt(scale - this.scale),
      scale,
    ).toString();
  }

  equals(other: Decimal): boolean {
    return this.toString() === other.toString();
  }

  toJSON(): string {
    return this.toString();
  }
}

export class TextValue {
  readonly value: string;
  constructor(value: string) {
    this.value = value;
  }
}

export class Float32Value {
  readonly value: number;
  constructor(value: number) {
    this.value = value;
  }
}

export class UIntValue {
  readonly value: bigint | number;
  readonly bits: 8 | 16 | 32 | 64;
  constructor(value: bigint | number, bits: 8 | 16 | 32 | 64 = 64) {
    this.value = value;
    this.bits = bits;
  }
}

export class IntValue {
  readonly value: bigint | number;
  readonly bits: 8 | 16 | 32 | 64;
  constructor(value: bigint | number, bits: 8 | 16 | 32 | 64 = 64) {
    this.value = value;
    this.bits = bits;
  }
}

export class DateValue {
  readonly days: number;
  constructor(days: number) {
    this.days = Math.trunc(days);
  }
}

export class VectorValue {
  readonly values: number[];
  constructor(values: number[]) {
    this.values = values;
  }
}

export class GeoPoint {
  readonly lat: number;
  readonly lng: number;
  constructor(lat: number, lng: number) {
    this.lat = lat;
    this.lng = lng;
  }
}

export class EnumName {
  readonly name: string;
  constructor(name: string) {
    this.name = name;
  }
}

/** A decimal encoded as text for an explicit `cast(...)` in SonicQL. */
export class DecimalParam {
  readonly value: Decimal;
  readonly precision: number;
  readonly scale: number;

  constructor(
    value: string | number | bigint | Decimal,
    precision: number,
    scale: number,
  ) {
    this.value = value instanceof Decimal ? value : Decimal.from(value);
    this.precision = precision;
    this.scale = scale;
  }

  asText(): string {
    return this.value.toFixed(this.scale);
  }

  cast(placeholder: string): string {
    return `cast(${placeholder} as decimal(${this.precision}, ${this.scale}))`;
  }
}

export function encodeValue(value: unknown): WireValue {
  if (value === null || value === undefined) return "Null";
  if (typeof value === "boolean") return { Bool: value };
  if (typeof value === "bigint") return encodeBigInt(value);
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new SonicValueError("JSON cannot carry NaN or infinity");
    }
    if (Number.isInteger(value)) {
      if (!Number.isSafeInteger(value)) {
        throw new SonicValueError(
          "the integer is above 2^53; pass a bigint so no digit is lost",
        );
      }
      return encodeBigInt(BigInt(value));
    }
    return { F64: value };
  }
  if (typeof value === "string") return { String: value };
  if (value instanceof Uint8Array) return { Bytes: Array.from(value) };
  if (value instanceof Date) {
    return { Timestamp: BigInt(value.getTime()) * 1000n };
  }
  if (value instanceof DateValue) {
    return { Date: value.days };
  }
  if (value instanceof Decimal) {
    throw new SonicUnsupportedError(
      "SonicDB cannot decode a Decimal parameter at the protocol layer; " +
        "send its text and cast it in the statement, or use DecimalParam and the ORM",
    );
  }
  if (value instanceof DecimalParam) return { String: value.asText() };
  if (value instanceof TextValue) return { Text: value.value };
  if (value instanceof Float32Value) {
    if (!Number.isFinite(value.value)) {
      throw new SonicValueError("JSON cannot carry NaN or infinity");
    }
    return { F32: value.value };
  }
  if (value instanceof UIntValue) return encodeUnsigned(BigInt(value.value), value.bits);
  if (value instanceof IntValue) return encodeSigned(BigInt(value.value), value.bits);
  if (value instanceof VectorValue) {
    if (!value.values.every(Number.isFinite)) {
      throw new SonicValueError("a vector cannot carry NaN or infinity");
    }
    return { Vector: [...value.values] };
  }
  if (value instanceof GeoPoint) {
    return { GeoPoint: { lat: value.lat, lng: value.lng } };
  }
  if (value instanceof EnumName) return { String: value.name };
  if (Array.isArray(value) || isPlainObject(value)) {
    return { Json: jsonDocument(value) };
  }
  throw new SonicValueError(
    `${(value as object).constructor?.name ?? typeof value} is not a SonicDB value`,
  );
}

function encodeBigInt(value: bigint): WireValue {
  if (value >= 0n) {
    if (value > U64_MAX) throw new SonicValueError(`${value} does not fit u64`);
    return { U64: value };
  }
  if (value < I64_MIN) throw new SonicValueError(`${value} does not fit i64`);
  return { I64: value };
}

function encodeUnsigned(value: bigint, bits: number): WireValue {
  if (value < 0n || value > (1n << BigInt(bits)) - 1n) {
    throw new SonicValueError(`${value} does not fit u${bits}`);
  }
  const tag = `U${bits}` as "U8" | "U16" | "U32" | "U64";
  return { [tag]: value } as WireValue;
}

function encodeSigned(value: bigint, bits: number): WireValue {
  const low = -(1n << BigInt(bits - 1));
  const high = (1n << BigInt(bits - 1)) - 1n;
  if (value < low || value > high) {
    throw new SonicValueError(`${value} does not fit i${bits}`);
  }
  const tag = `I${bits}` as "I8" | "I16" | "I32" | "I64";
  return { [tag]: value } as WireValue;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function jsonDocument(value: unknown): unknown {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new SonicValueError("JSON cannot carry NaN or infinity");
    }
    return value;
  }
  if (typeof value === "bigint") {
    if (value < I64_MIN || value > U64_MAX) {
      throw new SonicValueError("a JSON document holds at most u64/i64 integers");
    }
    return value;
  }
  if (value instanceof Decimal) return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Array.from(value);
  if (Array.isArray(value)) return value.map(jsonDocument);
  if (isPlainObject(value)) {
    const output: Record<string, unknown> = {};
    for (const [key, item] of Object.entries(value)) {
      output[key] = jsonDocument(item);
    }
    return output;
  }
  throw new SonicValueError(
    `${(value as object).constructor?.name ?? typeof value} is not JSON-compatible`,
  );
}

export function decodeValue(value: unknown): unknown {
  if (value === "Null") return null;
  if (typeof value !== "object" || value === null) {
    throw new SonicProtocolError(`not a SonicDB value: ${String(value)}`);
  }
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length !== 1) {
    throw new SonicProtocolError(`not a SonicDB value: ${String(value)}`);
  }
  const [tag, payload] = entries[0];
  switch (tag) {
    case "Bool":
      return Boolean(payload);
    case "U8":
    case "U16":
    case "U32":
    case "I8":
    case "I16":
    case "I32":
      return Number(payload);
    case "U64":
    case "I64": {
      const big = BigInt(payload as bigint | number | string);
      return big >= MIN_SAFE && big <= MAX_SAFE ? Number(big) : big;
    }
    case "F32":
      return Math.fround(Number(payload));
    case "F64":
      return Number(payload);
    case "Decimal": {
      const decimal = payload as { mantissa: bigint | number | string; scale: number };
      return new Decimal(BigInt(decimal.mantissa), Number(decimal.scale));
    }
    case "String":
    case "Text":
      return String(payload);
    case "Bytes":
      return Uint8Array.from(payload as number[]);
    case "Timestamp": {
      const micros = BigInt(payload as bigint | number | string);
      return new Date(Number(micros / 1000n));
    }
    case "Date":
      return new Date(Number(payload) * 86_400_000);
    case "Json":
      return payload;
    case "Vector":
      return (payload as number[]).map(Number);
    case "GeoPoint": {
      const point = payload as { lat: number; lng: number };
      return new GeoPoint(Number(point.lat), Number(point.lng));
    }
    case "Enum":
      return Number(payload);
    default:
      throw new SonicProtocolError(`unknown SonicDB value tag \`${tag}\``);
  }
}

export interface ColumnType {
  kind: string;
  precision?: number;
  scale?: number;
  maxLen?: number;
  dimensions?: number;
  variants?: string[];
}

export function parseType(source: string): ColumnType {
  const parser = new TypeParser(source);
  return parser.parse();
}

class TypeParser {
  private position = 0;
  private readonly source: string;

  constructor(source: string) {
    this.source = source;
  }

  parse(): ColumnType {
    const kind = this.identifier();
    const named: Record<string, unknown> = {};
    if (this.peek() === "{") {
      this.take("{");
      for (;;) {
        this.skipSpace();
        if (this.peek() === "}") {
          this.take("}");
          break;
        }
        const key = this.identifier();
        this.take(":");
        named[key] = this.value();
        this.skipSpace();
        if (this.peek() === ",") this.take(",");
      }
    }
    this.skipSpace();
    if (this.position !== this.source.length) {
      throw new SonicProtocolError(
        `the type \`${this.source}\` has trailing text at ${this.position}`,
      );
    }
    try {
      switch (kind) {
        case "Decimal":
          if (named.precision === undefined || named.scale === undefined) {
            throw new Error("decimal needs precision and scale");
          }
          return {
            kind,
            precision: Number(named.precision),
            scale: Number(named.scale),
          };
        case "String":
          return {
            kind,
            maxLen:
              named.max_len === null || named.max_len === undefined
                ? undefined
                : Number(named.max_len),
          };
        case "Vector":
          if (named.dimensions === undefined) throw new Error("vector needs dimensions");
          return { kind, dimensions: Number(named.dimensions) };
        case "Enum":
          if (!Array.isArray(named.variants)) throw new Error("enum needs variants");
          return { kind, variants: (named.variants as string[]).map(String) };
        default:
          return { kind };
      }
    } catch (error) {
      throw new SonicProtocolError(
        `the type \`${this.source}\` is incomplete: ${String(error)}`,
      );
    }
  }

  private value(): unknown {
    this.skipSpace();
    if (this.source.startsWith("Some(", this.position)) {
      this.position += 5;
      const inner = this.value();
      this.take(")");
      return inner;
    }
    if (this.source.startsWith("None", this.position)) {
      this.position += 4;
      return undefined;
    }
    if (this.peek() === "[") {
      this.take("[");
      const items: unknown[] = [];
      for (;;) {
        this.skipSpace();
        if (this.peek() === "]") {
          this.take("]");
          return items;
        }
        if (this.peek() === '"') items.push(this.string());
        else items.push(this.identifier());
        this.skipSpace();
        if (this.peek() === ",") this.take(",");
      }
    }
    if (this.peek() === '"') return this.string();
    const start = this.position;
    while (
      this.position < this.source.length &&
      /[0-9-]/.test(this.source[this.position])
    ) {
      this.position += 1;
    }
    if (start !== this.position) {
      return Number(this.source.slice(start, this.position));
    }
    return this.identifier();
  }

  private identifier(): string {
    this.skipSpace();
    const start = this.position;
    while (
      this.position < this.source.length &&
      /[A-Za-z0-9_]/.test(this.source[this.position])
    ) {
      this.position += 1;
    }
    if (start === this.position) {
      throw new SonicProtocolError(
        `expected a name in \`${this.source}\` at ${this.position}`,
      );
    }
    return this.source.slice(start, this.position);
  }

  private string(): string {
    this.take('"');
    let output = "";
    for (;;) {
      if (this.position >= this.source.length) {
        throw new SonicProtocolError(`an unterminated string in \`${this.source}\``);
      }
      const character = this.source[this.position];
      this.position += 1;
      if (character === '"') return output;
      if (character !== "\\") {
        output += character;
        continue;
      }
      const escape = this.source[this.position];
      this.position += 1;
      const mapping: Record<string, string> = {
        n: "\n",
        r: "\r",
        t: "\t",
        "0": "\0",
        "\\": "\\",
        '"': '"',
        "'": "'",
      };
      if (escape in mapping) {
        output += mapping[escape];
      } else if (escape === "u" && this.source[this.position] === "{") {
        const end = this.source.indexOf("}", this.position);
        output += String.fromCodePoint(
          Number.parseInt(this.source.slice(this.position + 1, end), 16),
        );
        this.position = end + 1;
      } else {
        output += escape;
      }
    }
  }

  private skipSpace(): void {
    while (
      this.position < this.source.length &&
      /\s/.test(this.source[this.position])
    ) {
      this.position += 1;
    }
  }

  private peek(): string {
    this.skipSpace();
    return this.source[this.position] ?? "";
  }

  private take(text: string): void {
    this.skipSpace();
    if (!this.source.startsWith(text, this.position)) {
      throw new SonicProtocolError(
        `expected \`${text}\` in the type \`${this.source}\` at ${this.position}`,
      );
    }
    this.position += text.length;
  }
}

export function typeDdl(type: ColumnType): string {
  switch (type.kind) {
    case "Decimal":
      if (type.precision === undefined || type.scale === undefined) {
        throw new SonicValueError("decimal needs precision and scale");
      }
      return `decimal(${type.precision}, ${type.scale})`;
    case "String":
      return type.maxLen === undefined ? "string" : `string(${type.maxLen})`;
    case "Vector":
      if (type.dimensions === undefined) {
        throw new SonicValueError("vector needs a dimension count");
      }
      return `vector(${type.dimensions})`;
    case "Enum":
      return `enum(${(type.variants ?? []).map((item) => JSON.stringify(item)).join(", ")})`;
    case "GeoPoint":
      return "geo_point";
    case "GeoPolygon":
      return "geo_polygon";
    default:
      return type.kind.toLowerCase();
  }
}

export function decodeRow(row: unknown[], columns: ColumnType[]): unknown[] {
  return row.map((value, index) => {
    const decoded = decodeValue(value);
    const column = columns[index];
    if (column?.kind === "Enum" && typeof decoded === "number") {
      const variants = column.variants ?? [];
      return variants[decoded] ?? decoded;
    }
    return decoded;
  });
}
