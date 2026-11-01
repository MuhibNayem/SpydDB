/** Declarative models, a SonicQL query builder, schema sync, and migrations. */

import { createHash } from "node:crypto";

import { Client, Pool, Result } from "./client.ts";
import type { ConnectionOptions } from "./client.ts";
import {
  SonicConstraintError,
  SonicMultipleResultsError,
  SonicNoResultError,
  SonicQueryError,
  SonicSchemaError,
  SonicUnsupportedError,
  SonicValueError,
} from "./errors.ts";
import {
  Decimal,
  DecimalParam,
  DateValue,
  EnumName,
  Float32Value,
  GeoPoint,
  IntValue,
  UIntValue,
  VectorValue,
  typeDdl,
} from "./value.ts";
import type { ColumnType } from "./value.ts";

// ---------------------------------------------------------------------------
// Fields
// ---------------------------------------------------------------------------

export type FieldKind =
  | "bool"
  | "u8"
  | "u16"
  | "u32"
  | "u64"
  | "i8"
  | "i16"
  | "i32"
  | "i64"
  | "f32"
  | "f64"
  | "string"
  | "text"
  | "bytes"
  | "timestamp"
  | "date"
  | "json"
  | "decimal"
  | "vector"
  | "geo_point"
  | "enum";

export interface FieldOptions {
  primary?: boolean;
  autoIncrement?: boolean;
  nullable?: boolean;
  unique?: boolean;
  encrypted?: boolean;
  index?: "btree" | "hash" | "blind";
  default?: unknown;
  storeColumn?: boolean;
}

export interface FieldDef extends FieldOptions {
  kind: FieldKind;
  maxLen?: number;
  precision?: number;
  scale?: number;
  dimensions?: number;
  variants?: string[];
}

export type FieldMap = Record<string, FieldDef>;

export const NOW = Symbol("sonicdb.now");

function def(kind: FieldKind, options: FieldOptions = {}): FieldDef {
  return { kind, ...options };
}

export const f = {
  bool: (options: FieldOptions = {}): FieldDef => def("bool", options),
  u8: (options: FieldOptions = {}): FieldDef => def("u8", options),
  u16: (options: FieldOptions = {}): FieldDef => def("u16", options),
  u32: (options: FieldOptions = {}): FieldDef => def("u32", options),
  u64: (options: FieldOptions = {}): FieldDef => def("u64", options),
  i8: (options: FieldOptions = {}): FieldDef => def("i8", options),
  i16: (options: FieldOptions = {}): FieldDef => def("i16", options),
  i32: (options: FieldOptions = {}): FieldDef => def("i32", options),
  i64: (options: FieldOptions = {}): FieldDef => def("i64", options),
  f32: (options: FieldOptions = {}): FieldDef => def("f32", options),
  f64: (options: FieldOptions = {}): FieldDef => def("f64", options),
  string: (maxLen?: number, options: FieldOptions = {}): FieldDef => ({
    ...def("string", options),
    maxLen,
  }),
  text: (options: FieldOptions = {}): FieldDef => def("text", options),
  bytes: (options: FieldOptions = {}): FieldDef => def("bytes", options),
  timestamp: (options: FieldOptions = {}): FieldDef => def("timestamp", options),
  date: (options: FieldOptions = {}): FieldDef => def("date", options),
  json: (options: FieldOptions = {}): FieldDef => def("json", options),
  decimal: (precision: number, scale: number, options: FieldOptions = {}): FieldDef => ({
    ...def("decimal", options),
    precision,
    scale,
  }),
  vector: (dimensions: number, options: FieldOptions = {}): FieldDef => ({
    ...def("vector", options),
    dimensions,
  }),
  geoPoint: (options: FieldOptions = {}): FieldDef => def("geo_point", options),
  enumOf: (variants: string[], options: FieldOptions = {}): FieldDef => ({
    ...def("enum", options),
    variants: [...variants],
  }),
};

export interface IndexDef {
  name: string;
  fields: string[];
  unique?: boolean;
  kind?: "btree" | "hash" | "blind";
}

export function quoteIdentifier(name: string): string {
  if (!name) throw new Error("an identifier cannot be empty");
  if (Buffer.byteLength(name, "utf8") > 255) {
    throw new Error(`the identifier \`${name}\` is longer than 255 bytes`);
  }
  if ([...name].some((character) => character.charCodeAt(0) < 0x20)) {
    throw new Error("an identifier cannot hold a control character");
  }
  return `\`${name.replaceAll("`", "``")}\``;
}

export function quoteString(value: string): string {
  if (value.includes("\n") || value.includes("\r")) {
    throw new SonicValueError("a SonicQL literal cannot span lines");
  }
  return JSON.stringify(value);
}

export function modelFields(model: typeof Model): Array<[string, FieldDef]> {
  const declared = Object.entries(model.fields);
  if (!declared.some(([, field]) => field.primary)) {
    return [["_id", f.u64({ primary: true, autoIncrement: true })], ...declared];
  }
  return declared;
}

export function fieldMap(model: typeof Model): Record<string, FieldDef> {
  return Object.fromEntries(modelFields(model));
}

export function fieldTypeDdl(field: FieldDef): string {
  const type: ColumnType = {
    kind:
      field.kind === "geo_point"
        ? "GeoPoint"
        : field.kind
            .split("_")
            .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
            .join(""),
    maxLen: field.maxLen,
    precision: field.precision,
    scale: field.scale,
    dimensions: field.dimensions,
    variants: field.variants,
  };
  return typeDdl(type);
}

function nullableOf(field: FieldDef): boolean {
  if (field.primary || field.autoIncrement) return false;
  return field.nullable ?? true;
}

export function fieldDdl(
  name: string,
  field: FieldDef,
  options: { includeUnique?: boolean; includeDefault?: boolean } = {},
): string {
  const parts = [`${quoteIdentifier(name)}: ${fieldTypeDdl(field)}`];
  if (field.primary || field.autoIncrement) parts.push("primary");
  if (field.autoIncrement) parts.push("auto_increment");
  if (!nullableOf(field) && !field.primary) parts.push("not_null");
  if (field.unique && options.includeUnique !== false && !field.encrypted) {
    parts.push("unique");
  }
  if (field.encrypted) parts.push("encrypted");
  if (options.includeDefault !== false && field.default !== undefined) {
    parts.push(`default ${renderLiteral(field.default, field, name)}`);
  }
  return parts.join(" ");
}

function renderLiteral(value: unknown, field: FieldDef, name: string): string {
  if (value === NOW) return "now()";
  if (value === null) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new SonicValueError(`the default of \`${name}\` is not finite`);
    }
    return String(value);
  }
  if (typeof value === "string") return quoteString(value);
  if (value instanceof Decimal) return value.toString();
  if (value instanceof Date) {
    if (field.kind === "date") {
      return quoteString(value.toISOString().slice(0, 10));
    }
    return quoteString(value.toISOString());
  }
  throw new SonicValueError(
    `the default of \`${name}\` has no SonicQL literal form`,
  );
}

export function modelIndexes(model: typeof Model): IndexDef[] {
  const indexes: IndexDef[] = [...(model.indexes ?? [])];
  const names = new Set(indexes.map((index) => index.name));
  const covered = new Set(indexes.flatMap((index) => index.fields));
  for (const [name, field] of modelFields(model)) {
    if (covered.has(name)) continue;
    if (field.unique) {
      const indexName = `${name}_unique`;
      if (names.has(indexName)) {
        throw new SonicSchemaError(`the index name \`${indexName}\` is used twice`);
      }
      indexes.push({
        name: indexName,
        fields: [name],
        unique: true,
        kind: field.encrypted ? "blind" : field.index,
      });
      names.add(indexName);
    } else if (field.index) {
      const indexName = `${name}_index`;
      if (names.has(indexName)) {
        throw new SonicSchemaError(`the index name \`${indexName}\` is used twice`);
      }
      indexes.push({ name: indexName, fields: [name], kind: field.index });
      names.add(indexName);
    }
  }
  return indexes;
}

export function indexDdl(index: IndexDef, collection: string): string {
  const parts = ["create"];
  if (index.unique) parts.push("unique");
  parts.push("index", quoteIdentifier(index.name), "on", quoteIdentifier(collection));
  parts.push(`(${index.fields.map(quoteIdentifier).join(", ")})`);
  if (index.kind) parts.push(`using ${index.kind}`);
  return parts.join(" ");
}

export function modelDefinition(model: typeof Model): Record<string, unknown> {
  checkModel(model);
  const fields = modelFields(model);
  return {
    collection: model.collection,
    layout:
      fields.length > 0 && fields.every(([, field]) => field.storeColumn)
        ? "column"
        : "row",
    fields: fields.map(([name, field]) => ({
      name,
      type: fieldTypeDdl(field),
      nullable: nullableOf(field),
      primary: Boolean(field.primary || field.autoIncrement),
      auto_increment: Boolean(field.autoIncrement),
      unique: Boolean(field.unique),
      encrypted: Boolean(field.encrypted),
      index: field.index ?? null,
      default:
        field.default === undefined
          ? null
          : renderLiteral(field.default, field, name),
      store_column: Boolean(field.storeColumn),
    })),
    indexes: modelIndexes(model).map((index) => ({
      name: index.name,
      fields: index.fields,
      unique: Boolean(index.unique),
      kind: index.kind ?? null,
    })),
  };
}

export interface SchemaChange {
  model: string;
  action: string;
  statement: string;
}

export function createStatements(model: typeof Model): SchemaChange[] {
  checkModel(model);
  const fields = modelFields(model);
  const items = fields.map(([name, field]) =>
    fieldDdl(name, field, { includeUnique: false }),
  );
  if (fields.length > 0 && fields.every(([, field]) => field.storeColumn)) {
    items.push(
      `store column for (${fields.map(([name]) => quoteIdentifier(name)).join(", ")})`,
    );
  }
  const statements: SchemaChange[] = [
    {
      model: model.collection,
      action: "create collection",
      statement:
        `create collection if not exists ${quoteIdentifier(model.collection)}` +
        ` { ${items.join(", ")} }`,
    },
  ];
  for (const index of modelIndexes(model)) {
    statements.push({
      model: model.collection,
      action: "create index",
      statement: indexDdl(index, model.collection),
    });
  }
  return statements;
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

interface Bound {
  value: unknown;
  cast?: string;
}

const INTEGER_BITS: Record<string, number> = {
  u8: 8,
  u16: 16,
  u32: 32,
  u64: 64,
  i8: 8,
  i16: 16,
  i32: 32,
  i64: 64,
};

function decimalText(value: unknown): Decimal {
  if (value instanceof Decimal) return value;
  return Decimal.from(value as string | number | bigint);
}

export function validateField(name: string, field: FieldDef, value: unknown): void {
  if (value === null || value === undefined) {
    if (!nullableOf(field) && !field.autoIncrement) {
      throw new SonicValueError(`\`${name}\` cannot be null`);
    }
    return;
  }
  const bits = INTEGER_BITS[field.kind];
  if (bits !== undefined) {
    if (typeof value !== "bigint" && (typeof value !== "number" || !Number.isInteger(value))) {
      throw new SonicValueError(`\`${name}\` needs an integer`);
    }
    const big = typeof value === "bigint" ? value : BigInt(value as number);
    const signed = field.kind.startsWith("i");
    const low = signed ? -(1n << BigInt(bits - 1)) : 0n;
    const high = signed
      ? (1n << BigInt(bits - 1)) - 1n
      : (1n << BigInt(bits)) - 1n;
    if (big < low || big > high) {
      throw new SonicValueError(`${value} does not fit ${field.kind}`);
    }
  } else {
    switch (field.kind) {
      case "bool":
        if (typeof value !== "boolean") throw new SonicValueError(`\`${name}\` needs a boolean`);
        break;
      case "f32":
      case "f64":
        if (typeof value !== "number" || !Number.isFinite(value)) {
          throw new SonicValueError(`\`${name}\` needs a finite number`);
        }
        break;
      case "string":
        if (typeof value !== "string") throw new SonicValueError(`\`${name}\` needs a string`);
        if (field.maxLen !== undefined && Buffer.byteLength(value, "utf8") > field.maxLen) {
          throw new SonicValueError(`\`${name}\` holds at most ${field.maxLen} bytes`);
        }
        break;
      case "text":
        if (typeof value !== "string") throw new SonicValueError(`\`${name}\` needs a string`);
        break;
      case "bytes":
        if (!(value instanceof Uint8Array)) {
          throw new SonicValueError(`\`${name}\` needs a Uint8Array`);
        }
        break;
      case "timestamp":
        if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
          throw new SonicValueError(`\`${name}\` needs a Date`);
        }
        break;
      case "date":
        if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
          throw new SonicValueError(`\`${name}\` needs a Date`);
        }
        break;
      case "decimal": {
        const parsed = decimalText(value);
        const fraction = parsed.toString().split(".")[1] ?? "";
        if (fraction.length > (field.scale ?? 0)) {
          throw new SonicValueError(
            `\`${name}\` keeps ${field.scale} digits after the point`,
          );
        }
        const digits = parsed.toString().replace("-", "").replace(".", "").replace(/^0+/, "")
          .length;
        if (digits > (field.precision ?? 38)) {
          throw new SonicValueError(
            `\`${name}\` holds at most ${field.precision} digits`,
          );
        }
        break;
      }
      case "vector":
        if (!Array.isArray(value) && !(value instanceof VectorValue)) {
          throw new SonicValueError(`\`${name}\` needs an array`);
        }
        if ((Array.isArray(value) ? value.length : value.values.length) !== field.dimensions) {
          throw new SonicValueError(
            `\`${name}\` needs exactly ${field.dimensions} dimensions`,
          );
        }
        break;
      case "enum":
        if (
          (typeof value !== "string" && typeof value !== "number") ||
          (typeof value === "string" && !(field.variants ?? []).includes(value)) ||
          (typeof value === "number" && !(Number.isInteger(value) && value >= 0 && value < (field.variants ?? []).length))
        ) {
          throw new SonicValueError(`\`${name}\` is not one of the enum variants`);
        }
        break;
      case "geo_point":
        if (!(value instanceof GeoPoint)) {
          throw new SonicValueError(`\`${name}\` needs a GeoPoint`);
        }
        break;
      case "json":
        break;
    }
  }
}

function bindValue(field: FieldDef, name: string, value: unknown): Bound {
  if (value === null || value === undefined) return { value: null };
  validateField(name, field, value);
  switch (field.kind) {
    case "decimal": {
      const parsed = decimalText(value);
      return {
        value: parsed.toFixed(field.scale ?? 0),
        cast: `decimal(${field.precision}, ${field.scale})`,
      };
    }
    case "u8":
    case "u16":
    case "u32":
    case "u64":
      return {
        value: new UIntValue(
          value as bigint | number,
          INTEGER_BITS[field.kind] as 8 | 16 | 32 | 64,
        ),
      };
    case "i8":
    case "i16":
    case "i32":
    case "i64":
      return {
        value: new IntValue(
          value as bigint | number,
          INTEGER_BITS[field.kind] as 8 | 16 | 32 | 64,
        ),
      };
    case "f32":
      return { value: new Float32Value(value as number) };
    case "date":
      return { value: new DateValue(Math.floor((value as Date).getTime() / 86_400_000)) };
    case "enum":
      return {
        value: new EnumName(
          typeof value === "number"
            ? (field.variants ?? [])[value]
            : (value as string),
        ),
      };
    case "vector":
      return {
        value:
          value instanceof VectorValue ? value : new VectorValue(value as number[]),
      };
    case "geo_point":
      return { value: value as GeoPoint };
    default:
      return { value };
  }
}

function castFieldValue(field: FieldDef, value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (field.kind === "enum" && typeof value === "number") {
    return (field.variants ?? [])[value] ?? value;
  }
  return value;
}

function checkModel(model: typeof Model): void {
  const reserved = new Set(Object.getOwnPropertyNames(Model.prototype));
  const fields = modelFields(model);
  for (const [name] of fields) {
    if (reserved.has(name) || name.startsWith("__")) {
      throw new TypeError(`\`${name}\` collides with a model member`);
    }
  }
  const primary = fields.filter(([, field]) => field.primary || field.autoIncrement);
  const increments = fields.filter(([, field]) => field.autoIncrement);
  if (increments.length > 1) {
    throw new TypeError("a model declares at most one auto_increment field");
  }
  if (increments.length === 1 && primary.length > 1) {
    throw new TypeError("an auto_increment field has to be the whole primary key");
  }
}

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

abstract class Operand {
  abstract get sql(): string;
  abstract get values(): Bound[];

  compare(operator: string, other: unknown): Expression {
    if (other === null || other === undefined) {
      if (operator === "==") return new Expression(`${this.sql} is null`, [...this.values]);
      if (operator === "!=") return new Expression(`${this.sql} is not null`, [...this.values]);
      throw new SonicValueError("null only supports `==` and `!=`");
    }
    if (other instanceof Column || other instanceof Expression) {
      return new Expression(
        `${this.sql} ${operator} ${other.sql}`,
        [...this.values, ...other.values],
      );
    }
    const field = this instanceof Column ? this.def : undefined;
    const bound = field
      ? bindValue(field, this instanceof Column ? this.name : "", other)
      : { value: other };
    return new Expression(`${this.sql} ${operator} ?`, [...this.values, bound]);
  }

  eq(other: unknown): Expression { return this.compare("==", other); }
  ne(other: unknown): Expression { return this.compare("!=", other); }
  lt(other: unknown): Expression { return this.compare("<", other); }
  lte(other: unknown): Expression { return this.compare("<=", other); }
  gt(other: unknown): Expression { return this.compare(">", other); }
  gte(other: unknown): Expression { return this.compare(">=", other); }
  like(pattern: string): Expression { return this.compare("like", pattern); }

  between(low: unknown, high: unknown): Expression {
    const field = this instanceof Column ? this.def : undefined;
    const name = this instanceof Column ? this.name : "";
    const lowBound = field ? bindValue(field, name, low) : { value: low };
    const highBound = field ? bindValue(field, name, high) : { value: high };
    return new Expression(`${this.sql} between ? and ?`, [
      ...this.values,
      lowBound,
      highBound,
    ]);
  }

  inList(items: unknown[]): Expression {
    if (items.length === 0) return new Expression("false");
    const field = this instanceof Column ? this.def : undefined;
    const name = this instanceof Column ? this.name : "";
    const bounds = items.map((item) =>
      field ? bindValue(field, name, item) : { value: item },
    );
    return new Expression(
      `${this.sql} in [${bounds.map(() => "?").join(", ")}]`,
      [...this.values, ...bounds],
    );
  }

  notIn(items: unknown[]): Expression {
    return this.inList(items).not();
  }

  isNull(): Expression { return new Expression(`${this.sql} is null`, [...this.values]); }
  isNotNull(): Expression { return new Expression(`${this.sql} is not null`, [...this.values]); }
  asc(nulls?: "first" | "last"): Order { return new Order(this, false, nulls); }
  desc(nulls?: "first" | "last"): Order { return new Order(this, true, nulls); }
}

export class Column extends Operand {
  readonly name: string;
  readonly def: FieldDef;

  constructor(name: string, def: FieldDef) {
    super();
    this.name = name;
    this.def = def;
  }

  get sql(): string { return quoteIdentifier(this.name); }
  get values(): Bound[] { return []; }

  add(other: unknown): Expression {
    return this.arithmetic("+", other);
  }

  subtract(other: unknown): Expression {
    return this.arithmetic("-", other);
  }

  multiply(other: unknown): Expression {
    return this.arithmetic("*", other);
  }

  divide(other: unknown): Expression {
    return this.arithmetic("/", other);
  }

  private arithmetic(operator: string, other: unknown): Expression {
    if (other instanceof Operand) {
      return new Expression(`${this.sql} ${operator} ${other.sql}`, other.values);
    }
    return new Expression(`${this.sql} ${operator} ?`, [
      bindValue(this.def, this.name, other),
    ]);
  }
}

export class RawColumn extends Operand {
  readonly name: string;
  constructor(name: string) {
    super();
    this.name = name;
  }
  get sql(): string { return quoteIdentifier(this.name); }
  get values(): Bound[] { return []; }
}

export class Expression extends Operand {
  readonly template: string;
  readonly bound: Bound[];

  constructor(template: string, values: Bound[] = []) {
    super();
    this.template = template;
    this.bound = values;
    if ((template.match(/\?/g) ?? []).length !== values.length) {
      throw new Error("the expression placeholders and values disagree");
    }
  }

  get sql(): string { return `(${this.template})`; }
  get values(): Bound[] { return this.bound; }

  and(other: Expression): Expression {
    return new Expression(`(${this.template}) and (${other.template})`, [
      ...this.bound,
      ...other.bound,
    ]);
  }

  or(other: Expression): Expression {
    return new Expression(`(${this.template}) or (${other.template})`, [
      ...this.bound,
      ...other.bound,
    ]);
  }

  not(): Expression {
    return new Expression(`not (${this.template})`, [...this.bound]);
  }
}

export class Order {
  readonly operand: Operand;
  readonly descending: boolean;
  readonly nulls?: "first" | "last";

  constructor(operand: Operand, descending = false, nulls?: "first" | "last") {
    this.operand = operand;
    this.descending = descending;
    this.nulls = nulls;
  }

  clause(): string {
    let text = `${this.operand.sql} ${this.descending ? "desc" : "asc"}`;
    if (this.nulls) text += ` nulls ${this.nulls}`;
    return text;
  }
}

export class Aggregate {
  readonly fn: string;
  readonly operand?: Operand;
  readonly distinct: boolean;
  readonly alias?: string;

  constructor(fn: string, operand?: Operand, distinct = false, alias?: string) {
    this.fn = fn;
    this.operand = operand;
    this.distinct = distinct;
    this.alias = alias;
  }

  as(alias: string): Aggregate {
    return new Aggregate(this.fn, this.operand, this.distinct, alias);
  }

  sql(): string {
    let inner = this.operand ? this.operand.sql : this.fn === "count" ? "*" : "";
    if (this.distinct) {
      if (!this.operand) throw new SonicValueError("count(*) cannot be distinct");
      inner = `distinct ${inner}`;
    }
    let text = `${this.fn}(${inner})`;
    if (this.alias) text += ` as ${quoteIdentifier(this.alias)}`;
    return text;
  }
}

export function count(column?: Operand, distinct = false): Aggregate {
  return new Aggregate("count", column, distinct);
}
export function sum(column: Operand, distinct = false): Aggregate {
  return new Aggregate("sum", column, distinct);
}
export function avg(column: Operand, distinct = false): Aggregate {
  return new Aggregate("avg", column, distinct);
}
export function min(column: Operand): Aggregate {
  return new Aggregate("min", column);
}
export function max(column: Operand): Aggregate {
  return new Aggregate("max", column);
}

function argument(value: unknown): [string, Bound[]] {
  if (value instanceof Column || value instanceof Expression) {
    return [value.sql, value.values];
  }
  return ["?", [{ value }]];
}

export function func(name: string, ...args: unknown[]): Expression {
  const parts: string[] = [];
  const values: Bound[] = [];
  for (const value of args) {
    const [sql, bound] = argument(value);
    parts.push(sql);
    values.push(...bound);
  }
  return new Expression(`${name}(${parts.join(", ")})`, values);
}

export const lower = (value: unknown) => func("lower", value);
export const upper = (value: unknown) => func("upper", value);
export const length = (value: unknown) => func("length", value);
export const abs = (value: unknown) => func("abs", value);
export const round = (value: unknown, digits = 0) => func("round", value, digits);
export const coalesce = (...values: unknown[]) => func("coalesce", ...values);
export const concat = (...values: unknown[]) => func("concat", ...values);
export const contains = (value: unknown, needle: unknown) => func("contains", value, needle);
export const startsWith = (value: unknown, prefix: unknown) => func("starts_with", value, prefix);
export const endsWith = (value: unknown, suffix: unknown) => func("ends_with", value, suffix);
export const now = () => func("now");

export function raw(template: string, ...values: unknown[]): Expression {
  return new Expression(
    template,
    values.map((value) => ({ value })),
  );
}

class Binder {
  readonly parameters: unknown[] = [];

  bind(expression: Expression): string {
    const parts = expression.template.split("?");
    const output: string[] = [parts[0]];
    for (let index = 0; index < expression.bound.length; index += 1) {
      const bound = expression.bound[index];
      this.parameters.push(bound.value);
      const number = this.parameters.length;
      output.push(bound.cast ? `cast($${number} as ${bound.cast})` : `$${number}`);
      output.push(parts[index + 1]);
    }
    return output.join("");
  }

  bindValue(value: unknown, field?: FieldDef, name = ""): string {
    const bound = field ? bindValue(field, name, value) : { value };
    this.parameters.push(bound.value);
    const number = this.parameters.length;
    return bound.cast ? `cast($${number} as ${bound.cast})` : `$${number}`;
  }
}

// ---------------------------------------------------------------------------
// Model
// ---------------------------------------------------------------------------

export interface QueryState {
  where?: Expression;
  orders: Order[];
  limit?: number;
  offset?: number;
  projection?: Column[];
  distinct?: Column[];
  allDistinct: boolean;
  groupBy: Column[];
  aggregates: Aggregate[];
}

export type ModelConstructor<T extends Model = Model> = (new (
  data?: Record<string, unknown>,
) => T) & typeof Model;

export class Model {
  static collection = "";
  static fields: FieldMap = {};
  static indexes: IndexDef[] = [];
  static _database: any = null;

  [key: string]: any;

  __data: Record<string, unknown> = {};
  __dirty: Set<string> = new Set();
  __isNew = true;

  constructor(data: Record<string, unknown> = {}) {
    const model = this.constructor as typeof Model;
    const entries = modelFields(model);
    const names = new Set(entries.map(([name]) => name));
    const fieldByName = Object.fromEntries(entries);
    for (const [name] of entries) {
      Object.defineProperty(this, name, {
        enumerable: true,
        configurable: true,
        get: () => this.__data[name],
        set: (value: unknown) => {
          validateField(name, fieldByName[name], value);
          this.__data[name] = value;
          this.__dirty.add(name);
        },
      });
    }
    for (const [name, value] of Object.entries(data)) {
      if (!names.has(name)) {
        throw new TypeError(`\`${model.name}\` has no field \`${name}\``);
      }
      this[name] = value;
    }
  }

  static bind<T extends typeof Model>(this: T, database: any): T {
    this._database = database;
    return this;
  }

  static db(): any {
    const database = this._database ?? defaultDatabase;
    if (!database) {
      throw new Error(
        "the model is not bound to a database; call database.register(Model)",
      );
    }
    return database;
  }

  static col<T extends typeof Model>(this: T, name: string): Column {
    const fields = fieldMap(this);
    if (!(name in fields)) {
      throw new TypeError(`\`${this.name}\` has no field \`${name}\``);
    }
    return new Column(name, fields[name]);
  }

  static query<T extends Model>(this: ModelConstructor<T>): Query<T> {
    checkModel(this);
    return new Query<T>(this);
  }

  static where<T extends Model>(this: ModelConstructor<T>, expression: Expression): Query<T> {
    return this.query().where(expression);
  }

  static async all<T extends Model>(
    this: ModelConstructor<T>,
    limit?: number,
  ): Promise<T[]> {
    return this.query().all(limit);
  }

  static async first<T extends Model>(
    this: ModelConstructor<T>,
  ): Promise<T | null> {
    return (await this.query().first()) as T | null;
  }

  static async one<T extends Model>(this: ModelConstructor<T>): Promise<T> {
    return (await this.query().one()) as T;
  }

  static async count<T extends Model>(this: ModelConstructor<T>): Promise<number> {
    return this.query().count();
  }

  static async get<T extends Model>(
    this: ModelConstructor<T>,
    primary: Record<string, unknown>,
  ): Promise<T | null> {
    return (await this.query().wherePrimary(primary).first()) as T | null;
  }

  static async require<T extends Model>(
    this: ModelConstructor<T>,
    primary: Record<string, unknown>,
  ): Promise<T> {
    const row = await this.get(primary);
    if (!row) throw new SonicNoResultError("the row does not exist");
    return row;
  }

  static async find<T extends Model>(
    this: ModelConstructor<T>,
    value: unknown,
  ): Promise<T | null> {
    const primary = modelFields(this).filter(([, field]) => field.primary || field.autoIncrement);
    if (primary.length !== 1) {
      throw new Error("the model has a composite primary key; use get()");
    }
    return this.get({ [primary[0][0]]: value });
  }

  static async create<T extends Model>(
    this: ModelConstructor<T>,
    values: Record<string, unknown>,
  ): Promise<T> {
    const rows = await insertRows(this, [values]);
    return rows[0];
  }

  static async bulkCreate<T extends Model>(
    this: ModelConstructor<T>,
    rows: Array<Record<string, unknown>>,
    chunkSize = 500,
  ): Promise<T[]> {
    return insertRows(this, rows, chunkSize);
  }

  static async upsert<T extends Model>(
    this: ModelConstructor<T>,
    values: Record<string, unknown>,
    options: { on?: string[] } = {},
  ): Promise<T> {
    const primary = modelFields(this)
      .filter(([, field]) => field.primary || field.autoIncrement)
      .map(([name]) => name);
    const rows = await upsertRow(this, values, options.on ?? primary);
    return rows[0];
  }

  static fromRow<T extends Model>(this: ModelConstructor<T>, row: unknown[]): T {
    const instance = new this();
    const fields = modelFields(this);
    instance.__data = {};
    instance.__dirty = new Set();
    instance.__isNew = false;
    fields.forEach(([name, field], index) => {
      instance.__data[name] = castFieldValue(field, row[index]);
    });
    return instance;
  }

  primaryKey(): Record<string, unknown> {
    const model = this.constructor as typeof Model;
    const primary = modelFields(model).filter(([, field]) => field.primary || field.autoIncrement);
    return Object.fromEntries(primary.map(([name]) => [name, this.__data[name]]));
  }

  async save<T extends this>(): Promise<T> {
    const model = this.constructor as typeof Model;
    const primary = this.primaryKey();
    if (this.__isNew || Object.values(primary).some((value) => value === null || value === undefined)) {
      const fields = modelFields(model);
      const values = Object.fromEntries(
        fields
          .filter(([name]) => name in this.__data)
          .map(([name]) => [name, this.__data[name]]),
      );
      const rows = await insertRows(model as ModelConstructor<any>, [values]);
      this.__data = rows[0].__data;
      this.__dirty.clear();
      this.__isNew = false;
      return this as T;
    }
    const binder = new Binder();
    if (Object.values(primary).some((value) => value === null || value === undefined)) {
      throw new SonicValueError("the primary key is incomplete");
    }
    const where = Object.entries(primary).map(([name, value]) => {
      const field = fieldMap(model)[name];
      return `${quoteIdentifier(name)} == ${binder.bindValue(value, field, name)}`;
    });
    const assignments = modelFields(model)
      .filter(([name, field]) => !(field.primary || field.autoIncrement) && name in this.__data)
      .map(([name, field]) => {
        const sql = binder.bindValue(this.__data[name], field, name);
        return `${quoteIdentifier(name)}: ${sql}`;
      });
    if (assignments.length === 0) return this as T;
    const returned = modelFields(model).map(([name]) => quoteIdentifier(name)).join(", ");
    const result = await model.db().execute(
      `${quoteIdentifier(model.collection)} | where ${where.join(" and ")}` +
        ` | set { ${assignments.join(", ")} } | returning ${returned}`,
      binder.parameters,
    );
    const fresh = Model.fromRow.call(model as ModelConstructor<any>, result.rows[0]);
    this.__data = fresh.__data;
    this.__dirty.clear();
    this.__isNew = false;
    return this as T;
  }

  async delete(): Promise<number> {
    const model = this.constructor as typeof Model;
    const binder = new Binder();
    const primary = this.primaryKey();
    if (Object.values(primary).some((value) => value === null || value === undefined)) {
      throw new SonicValueError("the primary key is incomplete");
    }
    const where = Object.entries(primary).map(([name, value]) => {
      const field = fieldMap(model)[name];
      return `${quoteIdentifier(name)} == ${binder.bindValue(value, field, name)}`;
    });
    const result = await model.db().execute(
      `${quoteIdentifier(model.collection)} | where ${where.join(" and ")} | delete`,
      binder.parameters,
    );
    this.__isNew = true;
    return result.affected;
  }

  async refresh<T extends this>(): Promise<T> {
    const model = this.constructor as typeof Model;
    const fresh = await Model.get.call(
      model as ModelConstructor<any>,
      this.primaryKey(),
    );
    if (!fresh) throw new SonicNoResultError("the row does not exist");
    this.__data = fresh.__data;
    this.__dirty.clear();
    this.__isNew = false;
    return this as T;
  }

  toJSON(): Record<string, unknown> {
    return { ...this.__data };
  }
}

async function insertRows<T extends Model>(
  model: ModelConstructor<T>,
  rows: Array<Record<string, unknown>>,
  chunkSize = 500,
): Promise<T[]> {
  checkModel(model);
  if (rows.length === 0) return [];
  for (const row of rows) {
    for (const [name, value] of Object.entries(row)) {
      const field = fieldMap(model)[name];
      if (!field) {
        throw new TypeError(`\`${model.name}\` has no field \`${name}\``);
      }
      validateField(name, field, value);
    }
  }
  const fields = modelFields(model);
  const returned = fields.map(([name]) => quoteIdentifier(name)).join(", ");
  const created: T[] = [];
  for (let start = 0; start < rows.length; start += chunkSize) {
    const chunk = rows.slice(start, start + chunkSize);
    const binder = new Binder();
    const documents = chunk.map((row) => {
      const parts: string[] = [];
      for (const [name, field] of fields) {
        if (!(name in row)) continue;
        const value = row[name];
        if ((value === null || value === undefined) && field.autoIncrement) continue;
        parts.push(`${quoteIdentifier(name)}: ${binder.bindValue(value, field, name)}`);
      }
      return `{${parts.join(", ")}}`;
    });
    const body = documents.length === 1 ? documents[0] : `[${documents.join(", ")}]`;
    const result = await model.db().execute(
      `${quoteIdentifier(model.collection)} | insert ${body} | returning ${returned}`,
      binder.parameters,
    );
    for (const row of result.rows) {
      created.push(Model.fromRow.call(model, row) as T);
    }
  }
  return created;
}

async function upsertRow<T extends Model>(
  model: ModelConstructor<T>,
  values: Record<string, unknown>,
  on: string[],
): Promise<T[]> {
  if (on.length === 0) throw new Error("upsert needs the key fields");
  const binder = new Binder();
  const parts: string[] = [];
  for (const [name, value] of Object.entries(values)) {
    const field = fieldMap(model)[name];
    if (!field) {
      throw new TypeError(`\`${model.name}\` has no field \`${name}\``);
    }
    validateField(name, field, value);
    parts.push(`${quoteIdentifier(name)}: ${binder.bindValue(value, field, name)}`);
  }
  const returned = modelFields(model).map(([name]) => quoteIdentifier(name)).join(", ");
  const result = await model.db().execute(
    `${quoteIdentifier(model.collection)} | upsert on ${on
      .map(quoteIdentifier)
      .join(", ")} { ${parts.join(", ")} } | returning ${returned}`,
    binder.parameters,
  );
  return result.rows.map((row: unknown[]) => Model.fromRow.call(model, row) as T);
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------

export class Query<T extends Model = Model> {
  readonly model: ModelConstructor<T>;
  private readonly state: QueryState;

  constructor(model: ModelConstructor<T>, state?: QueryState) {
    this.model = model;
    const base: QueryState =
      state ?? { orders: [], allDistinct: false, groupBy: [], aggregates: [] };
    this.state = {
      ...base,
      orders: [...base.orders],
      groupBy: [...base.groupBy],
      aggregates: [...base.aggregates],
      projection: base.projection ? [...base.projection] : undefined,
      distinct: base.distinct ? [...base.distinct] : undefined,
    };
  }

  private clone(changes: Partial<QueryState>): Query<T> {
    return new Query<T>(this.model, { ...this.state, ...changes });
  }

  where(...expressions: Expression[]): Query<T> {
    if (expressions.length === 0) throw new Error("where needs at least one expression");
    let combined = expressions[0];
    for (const expression of expressions.slice(1)) combined = combined.and(expression);
    if (this.state.where) combined = this.state.where.and(combined);
    return this.clone({ where: combined });
  }

  wherePrimary(values: Record<string, unknown>): Query<T> {
    const required = modelFields(this.model)
      .filter(([, field]) => field.primary || field.autoIncrement)
      .map(([name]) => name)
      .sort();
    const supplied = Object.keys(values).sort();
    if (required.join("\u0000") !== supplied.join("\u0000")) {
      throw new Error(`the primary key of \`${this.model.name}\` is ${required.join(", ")}`);
    }
    let expression: Expression | undefined;
    for (const [name, value] of Object.entries(values)) {
      const fields = fieldMap(this.model);
      if (!(name in fields)) throw new TypeError(`\`${this.model.name}\` has no field \`${name}\``);
      const piece = new Column(name, fields[name]).eq(value);
      expression = expression ? expression.and(piece) : piece;
    }
    if (!expression) throw new Error("a primary key is empty");
    return this.clone({ where: expression });
  }

  orderBy(...orders: Array<Order | Column | string>): Query<T> {
    return this.clone({ orders: orders.map((order) => this.resolveOrder(order)) });
  }

  private resolveOrder(value: Order | Column | string): Order {
    if (value instanceof Order) return value;
    if (value instanceof Column) return value.asc();
    const descending = value.startsWith("-");
    const name = descending ? value.slice(1) : value;
    const fields = fieldMap(this.model);
    const operand = name in fields ? new Column(name, fields[name]) : new RawColumn(name);
    return new Order(operand, descending);
  }

  limit(value: number): Query<T> {
    return this.clone({ limit: nonNegative(value, "limit") });
  }

  offset(value: number): Query<T> {
    return this.clone({ offset: nonNegative(value, "offset") });
  }

  select(...columns: Array<Column | string>): Query<T> {
    return this.clone({ projection: columns.map((column) => this.column(column)) });
  }

  distinct(...columns: Array<Column | string>): Query<T> {
    if (columns.length === 0) return this.clone({ allDistinct: true, distinct: undefined });
    return this.clone({
      distinct: columns.map((column) => this.column(column)),
      allDistinct: false,
    });
  }

  groupBy(...columns: Array<Column | string>): Query<T> {
    return this.clone({ groupBy: columns.map((column) => this.column(column)) });
  }

  aggregate(...aggregates: Aggregate[]): Query<T> {
    return this.clone({ aggregates });
  }

  private column(value: Column | string): Column {
    if (value instanceof Column) return value;
    const fields = fieldMap(this.model);
    if (!(value in fields)) throw new TypeError(`\`${this.model.name}\` has no field \`${value}\``);
    return new Column(value, fields[value]);
  }

  private get projected(): boolean {
    return Boolean(this.state.projection || this.state.groupBy.length || this.state.aggregates.length);
  }

  async rows(): Promise<Array<Record<string, unknown>>> {
    const [sql, parameters] = this.buildRead();
    return (await this.model.db().execute(sql, parameters)).dicts;
  }

  async all(limit?: number): Promise<T[]> {
    if (this.projected) {
      throw new TypeError("a projected or aggregated query returns dictionaries; call rows()");
    }
    const query = limit === undefined ? this : this.limit(limit);
    const [sql, parameters] = query.buildRead();
    const result = await this.model.db().execute(sql, parameters);
    return result.rows.map(
      (row: unknown[]) => Model.fromRow.call(this.model, row) as T,
    );
  }

  async first(): Promise<T | Record<string, unknown> | null> {
    if (this.projected) {
      const rows = await this.limit(1).rows();
      return rows[0] ?? null;
    }
    const rows = await this.limit(1).all();
    return rows[0] ?? null;
  }

  async one(): Promise<T | Record<string, unknown>> {
    if (this.projected) {
      const rows = await this.limit(2).rows();
      if (rows.length === 0) throw new SonicNoResultError("the query returned no row");
      if (rows.length > 1) throw new SonicMultipleResultsError("the query returned more than one row");
      return rows[0];
    }
    const rows = await this.limit(2).all();
    if (rows.length === 0) throw new SonicNoResultError("the query returned no row");
    if (rows.length > 1) throw new SonicMultipleResultsError("the query returned more than one row");
    return rows[0];
  }

  async scalar(): Promise<unknown> {
    const rows = await this.rows();
    if (rows.length === 0) throw new SonicNoResultError("the query returned no row");
    const values = Object.values(rows[0]);
    if (values.length !== 1) throw new SonicValueError("a scalar query returns one column");
    return values[0];
  }

  async count(): Promise<number> {
    if (this.projected) return (await this.rows()).length;
    const binder = new Binder();
    const sql = this.prefix(binder) + " | count";
    return Number((await this.model.db().execute(sql, binder.parameters)).scalar());
  }

  async exists(): Promise<boolean> {
    if (this.projected) return (await this.limit(1).rows()).length > 0;
    return (await this.limit(1).count()) > 0;
  }

  async explain(analyze = false): Promise<string[]> {
    const [sql, parameters] = this.buildRead();
    const result = await this.model.db().execute(`${analyze ? "explain analyze " : "explain "}${sql}`, parameters);
    return result.rows.map((row: unknown[]) => String(row[0]));
  }

  async *iterate(batchSize = 1000): AsyncGenerator<T> {
    if (batchSize < 1) throw new Error("batchSize is at least one");
    let base: Query<T> = this;
    if (base.state.orders.length === 0) {
      const primary = modelFields(this.model)
        .filter(([, field]) => field.primary || field.autoIncrement)
        .map(([name, field]) => new Column(name, field));
      base = base.orderBy(...primary);
    }
    let offset = 0;
    for (;;) {
      const page = await base.offset(offset).limit(batchSize).all();
      if (page.length === 0) return;
      yield* page;
      if (page.length < batchSize) return;
      offset += page.length;
    }
  }

  async update(values: Record<string, unknown>): Promise<number> {
    if (this.projected) throw new TypeError("update cannot be combined with a projection");
    if (Object.keys(values).length === 0) throw new Error("update needs at least one field");
    const binder = new Binder();
    const assignments: string[] = [];
    for (const [name, value] of Object.entries(values)) {
      const field = fieldMap(this.model)[name];
      if (!field) throw new TypeError(`\`${this.model.name}\` has no field \`${name}\``);
      const sql =
        value instanceof Column || value instanceof Expression
          ? value instanceof Column
            ? value.sql
            : binder.bind(value)
          : binder.bindValue(value, field, name);
      assignments.push(`${quoteIdentifier(name)}: ${sql}`);
    }
    const sql = this.prefix(binder) + ` | set { ${assignments.join(", ")} }`;
    return (await this.model.db().execute(sql, binder.parameters)).affected;
  }

  async delete(): Promise<number> {
    if (this.projected) throw new TypeError("delete cannot be combined with a projection");
    const binder = new Binder();
    const sql = this.prefix(binder) + " | delete";
    return (await this.model.db().execute(sql, binder.parameters)).affected;
  }

  insert(...rows: Array<Record<string, unknown>>): Promise<T[]> {
    return insertRows(this.model, rows);
  }

  async upsert(values: Record<string, unknown>, on: string[]): Promise<T[]> {
    return upsertRow(this.model, values, on);
  }

  private prefix(binder: Binder): string {
    let sql = quoteIdentifier(this.model.collection);
    if (this.state.where) sql += " | where " + binder.bind(this.state.where);
    if (this.state.orders.length > 0) {
      sql += " | sort " + this.state.orders.map((order) => order.clause()).join(", ");
    }
    if (this.state.offset !== undefined) sql += ` | skip ${this.state.offset}`;
    if (this.state.limit !== undefined) sql += ` | take ${this.state.limit}`;
    return sql;
  }

  buildRead(): [string, unknown[]] {
    if (this.state.aggregates.length > 0 && (this.state.distinct || this.state.allDistinct)) {
      throw new TypeError("distinct cannot be combined with aggregate");
    }
    if (this.state.projection && (this.state.aggregates.length || this.state.groupBy.length)) {
      throw new TypeError("select cannot be combined with groupBy or aggregate");
    }
    const binder = new Binder();
    let sql = quoteIdentifier(this.model.collection);
    if (this.state.where) sql += " | where " + binder.bind(this.state.where);
    if (this.state.groupBy.length > 0) {
      sql += " | group by " + this.state.groupBy.map((column) => column.sql).join(", ");
    }
    if (this.state.aggregates.length > 0) {
      sql += " | agg " + this.state.aggregates.map((item) => item.sql()).join(", ");
    }
    const projection = this.projection();
    if (this.state.allDistinct) {
      sql += projection
        ? " | distinct " + projection.map((column) => column.sql).join(", ")
        : " | distinct";
    } else if (this.state.distinct) {
      sql += " | distinct " + this.state.distinct.map((column) => column.sql).join(", ");
    } else if (projection) {
      sql += " | pick " + projection.map((column) => column.sql).join(", ");
    }
    if (this.state.orders.length > 0) {
      sql += " | sort " + this.state.orders.map((order) => order.clause()).join(", ");
    }
    if (this.state.offset !== undefined) sql += ` | skip ${this.state.offset}`;
    if (this.state.limit !== undefined) sql += ` | take ${this.state.limit}`;
    return [sql, binder.parameters];
  }

  private projection(): Column[] | undefined {
    if (this.state.projection) return this.state.projection;
    if (this.state.aggregates.length > 0 || this.state.groupBy.length > 0) return undefined;
    return modelFields(this.model).map(([name, field]) => new Column(name, field));
  }
}

function nonNegative(value: number, what: string): number {
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${what} is a non-negative integer`);
  }
  return value;
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

export const SCHEMA_COLLECTION = "_sonic_orm_schema";
export const MIGRATIONS_COLLECTION = "_sonic_orm_migrations";

const SCHEMA_DDL =
  `create collection if not exists ${quoteIdentifier(SCHEMA_COLLECTION)} {` +
  ` model: string(255) primary, revision: u64 not_null,` +
  ` definition: json not_null, updated: timestamp not_null }`;

const MIGRATIONS_DDL =
  `create collection if not exists ${quoteIdentifier(MIGRATIONS_COLLECTION)} {` +
  ` migration: string(255) primary, checksum: string(64) not_null,` +
  ` applied: timestamp not_null }`;

export class SchemaManager {
  private readonly database: Database;
  private metadataReady = false;

  constructor(database: Database) {
    this.database = database;
  }

  async ensureMetadata(): Promise<void> {
    if (this.metadataReady) return;
    await this.database.execute(SCHEMA_DDL);
    this.metadataReady = true;
  }

  async ensureMigrations(): Promise<void> {
    await this.database.execute(MIGRATIONS_DDL);
  }

  private async record(model: typeof Model): Promise<Record<string, unknown> | null> {
    return (
      await this.database.execute(
        `${quoteIdentifier(SCHEMA_COLLECTION)} | get model=$1 | pick revision, definition`,
        [model.collection],
      )
    ).first();
  }

  private async store(model: typeof Model, definition: Record<string, unknown>): Promise<void> {
    const record = await this.record(model);
    const revision = record ? Number(record.revision) + 1 : 1;
    await this.database.execute(
      `${quoteIdentifier(SCHEMA_COLLECTION)} | upsert on model` +
        ` { model: $1, revision: $2, definition: $3, updated: $4 }`,
      [model.collection, revision, definition, new Date()],
    );
  }

  async createAll(models: Array<typeof Model>): Promise<SchemaChange[]> {
    await this.ensureMetadata();
    const applied: SchemaChange[] = [];
    for (const model of models) {
      for (const change of createStatements(model)) {
        try {
          await this.database.execute(change.statement);
        } catch (error) {
          if (
            change.action === "create index" &&
            error instanceof SonicQueryError &&
            error.message.toLowerCase().includes("exist")
          ) {
            continue;
          }
          throw error;
        }
        applied.push(change);
      }
      if ((await this.record(model)) === null) {
        await this.store(model, modelDefinition(model));
      }
      model.bind(this.database);
    }
    return applied;
  }

  async sync(
    models: Array<typeof Model>,
    options: { allowDestructive?: boolean } = {},
  ): Promise<SchemaChange[]> {
    await this.ensureMetadata();
    const safe: SchemaChange[] = [];
    const destructive: SchemaChange[] = [];
    const definitions = new Map<string, Record<string, unknown>>();
    for (const model of models) {
      const desired = modelDefinition(model);
      definitions.set(model.collection, desired);
      const record = await this.record(model);
      if (!record) {
        safe.push(...createStatements(model));
        continue;
      }
      const [changes, losses] = diff(model, (record.definition ?? {}) as Record<string, unknown>, desired);
      safe.push(...changes);
      destructive.push(...losses);
    }
    if (destructive.length > 0 && !options.allowDestructive) {
      throw new SonicSchemaError(
        "the schema needs destructive changes; pass allowDestructive: true after " +
          "taking a backup:\n" +
          destructive.map((change) => `  ${change.model}: ${change.action}: ${change.statement}`).join("\n"),
      );
    }
    const applied: SchemaChange[] = [];
    for (const change of [...destructive, ...safe]) {
      try {
        await this.database.execute(change.statement);
      } catch (error) {
        if (
          change.action === "create index" &&
          error instanceof SonicQueryError &&
          error.message.toLowerCase().includes("exist")
        ) {
          continue;
        }
        throw error;
      }
      applied.push(change);
    }
    for (const model of models) {
      await this.store(model, definitions.get(model.collection)!);
      model.bind(this.database);
    }
    return applied;
  }

  async dropAll(models: Array<typeof Model>, ifExists = true): Promise<SchemaChange[]> {
    await this.ensureMetadata();
    const applied: SchemaChange[] = [];
    for (const model of models) {
      const statement = `drop collection ${ifExists ? "if exists " : ""}${quoteIdentifier(model.collection)}`;
      await this.database.execute(statement);
      await this.database.execute(
        `${quoteIdentifier(SCHEMA_COLLECTION)} | get model=$1 | delete`,
        [model.collection],
      );
      applied.push({ model: model.collection, action: "drop collection", statement });
    }
    return applied;
  }
}

function diff(
  model: typeof Model,
  existing: Record<string, unknown>,
  desired: Record<string, unknown>,
): [SchemaChange[], SchemaChange[]] {
  const collection = model.collection;
  const safe: SchemaChange[] = [];
  const destructive: SchemaChange[] = [];
  if ((existing.layout ?? "row") !== (desired.layout ?? "row")) {
    throw new SonicSchemaError(
      `\`${collection}\` cannot change its storage layout; create a new collection and copy`,
    );
  }
  const existingFields = Object.fromEntries(
    ((existing.fields as Array<Record<string, unknown>>) ?? []).map((item) => [String(item.name), item]),
  );
  const desiredFields = Object.fromEntries(
    ((desired.fields as Array<Record<string, unknown>>) ?? []).map((item) => [String(item.name), item]),
  );
  const primaryOf = (fields: Record<string, Record<string, unknown>>) =>
    Object.entries(fields)
      .filter(([, item]) => item.primary)
      .map(([name]) => name)
      .sort();
  if (JSON.stringify(primaryOf(existingFields)) !== JSON.stringify(primaryOf(desiredFields))) {
    throw new SonicSchemaError("the primary key is fixed when the collection is created");
  }
  const existingIndexes = Object.fromEntries(
    ((existing.indexes as Array<Record<string, unknown>>) ?? []).map((item) => [String(item.name), item]),
  );
  const desiredIndexes = Object.fromEntries(
    ((desired.indexes as Array<Record<string, unknown>>) ?? []).map((item) => [String(item.name), item]),
  );
  const changed = Object.keys(desiredFields).filter(
    (name) =>
      name in existingFields &&
      canonical(existingFields[name]) !== canonical(desiredFields[name]),
  );
  const removed = Object.keys(existingFields).filter((name) => !(name in desiredFields));
  const rebuilt = new Set([...changed, ...removed]);
  if (rebuilt.has(primaryOf(desiredFields)[0])) {
    throw new SonicSchemaError("a primary-key field cannot be dropped or changed");
  }
  const dropped = new Set<string>();
  for (const [name, index] of Object.entries(existingIndexes)) {
    const fields = (index.fields as string[]) ?? [];
    if (
      !(name in desiredIndexes) ||
      fields.some((field) => rebuilt.has(field)) ||
      canonical(index) !== canonical(desiredIndexes[name])
    ) {
      dropped.add(name);
      destructive.push({
        model: collection,
        action: "drop index",
        statement: `drop index ${quoteIdentifier(name)} on ${quoteIdentifier(collection)}`,
      });
    }
  }
  for (const [name] of modelFields(model)) {
    if (name in existingFields) continue;
    const field = fieldMap(model)[name];
    if (!field) continue;
    if (!nullableOf(field) && field.default === undefined && !field.autoIncrement) {
      throw new SonicSchemaError(
        `\`${collection}.${name}\` is not nullable, so adding it needs a default`,
      );
    }
    safe.push({
      model: collection,
      action: "add field",
      statement: `alter collection ${quoteIdentifier(collection)} { add ${fieldDdl(name, field, { includeUnique: false })} }`,
    });
  }
  for (const name of removed) {
    destructive.push({
      model: collection,
      action: "drop field",
      statement: `alter collection ${quoteIdentifier(collection)} { drop ${quoteIdentifier(name)} }`,
    });
  }
  for (const name of changed) {
    const field = fieldMap(model)[name];
    destructive.push({
      model: collection,
      action: "drop changed field (data is lost)",
      statement: `alter collection ${quoteIdentifier(collection)} { drop ${quoteIdentifier(name)} }`,
    });
    destructive.push({
      model: collection,
      action: "recreate changed field",
      statement: `alter collection ${quoteIdentifier(collection)} { add ${fieldDdl(name, field, { includeUnique: false })} }`,
    });
  }
  for (const [name] of Object.entries(desiredIndexes)) {
    if (!(name in existingIndexes) || dropped.has(name)) {
      const index = modelIndexes(model).find((item) => item.name === name)!;
      safe.push({
        model: collection,
        action: "create index",
        statement: indexDdl(index, collection),
      });
    }
  }
  return [safe, destructive];
}

// ---------------------------------------------------------------------------
// Database and migrations
// ---------------------------------------------------------------------------

let defaultDatabase: Database | null = null;

export class Database {
  private client?: Client;
  private pool?: Pool;
  private readonly owned: boolean;
  private schema: SchemaManager;
  private modelsList: Array<typeof Model> = [];

  constructor(
    target: Client | Pool | ConnectionOptions | string | undefined = undefined,
    options: { models?: Array<typeof Model>; maxIdle?: number; maxSize?: number; setDefault?: boolean } = {},
  ) {
    if (target instanceof Client) {
      this.client = target;
      this.owned = false;
    } else if (target instanceof Pool) {
      this.pool = target;
      this.owned = false;
    } else {
      this.pool = new Pool(target ?? {}, {
        maxIdle: options.maxIdle,
        maxSize: options.maxSize,
      });
      this.owned = true;
    }
    this.schema = new SchemaManager(this);
    for (const model of options.models ?? []) this.register(model);
    if (options.setDefault !== false) defaultDatabase = this;
  }

  static connect(
    target?: string | ConnectionOptions,
    options: { models?: Array<typeof Model>; maxIdle?: number; maxSize?: number; setDefault?: boolean } = {},
  ): Database {
    return new Database(target, options);
  }

  async execute(sql: string, parameters: unknown[] = []): Promise<Result> {
    if (this.client) return this.client.execute(sql, parameters);
    if (!this.pool) throw new Error("the database is closed");
    return this.pool.withClient((client) => client.execute(sql, parameters));
  }

  async ping(): Promise<void> {
    if (this.client) return this.client.ping();
    if (!this.pool) throw new Error("the database is closed");
    return this.pool.withClient((client) => client.ping());
  }

  register(...models: Array<typeof Model>): this {
    for (const model of models) {
      model.bind(this);
      if (!this.modelsList.includes(model)) this.modelsList.push(model);
    }
    return this;
  }

  models(models?: Array<typeof Model>): Array<typeof Model> {
    if (models) return models;
    if (this.modelsList.length > 0) return [...this.modelsList];
    return [];
  }

  createAll(models?: Array<typeof Model>): Promise<SchemaChange[]> {
    return this.schema.createAll(this.models(models));
  }

  sync(
    models?: Array<typeof Model>,
    options: { allowDestructive?: boolean } = {},
  ): Promise<SchemaChange[]> {
    return this.schema.sync(this.models(models), options);
  }

  dropAll(models?: Array<typeof Model>, ifExists = true): Promise<SchemaChange[]> {
    return this.schema.dropAll(this.models(models), ifExists);
  }

  migrator(): Migrator {
    return new Migrator(this);
  }

  migrate(migrations: Migration[], target?: string): Promise<string[]> {
    return this.migrator().up(migrations, target);
  }

  rollback(migrations: Migration[], steps = 1): Promise<string[]> {
    return this.migrator().down(migrations, steps);
  }

  transaction(): never {
    throw new SonicUnsupportedError(
      "SonicWire has no transaction messages yet; BEGIN/COMMIT/ROLLBACK are refused by the engine",
    );
  }

  async close(): Promise<void> {
    if (this.owned) {
      if (this.pool) await this.pool.close();
      if (this.client) await this.client.close();
    }
    this.client = undefined;
    this.pool = undefined;
  }
}

export class Migration {
  readonly id: string;
  readonly up: string[];
  readonly down: string[];

  constructor(id: string, up: string[], down: string[] = []) {
    this.id = id;
    this.up = [...up];
    this.down = [...down];
  }

  get checksum(): string {
    return createHash("sha256")
      .update(`${this.up.join("\n;\n")}\n-- down --\n${this.down.join("\n;\n")}`)
      .digest("hex");
  }
}

export class Migrator {
  private readonly database: Database;
  private readonly schema: SchemaManager;

  constructor(database: Database) {
    this.database = database;
    this.schema = new SchemaManager(database);
  }

  async applied(): Promise<Record<string, string>> {
    await this.schema.ensureMigrations();
    const rows = (
      await this.database.execute(
        `${quoteIdentifier(MIGRATIONS_COLLECTION)} | sort migration | pick migration, checksum`,
      )
    ).dicts;
    return Object.fromEntries(rows.map((row) => [String(row.migration), String(row.checksum)]));
  }

  async status(migrations: Migration[]): Promise<Array<[string, boolean]>> {
    const applied = await this.applied();
    return migrations.map((migration) => [migration.id, migration.id in applied]);
  }

  async up(migrations: Migration[], target?: string): Promise<string[]> {
    checkDuplicateMigrations(migrations);
    const applied = await this.applied();
    const ran: string[] = [];
    for (const migration of migrations) {
      if (migration.id in applied) {
        if (applied[migration.id] !== migration.checksum) {
          throw new SonicSchemaError(`migration \`${migration.id}\` changed after it ran`);
        }
        continue;
      }
      if (migration.up.length === 0) {
        throw new SonicSchemaError(`migration \`${migration.id}\` has no statements`);
      }
      for (const statement of migration.up) await this.database.execute(statement);
      await this.database.execute(
        `${quoteIdentifier(MIGRATIONS_COLLECTION)} | insert` +
          ` { migration: $1, checksum: $2, applied: $3 }`,
        [migration.id, migration.checksum, new Date()],
      );
      ran.push(migration.id);
      if (target === migration.id) break;
    }
    return ran;
  }

  async down(migrations: Migration[], steps = 1): Promise<string[]> {
    if (steps < 1) throw new Error("steps is at least one");
    checkDuplicateMigrations(migrations);
    const applied = await this.applied();
    const reversible = migrations.filter((migration) => migration.id in applied);
    const ran: string[] = [];
    for (const migration of reversible.slice(-steps).reverse()) {
      if (migration.down.length === 0) {
        throw new SonicSchemaError(`migration \`${migration.id}\` has no rollback`);
      }
      for (const statement of migration.down) await this.database.execute(statement);
      await this.database.execute(
        `${quoteIdentifier(MIGRATIONS_COLLECTION)} | get migration=$1 | delete`,
        [migration.id],
      );
      ran.push(migration.id);
    }
    return ran;
  }
}

function canonical(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(canonical).join(",")}]`;
  }
  if (value !== null && typeof value === "object") {
    return `{${Object.keys(value as Record<string, unknown>)
      .sort()
      .map(
        (key) =>
          `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`,
      )
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

function checkDuplicateMigrations(migrations: Migration[]): void {
  const seen = new Set<string>();
  for (const migration of migrations) {
    if (seen.has(migration.id)) {
      throw new SonicSchemaError(`migration \`${migration.id}\` is declared twice`);
    }
    seen.add(migration.id);
  }
}

export { Decimal, DecimalParam, GeoPoint, VectorValue, EnumName };
