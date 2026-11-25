/** The SpydWire client, result, and pool. */

import net from "node:net";
import tls from "node:tls";
import { readFileSync } from "node:fs";

import { ScramClient } from "./auth.ts";
import {
  classifyError,
  SpydAuthenticationError,
  SpydConnectionError,
  SpydProtocolError,
  SpydTimeoutError,
  SpydValueError,
  SpydError,
  SpydMultipleResultsError,
  SpydNoResultError,
} from "./errors.ts";
import {
  DEFAULT_MAX_FRAME_BYTES,
  FrameReader,
  writeBinaryMessage,
} from "./protocol.ts";
import type { BinaryRequest } from "./binary.ts";
import {
  decodeRow,
  decodeValue,
  parseType,
} from "./value.ts";
import type { ColumnType } from "./value.ts";

export const DEFAULT_PORT = 5433;

export interface ConnectionOptions {
  host?: string;
  port?: number;
  token?: string;
  tokenEnv?: string;
  user?: string;
  password?: string;
  passwordEnv?: string;
  ca?: string;
  serverName?: string;
  clientCert?: string;
  clientKey?: string;
  tls?: boolean;
  rejectUnauthorized?: boolean;
  timeoutMs?: number;
  connectTimeoutMs?: number;
  maxFrameBytes?: number;
}

export interface ResolvedOptions {
  host: string;
  port: number;
  token?: string;
  user?: string;
  password?: string;
  ca?: string;
  serverName?: string;
  clientCert?: string;
  clientKey?: string;
  useTls: boolean;
  rejectUnauthorized: boolean;
  timeoutMs: number;
  connectTimeoutMs: number;
  maxFrameBytes: number;
}

export function parseConnectionString(url: string): ConnectionOptions {
  const parsed = new URL(url);
  if (parsed.protocol !== "spydwire:" && parsed.protocol !== "spyddb:") {
    throw new Error("a SpydWire URL must start with spydwire:// or spyddb://");
  }
  const options: ConnectionOptions = {
    host: parsed.hostname.replace(/^\[|\]$/g, ""),
    port: parsed.port ? Number(parsed.port) : DEFAULT_PORT,
  };
  const known = new Set([
    "token",
    "token_env",
    "user",
    "password",
    "password_env",
    "ca",
    "server_name",
    "client_cert",
    "client_key",
    "tls",
    "timeout",
    "connect_timeout",
  ]);
  for (const key of parsed.searchParams.keys()) {
    if (!known.has(key)) throw new Error(`unknown connection parameter \`${key}\``);
  }
  const params = parsed.searchParams;
  options.token = params.get("token") ?? undefined;
  options.tokenEnv = params.get("token_env") ?? undefined;
  options.user = params.get("user") ?? undefined;
  options.password = params.get("password") ?? undefined;
  options.passwordEnv = params.get("password_env") ?? undefined;
  options.ca = params.get("ca") ?? undefined;
  options.serverName = params.get("server_name") ?? undefined;
  options.clientCert = params.get("client_cert") ?? undefined;
  options.clientKey = params.get("client_key") ?? undefined;
  if (params.has("tls")) {
    options.tls = ["1", "true", "yes", "require"].includes(
      (params.get("tls") ?? "").toLowerCase(),
    );
  }
  if (params.has("timeout")) options.timeoutMs = Number(params.get("timeout")) * 1000;
  if (params.has("connect_timeout")) {
    options.connectTimeoutMs = Number(params.get("connect_timeout")) * 1000;
  }
  return options;
}

export function resolveOptions(options: ConnectionOptions): ResolvedOptions {
  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? DEFAULT_PORT;
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`\`${port}\` is not a port`);
  }
  if (options.token !== undefined && options.tokenEnv !== undefined) {
    throw new Error("give `token` or `tokenEnv`, not both");
  }
  if (options.password !== undefined && options.passwordEnv !== undefined) {
    throw new Error("give `password` or `passwordEnv`, not both");
  }
  const token =
    options.token ??
    (options.tokenEnv ? process.env[options.tokenEnv] : undefined);
  const password =
    options.password ??
    (options.passwordEnv ? process.env[options.passwordEnv] : undefined);
  if (token !== undefined && options.user !== undefined) {
    throw new Error("give a token or a user/password, not both");
  }
  if (token === undefined && options.user === undefined) {
    throw new Error("a connection needs a token or a SCRAM user");
  }
  if (options.user !== undefined && password === undefined) {
    throw new Error("SCRAM authentication needs a password");
  }
  if (options.clientKey !== undefined && options.clientCert === undefined) {
    throw new Error("a client key needs a client certificate");
  }
  const useTls =
    options.tls ?? (options.ca !== undefined || options.clientCert !== undefined);
  const serverName =
    options.serverName ??
    (useTls && net.isIP(host) === 0 ? host : undefined);
  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES;
  if (maxFrameBytes < 1024) throw new Error("maxFrameBytes is too small");
  return {
    host,
    port,
    token,
    user: options.user,
    password,
    ca: options.ca,
    serverName,
    clientCert: options.clientCert,
    clientKey: options.clientKey,
    useTls,
    rejectUnauthorized: options.rejectUnauthorized ?? true,
    timeoutMs: options.timeoutMs ?? 30_000,
    connectTimeoutMs: options.connectTimeoutMs ?? 10_000,
    maxFrameBytes,
  };
}

export interface Column {
  name: string;
  dataType: string;
  type: ColumnType;
}

export class Result {
  readonly columns: Column[];
  readonly rows: unknown[][];
  readonly affected: number;
  readonly message: string | null;
  readonly queryId?: number;

  constructor(
    columns: Column[],
    rows: unknown[][],
    affected = 0,
    message: string | null = null,
    queryId?: number,
  ) {
    this.columns = columns;
    this.rows = rows;
    this.affected = affected;
    this.message = message;
    this.queryId = queryId;
  }

  get columnNames(): string[] {
    return this.columns.map((column) => column.name);
  }

  get dicts(): Array<Record<string, unknown>> {
    return this.rows.map((row) =>
      Object.fromEntries(this.columnNames.map((name, index) => [name, row[index]])),
    );
  }

  first(): Record<string, unknown> | null {
    return this.dicts[0] ?? null;
  }

  one(): Record<string, unknown> {
    const rows = this.dicts;
    if (rows.length === 0) throw new SpydNoResultError("the statement returned no row");
    if (rows.length > 1) {
      throw new SpydMultipleResultsError(
        `the statement returned ${rows.length} rows; exactly one was expected`,
      );
    }
    return rows[0];
  }

  scalar(): unknown {
    const row = this.one();
    const values = Object.values(row);
    if (values.length !== 1) {
      throw new SpydValueError("the statement returned more than one column");
    }
    return values[0];
  }

  get length(): number {
    return this.rows.length;
  }

  [Symbol.iterator](): Iterator<Record<string, unknown>> {
    return this.dicts[Symbol.iterator]();
  }
}

export interface PreparedStatement {
  id: bigint;
  readOnly: boolean;
  columns: Column[];
  sql: string;
}

export class Client {
  readonly options: ResolvedOptions;
  private socket: net.Socket | null = null;
  private reader: FrameReader | null = null;
  private chain: Promise<unknown> = Promise.resolve();
  private nextId = 0;
  private _closed = false;

  private constructor(options: ResolvedOptions) {
    this.options = options;
  }

  static async connect(
    target?: string | ConnectionOptions,
    overrides: ConnectionOptions = {},
  ): Promise<Client> {
    let options: ConnectionOptions;
    if (typeof target === "string") options = { ...parseConnectionString(target), ...overrides };
    else options = { ...(target ?? {}), ...overrides };
    const client = new Client(resolveOptions(options));
    await client.open();
    return client;
  }

  private async open(): Promise<void> {
    try {
      this.socket = await connectSocket(this.options);
      this.socket.setTimeout(0);
      this.socket.setNoDelay(true);
      this.reader = new FrameReader(this.socket);
      await this.authenticate();
    } catch (error) {
      this.destroy();
      throw error;
    }
  }

  private async authenticate(): Promise<void> {
    if (this.options.token !== undefined) {
      await this.send({ type: "authenticate", token: this.options.token });
      const response = await this.receive();
      if (response.type === "authenticated") return;
      if (response.type === "error") {
        throw new SpydAuthenticationError(
          String(response.message ?? "authentication failed"),
        );
      }
      throw new SpydProtocolError(
        `unexpected response to authenticate: ${String(response.type)}`,
      );
    }
    const user = this.options.user;
    const password = this.options.password;
    if (user === undefined || password === undefined) {
      throw new SpydAuthenticationError("SCRAM needs a user and a password");
    }
    const scram = new ScramClient(user, password);
    const clientFirst = scram.start();
    await this.send({ type: "start_scram", user, client_first: clientFirst });
    const challenge = await this.receive();
    if (challenge.type === "error") {
      throw new SpydAuthenticationError(
        String(challenge.message ?? "authentication failed"),
      );
    }
    if (challenge.type !== "scram_challenge") {
      throw new SpydProtocolError(
        `unexpected response to start_scram: ${String(challenge.type)}`,
      );
    }
    const { clientFinal, proof } = scram.finish(String(challenge.server_first));
    await this.send({ type: "scram_proof", proof, client_final: clientFinal });
    const done = await this.receive();
    if (done.type === "error") {
      throw new SpydAuthenticationError(
        String(done.message ?? "authentication failed"),
      );
    }
    if (done.type !== "scram_authenticated") {
      throw new SpydProtocolError(
        `unexpected response to scram_proof: ${String(done.type)}`,
      );
    }
    scram.verify(String(done.server_final ?? ""));
  }

  get closed(): boolean {
    return this._closed || this.socket === null;
  }

  async close(): Promise<void> {
    this._closed = true;
    this.destroy();
  }

  private destroy(): void {
    const socket = this.socket;
    this.socket = null;
    this.reader = null;
    if (socket) socket.destroy();
  }

  private async send(message: BinaryRequest): Promise<void> {
    if (!this.socket) throw new SpydConnectionError("the connection is closed");
    await writeBinaryMessage(this.socket, message);
  }

  private async receive(timeoutMs = this.options.timeoutMs): Promise<Record<string, unknown>> {
    if (!this.reader) throw new SpydConnectionError("the connection is closed");
    if (timeoutMs <= 0) return this.reader.read(this.options.maxFrameBytes);
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        this.reader.read(this.options.maxFrameBytes),
        new Promise<never>((_resolve, reject) => {
          timer = setTimeout(() => {
            this.destroy();
            reject(new SpydTimeoutError("the server did not answer in time"));
          }, timeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.chain.then(operation, operation);
    this.chain = run.then(
      () => undefined,
      () => undefined,
    );
    return run.catch((error) => {
      if (error instanceof SpydConnectionError) this.destroy();
      throw error;
    });
  }

  private allocateId(): number {
    this.nextId = (this.nextId % Number.MAX_SAFE_INTEGER) + 1;
    return this.nextId;
  }

  async execute(
    sql: string,
    parameters: unknown[] = [],
    options: { timeoutMs?: number } = {},
  ): Promise<Result> {
    if (typeof sql !== "string" || sql.trim() === "") {
      throw new Error("a statement cannot be empty");
    }
    if (!Array.isArray(parameters)) {
      throw new Error("parameters is an array");
    }
    return this.enqueue(async () => {
      if (this.closed) throw new SpydConnectionError("the connection is closed");
      const queryId = this.allocateId();
      await this.send({
        type: "query",
        id: queryId,
        sql,
        parameters,
      });
      for (;;) {
        const response = await this.receive(options.timeoutMs ?? this.options.timeoutMs);
        const type = response.type;
        if (type === "result") {
          if (Number(response.id) !== queryId) {
            throw new SpydProtocolError(
              "the server answered a different query identifier",
            );
          }
          return this.toResult(response);
        }
        if (type === "error") {
          if (response.id === null || response.id === undefined) {
            throw new SpydProtocolError(
              `the server could not decode the request: ${String(response.message)}`,
            );
          }
          if (Number(response.id) !== queryId) {
            throw new SpydProtocolError("the server reported an error for another query");
          }
          throw classifyError(String(response.message), queryId);
        }
        if (type === "pong" || type === "cancelled") continue;
        throw new SpydProtocolError(`unexpected response \`${String(type)}\``);
      }
    });
  }

  private async prepareUnlocked(sql: string): Promise<PreparedStatement> {
    if (this.closed) throw new SpydConnectionError("the connection is closed");
    const queryId = this.allocateId();
    await this.send({ type: "prepare_statement", id: queryId, sql });
    const response = await this.receive();
    if (response.type === "error") {
      throw classifyError(String(response.message), queryId);
    }
    if (response.type !== "statement_prepared" || Number(response.id) !== queryId) {
      throw new SpydProtocolError(
        `unexpected response to prepare_statement: ${String(response.type)}`,
      );
    }
    const rawCols = (response.columns as Array<Record<string, unknown>>) ?? [];
    const columns: Column[] = rawCols.map((c) => {
      const dataType = String(c.data_type ?? "");
      return { name: String(c.name), dataType, type: parseType(dataType) };
    });
    return {
      id: BigInt(response.statement_id as bigint | number | string),
      readOnly: Boolean(response.read_only),
      columns,
      sql,
    };
  }

  private async executePreparedOnceUnlocked(
    statementId: bigint,
    parameters: unknown[],
    timeoutMs: number,
  ): Promise<
    | { result: Result }
    | { errorCode: string | null; message: string; queryId: number }
  > {
    const queryId = this.allocateId();
    await this.send({
      type: "execute_prepared",
      id: queryId,
      statement_id: statementId,
      parameters,
    });
    for (;;) {
      const response = await this.receive(timeoutMs);
      if (response.type === "result") {
        if (Number(response.id) !== queryId) {
          throw new SpydProtocolError("the server answered a different query identifier");
        }
        return { result: this.toResult(response) };
      }
      if (response.type === "error") {
        if (response.id === null || response.id === undefined) {
          throw new SpydProtocolError(
            `the server could not decode the request: ${String(response.message)}`,
          );
        }
        return {
          errorCode: response.code == null ? null : String(response.code),
          message: String(response.message),
          queryId,
        };
      }
      if (response.type === "pong" || response.type === "cancelled") continue;
      throw new SpydProtocolError(`unexpected response \`${String(response.type)}\``);
    }
  }

  async prepare(sql: string): Promise<PreparedStatement> {
    if (typeof sql !== "string" || sql.trim() === "") {
      throw new Error("a statement cannot be empty");
    }
    return this.enqueue(() => this.prepareUnlocked(sql));
  }

  async executePrepared(
    statement: PreparedStatement | bigint | number,
    parameters: unknown[] = [],
    options: { timeoutMs?: number } = {},
  ): Promise<Result> {
    const isHandle = typeof statement === "object" && statement !== null;
    const initialId = isHandle ? statement.id : BigInt(statement);
    if (!Array.isArray(parameters)) {
      throw new Error("parameters is an array");
    }
    const timeoutMs = options.timeoutMs ?? this.options.timeoutMs;
    return this.enqueue(async () => {
      if (this.closed) throw new SpydConnectionError("the connection is closed");
      const first = await this.executePreparedOnceUnlocked(initialId, parameters, timeoutMs);
      if ("result" in first) return first.result;
      const expired =
        first.errorCode === "statement_expired" ||
        first.errorCode === "statement_not_found" ||
        first.message.includes("prepared statement has expired");
      if (isHandle && expired) {
        const refreshed = await this.prepareUnlocked(statement.sql);
        statement.id = refreshed.id;
        statement.readOnly = refreshed.readOnly;
        statement.columns = refreshed.columns;
        const second = await this.executePreparedOnceUnlocked(
          statement.id,
          parameters,
          timeoutMs,
        );
        if ("result" in second) return second.result;
        throw classifyError(second.message, second.queryId);
      }
      throw classifyError(first.message, first.queryId);
    });
  }

  async closePrepared(statement: PreparedStatement | bigint | number): Promise<boolean> {
    const statementId =
      typeof statement === "object" ? statement.id : BigInt(statement);
    return this.enqueue(async () => {
      if (this.closed) throw new SpydConnectionError("the connection is closed");
      const queryId = this.allocateId();
      await this.send({ type: "close_prepared", id: queryId, statement_id: statementId });
      const response = await this.receive();
      if (response.type === "error") {
        throw classifyError(String(response.message), queryId);
      }
      if (response.type !== "statement_closed" || Number(response.id) !== queryId) {
        throw new SpydProtocolError("unexpected response to close_prepared");
      }
      return Boolean(response.closed);
    });
  }

  async useDatabase(database: string): Promise<string> {
    return this.enqueue(async () => {
      if (this.closed) throw new SpydConnectionError("the connection is closed");
      const queryId = this.allocateId();
      await this.send({ type: "use_database", id: queryId, database });
      const response = await this.receive();
      if (response.type === "error") {
        throw classifyError(String(response.message), queryId);
      }
      if (response.type !== "database_selected" || Number(response.id) !== queryId) {
        throw new SpydProtocolError("unexpected response to use_database");
      }
      return String(response.database);
    });
  }

  async begin(): Promise<void> {
    await this.txOp("begin_transaction", "begun");
  }

  async commit(): Promise<void> {
    await this.txOp("commit_transaction", "committed");
  }

  async rollback(): Promise<void> {
    await this.txOp("rollback_transaction", "rolled_back");
  }

  private async txOp(
    type: "begin_transaction" | "commit_transaction" | "rollback_transaction",
    expectedState: "begun" | "committed" | "rolled_back",
  ): Promise<void> {
    return this.enqueue(async () => {
      if (this.closed) throw new SpydConnectionError("the connection is closed");
      const queryId = this.allocateId();
      await this.send({ type, id: queryId });
      const response = await this.receive();
      if (response.type === "error") {
        throw classifyError(String(response.message), queryId);
      }
      if (
        response.type !== "transaction_state" ||
        Number(response.id) !== queryId ||
        response.state !== expectedState
      ) {
        throw new SpydProtocolError(`unexpected tx response: ${String(response.type)}`);
      }
    });
  }

  async ping(): Promise<void> {
    return this.enqueue(async () => {
      await this.send({ type: "ping" });
      const response = await this.receive();
      if (response.type !== "pong") {
        throw new SpydProtocolError(
          `unexpected response to ping: ${String(response.type)}`,
        );
      }
    });
  }

  async cancel(queryId: number): Promise<boolean> {
    return this.enqueue(async () => {
      await this.send({ type: "cancel", id: queryId });
      const response = await this.receive();
      if (response.type !== "cancelled" || Number(response.id) !== queryId) {
        throw new SpydProtocolError("unexpected response to cancel");
      }
      return Boolean(response.found);
    });
  }

  get lastQueryId(): number {
    return this.nextId;
  }

  private toResult(response: Record<string, unknown>): Result {
    const rawColumns = (response.columns as Array<Record<string, unknown>>) ?? [];
    const columns: Column[] = rawColumns.map((column) => {
      const dataType = String(column.data_type ?? "");
      return {
        name: String(column.name),
        dataType,
        type: parseType(dataType),
      };
    });
    const rawRows = (response.rows as unknown[][]) ?? [];
    const binaryDecoded = Boolean(response.binaryDecoded);
    const columnTypes = columns.map((column) => column.type);
    const rows = rawRows.map((row) => {
      if (binaryDecoded) {
        return row.map((cell, index) => {
          const column = columnTypes[index];
          if (column?.kind === "Enum" && typeof cell === "number") {
            return column.variants?.[cell] ?? cell;
          }
          return cell;
        });
      }
      return row.length === columns.length
        ? decodeRow(row, columnTypes)
        : row.map(decodeValue);
    });
    return new Result(
      columns,
      rows,
      Number(response.affected ?? 0),
      response.message === null || response.message === undefined
        ? null
        : String(response.message),
      Number(response.id),
    );
  }
}

function connectSocket(options: ResolvedOptions): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    let socket: net.Socket;
    const fail = (error: Error) => reject(new SpydConnectionError(error.message));
    if (options.useTls) {
      const socketOptions: tls.ConnectionOptions = {
        host: options.host,
        port: options.port,
        servername:
          options.serverName ??
          (net.isIP(options.host) === 0 ? options.host : undefined),
        rejectUnauthorized: options.rejectUnauthorized,
        minVersion: "TLSv1.2",
      };
      if (options.ca) socketOptions.ca = readFileSync(options.ca);
      if (options.clientCert) socketOptions.cert = readFileSync(options.clientCert);
      if (options.clientKey) socketOptions.key = readFileSync(options.clientKey);
      socket = tls.connect(socketOptions, () => resolve(socket));
    } else {
      socket = net.connect(
        { host: options.host, port: options.port },
        () => resolve(socket),
      );
    }
    socket.setTimeout(options.connectTimeoutMs, () => {
      socket.destroy();
      fail(new SpydTimeoutError("the connection timed out"));
    });
    socket.once("error", fail);
    socket.once("close", () => {
      if (socket.connecting) {
        reject(new SpydConnectionError("the connection closed before it opened"));
      }
    });
  });
}

export class Pool {
  private readonly options: ResolvedOptions;
  private readonly settings: {
    maxIdle?: number;
    maxSize?: number;
    validateOnCheckout?: boolean;
    checkoutTimeoutMs?: number;
  };
  private idle: Client[] = [];
  private total = 0;
  private waiters: Array<() => void> = [];
  private closed = false;

  constructor(
    options: ConnectionOptions | string,
    settings: {
      maxIdle?: number;
      maxSize?: number;
      validateOnCheckout?: boolean;
      checkoutTimeoutMs?: number;
    } = {},
  ) {
    this.settings = settings;
    this.options = resolveOptions(
      typeof options === "string" ? parseConnectionString(options) : options,
    );
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const wake of waiters) wake();
  }

  async checkout(): Promise<Client> {
    const timeout = this.settings.checkoutTimeoutMs ?? 30_000;
    const deadline = Date.now() + timeout;
    for (;;) {
      if (this.closed) throw new SpydConnectionError("the pool is closed");
      const idle = this.idle.pop();
      if (idle) {
        if (this.settings.validateOnCheckout === false) return idle;
        try {
          await idle.ping();
          return idle;
        } catch {
          await idle.close();
          this.total -= 1;
          continue;
        }
      }
      if (this.settings.maxSize === undefined || this.total < this.settings.maxSize) {
        this.total += 1;
        try {
          return await Client.connect(this.options);
        } catch (error) {
          this.total -= 1;
          this.wake();
          throw error;
        }
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new SpydTimeoutError("no pooled connection became available");
      }
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, remaining);
        this.waiters.push(() => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
  }

  async release(client: Client, broken = false): Promise<void> {
    let close = false;
    if (
      this.closed ||
      broken ||
      client.closed ||
      this.idle.length >= (this.settings.maxIdle ?? 8)
    ) {
      this.total -= 1;
      close = true;
    } else {
      this.idle.push(client);
    }
    this.wake();
    if (close) await client.close();
  }

  async withClient<T>(operation: (client: Client) => Promise<T>): Promise<T> {
    const client = await this.checkout();
    let broken = false;
    try {
      return await operation(client);
    } catch (error) {
      broken =
        error instanceof SpydConnectionError ||
        error instanceof SpydProtocolError ||
        error instanceof SpydTimeoutError;
      throw error;
    } finally {
      await this.release(client, broken);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    const idle = this.idle;
    this.idle = [];
    this.total -= idle.length;
    this.wake();
    await Promise.all(idle.map((client) => client.close()));
  }

  get stats(): { idle: number; total: number } {
    return { idle: this.idle.length, total: this.total };
  }
}

export { SpydError };
