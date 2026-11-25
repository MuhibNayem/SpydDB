/** SpydWire framing: 12-byte header, CRC-32C, SPD2 binary fast path + SPD1 JSON fallback. */

import type { Socket } from "node:net";

import {
  decodeBinaryResponse,
  encodeBinaryRequestFrame,
  MAGIC_V2,
  type BinaryRequest,
} from "./binary.ts";
import { crc32c } from "./crc32c.ts";
import {
  SpydConnectionError,
  SpydProtocolError,
} from "./errors.ts";
import { parse, stringify } from "./json.ts";

export const MAGIC = Buffer.from("SPD1", "ascii");
export { MAGIC_V2 };
export const HEADER_BYTES = 12;
export const DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024;

export function encodeFrame(body: Uint8Array): Buffer {
  if (body.length > 0xffffffff) {
    throw new SpydProtocolError("a frame body is larger than a u32");
  }
  const frame = Buffer.allocUnsafe(HEADER_BYTES + body.length);
  MAGIC.copy(frame, 0);
  frame.writeUInt32BE(body.length, 4);
  frame.writeUInt32BE(crc32c(body), 8);
  Buffer.from(body).copy(frame, HEADER_BYTES);
  return frame;
}

export function decodeFrame(
  header: Uint8Array,
  body: Uint8Array,
  maximum: number,
): Uint8Array {
  if (header.length !== HEADER_BYTES) {
    throw new SpydProtocolError("a SpydWire header is 12 bytes");
  }
  if (!Buffer.from(header.subarray(0, 4)).equals(MAGIC)) {
    throw new SpydProtocolError(
      `the frame does not begin with the SpydWire magic: ${Buffer.from(
        header.subarray(0, 4),
      ).toString("hex")}`,
    );
  }
  const view = Buffer.from(header);
  const length = view.readUInt32BE(4);
  if (length > maximum) {
    throw new SpydProtocolError(
      `a frame of ${length} bytes exceeds the ${maximum}-byte bound`,
    );
  }
  if (body.length !== length) {
    throw new SpydProtocolError("the frame body is shorter than its header says");
  }
  const expected = view.readUInt32BE(8);
  const actual = crc32c(body);
  if (expected !== actual) {
    throw new SpydProtocolError(
      `the frame checksum does not match: expected ${expected.toString(16)}, got ${actual.toString(16)}`,
    );
  }
  return body;
}

export class FrameReader {
  private buffer: Buffer = Buffer.alloc(0);
  private error: Error | null = null;
  private closed = false;
  private waiters: Array<() => void> = [];
  private readonly socket: Socket;

  constructor(socket: Socket) {
    this.socket = socket;
    socket.on("data", (chunk: Buffer) => {
      this.buffer =
        this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
      this.wake();
    });
    socket.on("error", (error: Error) => {
      this.error = error;
      this.wake();
    });
    socket.on("close", () => {
      this.closed = true;
      this.wake();
    });
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const wake of waiters) wake();
  }

  private async need(count: number): Promise<void> {
    while (this.buffer.length < count) {
      if (this.error) {
        throw new SpydConnectionError(
          `the connection failed while reading: ${this.error.message}`,
        );
      }
      if (this.closed) {
        throw new SpydProtocolError("the connection closed in the middle of a frame");
      }
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  async read(maximum: number): Promise<Record<string, unknown>> {
    await this.need(HEADER_BYTES);
    const header = this.buffer.subarray(0, HEADER_BYTES);
    const magicSlice = header.subarray(0, 4);
    const isV2 = magicSlice.equals(MAGIC_V2);
    const isV1 = !isV2 && magicSlice.equals(MAGIC);
    if (!isV2 && !isV1) {
      throw new SpydProtocolError(
        `the frame does not begin with the SpydWire magic: ${magicSlice.toString("hex")}`,
      );
    }
    const length = header.readUInt32BE(4);
    if (length > maximum) {
      throw new SpydProtocolError(
        `a frame of ${length} bytes exceeds the ${maximum}-byte bound`,
      );
    }
    const expected = header.readUInt32BE(8);
    await this.need(HEADER_BYTES + length);
    const body = this.buffer.subarray(HEADER_BYTES, HEADER_BYTES + length);
    const actual = crc32c(body);
    if (expected !== actual) {
      throw new SpydProtocolError(
        `the frame checksum does not match: expected ${expected.toString(16)}, got ${actual.toString(16)}`,
      );
    }
    this.buffer =
      this.buffer.length === HEADER_BYTES + length
        ? Buffer.alloc(0)
        : this.buffer.subarray(HEADER_BYTES + length);
    if (isV2) {
      return decodeBinaryResponse(body);
    }
    const message = parse(body.toString("utf8"));
    if (
      typeof message !== "object" ||
      message === null ||
      typeof (message as Record<string, unknown>).type !== "string"
    ) {
      throw new SpydProtocolError("the response has no `type`");
    }
    return message as Record<string, unknown>;
  }
}

export function writeMessage(socket: Socket, message: unknown): Promise<void> {
  const body = Buffer.from(stringify(message), "utf8");
  const frame = encodeFrame(body);
  return writeRawFrame(socket, frame);
}

export function writeBinaryMessage(
  socket: Socket,
  request: BinaryRequest,
): Promise<void> {
  const frame = encodeBinaryRequestFrame(request);
  return writeRawFrame(socket, frame);
}

function writeRawFrame(socket: Socket, frame: Buffer): Promise<void> {
  return new Promise((resolve, reject) => {
    if (socket.destroyed) {
      reject(new SpydConnectionError("the connection is closed"));
      return;
    }
    socket.write(frame, (error?: Error | null) => {
      if (error) reject(new SpydConnectionError(`write failed: ${error.message}`));
      else resolve();
    });
  });
}
