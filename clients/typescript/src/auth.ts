/** SCRAM-SHA-256 exactly as `crates/sonic-server/src/scram.rs` implements it. */

import {
  createHash,
  createHmac,
  pbkdf2Sync,
  randomBytes,
  timingSafeEqual,
} from "node:crypto";

import {
  SonicAuthenticationError,
  SonicProtocolError,
} from "./errors.ts";

function attribute(message: string, key: string): string | undefined {
  for (const part of message.split(",")) {
    if (part.startsWith(`${key}=`)) return part.slice(key.length + 1);
  }
  return undefined;
}

export class ScramClient {
  readonly user: string;
  private readonly password: string;
  private clientFirstBare = "";
  private serverKey = Buffer.alloc(0);
  private authMessage = Buffer.alloc(0);

  constructor(user: string, password: string) {
    if (!user) throw new SonicAuthenticationError("SCRAM needs a user name");
    this.user = user;
    this.password = password;
  }

  start(): string {
    const nonce = randomBytes(18).toString("base64");
    this.clientFirstBare = `n=${this.user},r=${nonce}`;
    return this.clientFirstBare;
  }

  finish(serverFirst: string): { clientFinal: string; proof: string } {
    const combinedNonce = attribute(serverFirst, "r");
    const saltText = attribute(serverFirst, "s");
    const iterationsText = attribute(serverFirst, "i");
    if (!combinedNonce || saltText === undefined || iterationsText === undefined) {
      throw new SonicProtocolError("the SCRAM challenge is incomplete");
    }
    const nonce = this.clientFirstBare.slice(this.clientFirstBare.indexOf("r=") + 2);
    if (!combinedNonce.startsWith(nonce)) {
      throw new SonicProtocolError("the server changed the SCRAM nonce");
    }
    const iterations = Number(iterationsText);
    if (!Number.isInteger(iterations) || iterations < 4096) {
      throw new SonicProtocolError("the server offered a weak SCRAM iteration count");
    }
    const salt = Buffer.from(saltText, "base64");
    const salted = pbkdf2Sync(this.password, salt, iterations, 32, "sha256");
    const clientKey = createHmac("sha256", salted).update("Client Key").digest();
    const storedKey = createHash("sha256").update(clientKey).digest();
    const serverKey = createHmac("sha256", salted).update("Server Key").digest();
    const clientFinal = `c=biws,r=${combinedNonce}`;
    const authMessage = Buffer.from(
      `${this.clientFirstBare},${serverFirst},${clientFinal}`,
      "utf8",
    );
    const signature = createHmac("sha256", storedKey).update(authMessage).digest();
    const proof = Buffer.alloc(32);
    for (let index = 0; index < 32; index += 1) {
      proof[index] = clientKey[index] ^ signature[index];
    }
    this.serverKey = serverKey;
    this.authMessage = authMessage;
    return { clientFinal, proof: proof.toString("base64") };
  }

  verify(serverFinal: string): void {
    if (!serverFinal.startsWith("v=")) {
      throw new SonicProtocolError("the server did not send a SCRAM signature");
    }
    const expected = createHmac("sha256", this.serverKey)
      .update(this.authMessage)
      .digest();
    const received = Buffer.from(serverFinal.slice(2), "base64");
    if (received.length !== expected.length || !timingSafeEqual(received, expected)) {
      throw new SonicAuthenticationError("the server signature does not match");
    }
  }
}
