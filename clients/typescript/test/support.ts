/** Start a real sonic-server for integration tests. */

import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import {
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import readline from "node:readline";

import type { ConnectionOptions } from "../src/index.ts";

export const REPO_ROOT = path.resolve(
  fileURLToPath(new URL(".", import.meta.url)),
  "../../..",
);

export const TOKEN = "integration-token";
export const SCRAM_USER = "alice";
export const SCRAM_PASSWORD = "pencil";

export function serverBinary(): string | null {
  if (process.env.SONIC_SERVER_BIN) {
    return process.env.SONIC_SERVER_BIN;
  }
  for (const profile of ["debug", "release"]) {
    const candidate = path.join(REPO_ROOT, "target", profile, "sonic-server");
    try {
      readFileSync(candidate);
      return candidate;
    } catch {
      // try the next profile
    }
  }
  return null;
}

export class Server {
  readonly root: string;
  port = 0;
  private process?: ChildProcess;
  private stderrPath: string;
  private readonly tls?: { certificate: string; privateKey: string };

  constructor(tls?: { certificate: string; privateKey: string }) {
    this.tls = tls;
    this.root = mkdtempSync(path.join(tmpdir(), "sonicdb-ts-"));
    this.stderrPath = path.join(this.root, "server.err");
  }

  private verifier(): Record<string, unknown> {
    const binary = serverBinary();
    if (!binary) throw new Error("no sonic-server binary");
    const completed = spawnSync(
      binary,
      ["--hash-password", SCRAM_USER, "--iterations", "4096"],
      { input: `${SCRAM_PASSWORD}\n`, encoding: "utf8" },
    );
    if (completed.status !== 0) {
      throw new Error(`hash-password failed: ${completed.stderr}`);
    }
    return (JSON.parse(completed.stdout) as { verifier: Record<string, unknown> })
      .verifier;
  }

  async start(): Promise<this> {
    const binary = serverBinary();
    if (!binary) throw new Error("no sonic-server binary");
    const configuration: Record<string, unknown> = {
      data_dir: path.join(this.root, "data"),
      bind_address: "127.0.0.1",
      port: 0,
      max_connections: 64,
      tokens: [{ token: TOKEN, user: "dev", roles: ["admin"] }],
      scram: [
        {
          user: SCRAM_USER,
          roles: ["admin"],
          verifier: this.verifier(),
        },
      ],
      bootstrap_role: "admin",
    };
    if (this.tls) {
      configuration.tls = {
        certificate: this.tls.certificate,
        private_key: this.tls.privateKey,
      };
    }
    const configPath = path.join(this.root, "server.json");
    writeFileSync(configPath, JSON.stringify(configuration));
    const stderr = openSync(this.stderrPath, "w");
    this.process = spawn(binary, ["--config", configPath], {
      stdio: ["ignore", "pipe", stderr],
    });
    const stdout = this.process.stdout!;
    const reader = readline.createInterface({ input: stdout });
    const started = await Promise.race([
      (async () => {
        for await (const line of reader) {
          const match = /SonicWire listening on 127\.0\.0\.1:(\d+)/.exec(line);
          if (match) return Number(match[1]);
        }
        throw new Error("the server exited before it listened");
      })(),
      new Promise<number>((_resolve, reject) => {
        setTimeout(() => reject(new Error("the server did not start in time")), 30_000);
      }),
    ]).catch((error) => {
      reader.close();
      this.stop();
      throw new Error(
        `${error instanceof Error ? error.message : String(error)}: ${readFileSync(
          this.stderrPath,
          "utf8",
        )}`,
      );
    });
    reader.close();
    this.port = started;
    return this;
  }

  options(
    options: { scram?: boolean; tls?: { ca: string; serverName?: string } } = {},
  ): ConnectionOptions {
    if (options.tls) {
      return {
        host: "127.0.0.1",
        port: this.port,
        token: TOKEN,
        ca: options.tls.ca,
        serverName: options.tls.serverName ?? "localhost",
      };
    }
    if (options.scram) {
      return {
        host: "127.0.0.1",
        port: this.port,
        user: SCRAM_USER,
        password: SCRAM_PASSWORD,
      };
    }
    return { host: "127.0.0.1", port: this.port, token: TOKEN };
  }

  url(scram = false): string {
    return scram
      ? `sonicwire://127.0.0.1:${this.port}?user=${SCRAM_USER}&password=${SCRAM_PASSWORD}`
      : `sonicwire://127.0.0.1:${this.port}?token=${TOKEN}`;
  }

  stop(): void {
    if (this.process) {
      this.process.kill("SIGTERM");
      this.process = undefined;
    }
    try {
      rmSync(this.root, { recursive: true, force: true });
    } catch {
      // best effort
    }
  }
}

export function opensslAvailable(): boolean {
  const completed = spawnSync("openssl", ["version"], { encoding: "utf8" });
  return completed.status === 0;
}

export function tlsMaterial(directory: string): {
  ca: string;
  certificate: string;
  privateKey: string;
  serverName: string;
} {
  const run = (args: string[]) => {
    const completed = spawnSync("openssl", args, { encoding: "utf8" });
    if (completed.status !== 0) {
      throw new Error(`openssl ${args.join(" ")} failed: ${completed.stderr}`);
    }
  };
  const caKey = path.join(directory, "ca.key");
  const ca = path.join(directory, "ca.pem");
  const serverKey = path.join(directory, "server.key");
  const serverCsr = path.join(directory, "server.csr");
  const certificate = path.join(directory, "server.pem");
  const extensions = path.join(directory, "server.ext");
  writeFileSync(
    extensions,
    "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
  );
  run([
    "req", "-x509", "-newkey", "rsa:2048", "-nodes",
    "-keyout", caKey, "-out", ca,
    "-days", "2", "-subj", "/CN=SonicDB Test CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign",
  ]);
  run([
    "req", "-newkey", "rsa:2048", "-nodes",
    "-keyout", serverKey, "-out", serverCsr,
    "-subj", "/CN=localhost",
  ]);
  run([
    "x509", "-req", "-in", serverCsr,
    "-CA", ca, "-CAkey", caKey, "-CAcreateserial",
    "-out", certificate, "-days", "2", "-extfile", extensions,
  ]);
  return { ca, certificate, privateKey: serverKey, serverName: "localhost" };
}
