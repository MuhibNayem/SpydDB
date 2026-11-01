"""Shared helper that starts a real sonic-server for integration tests."""

from __future__ import annotations

import json
import os
import select
import subprocess
import tempfile
from pathlib import Path

from sonicdb import ConnectionOptions

REPO_ROOT = Path(__file__).resolve().parents[3]
TOKEN = "integration-token"
SCRAM_USER = "alice"
SCRAM_PASSWORD = "pencil"


def server_binary() -> Path | None:
    configured = os.environ.get("SONIC_SERVER_BIN")
    if configured:
        path = Path(configured)
        return path if path.exists() else None
    for profile in ("debug", "release"):
        path = REPO_ROOT / "target" / profile / "sonic-server"
        if path.exists():
            return path
    return None


class Server:
    """A temporary SonicDB server with token and SCRAM credentials."""

    def __init__(self, *, tls: dict | None = None) -> None:
        self.binary = server_binary()
        if self.binary is None:
            raise FileNotFoundError("no sonic-server binary")
        self.directory = tempfile.TemporaryDirectory(prefix="sonicdb-python-")
        self.root = Path(self.directory.name)
        self.tls = tls
        self.process: subprocess.Popen | None = None
        self.port: int | None = None
        self.stderr_path = self.root / "server.err"

    def __enter__(self) -> "Server":
        verifier = self._verifier()
        configuration = {
            "data_dir": str(self.root / "data"),
            "bind_address": "127.0.0.1",
            "port": 0,
            "max_connections": 64,
            "tokens": [
                {"token": TOKEN, "user": "dev", "roles": ["admin"]}
            ],
            "scram": [
                {
                    "user": SCRAM_USER,
                    "roles": ["admin"],
                    "verifier": verifier,
                }
            ],
            "bootstrap_role": "admin",
        }
        if self.tls is not None:
            configuration["tls"] = self.tls
        path = self.root / "server.json"
        path.write_text(json.dumps(configuration))
        self.stderr = self.stderr_path.open("w")
        self.process = subprocess.Popen(
            [str(self.binary), "--config", str(path)],
            stdout=subprocess.PIPE,
            stderr=self.stderr,
            text=True,
            bufsize=1,
        )
        deadline = 30.0
        waited = 0.0
        while waited < deadline:
            ready, _, _ = select.select([self.process.stdout], [], [], 0.2)
            waited += 0.2
            if not ready:
                if self.process.poll() is not None:
                    break
                continue
            line = self.process.stdout.readline()
            if line.startswith("SonicWire listening on "):
                self.port = int(line.strip().rsplit(":", 1)[1])
                break
        else:
            self.stop()
            raise RuntimeError("the test server did not start")
        if self.port is None:
            self.stop()
            raise RuntimeError(
                "the test server did not start: "
                + self.stderr_path.read_text(errors="replace")
            )
        return self

    def _verifier(self) -> dict:
        completed = subprocess.run(
            [
                str(self.binary),
                "--hash-password",
                SCRAM_USER,
                "--iterations",
                "4096",
            ],
            input=SCRAM_PASSWORD + "\n",
            text=True,
            capture_output=True,
            check=True,
        )
        return json.loads(completed.stdout)["verifier"]

    def options(self, *, scram: bool = False, tls: dict | None = None) -> ConnectionOptions:
        assert self.port is not None
        if scram:
            return ConnectionOptions(
                host="127.0.0.1",
                port=self.port,
                user=SCRAM_USER,
                password=SCRAM_PASSWORD,
            )
        if tls is not None:
            return ConnectionOptions(
                host="127.0.0.1",
                port=self.port,
                token=TOKEN,
                ca=tls["ca"],
                server_name=tls.get("server_name", "localhost"),
            )
        return ConnectionOptions(host="127.0.0.1", port=self.port, token=TOKEN)

    def url(self, *, scram: bool = False) -> str:
        assert self.port is not None
        if scram:
            return (
                f"sonicwire://127.0.0.1:{self.port}"
                f"?user={SCRAM_USER}&password={SCRAM_PASSWORD}"
            )
        return f"sonicwire://127.0.0.1:{self.port}?token={TOKEN}"

    def stop(self) -> None:
        if self.process is not None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
            if self.process.stdout is not None:
                self.process.stdout.close()
            self.process = None
        try:
            self.stderr.close()
        except Exception:  # noqa: BLE001
            pass
        self.directory.cleanup()

    def __exit__(self, *exc_info) -> None:
        self.stop()
