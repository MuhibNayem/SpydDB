"""SCRAM-SHA-256 client authentication.

This follows the server implementation in ``crates/sonic-server/src/scram.rs``
exactly: SHA-256, ``biws`` channel binding, the literal strings the client
transmits are the ones hashed, and the server signature must be verified.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
from typing import Optional

from .errors import SonicAuthenticationError, SonicProtocolError


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _unb64(text: str) -> bytes:
    try:
        return base64.b64decode(text, validate=True)
    except Exception as error:  # noqa: BLE001 - surfaced as a protocol error
        raise SonicProtocolError(f"the server sent invalid base64: {error}") from error


def _attribute(message: str, key: str) -> Optional[str]:
    """Find ``key=value`` in a comma-separated SCRAM message."""
    for part in message.split(","):
        if part.startswith(key + "="):
            return part[len(key) + 1:]
    return None


class ScramClient:
    """One SCRAM exchange."""

    def __init__(self, user: str, password: str) -> None:
        if not user:
            raise SonicAuthenticationError("SCRAM needs a user name")
        self.user = user
        self.password = password
        self.client_first_bare = ""
        self.client_final_without_proof = ""
        self._server_key = b""
        self._auth_message = b""

    def start(self) -> str:
        """Return the ``client_first`` message."""
        nonce = _b64(os.urandom(18))
        self.client_first_bare = f"n={self.user},r={nonce}"
        return self.client_first_bare

    def finish(self, server_first: str) -> tuple[str, str]:
        """Compute ``(client_final, proof)`` from the server-first message."""
        combined_nonce = _attribute(server_first, "r")
        salt_text = _attribute(server_first, "s")
        iterations_text = _attribute(server_first, "i")
        if not combined_nonce or salt_text is None or iterations_text is None:
            raise SonicProtocolError("the SCRAM challenge is incomplete")
        if not combined_nonce.startswith(self._nonce()):
            raise SonicProtocolError("the server changed the SCRAM nonce")
        try:
            iterations = int(iterations_text)
        except ValueError as error:
            raise SonicProtocolError("the SCRAM iteration count is not a number") from error
        if iterations < 4096:
            raise SonicProtocolError("the server offered a weak SCRAM iteration count")

        salt = _unb64(salt_text)
        salted = hashlib.pbkdf2_hmac(
            "sha256", self.password.encode("utf-8"), salt, iterations, dklen=32
        )
        client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
        stored_key = hashlib.sha256(client_key).digest()
        server_key = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
        client_final = f"c=biws,r={combined_nonce}"
        auth_message = (
            f"{self.client_first_bare},{server_first},{client_final}".encode("utf-8")
        )
        signature = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
        proof = bytes(left ^ right for left, right in zip(client_key, signature))

        self._server_key = server_key
        self._auth_message = auth_message
        self.client_final_without_proof = client_final
        return client_final, _b64(proof)

    def verify(self, server_final: str) -> None:
        """Verify the server signature and raise on a mismatch."""
        if not server_final.startswith("v="):
            raise SonicProtocolError("the server did not send a SCRAM signature")
        expected = hmac.new(self._server_key, self._auth_message, hashlib.sha256).digest()
        received = _unb64(server_final[2:])
        if len(received) != len(expected) or not hmac.compare_digest(received, expected):
            raise SonicAuthenticationError("the server signature does not match")

    def _nonce(self) -> str:
        marker = "r="
        index = self.client_first_bare.find(marker)
        if index < 0:
            return ""
        return self.client_first_bare[index + len(marker):]


__all__ = ["ScramClient"]
