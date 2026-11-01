"""Forward-only migration runner with a recorded checksum.

SonicWire has no transaction messages, so a migration that fails halfway
leaves the statements that already ran committed.  Keep each migration small
and make it re-runnable, or wait for the embedded transaction API.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
from dataclasses import dataclass
from typing import Iterable, Optional

from ..errors import SonicSchemaError
from .fields import quote_identifier
from .schema import MIGRATIONS_COLLECTION, SchemaManager


@dataclass(frozen=True)
class Migration:
    id: str
    up: tuple[str, ...]
    down: tuple[str, ...] = ()

    def __init__(
        self,
        id: str,
        up: Iterable[str],
        down: Iterable[str] = (),
    ) -> None:
        object.__setattr__(self, "id", id)
        object.__setattr__(self, "up", tuple(up))
        object.__setattr__(self, "down", tuple(down))

    @property
    def checksum(self) -> str:
        body = "\n;\n".join(self.up) + "\n-- down --\n" + "\n;\n".join(self.down)
        return hashlib.sha256(body.encode("utf-8")).hexdigest()


class Migrator:
    def __init__(self, database) -> None:
        self.database = database
        self._schema = SchemaManager(database)

    def _ensure(self) -> None:
        self._schema.ensure_migrations()

    def applied(self) -> dict[str, str]:
        """Return ``{migration id: checksum}`` for everything recorded."""
        self._ensure()
        rows = self.database.execute(
            f"{quote_identifier(MIGRATIONS_COLLECTION)}"
            " | sort migration | pick migration, checksum"
        ).dicts
        return {row["migration"]: row["checksum"] for row in rows}

    def status(self, migrations: Iterable[Migration]) -> list[tuple[str, bool]]:
        applied = self.applied()
        return [(migration.id, migration.id in applied) for migration in migrations]

    def up(
        self,
        migrations: Iterable[Migration],
        *,
        target: Optional[str] = None,
    ) -> list[str]:
        migrations = list(migrations)
        _check_duplicates(migrations)
        applied = self.applied()
        ran = []
        for migration in migrations:
            if migration.id in applied:
                if applied[migration.id] != migration.checksum:
                    raise SonicSchemaError(
                        f"migration `{migration.id}` changed after it was applied "
                        f"(recorded {applied[migration.id][:12]}, now "
                        f"{migration.checksum[:12]})"
                    )
                continue
            if not migration.up:
                raise SonicSchemaError(f"migration `{migration.id}` has no statements")
            for statement in migration.up:
                self.database.execute(statement)
            self.database.execute(
                f"{quote_identifier(MIGRATIONS_COLLECTION)} | insert"
                " { migration: $1, checksum: $2, applied: $3 }",
                [
                    migration.id,
                    migration.checksum,
                    _dt.datetime.now(_dt.timezone.utc),
                ],
            )
            ran.append(migration.id)
            if target is not None and migration.id == target:
                break
        return ran

    def down(
        self,
        migrations: Iterable[Migration],
        *,
        steps: int = 1,
    ) -> list[str]:
        if steps < 1:
            raise ValueError("steps is at least one")
        migrations = list(migrations)
        _check_duplicates(migrations)
        applied = self.applied()
        reversible = [item for item in migrations if item.id in applied]
        ran = []
        for migration in reversed(reversible[-steps:]):
            if not migration.down:
                raise SonicSchemaError(
                    f"migration `{migration.id}` has no rollback statements"
                )
            for statement in migration.down:
                self.database.execute(statement)
            self.database.execute(
                f"{quote_identifier(MIGRATIONS_COLLECTION)} | get migration=$1"
                " | delete",
                [migration.id],
            )
            ran.append(migration.id)
        return ran


def _check_duplicates(migrations: list[Migration]) -> None:
    seen = set()
    for migration in migrations:
        if migration.id in seen:
            raise SonicSchemaError(f"migration `{migration.id}` is declared twice")
        seen.add(migration.id)


__all__ = ["Migration", "Migrator"]
