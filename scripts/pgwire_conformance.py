#!/usr/bin/env python3
"""Client-driven PostgreSQL wire conformance checks for SonicDB.

Run with a Python environment that has psycopg and SQLAlchemy installed:

    SONIC_PG_HOST=127.0.0.1 SONIC_PG_PORT=5432 \
    SONIC_PG_USER=admin SONIC_PG_PASSWORD=secret \
    python3 scripts/pgwire_conformance.py

The script exercises real psycopg and SQLAlchemy behavior, not only a
hand-written protocol client. It is deliberately a compatibility check, not a
claim of PostgreSQL feature parity.
"""

import os
import sys
import traceback

import psycopg
import sqlalchemy as sa

HOST = os.environ.get("SONIC_PG_HOST", "127.0.0.1")
PORT = int(os.environ.get("SONIC_PG_PORT", "5432"))
USER = os.environ.get("SONIC_PG_USER", "admin")
PASSWORD = os.environ.get("SONIC_PG_PASSWORD", "secret")
DATABASE = os.environ.get("SONIC_PG_DATABASE", "sonicdb")
SSLMODE = os.environ.get("SONIC_PG_SSLMODE", "disable")
TABLE = "pgwire_conformance"


def connect():
    options = f"host={HOST} port={PORT} user={USER} password={PASSWORD} dbname={DATABASE} sslmode={SSLMODE}"
    if SSLMODE != "disable":
        options += f" sslrootcert={os.environ['SONIC_PG_CA']}"
    return psycopg.connect(options, connect_timeout=10)


def main():
    checks = []

    def check(name):
        checks.append(name)
        print(f"PASS {name}")

    with connect() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("select version()")
            assert "SonicDB" in cur.fetchone()[0]
            check("startup, cleartext auth, simple query")

            cur.execute(f"drop table if exists {TABLE}")
            cur.execute(
                f"create table {TABLE} "
                "(id bigint primary key, name text not null, amount bigint, note text)"
            )
            check("CREATE TABLE")

            rows = [(index, f"row-{index}", index * 3, "x" * (index % 17)) for index in range(1, 201)]
            with conn.cursor() as insert:
                insert.executemany(
                    f"insert into {TABLE} (id, name, amount, note) values (%s, %s, %s, %s)",
                    rows,
                )
            cur.execute(f"select count(*), sum(amount), min(amount), max(amount) from {TABLE}")
            count, total, low, high = cur.fetchone()
            assert (count, total, low, high) == (200, 60300, 3, 600)
            check("extended protocol, parameterized batch insert, aggregate")

            cur.execute(f"select id, name from {TABLE} where id = %s", (77,))
            assert cur.fetchone() == (77, "row-77")
            check("parameterized point query")

            cur.execute(f"select count(*) from {TABLE} where amount between %s and %s", (300, 900))
            assert cur.fetchone()[0] == 101
            check("range predicate")

            cur.execute("BEGIN")
            cur.execute(f"insert into {TABLE} (id, name) values (%s, %s)", (999, "rollback"))
            cur.execute(f"select count(*) from {TABLE}")
            assert cur.fetchone()[0] == 201
            cur.execute("ROLLBACK")
            cur.execute(f"select count(*) from {TABLE}")
            assert cur.fetchone()[0] == 200
            check("transaction rollback through extended protocol")

            cur.execute("BEGIN")
            cur.execute(f"insert into {TABLE} (id, name) values (%s, %s)", (999, "commit"))
            cur.execute("COMMIT")
            cur.execute(f"select count(*) from {TABLE}")
            assert cur.fetchone()[0] == 201
            cur.execute(f"delete from {TABLE} where id = %s", (999,))
            check("transaction commit")

            cur.execute(f"select * from {TABLE} where id = %s", (1,))
            assert cur.fetchone()[0] == 1
            check("result text framing")

    engine = sa.create_engine(
        f"postgresql+psycopg://{USER}:{PASSWORD}@{HOST}:{PORT}/{DATABASE}"
        f"?sslmode={SSLMODE}" + (f"&sslrootcert={os.environ['SONIC_PG_CA']}" if SSLMODE != "disable" else "")
    )
    with engine.connect() as connection:
        inspector = sa.inspect(connection)
        assert TABLE in inspector.get_table_names()
        columns = {column["name"]: column for column in inspector.get_columns(TABLE)}
        assert columns["id"]["nullable"] is False
        assert str(columns["name"]["type"]).upper() == "TEXT"
        primary = inspector.get_pk_constraint(TABLE)
        assert primary["constrained_columns"] == ["id"]
        check("SQLAlchemy reflection: tables, columns, primary key")

        result = connection.execute(sa.text(f"select count(*) from {TABLE}")).scalar()
        assert result == 200
        check("SQLAlchemy query")

    with connect() as conn:
        conn.autocommit = True
        conn.execute(f"drop table if exists {TABLE}")

    print(f"RESULT {len(checks)} checks passed")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        traceback.print_exc()
        raise SystemExit(1)
