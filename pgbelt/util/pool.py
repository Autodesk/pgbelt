"""Connections opened by pgbelt, named so they can be told apart.

Every connection pgbelt opens has application_name ``pgbelt``: asyncpg
pools and connections through ``server_settings``, and psql / pg_dump
subprocesses through ``PGAPPNAME``. Tools that count connections, such as
PGBaaS's monitor, can then tell pgbelt's sessions from an application's
that uses the same role.

The DSN pgbelt gives pglogical for its nodes isn't changed: pglogical names
its own replication connections after the subscription, and pgbelt finds
them by that name.
"""
import os

import asyncpg

PGBELT_APPLICATION_NAME = "pgbelt"


def _server_settings(server_settings: dict | None) -> dict:
    return {"application_name": PGBELT_APPLICATION_NAME, **(server_settings or {})}


def create_pool(*args, server_settings: dict | None = None, **kwargs):
    """asyncpg.create_pool, with application_name set to pgbelt."""
    return asyncpg.create_pool(
        *args, server_settings=_server_settings(server_settings), **kwargs
    )


async def connect(*args, server_settings: dict | None = None, **kwargs):
    """asyncpg.connect, with application_name set to pgbelt."""
    return await asyncpg.connect(
        *args, server_settings=_server_settings(server_settings), **kwargs
    )


def subprocess_env() -> dict[str, str]:
    """Environment for psql / pg_dump subprocesses, with PGAPPNAME set to pgbelt."""
    return {**os.environ, "PGAPPNAME": PGBELT_APPLICATION_NAME}
