"""pgbelt names every connection it opens (pgbelt.util.pool)."""
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from pgbelt.util import pool


def test_create_pool_sets_application_name():
    with patch("pgbelt.util.pool.asyncpg.create_pool") as create:
        pool.create_pool("postgresql://h/db", min_size=1)
    create.assert_called_once_with(
        "postgresql://h/db",
        server_settings={"application_name": "pgbelt"},
        min_size=1,
    )


def test_create_pool_keeps_other_server_settings():
    with patch("pgbelt.util.pool.asyncpg.create_pool") as create:
        pool.create_pool("dsn", server_settings={"statement_timeout": "0"})
    assert create.call_args.kwargs["server_settings"] == {
        "application_name": "pgbelt",
        "statement_timeout": "0",
    }


@pytest.mark.asyncio
async def test_connect_sets_application_name():
    with patch("pgbelt.util.pool.asyncpg.connect", new=AsyncMock()) as conn:
        await pool.connect("dsn", timeout=5)
    conn.assert_awaited_once_with(
        "dsn", server_settings={"application_name": "pgbelt"}, timeout=5
    )


def test_subprocess_env_sets_pgappname(monkeypatch):
    monkeypatch.setenv("PGAPPNAME", "something-else")
    monkeypatch.setenv("KEEP_ME", "1")
    env = pool.subprocess_env()
    assert env["PGAPPNAME"] == "pgbelt"
    assert env["KEEP_ME"] == "1"
