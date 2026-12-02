"""Tests for pgbelt.util.postgres.get_active_connections."""

import logging

import pytest
from pgbelt.util.postgres import get_active_connections


class _FakePool:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    async def fetch(self, query, *args):
        self.calls.append((query, args))
        return self.rows


def _row(usename, application_name, count):
    return {
        "usename": usename,
        "application_name": application_name,
        "conn_count": count,
    }


@pytest.mark.asyncio
async def test_excludes_own_session_and_root_user():
    pool = _FakePool([])
    await get_active_connections(
        pool,
        logging.getLogger("test"),
        exclude_users=["datadog"],
        exclude_patterns=["%repuser%"],
        root_user="dbadmin",
    )
    query, (users, patterns) = pool.calls[0]
    assert "pid <> pg_backend_pid()" in query
    assert users == ["rdsadmin", "postgres", "dbadmin", "datadog"]
    assert patterns == ["%repuser%"]


@pytest.mark.asyncio
async def test_without_root_user_keeps_the_default_exclusions():
    pool = _FakePool([])
    await get_active_connections(pool, logging.getLogger("test"))
    _, (users, patterns) = pool.calls[0]
    assert users == ["rdsadmin", "postgres"]
    assert patterns == []


@pytest.mark.asyncio
async def test_groups_by_user_and_application_name():
    pool = _FakePool(
        [
            _row("owner", "", 1),
            _row("pglogical", "pg1_pg2_copy", 1),
            _row("pglogical", None, 2),
        ]
    )
    result = await get_active_connections(pool, logging.getLogger("test"))
    assert result["count"] == 4
    assert result["usernames"] == {"owner": 1, "pglogical": 3}
    assert result["connections"] == [
        {"usename": "owner", "application_name": "", "count": 1},
        {"usename": "pglogical", "application_name": "pg1_pg2_copy", "count": 1},
        {"usename": "pglogical", "application_name": "", "count": 2},
    ]


def test_connections_tags_pgbelt_users():
    from types import SimpleNamespace

    from pgbelt.cmd.connections import _tag_pgbelt_users

    side = SimpleNamespace(
        owner_user=SimpleNamespace(name="owner"),
        pglogical_user=SimpleNamespace(name="pglogical"),
    )
    groups = [
        {"usename": "owner", "application_name": "", "count": 1},
        {"usename": "pglogical", "application_name": "pg1_pg2_copy", "count": 1},
        {"usename": "app", "application_name": "web", "count": 3},
    ]
    _tag_pgbelt_users(groups, side)
    assert [g["pgbelt_user"] for g in groups] == ["owner", "pglogical", None]
