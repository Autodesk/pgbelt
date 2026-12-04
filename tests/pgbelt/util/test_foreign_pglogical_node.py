"""Helpers for a pglogical node pgbelt didn't create (STOPS-8378)."""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from pgbelt.util import pglogical
from pgbelt.util.pglogical import dsn_user
from pgbelt.util.pglogical import foreign_node_message
from pgbelt.util.pglogical import redact_dsn


@pytest.mark.parametrize(
    "dsn,expected",
    [
        (
            "host=a port=5432 dbname=x user=dms password=s3cr3t sslmode=require",
            "host=a port=5432 dbname=x user=dms password=*** sslmode=require",
        ),
        ("host=a password='a b\\'c' user=dms", "host=a password=*** user=dms"),
        ("host=a PASSWORD = s3cr3t", "host=a PASSWORD = ***"),
        ("postgresql://dms:p%40ss@h:5432/x", "postgresql://dms:***@h:5432/x"),
        ("postgresql://dms@h:5432/x", "postgresql://dms@h:5432/x"),
        ("dummy", "dummy"),
        ("", ""),
        (None, None),
    ],
)
def test_redact_dsn(dsn, expected):
    assert redact_dsn(dsn) == expected


@pytest.mark.parametrize(
    "dsn,expected",
    [
        ("host=a user=pglogical password=x", "pglogical"),
        ("user='dms' host=a", "dms"),
        ("host=a dbuser=nope", None),
        ("postgres://dms:x@h/db", "dms"),
        ("postgresql://dms@h/db", "dms"),
        ("dummy", None),
        (None, None),
    ],
)
def test_dsn_user(dsn, expected):
    assert dsn_user(dsn) == expected


def test_foreign_node_message_never_shows_the_password():
    message = foreign_node_message(
        "serv_res_id_1785", "host=a user=dms password=s3cr3t", "connection refused"
    )
    assert "s3cr3t" not in message
    assert "password=***" in message
    assert "connection refused" in message
    assert "SELECT pglogical.drop_node('serv_res_id_1785');" in message


# The flows below patch the catalog lookups; the integration test runs them
# against real databases.


@asynccontextmanager
async def _no_lock(pool):
    yield


@pytest.fixture
def unlocked():
    with patch.object(pglogical, "shared_objects_lock", _no_lock):
        yield


@pytest.mark.asyncio
async def test_configure_node_uses_a_working_foreign_node(unlocked):
    pool = MagicMock()
    with (
        patch.object(pglogical, "local_node_name", AsyncMock(return_value="dms")),
        patch.object(
            pglogical, "require_usable_node", AsyncMock(return_value="dms")
        ) as require,
    ):
        await pglogical.configure_node(pool, "pg1", "host=a", MagicMock())
    require.assert_awaited_once()
    pool.acquire.assert_not_called()  # no create_node


@pytest.mark.asyncio
async def test_configure_node_refuses_a_broken_foreign_node(unlocked):
    with (
        patch.object(pglogical, "local_node_name", AsyncMock(return_value="dms")),
        patch.object(
            pglogical,
            "require_usable_node",
            AsyncMock(side_effect=pglogical.ForeignNodeError("broken")),
        ),
    ):
        with pytest.raises(pglogical.ForeignNodeError):
            await pglogical.configure_node(MagicMock(), "pg1", "host=a", MagicMock())


@pytest.mark.asyncio
async def test_require_usable_node_raises_without_the_password():
    node = {"node_name": "dms", "if_dsn": "host=a user=dms password=s3cr3t"}
    with (
        patch.object(pglogical, "foreign_local_node", AsyncMock(return_value=node)),
        patch.object(
            pglogical,
            "check_node_interface",
            AsyncMock(return_value=(False, "connection refused")),
        ),
    ):
        with pytest.raises(pglogical.ForeignNodeError) as err:
            await pglogical.require_usable_node(MagicMock(), MagicMock())
    assert "s3cr3t" not in str(err.value)
    assert "dms" in str(err.value)


@pytest.mark.asyncio
async def test_require_usable_node_without_a_foreign_node():
    with patch.object(pglogical, "foreign_local_node", AsyncMock(return_value=None)):
        assert await pglogical.require_usable_node(MagicMock(), MagicMock()) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "leftover,cleaned", [("pg2", True), ("pg1", False), ("dms", False), (None, False)]
)
async def test_cleanup_leftover_keeps_a_foreign_node(unlocked, leftover, cleaned):
    with (
        patch.object(pglogical, "local_node_name", AsyncMock(return_value=leftover)),
        patch.object(pglogical, "cleanup_all_pglogical", AsyncMock()) as cleanup,
    ):
        await pglogical.cleanup_leftover_pglogical(
            MagicMock(), "pg1", [], "public", MagicMock(), "pgbelt"
        )
    assert cleanup.await_count == (1 if cleaned else 0)


@pytest.mark.asyncio
async def test_teardown_never_drops_a_foreign_node(unlocked):
    with (
        patch.object(pglogical, "revoke_pgl", AsyncMock()) as revoke,
        patch.object(pglogical, "pgbelt_objects_remaining", AsyncMock(return_value=0)),
        patch.object(
            pglogical, "pglogical_grants_remaining", AsyncMock(return_value=0)
        ),
        patch.object(pglogical, "local_node_name", AsyncMock(return_value="dms")),
        patch.object(pglogical, "teardown_node", AsyncMock()) as drop_node,
    ):
        dropped = await pglogical.teardown_shared_pglogical(
            MagicMock(), "pg1", [], "public", MagicMock(), "pgbelt"
        )
    assert dropped is False
    drop_node.assert_not_awaited()
    # The role is still revoked and dropped (unless the node uses it, which
    # revoke_pgl checks).
    assert revoke.await_args_list[-1].kwargs.get("drop_role", True) is True


@pytest.mark.asyncio
async def test_teardown_drops_its_own_node(unlocked):
    with (
        patch.object(pglogical, "revoke_pgl", AsyncMock()),
        patch.object(pglogical, "pgbelt_objects_remaining", AsyncMock(return_value=0)),
        patch.object(
            pglogical, "pglogical_grants_remaining", AsyncMock(return_value=0)
        ),
        patch.object(pglogical, "local_node_name", AsyncMock(return_value="pg1")),
        patch.object(pglogical, "teardown_node", AsyncMock()) as drop_node,
    ):
        assert await pglogical.teardown_shared_pglogical(
            MagicMock(), "pg1", [], "public", MagicMock(), "pgbelt"
        )
    drop_node.assert_awaited_once()


@pytest.mark.asyncio
async def test_revoke_leaves_a_role_the_foreign_node_uses():
    pool = MagicMock()
    with (
        patch.object(
            pglogical, "pglogical_role_status", AsyncMock(return_value="legacy")
        ),
        patch.object(pglogical, "foreign_node_uses_role", AsyncMock(return_value=True)),
    ):
        await pglogical.revoke_pgl(pool, [], "public", MagicMock(), "pglogical")
    pool.acquire.assert_not_called()


@pytest.mark.asyncio
async def test_foreign_node_uses_role_by_interface_user():
    node = {"node_name": "dms", "if_dsn": "host=a user=pglogical password=x"}
    pool = MagicMock()
    pool.fetchval = AsyncMock(return_value=False)
    with patch.object(pglogical, "foreign_local_node", AsyncMock(return_value=node)):
        assert await pglogical.foreign_node_uses_role(pool, "pglogical") is True
        assert await pglogical.foreign_node_uses_role(pool, "pgbelt") is False
    with patch.object(pglogical, "foreign_local_node", AsyncMock(return_value=None)):
        assert await pglogical.foreign_node_uses_role(pool, "pglogical") is False
