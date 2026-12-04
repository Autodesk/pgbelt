from asyncio import gather
from asyncio import sleep
from collections.abc import Awaitable
from os import getenv

from pgbelt.util.pool import create_pool
from pgbelt.cmd.helpers import run_with_configs
from pgbelt.config.models import DbupgradeConfig
from pgbelt.util.dblink import teardown_dblink
from pgbelt.util.logs import get_logger
from pgbelt.util.pglogical import cleanup_all_pglogical
from pgbelt.util.pglogical import foreign_local_node
from pgbelt.util.pglogical import ForeignNodeError
from pgbelt.util.pglogical import teardown_pgl
from pgbelt.util.pglogical import teardown_replication_set
from pgbelt.util.pglogical import teardown_shared_pglogical
from pgbelt.util.pglogical import teardown_subscription
from asyncpg import Pool
from typer import Option

# Teardown waits this long between dropping pglogical objects and the next
# step (the node, the role, the extension). PGBELT_TEARDOWN_WAIT_SECONDS
# overrides it: pgbelt's own integration tests set 0 to run faster
# (STOPS-8392). Keep the default for real databases.
DEFAULT_TEARDOWN_WAIT_SECONDS = 15.0


def teardown_wait_seconds() -> float:
    """The wait, from PGBELT_TEARDOWN_WAIT_SECONDS; the default if unset or invalid."""
    raw = getenv("PGBELT_TEARDOWN_WAIT_SECONDS")
    if raw is None:
        return DEFAULT_TEARDOWN_WAIT_SECONDS
    try:
        seconds = float(raw)
    except ValueError:
        return DEFAULT_TEARDOWN_WAIT_SECONDS
    return seconds if seconds >= 0 else DEFAULT_TEARDOWN_WAIT_SECONDS


async def _refuse_full_with_foreign_node(pools: list[tuple[Pool, str]]) -> None:
    """
    --full drops the pglogical extension, and with it every node. Refuse
    before changing anything if a database has a node pgbelt didn't create
    (STOPS-8378).
    """
    for pool, side in pools:
        node = await foreign_local_node(pool)
        if node is not None:
            raise ForeignNodeError(
                f"The {side} database has pglogical node {node['node_name']}, "
                f"which pgbelt didn't create. --full drops the pglogical "
                f"extension, which would drop that node too. Run without --full."
            )


@run_with_configs(skip_dst=True)
async def teardown_back_replication(config_future: Awaitable[DbupgradeConfig]):
    """
    Stops pglogical replication from the destination database to the source.
    You should only do this once you are certain a rollback will not be required.
    """
    conf = await config_future
    async with create_pool(conf.src.root_uri, min_size=1) as src_pool:
        logger = get_logger(conf.db, conf.dc, "teardown.src")
        await teardown_subscription(src_pool, conf.back_subscription, logger)


@run_with_configs(skip_src=True)
async def teardown_forward_replication(config_future: Awaitable[DbupgradeConfig]):
    """
    Stops pglogical replication from the source database to the destination.
    This should be done during your migration downtime before writes are allowed
    to the destination.
    """
    conf = await config_future
    async with create_pool(conf.dst.root_uri, min_size=1) as dst_pool:
        logger = get_logger(conf.db, conf.dc, "teardown.dst")
        await teardown_subscription(dst_pool, conf.forward_subscription, logger)


@run_with_configs
async def teardown(
    config_future: Awaitable[DbupgradeConfig],
    full: bool = Option(False, help="Remove pglogical and dblink extensions"),
):
    """
    Removes all pglogical configuration from both databases. If any replication is
    configured this will stop it. It will also drop the pglogical user.

    When other pgbelt migrations still use a database, for example other schemas
    from the same schema_names config, only this migration's replication is removed.
    The shared node, pglogical user and extensions stay until the last one is torn down.

    If run with --full the pglogical and dblink extensions will be dropped.
    --full refuses to run if a database has a pglogical node pgbelt didn't
    create, which pgbelt never drops.

    WARNING: running with --full may cause the database to lock up. You should be
    prepared to reboot the database if you do this.
    """
    conf = await config_future
    pools = await gather(
        create_pool(conf.src.root_uri, min_size=1),
        create_pool(conf.dst.root_uri, min_size=1),
    )
    src_root_pool, dst_root_pool = pools

    try:
        src_logger = get_logger(conf.db, conf.dc, "teardown.src")
        dst_logger = get_logger(conf.db, conf.dc, "teardown.dst")

        if full:
            await _refuse_full_with_foreign_node(
                [(src_root_pool, "source"), (dst_root_pool, "destination")]
            )

        await gather(
            teardown_subscription(src_root_pool, conf.back_subscription, src_logger),
            teardown_subscription(dst_root_pool, conf.forward_subscription, dst_logger),
        )

        await gather(
            teardown_replication_set(src_root_pool, src_logger, conf.replication_set),
            teardown_replication_set(dst_root_pool, dst_logger, conf.replication_set),
        )
        await sleep(teardown_wait_seconds())

        src_unused, dst_unused = await gather(
            teardown_shared_pglogical(
                src_root_pool,
                "pg1",
                conf.tables,
                conf.schema_name,
                src_logger,
                conf.src.pglogical_user.name,
            ),
            teardown_shared_pglogical(
                dst_root_pool,
                "pg2",
                conf.tables,
                conf.schema_name,
                dst_logger,
                conf.dst.pglogical_user.name,
            ),
        )

        if full:
            await sleep(teardown_wait_seconds())

            unused = [
                (pool, logger)
                for pool, logger, is_unused in [
                    (src_root_pool, src_logger, src_unused),
                    (dst_root_pool, dst_logger, dst_unused),
                ]
                if is_unused
            ]
            await gather(*[teardown_dblink(pool, logger) for pool, logger in unused])
            await gather(*[teardown_pgl(pool, logger) for pool, logger in unused])
    finally:
        await gather(*[p.close() for p in pools])


@run_with_configs(skip_dst=True)
async def cleanup_previous_config(
    config_future: Awaitable[DbupgradeConfig],
    full: bool = Option(False, help="Remove pglogical extension"),
):
    """
    Removes any pglogical configuration left over from a previous migration on the
    source database. This is useful when the source database was previously a
    destination in an earlier migration and still has pglogical artifacts.

    Tries to clean up all pglogical subscriptions, replication sets, nodes, and the
    pglogical role regardless of what role the database previously played.

    If run with --full the pglogical extension will be dropped. --full refuses
    to run if the database has a pglogical node pgbelt didn't create.

    WARNING: running with --full may cause the database to lock up. You should be
    prepared to reboot the database if you do this.
    """
    conf = await config_future
    async with create_pool(conf.src.root_uri, min_size=1) as src_pool:
        logger = get_logger(conf.db, conf.dc, "cleanup.src")
        if full:
            await _refuse_full_with_foreign_node([(src_pool, "source")])
        await cleanup_all_pglogical(
            src_pool,
            conf.tables,
            conf.schema_name,
            logger,
            conf.src.pglogical_user.name,
        )

        if full:
            await sleep(teardown_wait_seconds())
            await teardown_pgl(src_pool, logger)


COMMANDS = [
    teardown_back_replication,
    teardown_forward_replication,
    teardown,
    cleanup_previous_config,
]
