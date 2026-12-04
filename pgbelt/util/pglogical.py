import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from logging import Logger
from typing import Literal

from asyncpg import Pool
from asyncpg.exceptions import DuplicateObjectError
from asyncpg.exceptions import InternalServerError
from asyncpg.exceptions import InvalidParameterValueError
from asyncpg.exceptions import InvalidSchemaNameError
from asyncpg.exceptions import ObjectNotInPrerequisiteStateError
from asyncpg.exceptions import UndefinedFunctionError
from asyncpg.exceptions import UndefinedObjectError
from asyncpg.exceptions import UndefinedTableError
from asyncpg.exceptions import UniqueViolationError
from pgbelt.util.dblink import check_connectivity_via_dblink
from pgbelt.util.dblink import ensure_dblink

# Key for the advisory lock that serializes changes to the objects every pgbelt
# migration in a database shares: the pglogical role, extension and node.
SHARED_OBJECTS_LOCK_KEY = 7_406_171_123


# Comment Setup puts on the pglogical role it creates, so pgbelt can tell its
# own role from another role that only has the same name.
PGBELT_ROLE_COMMENT = "pglogical role created by pgbelt"
# Before pgbelt marked its role, it always named it pglogical. Legacy support:
# a role with that name and no marker is treated as pgbelt's, as it always
# was, so migrations set up by an older pgbelt version keep working.
LEGACY_PGLOGICAL_ROLE = "pglogical"

# absent: no role with that name. pgbelt: created by pgbelt (marked).
# legacy: unmarked, named pglogical. foreign: unmarked, any other name, so
# someone else's role, which pgbelt never uses, changes or drops.
RoleStatus = Literal["absent", "pgbelt", "legacy", "foreign"]


class PglogicalRoleTakenError(Exception):
    """The configured pglogical role exists and pgbelt didn't create it."""


# pglogical allows one local node per database. pgbelt names its node pg1 on
# the source and pg2 on the destination. A local node with any other name was
# made by another tool, for example AWS DMS's pglogical CDC (STOPS-8378).
PGBELT_NODE_NAMES = ("pg1", "pg2")


class ForeignNodeError(Exception):
    """The database's pglogical node isn't pgbelt's, and pgbelt can't use it."""


_DSN_PASSWORD = re.compile(r"(password\s*=\s*)('(?:[^'\\]|\\.)*'|\S+)", re.IGNORECASE)
_URI_PASSWORD = re.compile(r"(://[^:/@\s]*:)([^@\s]*)(@)")
_DSN_USER = re.compile(r"(?:^|\s)user\s*=\s*('(?:[^'\\]|\\.)*'|\S+)", re.IGNORECASE)
_URI_USER = re.compile(r"^postgres(?:ql)?://([^:/@\s]+)[:@]", re.IGNORECASE)


def redact_dsn(dsn: str | None) -> str | None:
    """``dsn`` with its password replaced by ``***``, key=value or URI form."""
    if not dsn:
        return dsn
    return _URI_PASSWORD.sub(r"\1***\3", _DSN_PASSWORD.sub(r"\1***", dsn))


def dsn_user(dsn: str | None) -> str | None:
    """The user a connection string names, or None if it names none."""
    if not dsn:
        return None
    match = _DSN_USER.search(dsn) or _URI_USER.search(dsn)
    if not match:
        return None
    return match.group(1).strip("'")


def quote_role(role: str) -> str:
    """Quote a role name for use as an identifier in SQL."""
    return '"' + role.replace('"', '""') + '"'


async def pglogical_role_status(pool: Pool, role: str) -> RoleStatus:
    """Whether pgbelt's pglogical role (``role``) exists and who created it."""
    row = await pool.fetchrow(
        "SELECT shobj_description(oid, 'pg_authid') AS comment "
        "FROM pg_roles WHERE rolname = $1;",
        role,
    )
    if row is None:
        return "absent"
    if row["comment"] == PGBELT_ROLE_COMMENT:
        return "pgbelt"
    if role == LEGACY_PGLOGICAL_ROLE:
        return "legacy"
    return "foreign"


def role_taken_message(role: str) -> str:
    return (
        f"Role {role} already exists and wasn't created by pgbelt, so pgbelt "
        f"won't use, change or drop it. Set pglogical_user to a name that "
        f"isn't taken, or drop the role {role} if nothing needs it."
    )


@asynccontextmanager
async def shared_objects_lock(pool: Pool) -> AsyncIterator[None]:
    """
    Hold a session advisory lock while changing shared pglogical objects, so
    migrations for different schemas in the same database can run in parallel.
    """
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1);", SHARED_OBJECTS_LOCK_KEY)
        try:
            yield
        finally:
            await conn.execute(
                "SELECT pg_advisory_unlock($1);", SHARED_OBJECTS_LOCK_KEY
            )


async def configure_pgl(
    pool: Pool, pgl_pw: str, logger: Logger, owner_user: str, role: str
) -> None:
    """
    Set up pgbelt's pglogical role (the config's pglogical_user, ``role``),
    grant it superuser and replication, create the extension and grant USAGE
    to its schema to the owner user.
    """
    async with shared_objects_lock(pool):
        await _configure_pgl(pool, pgl_pw, logger, owner_user, role)


async def _configure_pgl(
    pool: Pool, pgl_pw: str, logger: Logger, owner_user: str, role: str
) -> None:
    logger.info(f"Creating pglogical user {role} and extension...")
    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    f"CREATE ROLE {quote_role(role)} LOGIN ENCRYPTED PASSWORD '{pgl_pw}';"
                )
                await conn.execute(
                    f"COMMENT ON ROLE {quote_role(role)} IS '{PGBELT_ROLE_COMMENT}';"
                )
                logger.debug(f"pglogical user {role} created")
    except DuplicateObjectError:
        # Check before granting anything: a role someone else created must
        # not get pgbelt's privileges.
        status = await pglogical_role_status(pool, role)
        if status == "foreign":
            raise PglogicalRoleTakenError(role_taken_message(role))
        if status == "legacy":
            logger.warning(
                f"pglogical user {role} already exists without pgbelt's marker. "
                f"Using it, as older pgbelt versions did (legacy support)."
            )
        else:
            logger.debug(f"pglogical user {role} already created")

    # Check if the database is RDS
    async with pool.acquire() as conn:
        async with conn.transaction():
            pg_roles = await conn.fetch("SELECT rolname FROM pg_roles;")

    is_rds = "rdsadmin" in [i[0] for i in pg_roles]

    # If this is an RDS Database, grant rds_superuser and rds_replication
    if is_rds:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(f"GRANT rds_superuser TO {quote_role(role)};")
                await conn.execute(f"GRANT rds_replication TO {quote_role(role)};")
    # If this is not an RDS database, just ensure the user is a superuser
    else:
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute(f"ALTER USER {quote_role(role)} WITH SUPERUSER;")

    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute("CREATE EXTENSION pglogical;")
                logger.debug("pglogical extension created")
            except DuplicateObjectError:
                logger.debug("pglogical extension already created")

    # TODO: Somehow test for this working in our integration test.
    #     We need to make the DBs have a separate schema owner role to test this.
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(f"GRANT USAGE ON SCHEMA pglogical TO {owner_user};")
            logger.debug(
                f"GRANTed USAGE ON pglogical schema to Schema Owner {owner_user}"
            )


async def grant_pgl(
    pool: Pool, tables: list[str], schema: str, logger: Logger, role: str
) -> None:
    """
    Grant pgbelt's pglogical role (``role``) access to the data

    TODO: This should instead find all tables and sequences owned by the currently connected user
    and grant to each individually. Then we can call this for every known dsn and we won't miss
    any grants to pglogical because of weird ownership stuff.
    """
    logger.info(f"Granting data permissions to {role}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            if tables:
                tables_with_schema = [f'{schema}."{table}"' for table in tables]
                await conn.execute(
                    f"GRANT ALL ON TABLE {','.join(tables_with_schema)} "
                    f"TO {quote_role(role)};"
                )
            else:
                await conn.execute(
                    f"GRANT ALL ON ALL TABLES IN SCHEMA {schema} TO {quote_role(role)};"
                )
            await conn.execute(
                f"GRANT ALL ON ALL SEQUENCES IN SCHEMA {schema} TO {quote_role(role)};"
            )
            logger.debug("pglogical data grants complete")


async def configure_replication_set(
    pool: Pool,
    tables: list[str],
    schema: str,
    logger: Logger,
    set_name: str = "pgbelt",
) -> None:
    """
    Add each table in the given list to the named replication set
    """
    logger.info(f"Creating new replication set '{set_name}'")
    async with pool.acquire() as conn:
        try:
            await conn.execute(
                f"SELECT pglogical.create_replication_set('{set_name}');"
            )
            logger.debug(f"Created the '{set_name}' replication set")
        except Exception as e:
            logger.debug(f"Could not create replication set '{set_name}': {e}")

    logger.info(
        f"Configuring '{set_name}' replication set with tables from schema {schema}: {tables}"
    )
    for table in tables:
        async with pool.acquire() as conn:
            async with conn.transaction():
                try:
                    await conn.execute(
                        f"SELECT pglogical.replication_set_add_table('{set_name}', '\"{schema}\".\"{table}\"');"
                    )
                    logger.debug(
                        f"Table '{table}' added to '{set_name}' replication set from schema {schema}"
                    )
                except UniqueViolationError:
                    logger.debug(
                        f"Table '{table}' already in '{set_name}' replication set from schema {schema}"
                    )


async def configure_node(pool: Pool, name: str, dsn: str, logger: Logger) -> None:
    """
    Set up a pglogical node. pglogical allows one node per database, so every
    migration in a database shares it. If another tool already made the
    node, pgbelt uses it when its interface connection string works, and
    raises ForeignNodeError otherwise (STOPS-8378).
    """
    logger.info(f"Configuring node {name}...")
    async with shared_objects_lock(pool):
        existing = await local_node_name(pool)
        if existing == name:
            logger.debug(f"Node {name} already exists")
            return
        if existing is not None and existing not in PGBELT_NODE_NAMES:
            await _adopt_foreign_node(pool, existing, logger)
            return
        async with pool.acquire() as conn:
            async with conn.transaction():
                try:
                    await conn.execute(
                        f"""SELECT pglogical.create_node(
                            node_name:='{name}',
                            dsn:='{dsn}'
                        );"""
                    )
                    logger.debug(f"Node {name} created")
                except InternalServerError as e:
                    if f"node {name} already exists" in str(e):
                        logger.debug(f"Node {name} already exists")
                    else:
                        raise e


async def local_node(pool: Pool) -> dict | None:
    """
    This database's pglogical node: ``node_id``, ``node_name``, and its local
    interface's ``if_name`` and ``if_dsn``. None if it has no node.
    """
    try:
        row = await pool.fetchrow("""SELECT n.node_id, n.node_name, i.if_name, i.if_dsn
            FROM pglogical.local_node l
            JOIN pglogical.node n ON n.node_id = l.node_id
            LEFT JOIN pglogical.node_interface i
                ON i.if_id = l.node_local_interface;""")
    except (InvalidSchemaNameError, UndefinedTableError):
        return None
    return dict(row) if row else None


async def foreign_local_node(pool: Pool) -> dict | None:
    """This database's pglogical node if pgbelt didn't create it, else None."""
    node = await local_node(pool)
    if node is None or node["node_name"] in PGBELT_NODE_NAMES:
        return None
    return node


async def check_node_interface(
    pool: Pool, dsn: str | None, logger: Logger
) -> tuple[bool, str | None]:
    """
    Whether this database can connect to itself with a node's interface
    connection string, as pglogical does for a table copy or re-sync. Tested
    from the database server with dblink, which pgbelt creates if needed.
    Returns ``(ok, error)``; the error never contains the password.
    """
    if not dsn or not dsn.strip():
        return False, "the node has no interface connection string"
    try:
        await ensure_dblink(pool, logger)
    except Exception as e:
        return False, f"could not create dblink to test it: {type(e).__name__}: {e}"
    ok, error = await check_connectivity_via_dblink(pool, dsn, logger)
    return ok, redact_dsn(error)


def foreign_node_message(node_name: str, dsn: str | None, error: str | None) -> str:
    """What's wrong with a node pgbelt can't use, and how to fix it."""
    return (
        f"This database already has pglogical node {node_name}, which pgbelt "
        f"didn't create. pglogical allows one node per database, so pgbelt "
        f"would use it, but its interface connection string "
        f"({redact_dsn(dsn) or 'none'}) doesn't work: {error}. pglogical uses "
        f"it to copy and re-sync tables. Give the node a working interface "
        f"that reaches this database, or stop the tool that uses it and drop "
        f"it: SELECT pglogical.drop_node('{node_name}');"
    )


async def foreign_node_uses_role(pool: Pool, role: str) -> bool:
    """
    Whether a pglogical node pgbelt didn't create uses ``role``: its
    interface connects as ``role``, or a replication connection that isn't
    pgbelt's does. pgbelt then leaves the role, and its privileges, alone.
    """
    node = await foreign_local_node(pool)
    if node is None:
        return False
    if dsn_user(node.get("if_dsn")) == role:
        return True
    return bool(
        await pool.fetchval(
            """SELECT EXISTS (
                SELECT 1 FROM pg_stat_replication
                WHERE usename = $1
                  AND application_name NOT LIKE 'pg1\\_pg2%'
                  AND application_name NOT LIKE 'pg2\\_pg1%');""",
            role,
        )
    )


async def foreign_node_report(pool: Pool, role: str, logger: Logger) -> dict | None:
    """
    For precheck: this database's pglogical node if pgbelt didn't create it,
    with what Setup needs to know to use it. None if there's no such node.

    ``interface_ok`` says whether its interface connection string works (see
    check_node_interface). Setup uses the node only if it does. Also lists
    its replication sets, the replication slots and active walsenders in this
    database that aren't pgbelt's, and whether it uses pgbelt's pglogical
    role.
    """
    node = await foreign_local_node(pool)
    if node is None:
        return None
    logger.info(f"Found pglogical node {node['node_name']}, not created by pgbelt")
    ok, error = await check_node_interface(pool, node.get("if_dsn"), logger)
    sets = await pool.fetch(
        "SELECT set_name FROM pglogical.replication_set "
        "WHERE set_nodeid = $1 ORDER BY set_name;",
        node["node_id"],
    )
    slots = await pool.fetch(
        """SELECT slot_name, plugin, active FROM pg_replication_slots
        WHERE database = current_database()
          AND slot_name NOT LIKE '%pg1\\_pg2%'
          AND slot_name NOT LIKE '%pg2\\_pg1%'
        ORDER BY slot_name;"""
    )
    walsenders = await pool.fetch("""SELECT r.application_name, r.usename, r.state,
            host(r.client_addr) AS client_addr
        FROM pg_stat_replication r
        JOIN pg_stat_activity a ON a.pid = r.pid
        WHERE a.datname = current_database()
          AND r.application_name NOT LIKE 'pg1\\_pg2%'
          AND r.application_name NOT LIKE 'pg2\\_pg1%'
        ORDER BY r.application_name;""")
    return {
        "name": node["node_name"],
        "interface_name": node.get("if_name"),
        "interface_dsn": redact_dsn(node.get("if_dsn")),
        "interface_ok": ok,
        "interface_error": error,
        "replication_sets": [r["set_name"] for r in sets],
        "slots": [dict(r) for r in slots],
        "walsenders": [dict(r) for r in walsenders],
        "uses_pglogical_role": await foreign_node_uses_role(pool, role),
    }


async def require_usable_node(pool: Pool, logger: Logger) -> str | None:
    """
    Raise ForeignNodeError if this database has a pglogical node pgbelt didn't
    create and its interface connection string doesn't work. Returns that
    node's name if it works, None if there's no such node. Setup calls this
    on both sides before changing anything.
    """
    node = await foreign_local_node(pool)
    if node is None:
        return None
    ok, error = await check_node_interface(pool, node.get("if_dsn"), logger)
    if not ok:
        raise ForeignNodeError(
            foreign_node_message(node["node_name"], node.get("if_dsn"), error)
        )
    return node["node_name"]


async def _adopt_foreign_node(pool: Pool, node_name: str, logger: Logger) -> None:
    """Use another tool's node if its interface works; else raise."""
    await require_usable_node(pool, logger)
    logger.warning(
        f"Using pglogical node {node_name}, which pgbelt didn't create: "
        f"pglogical allows one node per database. pgbelt adds its replication "
        f"set and subscriptions to it, and never drops it."
    )


async def local_node_name(pool: Pool) -> str | None:
    """
    Name of this database's pglogical node, or None if it has none.
    """
    try:
        return await pool.fetchval(
            """SELECT n.node_name FROM pglogical.local_node l
            JOIN pglogical.node n ON n.node_id = l.node_id;"""
        )
    except (InvalidSchemaNameError, UndefinedTableError):
        return None


async def configure_subscription(
    pool: Pool,
    name: str,
    provider_dsn: str,
    logger: Logger,
    replication_set: str = "pgbelt",
) -> None:
    """
    Set up a subscription
    """
    logger.info(f"Configuring subscription {name}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute(
                    f"""SELECT pglogical.create_subscription(
                        subscription_name:='{name}',
                        replication_sets:='{{{replication_set}}}',
                        provider_dsn:='{provider_dsn}',
                        synchronize_structure:=false,
                        synchronize_data:={'true' if name.startswith('pg1') else 'false'},
                        forward_origins:='{{}}'
                    );"""
                )
                logger.debug(f"Subscription {name} created")
            except InvalidParameterValueError as e:
                if f'existing subscription "{name}"' in str(e):
                    logger.debug(f"Subscription {name} already exists")
                else:
                    raise e


async def teardown_subscription(pool: Pool, name: str, logger: Logger) -> None:
    """
    Tear down a subscription
    """
    logger.info(f"Dropping subscription {name}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute(
                    f"SELECT pglogical.drop_subscription('{name}', true);"
                )
                logger.debug(f"Subscription {name} dropped")
            except (InvalidSchemaNameError, UndefinedFunctionError):
                logger.debug(f"Subscription {name} does not exist")


async def teardown_node(pool: Pool, name: str, logger: Logger) -> None:
    """
    Tear down a node
    """
    logger.info(f"Dropping node {name}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute(f"SELECT pglogical.drop_node('{name}', true);")
                logger.debug(f"Node {name} dropped")
            except (InvalidSchemaNameError, UndefinedFunctionError):
                logger.debug(f"Node {name} does not exist")


async def teardown_replication_set(
    pool: Pool, logger: Logger, set_name: str = "pgbelt"
) -> None:
    """
    Tear down the replication_set
    """
    logger.info(f"Dropping replication set '{set_name}'...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute(
                    f"SELECT pglogical.drop_replication_set('{set_name}');"
                )
                logger.debug(f"Replication set '{set_name}' dropped")
            except (
                InvalidSchemaNameError,
                UndefinedFunctionError,
                InternalServerError,
            ):
                logger.debug(f"Replication set '{set_name}' does not exist")
            except ObjectNotInPrerequisiteStateError:
                logger.debug(
                    "pglogical node was already dropped, so we can't drop the replication set. This is okay, keep going."
                )


async def revoke_pgl(
    pool: Pool,
    tables: list[str],
    schema: str,
    logger: Logger,
    role: str,
    drop_role: bool = True,
) -> None:
    """
    Revoke data access permissions from pgbelt's pglogical role (``role``),
    and drop the role unless drop_role is False. Only this role is touched: a
    role named pglogical that pgbelt didn't create is left alone, and so is
    the role if a pglogical node pgbelt didn't create uses it (STOPS-8378).
    """
    if await pglogical_role_status(pool, role) == "foreign":
        logger.warning(
            f"Not revoking from or dropping role {role}: pgbelt didn't create it."
        )
        return
    if await foreign_node_uses_role(pool, role):
        logger.warning(
            f"Not revoking from or dropping role {role}: the pglogical node "
            f"pgbelt didn't create uses it."
        )
        return

    logger.info(f"Revoking data access permissions from {role}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            try:
                await conn.execute(
                    f"REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM {quote_role(role)};"
                )
                await conn.execute(
                    f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {schema} "
                    f"FROM {quote_role(role)};"
                )
                logger.debug("Data access permissions revoked")
            except UndefinedObjectError as e:
                if f'role "{role}" does not exist' in str(e):
                    logger.debug(f"{role} does not exist")
                else:
                    raise e

    if not drop_role:
        return

    logger.info(f"Dropping pglogical role {role}...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(f"DROP ROLE IF EXISTS {quote_role(role)};")
            logger.debug(f"pglogical role {role} dropped")


async def teardown_pgl(pool: Pool, logger: Logger) -> None:
    """
    If they exist, drop the pglogical extension
    """
    logger.info("Dropping pglogical extension...")
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DROP EXTENSION IF EXISTS pglogical;")
            logger.debug("Pglogical extension dropped")


async def cleanup_all_pglogical(
    pool: Pool, tables: list[str], schema: str, logger: Logger, role: str
) -> None:
    """
    Remove all pglogical configuration from a single database, regardless of
    what role (source or destination) it played in a previous migration.

    Tries to drop both subscription names (pg1_pg2 and pg2_pg1) and both node
    names (pg1 and pg2) since we may not know which role the database previously
    played. All teardown functions handle "does not exist" gracefully.
    """
    logger.info("Cleaning up previous pglogical configuration...")

    await teardown_subscription(pool, "pg1_pg2", logger)
    await teardown_subscription(pool, "pg2_pg1", logger)

    await teardown_replication_set(pool, logger)

    await teardown_node(pool, "pg1", logger)
    await teardown_node(pool, "pg2", logger)

    await revoke_pgl(pool, tables, schema, logger, role)


async def cleanup_leftover_pglogical(
    pool: Pool,
    node_name: str,
    tables: list[str],
    schema: str,
    logger: Logger,
    role: str,
) -> None:
    """
    Cleanup for a migration that may share its database with other migrations.
    Removes everything only if the node was left by a previous migration where this
    database played the other role. Otherwise the shared node and the objects of
    migrations already running are left alone, and setup reuses them.
    """
    async with shared_objects_lock(pool):
        leftover = await local_node_name(pool)
        # Another tool's node isn't a leftover: Setup uses it (STOPS-8378).
        if leftover in PGBELT_NODE_NAMES and leftover != node_name:
            logger.info(f"Found node {leftover} from a previous migration")
            await cleanup_all_pglogical(pool, tables, schema, logger, role)


async def teardown_shared_pglogical(
    pool: Pool,
    node_name: str,
    tables: list[str],
    schema: str,
    logger: Logger,
    role: str,
) -> bool:
    """
    Revoke this migration's grants, then drop the node and the pglogical role once
    no pgbelt replication set, subscription or pglogical grant is left in the
    database. Migrations torn down in parallel take turns under the lock, so the
    last one drops them. A node pgbelt didn't create is never dropped.
    Returns True if the node was dropped.
    """
    async with shared_objects_lock(pool):
        await revoke_pgl(pool, tables, schema, logger, role, drop_role=False)
        if await pgbelt_objects_remaining(pool) or await pglogical_grants_remaining(
            pool, role
        ):
            logger.info(
                f"Other pgbelt migrations still use node {node_name}, keeping it"
            )
            return False
        current = await local_node_name(pool)
        if current is not None and current not in PGBELT_NODE_NAMES:
            # STOPS-8378: another tool's node, which Setup used. Never drop it.
            logger.info(f"Keeping pglogical node {current}: pgbelt didn't create it")
            await revoke_pgl(pool, tables, schema, logger, role)
            return False
        await teardown_node(pool, node_name, logger)
        await revoke_pgl(pool, tables, schema, logger, role)
        return True


async def subscription_status(pool: Pool, logger: Logger, name: str) -> str:
    """
    Get the status of the named subscription.
    Status can be initializing, replicating, down, or unconfigured.
    """
    logger.debug(f"checking subscription {name} status")
    try:
        status = await pool.fetchval(
            """SELECT status FROM pglogical.show_subscription_status()
            WHERE subscription_name = $1;""",
            name,
        )
        return status or "unconfigured"
    except (
        InvalidSchemaNameError,
        UndefinedFunctionError,
        ObjectNotInPrerequisiteStateError,
    ):
        return "unconfigured"


async def pgbelt_objects_remaining(pool: Pool) -> int:
    """
    Count the pgbelt replication sets and subscriptions left in a database. The
    shared node, role and extension should only be dropped once this is zero.
    """
    try:
        return await pool.fetchval("""SELECT
                (SELECT count(*) FROM pglogical.replication_set
                    WHERE set_name LIKE 'pgbelt%')
                + (SELECT count(*) FROM pglogical.subscription
                    WHERE sub_name LIKE 'pg1\\_pg2%' OR sub_name LIKE 'pg2\\_pg1%');""")
    except (InvalidSchemaNameError, UndefinedTableError):
        return 0


async def pglogical_grants_remaining(pool: Pool, role: str) -> int:
    """
    Count the tables and sequences in this database pgbelt's pglogical role
    (``role``) still has privileges on, for example from other schemas still
    being migrated.
    """
    return await pool.fetchval(
        """SELECT count(*) FROM pg_class c, aclexplode(c.relacl) a
        WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = $1);""",
        role,
    )


async def src_status(
    pool: Pool,
    logger: Logger,
    forward_subscription: str = "pg1_pg2",
    back_subscription: str = "pg2_pg1",
) -> dict[str, str]:
    """
    Get the status of the back replication subscription and the forward replication lag
    """
    logger.info("checking source status...")
    status = {"pg2_pg1": await subscription_status(pool, logger, back_subscription)}

    server_version = await pool.fetchval("SHOW server_version;")

    logger.debug("checking source to target lag")
    if "9.6" in server_version:
        lag_data = await pool.fetchrow(
            """
            SELECT current_timestamp, application_name,
                pg_xlog_location_diff(pg_current_xlog_location(), pg_stat_replication.sent_location) AS sent_location_lag,
                pg_xlog_location_diff(pg_current_xlog_location(), pg_stat_replication.write_location) AS write_location_lag,
                pg_xlog_location_diff(pg_current_xlog_location(), pg_stat_replication.flush_location) AS flush_location_lag,
                pg_xlog_location_diff(pg_current_xlog_location(), pg_stat_replication.replay_location) AS replay_location_lag
                FROM pg_stat_replication WHERE application_name = $1;""",
            forward_subscription,
        )
    else:
        lag_data = await pool.fetchrow(
            """
            SELECT current_timestamp, application_name,
                pg_wal_lsn_diff(pg_current_wal_lsn(), pg_stat_replication.sent_lsn) AS sent_location_lag,
                pg_wal_lsn_diff(pg_current_wal_lsn(), pg_stat_replication.write_lsn) AS write_location_lag,
                pg_wal_lsn_diff(pg_current_wal_lsn(), pg_stat_replication.flush_lsn) AS flush_location_lag,
                pg_wal_lsn_diff(pg_current_wal_lsn(), pg_stat_replication.replay_lsn) AS replay_location_lag
                FROM pg_stat_replication WHERE application_name = $1;""",
            forward_subscription,
        )

    status["sent_lag"] = str(lag_data[2]) if lag_data else "unknown"
    status["write_lag"] = str(lag_data[3]) if lag_data else "unknown"
    status["flush_lag"] = str(lag_data[4]) if lag_data else "unknown"
    status["replay_lag"] = str(lag_data[5]) if lag_data else "unknown"

    return status


async def dst_status(
    pool: Pool, logger: Logger, forward_subscription: str = "pg1_pg2"
) -> dict[str, str]:
    """
    Get the status of the forward replication subscription
    """
    logger.info("checking target status...")
    return {"pg1_pg2": await subscription_status(pool, logger, forward_subscription)}
