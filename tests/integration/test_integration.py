import contextlib
import io
import os
import json
import subprocess
from time import sleep
from unittest.mock import Mock
from pgbelt.util.dump import _parse_dump_commands
from pgbelt.util.logs import get_logger
from pgbelt.util.postgres import analyze_table_pkeys
from pgbelt.util.pool import connect as pgbelt_connect
from pgbelt.util.pool import create_pool as pgbelt_create_pool
from pgbelt.util.pool import subprocess_env
from pgbelt.util.postgres import precheck_info
from pgbelt.util.pglogical import PGBELT_ROLE_COMMENT
from pgbelt.util.pglogical import ForeignNodeError
from pgbelt.util.pglogical import PglogicalRoleTakenError
from pgbelt.util.pglogical import foreign_node_report
from pgbelt.util.pglogical import local_node_name
from pgbelt.util.pglogical import cleanup_all_pglogical
from pgbelt.util.pglogical import configure_pgl
from pgbelt.util.pglogical import pglogical_role_status
from pgbelt.config.models import DbupgradeConfig

import asyncio

STATUS_TIMEOUT_SECONDS = 120

from asyncpg import create_pool

import pgbelt
import pytest


async def _check_status(
    configs: dict[str, DbupgradeConfig],
    src_dst_status: str,
    dst_src_status: str,
    db: str = None,
):
    # Check status and make sure all are in the correct state
    # ALL sets (or only the given db) must match the src_dst_status and dst_src_status

    dc = list(configs.values())[0].dc
    checked = [c for c in configs.values() if db is None or c.db == db]
    # A schema_names config runs one migration, with its own status row, per schema.
    num_migrations = sum(len(c.expand_schemas()) for c in checked)

    # Sleep 1, repeat until target status is seen or we time out.
    rows = []
    for _ in range(STATUS_TIMEOUT_SECONDS):
        sleep(1)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            await pgbelt.cmd.status.status(db=db, dc=dc, json_mode=True)
        rows = json.loads(buf.getvalue())["results"]

        matches = [
            r
            for r in rows
            if r["forward_replication"] == src_dst_status
            and r["back_replication"] == dst_src_status
        ]
        if len(matches) == num_migrations:
            return

    raise AssertionError(
        f"Timed out waiting for src->dst: {src_dst_status}, dst->src: {dst_src_status} state across {num_migrations} migrations. Ended with: {rows}"
    )


async def _wait_for_initial_sync(configs: dict[str, DbupgradeConfig]):
    """
    pglogical reports a subscription as "replicating" as soon as the apply worker
    runs, while individual tables may still be in their initial copy. Wait until
    every table in pglogical.local_sync_status on the destination is ready ('r'),
    so later steps (e.g. tearing down forward replication) don't race the copy.
    """
    for setname, conf in configs.items():
        assert conf.dst is not None, f"{setname} has no destination config"
        pending: list = []
        for _ in range(STATUS_TIMEOUT_SECONDS):
            async with create_pool(conf.dst.root_uri, min_size=1) as pool:
                pending = await pool.fetch(
                    "SELECT sync_nspname, sync_relname, sync_status "
                    "FROM pglogical.local_sync_status WHERE sync_status <> 'r';"
                )
            if not pending:
                break
            await asyncio.sleep(1)
        else:
            raise AssertionError(
                f"Timed out waiting for pglogical initial sync on {setname}. "
                f"Not ready: {[tuple(r) for r in pending]}"
            )


async def _test_check_connectivity(configs: dict[str, DbupgradeConfig]):
    # Run check_connectivity and make sure all green, no rec
    pgbelt.cmd.convenience.echo = Mock()
    await pgbelt.cmd.convenience.check_connectivity(
        db=None, dc=configs[list(configs.keys())[0]].dc
    )
    check_connectivity_echo_call_arg = pgbelt.cmd.convenience.echo.call_args[0][0]
    assert "\x1b[31m" not in check_connectivity_echo_call_arg

    await _check_status(configs, "unconfigured", "unconfigured")


# A role named pglogical that pgbelt didn't create, with default privileges
# granted to it, like one left by another tool. pgbelt uses its own role (the
# config's pglogical_user) and must leave this one alone.
FOREIGN_PGLOGICAL_ROLE = "pglogical"


async def _add_foreign_pglogical_role(configs: dict[str, DbupgradeConfig]):
    for config in configs.values():
        async with create_pool(config.src.root_uri, min_size=1) as pool:
            await pool.execute(f"""DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{FOREIGN_PGLOGICAL_ROLE}')
                THEN CREATE ROLE {FOREIGN_PGLOGICAL_ROLE} LOGIN PASSWORD 'foreignpw';
                END IF; END $$;""")
            for schema in config.schema_names:
                await pool.execute(
                    f"ALTER DEFAULT PRIVILEGES FOR ROLE {config.src.owner_user.name} "
                    f"IN SCHEMA {schema} GRANT SELECT ON TABLES TO {FOREIGN_PGLOGICAL_ROLE};"
                )


async def _foreign_pglogical_default_acls(config: DbupgradeConfig) -> int:
    async with create_pool(config.src.root_uri, min_size=1) as pool:
        return await pool.fetchval(
            """SELECT count(*) FROM pg_default_acl d, aclexplode(d.defaclacl) a
            WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = $1);""",
            FOREIGN_PGLOGICAL_ROLE,
        )


def _single_schema_config(configs: dict[str, DbupgradeConfig]) -> DbupgradeConfig:
    """A full (not exodus) config with one schema; dict order varies."""
    return next(
        c
        for name, c in configs.items()
        if "exodus" not in name and not c.tables and len(c.schema_names) == 1
    )


async def _test_precheck(configs: dict[str, DbupgradeConfig]):
    # Run precheck and make sure all green, no red
    pgbelt.cmd.preflight.echo = Mock()
    await pgbelt.cmd.preflight.precheck(db=None, dc=configs[list(configs.keys())[0]].dc)
    preflight_echo_call_arg = pgbelt.cmd.preflight.echo.call_args[0][0]
    assert "\x1b[31m" not in preflight_echo_call_arg

    await _check_status(configs, "unconfigured", "unconfigured")


async def _test_schema_load_errors_are_reported(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8386: a statement that fails on the destination is reported, not
    lost: psql runs on past it. (In Dev, a PG14 function with an argument
    named json didn't parse on PG18; both sides are PG16 here, so the
    statement fails another way.)
    """
    conf = _single_schema_config(configs)
    path = pgbelt.util.dump.schema_file(
        conf.schema_dump_key, conf.dc, pgbelt.util.dump.NO_INVALID_NO_INDEX
    )
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(
            "SELECT 1;\n"
            f'CREATE TABLE "{conf.schema_name}".pgbelt_load_error_test (\n'
            f'    id integer REFERENCES "{conf.schema_name}".pgbelt_missing_table);\n'
            "SELECT 2;\n"
        )
    errors = await pgbelt.util.dump.apply_target_schema(
        conf, get_logger(conf.db, conf.dc, "test.load_errors")
    )
    assert len(errors) == 1, errors
    # psql reports the line the statement ends on.
    assert errors[0]["line"] == 3
    assert "pgbelt_missing_table" in errors[0]["error"], errors
    assert "does not exist" in errors[0]["error"], errors


async def _test_keyword_argument_names(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8386: the precheck query finds a source function argument named
    after a keyword only the destination has. Both sides are PG16 here, so
    the destination's keywords are faked; the function query runs for real.
    """

    class _DstWithNewKeyword:
        async def fetch(self, query, *args):
            return [{"word": "pgbelt_kw_test"}]

    conf = _single_schema_config(configs)
    schema = conf.schema_name
    async with pgbelt_create_pool(conf.src.root_uri, min_size=1) as src:
        await src.execute(
            f'CREATE FUNCTION "{schema}".pgbelt_kw_arg_test(pgbelt_kw_test integer, other text)'
            " RETURNS integer LANGUAGE sql AS 'SELECT 1';"
        )
        try:
            found = await pgbelt.util.postgres.keyword_argument_names(
                src, _DstWithNewKeyword(), schema
            )
        finally:
            await src.execute(
                f'DROP FUNCTION "{schema}".pgbelt_kw_arg_test(integer, text);'
            )
    assert found == [
        {
            "function": (
                f"{schema}.pgbelt_kw_arg_test(integer,text)"
                if schema != "public"
                else "pgbelt_kw_arg_test(integer,text)"
            ),
            "argument": "pgbelt_kw_test",
        }
    ], found


async def _test_invalid_indexes(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8388: a failed CREATE UNIQUE INDEX CONCURRENTLY leaves an invalid
    index, which precheck finds and pg_dump leaves out.
    """
    conf = _single_schema_config(configs)
    schema = conf.schema_name
    table = f'"{schema}".pgbelt_invalid_index_test'
    async with pgbelt_create_pool(conf.src.root_uri, min_size=1) as pool:
        await pool.execute(f"CREATE TABLE {table} (id integer);")
        try:
            await pool.execute(f"INSERT INTO {table} VALUES (1), (1);")
            try:
                await pool.execute(
                    f"CREATE UNIQUE INDEX CONCURRENTLY pgbelt_invalid_idx ON {table} (id);"
                )
            except Exception:
                pass  # duplicate key: the index is left invalid
            found = await pgbelt.util.postgres.invalid_indexes(pool, schema)
        finally:
            await pool.execute(f"DROP TABLE {table};")
    assert [i["name"] for i in found] == ["pgbelt_invalid_idx"], found
    assert found[0]["table"] == f"{schema}.pgbelt_invalid_index_test"
    assert found[0]["definition"].startswith("CREATE UNIQUE INDEX pgbelt_invalid_idx")


async def _add_invalid_source_indexes(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8389: before Setup, two indexes on the source are marked invalid,
    one new and one with the same definition as a valid index (like the
    _ccnew index a failed REINDEX CONCURRENTLY leaves).
    """
    conf = _single_schema_config(configs)
    t = f'"{conf.schema_name}"."UsersCapital"'
    async with pgbelt_create_pool(conf.src.root_uri, min_size=1) as pool:
        await pool.execute(
            f"CREATE INDEX pgbelt_invalid_on_source ON {t} (hash_firstname);"
            f"CREATE INDEX pgbelt_valid_lastname ON {t} (hash_lastname);"
            f"CREATE INDEX pgbelt_valid_lastname_ccnew ON {t} (hash_lastname);"
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid IN ("
            f"'\"{conf.schema_name}\".pgbelt_invalid_on_source'::regclass,"
            f"'\"{conf.schema_name}\".pgbelt_valid_lastname_ccnew'::regclass);"
        )


async def _check_invalid_source_indexes(configs: dict[str, DbupgradeConfig]):
    """STOPS-8389: CreateIndexes built the invalid index, valid, and skipped the duplicate."""
    conf = _single_schema_config(configs)
    async with pgbelt_create_pool(conf.dst.root_uri, min_size=1) as pool:
        rows = await pool.fetch(
            "SELECT c.relname, i.indisvalid FROM pg_index i"
            " JOIN pg_class c ON c.oid = i.indexrelid"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE n.nspname = $1 AND c.relname = ANY($2::text[])",
            conf.schema_name,
            [
                "pgbelt_invalid_on_source",
                "pgbelt_valid_lastname",
                "pgbelt_valid_lastname_ccnew",
            ],
        )
    assert {r["relname"]: r["indisvalid"] for r in rows} == {
        "pgbelt_invalid_on_source": True,
        "pgbelt_valid_lastname": True,
    }, rows
    with open(
        pgbelt.util.dump.schema_file(
            conf.schema_dump_key, conf.dc, pgbelt.util.dump.ONLY_INDEXES
        )
    ) as f:
        indexes_file = f.read()
    assert indexes_file.count(pgbelt.util.dump.INVALID_ON_SOURCE) == 1
    assert "pgbelt_valid_lastname_ccnew" not in indexes_file


async def _drop_invalid_source_index_test(configs: dict[str, DbupgradeConfig]):
    """
    Drop the STOPS-8389 test's indexes, so the schemas compare as usual. sync
    builds indexes again, so this runs after it.
    """
    conf = _single_schema_config(configs)
    s = f'"{conf.schema_name}"'
    for uri in (conf.src.root_uri, conf.dst.root_uri):
        async with pgbelt_create_pool(uri, min_size=1) as pool:
            await pool.execute(
                f"DROP INDEX IF EXISTS {s}.pgbelt_invalid_on_source,"
                f" {s}.pgbelt_valid_lastname, {s}.pgbelt_valid_lastname_ccnew;"
            )


async def _test_setup(configs: dict[str, DbupgradeConfig]):
    # Run Setup on the dc of the first config to run against all DBs in that dc
    results = await pgbelt.cmd.setup.setup(
        db=None, dc=configs[list(configs.keys())[0]].dc
    )
    # STOPS-8386: every statement of the test schema loads on the destination.
    assert results and all(r["schema_load_errors"] == [] for r in results), results

    # Ensure Schema in the destination doesn't have NOT VALID, no non-unique Indexes across all DB pairs.
    # FK-required CREATE UNIQUE INDEX statements ARE expected because they must be present
    # before the FK constraints that depend on them can be applied.
    dst_dumps = await _get_dumps(configs)

    # Format of dumps: {setname: stdout}
    for setname, stdout in dst_dumps.items():
        commands_raw = _parse_dump_commands(stdout.decode("utf-8"))
        print(
            f"Test Setup: checking {setname} for NOT VALID and non-unique INDEXES in destination schema..."
        )
        for c in commands_raw:
            assert "NOT VALID" not in c
            # Non-unique CREATE INDEX statements should be deferred.
            # CREATE UNIQUE INDEX may be present when needed to satisfy FK constraints.
            if "INDEX" in c:
                assert (
                    "UNIQUE" in c
                ), f"Non-unique index found in destination after setup for {setname}: {c}"

    await _check_status(configs, "replicating", "unconfigured")
    await _wait_for_initial_sync(configs)
    await _check_multi_schema_pglogical_objects(configs)
    await _check_pglogical_connections_keep_their_names(configs)
    await _check_pglogical_role_marked(configs)


async def _check_pglogical_role_marked(configs: dict[str, DbupgradeConfig]):
    """Setup marked the pglogical role it created on both sides as its own."""
    for config in configs.values():
        for side in (config.src, config.dst):
            async with create_pool(side.root_uri, min_size=1) as pool:
                comment = await pool.fetchval(
                    "SELECT shobj_description(oid, 'pg_authid') FROM pg_roles "
                    "WHERE rolname = $1;",
                    side.pglogical_user.name,
                )
                assert comment == PGBELT_ROLE_COMMENT
                assert (
                    await pglogical_role_status(pool, side.pglogical_user.name)
                    == "pgbelt"
                )


async def _check_multi_schema_pglogical_objects(configs: dict[str, DbupgradeConfig]):
    """
    Migrations expanded from schema_names must share the database's one pglogical node
    and each have their own replication set and forward subscription.
    """
    for config in configs.values():
        if len(config.schema_names) == 1:
            continue
        migrations = config.expand_schemas()
        async with create_pool(config.src.root_uri, min_size=1) as pool:
            nodes = await pool.fetch("SELECT node_name FROM pglogical.node;")
            sets = await pool.fetch(
                "SELECT set_name FROM pglogical.replication_set WHERE set_name LIKE 'pgbelt%';"
            )
        async with create_pool(config.dst.root_uri, min_size=1) as pool:
            subs = await pool.fetch("SELECT sub_name FROM pglogical.subscription;")

        assert [n["node_name"] for n in nodes] == ["pg1"]
        assert sorted(r["set_name"] for r in sets) == sorted(
            m.replication_set for m in migrations
        )
        assert sorted(r["sub_name"] for r in subs) == sorted(
            m.forward_subscription for m in migrations
        )


async def _test_multi_schema_rerun_and_reset(configs: dict[str, DbupgradeConfig]):
    """
    For schema_names configs: re-running setup while the schemas replicate must not
    disturb them, and reset followed by setup must bring them back to replicating,
    without touching the other database pairs.
    """
    for config in configs.values():
        if len(config.schema_names) == 1:
            continue

        await pgbelt.cmd.setup.setup(db=config.db, dc=config.dc, schema=False)
        await _check_status(configs, "replicating", "unconfigured")
        await _wait_for_initial_sync(configs)
        await _check_multi_schema_pglogical_objects(configs)

        await pgbelt.cmd.reset.reset(db=config.db, dc=config.dc, force=True)
        await _check_status(configs, "unconfigured", "unconfigured", db=config.db)

        await pgbelt.cmd.setup.setup(db=config.db, dc=config.dc, schema=False)
        await _check_status(configs, "replicating", "unconfigured")
        await _wait_for_initial_sync(configs)
        await _check_multi_schema_pglogical_objects(configs)


async def _test_diff_schemas_after_setup(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8386: after Setup, the schemas and the object counts match. Indexes
    and constraints load later, so they're compared with --full only.
    """
    dc = next(iter(configs.values())).dc
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        # full is passed: called from Python, its default is Typer's Option.
        await pgbelt.cmd.schema.diff_schemas(
            dc=dc, db=None, full=False, json_mode=True
        )
    payload = json.loads(buf.getvalue())
    assert payload["success"], payload
    compared = [r for r in payload["results"] if r["result"] != "skipped"]
    assert compared, payload
    for r in compared:
        assert r["result"] == "match", r
        assert r["counts_match"] is True, r
        assert r["object_counts"]["tables"]["src"] > 0, r
        assert "indexes" not in r["object_counts"], r


async def _test_rerender_definitions(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8387: the destination prints source definitions its own way, and
    leaves nothing behind. diff-schemas covers the test schema (after Setup
    and with --full); hand-written definitions show the reprinting here.
    """
    rr = pgbelt.util.rerender
    logger = get_logger("test", "test", "test.rerender")
    for setname, config in configs.items():
        if "exodus" in setname:
            continue
        for conf in config.expand_schemas():
            await _rerender_definitions_for(setname, conf, rr, logger)


async def _rerender_definitions_for(setname, conf, rr, logger):
    schema = conf.schema_name
    src = await pgbelt_connect(conf.src.root_uri)
    try:
        defs = await rr.source_definitions(src, schema)
    finally:
        await src.close()
    assert defs["constraints"], f"{setname}: the test schema has CHECKs"
    dst = await pgbelt_connect(conf.dst.root_uri)
    try:
        # The test schema's CHECK is already in its reloaded form.
        same = await rr.destination_renderings(dst, defs, logger)
        assert same == [], f"{setname}: already reloaded, same text: {same}"

        q = f'"{schema}"."UsersCapital"'
        printed = f'{schema}."UsersCapital"'
        in_list = "(id = ANY (ARRAY[(1)::bigint, (2)::bigint]))"
        reprinted = await rr.destination_renderings(
            dst,
            {
                "views": [
                    {"def": f"SELECT u.id FROM {q} u WHERE u.id IN (1, 2);"},
                    # Doesn't load: no pair, the source's text is kept.
                    {"def": f'SELECT 1 FROM "{schema}".missing_table;'},
                ],
                "constraints": [
                    {
                        "name": "ck_id",
                        "contype": "c",
                        "def": "CHECK (id IN (1, 2))",
                        "table_name": q,
                        "domain_base_type": None,
                    },
                    {
                        "name": "ck_domain",
                        "contype": "c",
                        "def": "CHECK (VALUE IN (1, 2)) NOT VALID",
                        "table_name": None,
                        "domain_base_type": "integer",
                    },
                ],
                "indexes": [
                    {
                        "name": "ix_partial",
                        "table_name": q,
                        "def": f"CREATE INDEX ix_partial ON {q} USING btree (id) WHERE id IN (1, 2)",
                    }
                ],
                "policies": [
                    {"table_name": q, "qual": "id IN (1, 2)", "with_check": None}
                ],
                "defaults": [
                    {
                        "table_name": q,
                        "type": "boolean",
                        "expr": "(1 IN (1, 2))",
                        "generated": False,
                    }
                ],
            },
            logger,
        )
        assert reprinted == [
            (
                f"SELECT u.id FROM {q} u WHERE u.id IN (1, 2)",
                f" SELECT id\n   FROM {printed} u\n  WHERE {in_list}",
            ),
            ("CONSTRAINT ck_id CHECK (id IN (1, 2))", f"CONSTRAINT ck_id CHECK ({in_list})"),
            (
                "CONSTRAINT ck_domain CHECK (VALUE IN (1, 2))",
                "CONSTRAINT ck_domain CHECK ((VALUE = ANY (ARRAY[1, 2])))",
            ),
            (
                f"CREATE INDEX ix_partial ON {q} USING btree (id) WHERE id IN (1, 2)",
                f"CREATE INDEX ix_partial ON {q} USING btree (id) WHERE {in_list}",
            ),
            ("USING (id IN (1, 2))", f"USING ({in_list})"),
            ("DEFAULT (1 IN (1, 2))", "DEFAULT (1 = ANY (ARRAY[1, 2]))"),
        ], reprinted
        # Rolled back: nothing is left on the destination.
        assert not dst.is_in_transaction()
        leftovers = await dst.fetchval(
            "SELECT count(*) FROM pg_class WHERE relname LIKE 'pgbelt_rr%'"
        )
        assert leftovers == 0
    finally:
        await dst.close()


async def _test_diff_schemas_full(configs: dict[str, DbupgradeConfig]):
    """
    STOPS-8387: once indexes and constraints are loaded, diff-schemas --full
    matches, so PGBaaS can fail the stage on a mismatch.
    """
    dc = next(iter(configs.values())).dc
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await pgbelt.cmd.schema.diff_schemas(dc=dc, db=None, full=True, json_mode=True)
    payload = json.loads(buf.getvalue())
    compared = [r for r in payload["results"] if r["result"] != "skipped"]
    assert compared, payload
    for r in compared:
        assert r["result"] == "match", r
        assert r["counts_match"] is True, r
        assert "indexes" in r["object_counts"], r
    assert payload["success"], payload
    # STOPS-8389: the index that's invalid on the source is expected on the
    # destination, and its valid duplicate's _ccnew copy isn't.
    conf = _single_schema_config(configs)
    invalid = [r["invalid_on_source"] for r in compared if r["db"] == conf.db]
    assert invalid == [[f"{conf.schema_name}.pgbelt_invalid_on_source"]], compared


async def _test_setup_back_replication(configs: dict[str, DbupgradeConfig]):
    # Set up back replication
    await pgbelt.cmd.setup.setup_back_replication(
        db=None, dc=configs[list(configs.keys())[0]].dc
    )

    await _check_status(configs, "replicating", "replicating")


async def _test_create_indexes(configs: dict[str, DbupgradeConfig]):
    # Load in Indexes
    await pgbelt.cmd.schema.create_indexes(
        db=None, dc=configs[list(configs.keys())[0]].dc
    )

    # Ensure Schema in the destination has Indexes

    dst_dumps = await _get_dumps(configs)

    # Format of dumps: {setname: stdout}
    for setname, stdout in dst_dumps.items():

        print(
            f"Test Create-Indexes: checking {setname} for INDEXES in destination schema..."
        )

        commands_raw = _parse_dump_commands(stdout.decode("utf-8"))
        index_exists = False
        for c in commands_raw:
            if "INDEX" in c:
                index_exists = True
                break
        assert index_exists

    await _check_status(configs, "replicating", "replicating")


async def _test_analyze(configs: dict[str, DbupgradeConfig]):
    await pgbelt.cmd.sync.analyze(db=None, dc=configs[list(configs.keys())[0]].dc)

    # TODO: test that ANALYZE was run on the destination

    await _check_status(configs, "replicating", "replicating")


async def _test_revoke_logins(configs: dict[str, DbupgradeConfig]):
    dc = configs[list(configs.keys())[0]].dc
    first_config = configs[list(configs.keys())[0]]

    async with create_pool(first_config.src.root_uri, min_size=1) as pool:
        # Create extra test users (all start with LOGIN)
        for name in ["appuser_alpha", "appuser_beta", "svc_monitor"]:
            await pool.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'testpw';")

        # Snapshot every role's login state before revoke
        pre_rows = await pool.fetch(
            "SELECT rolname, rolcanlogin FROM pg_catalog.pg_roles;"
        )
        pre_login = {r["rolname"]: r["rolcanlogin"] for r in pre_rows}

    # -- Phase 1: revoke with excludes -----------------------------------------
    # config-level: exclude "owner"
    # CLI-level:    exclude pattern "%appuser%"
    # Expected outcome:
    #   revoked  -> svc_monitor (not excluded, not in NO_DISABLE)
    #   intact   -> owner (config exclude), appuser_alpha/beta (pattern exclude)
    #   intact   -> postgres and pgbelt's pglogical user (NO_DISABLE / root /
    #               pglogical users)
    #   revoked  -> the foreign pglogical role, like any other login role
    for c in configs.values():
        c.exclude_users = ["owner"]
        await c.save()

    await pgbelt.cmd.login.revoke_logins(
        db=None,
        dc=dc,
        exclude_users=[],
        exclude_patterns=["%appuser%"],
    )

    async with create_pool(first_config.src.root_uri, min_size=1) as pool:
        post_revoke = await pool.fetch(
            "SELECT rolname, rolcanlogin FROM pg_catalog.pg_roles;"
        )
        login_status = {r["rolname"]: r["rolcanlogin"] for r in post_revoke}

    # svc_monitor should have been revoked
    assert login_status["svc_monitor"] is False, "svc_monitor should be revoked"

    # Excluded users must still have login
    assert login_status["owner"] is True, "owner excluded by config, should keep login"
    assert (
        login_status["appuser_alpha"] is True
    ), "appuser_alpha excluded by pattern, should keep login"
    assert (
        login_status["appuser_beta"] is True
    ), "appuser_beta excluded by pattern, should keep login"

    # Built-in / NO_DISABLE / infrastructure roles must be untouched
    for role_name in ["postgres", first_config.src.pglogical_user.name]:
        assert login_status.get(role_name) == pre_login.get(
            role_name
        ), f"{role_name} should not have been touched by revoke"

    # A role named pglogical is only kept when it's the config's pglogical user
    assert (
        login_status[FOREIGN_PGLOGICAL_ROLE] is False
    ), "the foreign pglogical role isn't pgbelt's, so it should be revoked"

    # -- Phase 2: restore ------------------------------------------------------
    # restore_logins should re-enable login for every user that revoke discovered
    await pgbelt.cmd.login.restore_logins(db=None, dc=dc)

    async with create_pool(first_config.src.root_uri, min_size=1) as pool:
        post_restore = await pool.fetch(
            "SELECT rolname, rolcanlogin FROM pg_catalog.pg_roles;"
        )
        login_status = {r["rolname"]: r["rolcanlogin"] for r in post_restore}

    # Every role that had login before should have it again
    for role_name, had_login in pre_login.items():
        if had_login:
            assert (
                login_status.get(role_name) is True
            ), f"{role_name} had login before revoke but not after restore"

    # -- Phase 3: plain revoke for the rest of the workflow ---------------------
    for c in configs.values():
        c.exclude_users = None
        await c.save()

    await pgbelt.cmd.login.revoke_logins(
        db=None, dc=dc, exclude_users=[], exclude_patterns=[]
    )

    await _check_status(configs, "replicating", "replicating")


async def _test_teardown_forward_replication(configs: dict[str, DbupgradeConfig]):
    await pgbelt.cmd.teardown.teardown_forward_replication(
        db=None, dc=configs[list(configs.keys())[0]].dc
    )

    await _check_status(configs, "unconfigured", "replicating")


async def _test_sync(configs: dict[str, DbupgradeConfig]):
    await pgbelt.cmd.sync.sync(db=None, dc=configs[list(configs.keys())[0]].dc)

    # TODO: test that the appropriate sync steps were run

    await _check_status(configs, "unconfigured", "replicating")
    await _check_extension_tables_synced(configs)


async def _test_precheck_extension_tables(configs: dict[str, DbupgradeConfig]):
    """
    Single-DB precheck JSON: tables owned by pgbelt_test_ext are dump_and_load
    even though the superuser owns them and pgbelt_ext_data.plans is in
    another schema, so no source table is unavailable.
    """
    for setname, conf in configs.items():
        # A schema_names config returns one precheck result per schema, and the
        # JSON output only has per-side details for a single result.
        if "exodus" in setname or len(conf.schema_names) > 1:
            continue
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            await pgbelt.cmd.preflight.precheck(dc=conf.dc, db=conf.db, json_mode=True)
        payload = json.loads(buf.getvalue())
        src_tables = {
            (t["schema_name"], t["name"]): t for t in payload["src"]["tables"]
        }
        for key in [
            (conf.schema_name, "pgbelt_ext_config"),
            ("pgbelt_ext_data", "plans"),
        ]:
            assert (
                src_tables[key]["replication_method"] == "dump_and_load"
            ), f"{setname}: {key} not dump_and_load: {src_tables[key]}"
            assert src_tables[key]["extension"] == "pgbelt_test_ext"
        unavailable = [
            t
            for t in payload["src"]["tables"]
            if t["replication_method"] == "unavailable"
        ]
        assert not unavailable, f"{setname}: unavailable tables: {unavailable}"


async def _check_extension_tables_synced(configs: dict[str, DbupgradeConfig]):
    """
    ``sync`` copies the rows of extension-owned tables: only the rows matching
    the config table's filter, and all rows of the non-config table. Exodus
    migrations have a table list, so no extension table is copied.
    """
    from tests.integration.conftest import EXT_CONFIG_CUSTOM_ROWS
    from tests.integration.conftest import EXT_PLANS_ROWS

    stock = [(1, "stock"), (2, "stock")]
    for setname, conf in configs.items():
        conf = conf.expand_schemas()[0]  # the extension lives in the first schema
        async with create_pool(conf.dst.root_uri, min_size=1) as pool:
            config_rows = [
                tuple(r)
                for r in await pool.fetch(
                    f"SELECT id, val FROM {conf.schema_name}.pgbelt_ext_config "
                    "ORDER BY id"
                )
            ]
            plans_rows = [
                tuple(r)
                for r in await pool.fetch(
                    "SELECT plan_id, status FROM pgbelt_ext_data.plans ORDER BY 1"
                )
            ]
        if "exodus" in setname:
            assert config_rows == stock, f"{setname}: {config_rows}"
            assert plans_rows == [], f"{setname}: {plans_rows}"
        else:
            assert (
                config_rows == stock + EXT_CONFIG_CUSTOM_ROWS
            ), f"{setname}: {config_rows}"
            assert plans_rows == EXT_PLANS_ROWS, f"{setname}: {plans_rows}"


async def _test_diff_sequences(configs: dict[str, DbupgradeConfig]):
    """
    Invoke ``belt diff-sequences --json`` programmatically and assert it
    reports success (every targeted sequence has dst_last_value >=
    src_last_value). This guards against silent regressions in
    sync-sequences -- without this check the integration test would
    happily pass when sync-sequences left destination sequences behind
    the source.
    """
    dc = configs[list(configs.keys())[0]].dc

    # diff_sequences in --json mode prints CommandResult JSON to stdout;
    # capture it so we can assert structurally.
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        await pgbelt.cmd.sync.diff_sequences(dc=dc, db=None, json_mode=True)

    payload = json.loads(buf.getvalue())
    assert payload["success"] is True, (
        f"diff-sequences reported mismatch for dc={dc}: {payload}"
    )
    for row in payload.get("results", []):
        assert row.get("result") == "match", (
            f"diff-sequences mismatch for db {row.get('db')}: {row}"
        )


async def _get_dumps(
    configs: dict[str, DbupgradeConfig], src: bool = False
) -> dict[str, str]:
    """
    Get the full dumps for the source or destination databases using pg_dump.
    Default is destination.
    """

    std_kwargs = {
        "stdin": subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
    }

    # For each set of DBs, run pg_dump -s against the destination
    if src:
        dump_processes = await asyncio.gather(
            *[
                asyncio.create_subprocess_exec(
                    "pg_dump",
                    configs[setname].src.root_dsn,
                    **std_kwargs,
                )
                for setname in configs.keys()
            ]
        )
    else:  # Default is destination
        dump_processes = await asyncio.gather(
            *[
                asyncio.create_subprocess_exec(
                    "pg_dump",
                    configs[setname].dst.root_dsn,
                    **std_kwargs,
                )
                for setname in configs.keys()
            ]
        )

    await asyncio.gather(*[d.wait() for d in dump_processes])

    # get STDOUT for each dump
    # Format of dumps: {setname: stdout}
    return {
        setname: (await d.communicate())[0]
        for setname, d in zip(configs.keys(), dump_processes)
    }


async def _filter_dump(dump: str, keywords_to_exclude: list[str]):
    commands_raw = _parse_dump_commands(dump)
    commands = []
    for c in commands_raw:
        add_command = True
        for k in keywords_to_exclude:
            if k in c:
                add_command = False
                break
        if add_command:
            commands.append(c)
    return "\n".join(commands)


async def _sequence_values(root_uri: str, schema_name: str) -> dict[str, int]:
    """Return {sequence_name: last_value} for every sequence in the schema."""
    async with create_pool(root_uri, min_size=1) as pool:
        rows = await pool.fetch(
            "SELECT sequencename, last_value FROM pg_sequences WHERE schemaname = $1;",
            schema_name,
        )
    return {r["sequencename"]: r["last_value"] for r in rows}


async def _compare_sequences(
    sequences: list[str], src_root_uri: str, dst_root_uri: str, schema_name: str
):
    """
    Compare the last value of each given sequence in the source and destination databases.
    """
    src_vals, dst_vals = await asyncio.gather(
        _sequence_values(src_root_uri, schema_name),
        _sequence_values(dst_root_uri, schema_name),
    )
    assert sequences, f"No sequences to compare in schema {schema_name}"
    for sequence in sequences:
        print(
            f"Sequence {sequence} in source: {src_vals.get(sequence)}, "
            f"destination: {dst_vals.get(sequence)}"
        )
        assert sequence in src_vals, f"Sequence {sequence} missing in source"
        assert src_vals[sequence] == dst_vals.get(sequence)


async def _ensure_same_data(configs: dict[str, DbupgradeConfig]):
    # Dump the databases and ensure they're the same
    # Unfortunately except for the sequence lines because for some reason, the dump in the source is_called is true, yet on the destination is false.
    # Verified in the code we set it with is_called=True, so not sure what's going on there.
    # ------------------------------------------------------------------

    # Get all the SRC and DST Dumps
    # Format of dumps: {setname: stdout}
    src_dumps = await _get_dumps(configs, src=True)
    dst_dumps = await _get_dumps(configs)

    keywords_to_exclude = [
        "EXTENSION ",
        "GRANT ",
        "REVOKE ",
        "setval",
        "SET ",
        "SELECT pg_catalog.set_config('search_path'",
        "ALTER SCHEMA",
        "CREATE SCHEMA",
        "\\unrestrict",  # Added starting Postgres 17 as a security measure, we don't need this.
    ]

    # First, asynchronously filter out the keywords from the source dumps

    # Run the filter_dump function on each dump asynchronously
    src_dumps_filtered = await asyncio.gather(
        *[
            _filter_dump(dump.decode("utf-8"), keywords_to_exclude)
            for dump in src_dumps.values()
        ]
    )

    # Then, asynchronously filter out the keywords from the destination dumps
    dst_dumps_filtered = await asyncio.gather(
        *[
            _filter_dump(dump.decode("utf-8"), keywords_to_exclude)
            for dump in dst_dumps.values()
        ]
    )

    # Note: the asyncio gathers will return a list of the filtered dumps in the same order as the input dumps
    # So we can safely say that the ith element of each list corresponds to the same set of DBs

    # Ensure the filtered dumps are the same
    for i in range(len(src_dumps_filtered)):
        setname = list(configs.keys())[i]

        # Only the targeted tables should match in exodus-style migrations
        if "exodus" in setname:

            # In a real exodus migration, only the schema related to the targeted tables will probably exist.
            # But in our integration testing, we just copy the entire schema yet just copy only the targeted data.

            # Given this, the only thing to really check is that the targeted data is the same. Even the schema and structure is not the responsibility of pgbelt.

            src_dump = src_dumps_filtered[i]
            dst_dump = dst_dumps_filtered[i]

            # Only get the COPY lines for the targeted tables in the dumps.
            # COPY format:
            # COPY non_public_schema.users (id, hash_firstname, hash_lastname, gender) FROM stdin;

            # 1	garbagefirst	garbagelast	male
            # 2	garbagefirst1	garbagelast1	female
            # 3	sdgarbagefirst	dgsadsrbagelast	male
            # 4	dsdssdgarbagefirst	dgsaggggdjjjsrbagelast	female
            # 5	dsdssdgarbagefirt	dgsagggdjjjsrbagelast	female
            # \.

            src_table_data = {}
            for table in configs[setname].tables:
                src_table_data[table] = ""
                for line in src_dump.split("\n"):
                    if f"COPY {configs[setname].schema_name}.{table}" in line:
                        src_table_data[table] = src_table_data[table] + line + "\n"
                    elif len(src_table_data[table]) > 0:
                        src_table_data[table] = src_table_data[table] + line + "\n"
                        if line == "\\.":
                            break
            dst_table_data = {}
            for table in configs[setname].tables:
                dst_table_data[table] = ""
                for line in dst_dump.split("\n"):
                    if f"COPY {configs[setname].schema_name}.{table}" in line:
                        dst_table_data[table] = dst_table_data[table] + line + "\n"
                    elif len(dst_table_data[table]) > 0:
                        dst_table_data[table] = dst_table_data[table] + line + "\n"
                        if line == "\\.":
                            break

            # Ensure the targeted data is the same
            for table in configs[setname].tables:
                print(
                    f"Ensuring {setname} source and destination data for table {table} are the same..."
                )

                assert src_table_data[table] == dst_table_data[table]

            # Check that the sequences are the same by literally running PSQL "SELECT last_value FROM sequence_name;"

            print(
                f"Ensuring {setname} source and destination sequences are the same..."
            )

            await _compare_sequences(
                configs[
                    setname
                ].sequences,  # In exodus-style migrations, we have our sequences defined in the config
                configs[setname].src.root_uri,
                configs[setname].dst.root_uri,
                configs[setname].schema_name,
            )

        else:
            print(f"Ensuring {setname} source and destination dumps are the same...")
            assert src_dumps_filtered[i] == dst_dumps_filtered[i]

            print(
                f"Ensuring {setname} source and destination sequences are the same..."
            )

            for schema_name in configs[setname].schema_names:
                # In full migrations, compare every sequence in the source schema.
                sequences = list(
                    (
                        await _sequence_values(
                            configs[setname].src.root_uri, schema_name
                        )
                    ).keys()
                )

                await _compare_sequences(
                    sequences,
                    configs[setname].src.root_uri,
                    configs[setname].dst.root_uri,
                    schema_name,
                )


async def _test_teardown_one_schema(configs: dict[str, DbupgradeConfig]):
    """
    Tearing down one schema's migration must leave the other schemas in the same
    database replicating, along with the shared node and pglogical role.
    """
    for config in configs.values():
        if len(config.schema_names) == 1:
            continue
        first, *others = config.expand_schemas()

        async def _ready(c=first):
            return c

        await pgbelt.cmd.teardown.teardown.__wrapped__(_ready(), full=True)

        async with create_pool(config.src.root_uri, min_size=1) as pool:
            assert (
                await pool.fetchval(
                    "SELECT count(*) FROM pglogical.node WHERE node_name = 'pg1';"
                )
                == 1
            )
            assert (
                await pool.fetchval(
                    "SELECT count(*) FROM pg_roles WHERE rolname = $1;",
                    config.src.pglogical_user.name,
                )
                == 1
            )
            for other in others:
                assert (
                    await pool.fetchval(
                        "SELECT status FROM pglogical.show_subscription_status() WHERE subscription_name = $1;",
                        other.back_subscription,
                    )
                    == "replicating"
                )
            assert (
                await pool.fetchval(
                    "SELECT count(*) FROM pglogical.subscription WHERE sub_name = $1;",
                    first.back_subscription,
                )
                == 0
            )


async def _test_teardown_not_full(configs: dict[str, DbupgradeConfig]):
    await pgbelt.cmd.teardown.teardown(db=None, dc=configs[list(configs.keys())[0]].dc)

    # TODO: test that the appropriate teardown steps were run for a non-full teardown

    await _check_status(configs, "unconfigured", "unconfigured")


async def _test_teardown_full(configs: dict[str, DbupgradeConfig]):
    await pgbelt.cmd.teardown.teardown(
        db=None, dc=configs[list(configs.keys())[0]].dc, full=True
    )

    # TODO: test that the appropriate teardown steps were run for a full teardown

    await _check_status(configs, "unconfigured", "unconfigured")
    await _check_foreign_pglogical_role_untouched(configs)


async def _check_foreign_pglogical_role_untouched(
    configs: dict[str, DbupgradeConfig],
):
    """
    pgbelt dropped its own pglogical role and left the foreign role named
    pglogical, and the default privileges granted to it, alone.
    """
    for config in configs.values():
        async with create_pool(config.src.root_uri, min_size=1) as pool:
            roles = {
                r["rolname"]
                for r in await pool.fetch(
                    "SELECT rolname FROM pg_roles WHERE rolname = ANY($1::text[]);",
                    [config.src.pglogical_user.name, FOREIGN_PGLOGICAL_ROLE],
                )
            }
        assert config.src.pglogical_user.name not in roles
        assert FOREIGN_PGLOGICAL_ROLE in roles
        assert await _foreign_pglogical_default_acls(config) == len(config.schema_names)

        # Teardown dropped pgbelt's role on the destination too. Its marker
        # comment goes with it.
        async with create_pool(config.dst.root_uri, min_size=1) as pool:
            assert not await pool.fetchval(
                "SELECT count(*) FROM pg_roles WHERE rolname = $1;",
                config.dst.pglogical_user.name,
            )
            assert not await pool.fetchval(
                "SELECT count(*) FROM pg_shdescription "
                "WHERE classoid = 'pg_authid'::regclass AND description = $1;",
                PGBELT_ROLE_COMMENT,
            )


async def _test_main_workflow(configs: dict[str, DbupgradeConfig]):
    """
    Run the following commands in order:

    belt check-connectivity testdc && \
    belt precheck testdc && \
    belt setup testdc && \
    belt setup-back-replication testdc && \
    belt create-indexes testdc && \
    belt analyze testdc && \
    belt revoke-logins testdc && \
    belt sync testdc && \
    belt teardown testdc && \
    belt teardown testdc --full
    """

    await _test_check_connectivity(configs)
    await _add_foreign_pglogical_role(configs)
    await _test_precheck(configs)
    await _test_precheck_extension_tables(configs)
    await _test_invalid_indexes(configs)
    await _test_keyword_argument_names(configs)
    await _test_schema_load_errors_are_reported(configs)
    await _add_invalid_source_indexes(configs)
    await _test_setup(configs)
    await _test_diff_schemas_after_setup(configs)
    await _test_rerender_definitions(configs)
    await _test_multi_schema_rerun_and_reset(configs)
    await _test_setup_back_replication(configs)
    await _test_create_indexes(configs)
    await _check_invalid_source_indexes(configs)
    await _test_analyze(configs)
    await _test_revoke_logins(configs)
    await _test_teardown_forward_replication(configs)
    await _test_sync(configs)
    await _test_diff_sequences(configs)
    await _test_diff_schemas_full(configs)

    await _drop_invalid_source_index_test(configs)

    # Check if the data is the same before testing teardown
    await _ensure_same_data(configs)

    await _test_teardown_one_schema(configs)
    await _test_teardown_not_full(configs)
    await _test_teardown_full(configs)


# Run the main integration test.
# 5 sets of DBs are created: public vs non-public schema, exodus-style vs full migration,
# and a full migration of three schemas in parallel from one schema_names config.
# Use pgbelt's native async parallelization to run the main workflow on the total set of DBs.
@pytest.mark.asyncio
async def test_main_workflow(setup_db_upgrade_configs):

    await _test_main_workflow(setup_db_upgrade_configs)


async def _check_pglogical_connections_keep_their_names(
    configs: dict[str, DbupgradeConfig],
):
    """
    pgbelt names its own connections, not pglogical's: each forward
    subscription's walsender on the source keeps the subscription's name,
    which status's lag query looks up. A schema_names config has one
    subscription per schema.
    """
    for config in configs.values():
        async with create_pool(config.src.root_uri, min_size=1) as pool:
            names = {
                r["application_name"]
                for r in await pool.fetch(
                    "SELECT application_name FROM pg_stat_replication;"
                )
            }
        for migration in config.expand_schemas():
            assert migration.forward_subscription in names, names
        assert "pgbelt" not in names


# pgbelt names every connection it opens, so tools that count connections can
# tell pgbelt's sessions from an application's that uses the same role.
@pytest.mark.asyncio
async def test_pgbelt_connections_are_named(setup_db_upgrade_configs):
    config = setup_db_upgrade_configs["public-full"]
    async with pgbelt_create_pool(config.src.owner_uri, min_size=1) as pool:
        assert (
            await pool.fetchval(
                "SELECT application_name FROM pg_stat_activity "
                "WHERE pid = pg_backend_pid();"
            )
            == "pgbelt"
        )
    proc = await asyncio.create_subprocess_exec(
        "psql",
        config.src.owner_dsn,
        "-Atc",
        "SHOW application_name;",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await proc.communicate()
    assert proc.returncode == 0, err.decode()
    assert out.decode().strip() == "pgbelt"


# A role with the configured pglogical_user name that pgbelt didn't create:
# precheck flags it, Setup refuses to use it, and cleanup leaves it and its
# privileges alone. An unmarked role named pglogical is legacy and accepted.
@pytest.mark.asyncio
async def test_foreign_role_with_configured_name_is_left_alone(
    setup_db_upgrade_configs,
):
    config = setup_db_upgrade_configs["public-full"]
    role = config.src.pglogical_user.name
    logger = get_logger(config.db, config.dc, "test_foreign_pglogical_role")

    async with create_pool(config.src.root_uri, min_size=1) as pool:
        await pool.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'theirs';")
        await pool.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role};")
        grants = (
            "SELECT count(*) FROM information_schema.role_table_grants "
            "WHERE grantee = $1;"
        )
        granted = await pool.fetchval(grants, role)
        assert granted > 0
        created_pglogical = False
        try:
            assert await pglogical_role_status(pool, role) == "foreign"
            info = await precheck_info(
                pool,
                config.src.root_user.name,
                config.src.owner_user.name,
                [],
                [],
                "public",
                logger,
                role,
            )
            assert info["pglogical_role_status"] == "foreign"

            with pytest.raises(PglogicalRoleTakenError):
                await configure_pgl(
                    pool,
                    config.src.pglogical_user.pw,
                    logger,
                    config.src.owner_user.name,
                    role,
                )
            # Refused before granting anything.
            assert not await pool.fetchval(
                "SELECT rolsuper FROM pg_roles WHERE rolname = $1;", role
            )

            await cleanup_all_pglogical(pool, [], "public", logger, role)
            assert await pglogical_role_status(pool, role) == "foreign"
            assert await pool.fetchval(grants, role) == granted

            # Legacy support: an unmarked role named pglogical is accepted.
            if not await pool.fetchval(
                "SELECT 1 FROM pg_roles WHERE rolname = 'pglogical';"
            ):
                await pool.execute("CREATE ROLE pglogical;")
                created_pglogical = True
            assert await pglogical_role_status(pool, "pglogical") == "legacy"
        finally:
            await pool.execute(
                f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {role};"
            )
            await pool.execute(f"DROP ROLE IF EXISTS {role};")
            if created_pglogical:
                await pool.execute("DROP ROLE pglogical;")


# Regression test for the bug where analyze_table_pkeys would return views
# (and other non-base relations) in `no_pkeys`, causing TRUNCATE-on-reset
# and other downstream operations to fail with WrongObjectTypeError.
# Original real-world trigger: pg_stat_statements is in
# shared_preload_libraries on most production Postgres deployments and
# creates two views (pg_stat_statements, pg_stat_statements_info) in the
# public schema. Any pgbelt run that targets schema_name='public' would
# hit this in cmd.reset._truncate_dst_tables.
@pytest.mark.asyncio
async def test_analyze_table_pkeys_excludes_non_base_tables(
    setup_db_upgrade_configs,
):
    config = setup_db_upgrade_configs["public-full"]
    logger = get_logger(config.db, config.dc, "test_analyze_pkeys_excludes_views")

    async with create_pool(config.src.root_uri, min_size=1) as pool:
        # Recreate the production-shaped trigger: pg_stat_statements
        # extension installed in public, plus a hand-rolled view that
        # exists on every Postgres version (pg_stat_statements_info only
        # exists on pg14+).
        await pool.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        await pool.execute(
            "CREATE OR REPLACE VIEW public.pgbelt_regression_view AS "
            "SELECT 1 AS x, 'two'::text AS y"
        )

        # Sanity: the views actually landed in information_schema.tables.
        view_rows = await pool.fetch(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'public' AND table_type = 'VIEW' "
            "ORDER BY table_name"
        )
        view_names = {r["table_name"] for r in view_rows}
        assert "pgbelt_regression_view" in view_names, (
            f"setup precondition failed -- view not created. saw: {view_names}"
        )
        assert "pg_stat_statements" in view_names, (
            "setup precondition failed -- pg_stat_statements view missing. "
            f"saw: {view_names}"
        )

        pkeys, no_pkeys, _ = await analyze_table_pkeys(pool, "public", logger)

    found = set(pkeys) | set(no_pkeys)

    # No view may leak into either bucket.
    leaked = view_names & found
    assert not leaked, (
        f"analyze_table_pkeys leaked views into table results: {leaked}"
    )

    # The actual base tables from the seed must still be present (otherwise
    # we've over-filtered).
    expected_base_tables = {
        "fruits",
        "UsersCapital",
        "UsersCapital2",
        "another_test_table",
        "existingSomethingIds",
        "fk_unique_parent",
        "fk_unique_child",
    }
    missing = expected_base_tables - found
    assert not missing, (
        f"analyze_table_pkeys dropped real base tables: {missing}"
    )

    # Extension-owned tables (installed by conftest, like PostGIS's
    # spatial_ref_sys) are never replicated, truncated or validated.
    assert (
        "pgbelt_ext_config" not in found
    ), f"analyze_table_pkeys returned an extension-owned table: {found}"


async def _wait_for_src_resync(config: DbupgradeConfig, table: str) -> None:
    """Wait until back replication's re-sync of ``table`` on the source is done."""
    for _ in range(STATUS_TIMEOUT_SECONDS):
        async with create_pool(config.src.root_uri, min_size=1) as pool:
            status = await pool.fetchval(
                "SELECT sync_status::text FROM pglogical.local_sync_status "
                "WHERE sync_relname = $1;",
                table,
            )
        if status == "r":
            return
        await asyncio.sleep(1)
    raise AssertionError(f"Re-sync of {table} on the source didn't finish: {status}")


# STOPS-8378: another tool (for example AWS DMS's pglogical CDC) already made
# the source a pglogical node. pglogical allows one node per database, so
# pgbelt uses that node when its interface connection string works: Setup
# adds pgbelt's replication set and subscriptions to it, and teardown never
# drops it. With a broken interface ("dummy", as DMS leaves it), precheck
# flags it and Setup refuses before changing anything.
@pytest.mark.asyncio
async def test_existing_pglogical_node_is_used_or_flagged(setup_db_upgrade_configs):
    import pgbelt.cmd.preflight
    import pgbelt.cmd.setup
    import pgbelt.cmd.status
    import pgbelt.cmd.teardown

    config = setup_db_upgrade_configs["public-full"]
    configs = {"public-full": config}
    db, dc = config.db, config.dc
    role = config.src.pglogical_user.name
    logger = get_logger(db, dc, "test_existing_pglogical_node")
    other = "other_tool"

    async with create_pool(config.src.root_uri, min_size=1) as pool:
        await pool.execute("CREATE EXTENSION IF NOT EXISTS pglogical;")
        await pool.execute(
            f"SELECT pglogical.create_node(node_name := '{other}', dsn := 'dummy');"
        )
        await pool.execute("SELECT pglogical.create_replication_set('other_tool_set');")
        try:
            report = await foreign_node_report(pool, role, logger)
            assert report is not None
            assert report["name"] == other
            assert report["interface_dsn"] == "dummy"
            assert report["interface_ok"] is False
            assert report["interface_error"]
            assert "other_tool_set" in report["replication_sets"]
            assert report["uses_pglogical_role"] is False

            with pytest.raises(ForeignNodeError, match=other):
                await pgbelt.cmd.setup.setup(db=db, dc=dc)
            # Refused before changing anything.
            assert await pglogical_role_status(pool, role) == "absent"
            assert await local_node_name(pool) == other

            # Give the node a working interface: the other tool's node,
            # re-made with a connection string that reaches this database.
            await pool.execute(f"SELECT pglogical.drop_node('{other}');")
            await pool.execute(
                f"SELECT pglogical.create_node(node_name := '{other}', dsn := $1);",
                config.src.root_dsn,
            )
            await pool.execute(
                "SELECT pglogical.create_replication_set('other_tool_set');"
            )
            report = await foreign_node_report(pool, role, logger)
            assert report["interface_ok"] is True, report

            # The source now has pglogical and dblink, the destination
            # neither: they're left out of the comparison, since pgbelt
            # creates them where they're missing.
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                await pgbelt.cmd.preflight.precheck(db=db, dc=dc, json_mode=True)
            precheck = json.loads(buf.getvalue())
            dst_extensions = {e["extname"] for e in precheck["dst"]["extensions"]}
            assert "pglogical" not in dst_extensions
            assert precheck["extensions_match"] is True
            assert precheck["src"]["pglogical_node_ok"] is True
            assert report["interface_dsn"].endswith("password=***")

            await pgbelt.cmd.setup.setup(db=db, dc=dc)
            assert await local_node_name(pool) == other
            assert (
                await pool.fetchval(
                    """SELECT n.node_name FROM pglogical.replication_set s
                JOIN pglogical.node n ON n.node_id = s.set_nodeid
                WHERE s.set_name = $1;""",
                    config.replication_set,
                )
                == other
            )
            await _check_status(configs, "replicating", "unconfigured", db=db)
            await _wait_for_initial_sync(configs)

            await pgbelt.cmd.setup.setup_back_replication(db=db, dc=dc)
            await _check_status(configs, "replicating", "replicating", db=db)

            # A re-sync on back replication connects to the source through
            # the adopted node's interface.
            await pool.execute(
                "SELECT pglogical.alter_subscription_resynchronize_table("
                "$1, 'public.fruits');",
                config.back_subscription,
            )
            await _wait_for_src_resync(config, "fruits")

            # --full would drop the extension, and the other tool's node with
            # it: refused before changing anything.
            with pytest.raises(ForeignNodeError, match="Run without --full"):
                await pgbelt.cmd.teardown.teardown(db=db, dc=dc, full=True)
            await _check_status(configs, "replicating", "replicating", db=db)

            await pgbelt.cmd.teardown.teardown(db=db, dc=dc, full=False)
            await _check_status(configs, "unconfigured", "unconfigured", db=db)
            assert await local_node_name(pool) == other
            assert await pool.fetchval(
                "SELECT count(*) FROM pglogical.replication_set "
                "WHERE set_name = 'other_tool_set';"
            )
            assert not await pool.fetchval(
                "SELECT count(*) FROM pglogical.replication_set "
                "WHERE set_name = $1;",
                config.replication_set,
            )
            assert await pglogical_role_status(pool, role) == "absent"
            async with create_pool(config.dst.root_uri, min_size=1) as dst_pool:
                assert await local_node_name(dst_pool) is None
        finally:
            # Leave no subscription, so no slot, behind for the fixture's
            # DROP DATABASE.
            async with create_pool(config.dst.root_uri, min_size=1) as dst_pool:
                for p in (dst_pool, pool):
                    with contextlib.suppress(Exception):
                        await p.execute(
                            "SELECT pglogical.drop_subscription(sub_name, true) "
                            "FROM pglogical.subscription;"
                        )
            await pool.execute(f"SELECT pglogical.drop_node('{other}', true);")
