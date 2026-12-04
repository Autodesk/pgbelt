import asyncio
import re
import shlex
from logging import Logger
from os.path import join
from pgbelt.config.models import DbupgradeConfig
from pgbelt.util.asyncfuncs import makedirs
from pgbelt.util.postgres import destination_only_keywords
from pgbelt.util.postgres import get_table_columns
from pgbelt.util.postgres import invalid_indexes
from pgbelt.util.postgres import quote_ident
from pgbelt.util.postgres import table_empty
from re import finditer, IGNORECASE, MULTILINE, search, sub as re_sub

from aiofiles import open as aopen
from pgbelt.util.pool import create_pool
from pgbelt.util.pool import subprocess_env
from pgbelt.util.rerender import rerender_source_dump

RAW = "schema"
NO_INVALID_NO_INDEX = "no_invalid_constraints_no_indexes"
ONLY_INVALID = "invalid_constraints"
ONLY_INDEXES = "indexes"


def schema_dir(db: str, dc: str) -> str:
    return f"schemas/{dc}/{db}"


def schema_file(db: str, dc: str, name: str) -> str:
    return join(schema_dir(db, dc), f"{name}.sql")


def _parse_dump_commands(out: str) -> list[str]:
    """
    Given a string containing output from pg_dump, return a list of strings where
    each is a complete postgres command. Commands may be multi-line.

    Dollar-quoted strings (e.g. function bodies between $_$ ... $_$) are treated
    as opaque content — semicolons within them do not affect command boundary
    detection.
    """
    lines = out.split("\n")
    commands = []
    in_dollar_quote = False
    dollar_quote_tag = None

    for line in lines:
        stripped = line.strip()
        # if the line is whitespace only or a comment then ignore it
        if not stripped or stripped.startswith("--"):
            continue

        # Start a new command if we have no commands yet, or the previous command
        # is fully terminated (ends with ;) and we're not inside a dollar-quoted string.
        if not commands or (commands[-1].endswith(";\n") and not in_dollar_quote):
            commands.append(line + "\n")
        else:
            commands[-1] += line + "\n"

        # Track dollar-quoting by scanning for dollar-quote tags in this line.
        # A dollar-quote tag is $$ or $tag$ where tag matches [a-zA-Z_][a-zA-Z0-9_]*.
        for match in finditer(r"\$([a-zA-Z_][a-zA-Z0-9_]*)?\$", line):
            tag = match.group(0)
            if not in_dollar_quote:
                in_dollar_quote = True
                dollar_quote_tag = tag
            elif tag == dollar_quote_tag:
                in_dollar_quote = False
                dollar_quote_tag = None

    return commands


def _normalize_columns(cols_str: str) -> tuple:
    """
    Normalize a comma-separated column list for set comparison.
    Strips whitespace, removes quotes, lowercases, and sorts alphabetically.
    """
    cols = [c.strip().replace('"', "").lower() for c in cols_str.split(",")]
    return tuple(sorted(cols))


def _find_fk_required_unique_indexes(commands: list[str], logger: Logger) -> set[int]:
    """
    Given a list of schema commands from pg_dump, identify CREATE UNIQUE INDEX
    commands that are required by FOREIGN KEY constraints.

    A FK constraint like: FOREIGN KEY (col) REFERENCES parent_table(ref_col)
    requires that parent_table has a unique constraint on ref_col. If the only
    such constraint is a CREATE UNIQUE INDEX (rather than a PRIMARY KEY or
    ALTER TABLE ADD CONSTRAINT ... UNIQUE), the index must be present before
    the FK can be applied.

    This function finds matching unique indexes and returns their indices in the
    commands list so they can be included in the base schema rather than being
    deferred.

    Partial unique indexes (those with a WHERE clause) are excluded because
    PostgreSQL does not accept them as FK targets.
    """

    # Collect (table, columns) tuples referenced by FK constraints
    fk_references = set()
    for command in commands:
        if "FOREIGN KEY" in command and "REFERENCES" in command:
            match = search(
                r"REFERENCES\s+(?P<ref_table>[^\s(]+)\s*\((?P<ref_cols>[^)]+)\)",
                command,
            )
            if match:
                ref_table = match.group("ref_table").replace('"', "").lower()
                ref_cols = _normalize_columns(match.group("ref_cols"))
                fk_references.add((ref_table, ref_cols))

    if not fk_references:
        return set()

    # Find CREATE UNIQUE INDEX commands whose table(columns) match an FK reference
    fk_required = set()
    for i, command in enumerate(commands):
        if "CREATE" in command and "UNIQUE" in command and "INDEX" in command:
            # Partial unique indexes (with WHERE clause) cannot satisfy FKs
            if search(r"\)\s*WHERE\s+", command, IGNORECASE):
                continue
            match = search(
                r"CREATE\s+UNIQUE\s+INDEX\s+[^\s]+\s+ON\s+(?P<table>[^\s(]+)"
                r"\s+(?:USING\s+\w+\s+)?\((?P<cols>[^)]+)\)",
                command,
            )
            if match:
                table = match.group("table").replace('"', "").lower()
                cols = _normalize_columns(match.group("cols"))
                if (table, cols) in fk_references:
                    fk_required.add(i)
                    logger.info(
                        f"Unique index on {table}({', '.join(cols)}) "
                        f"is required by a FK constraint and will be "
                        f"included in the base schema."
                    )

    return fk_required


async def _execute_subprocess(
    command: list[str], finished_log: str, logger: Logger
) -> bytes:
    p = await asyncio.create_subprocess_exec(
        command[0],
        *command[1:],
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await p.communicate()

    if p.returncode != 0:
        raise Exception(
            f"Couldn't do {command}, got code {p.returncode}.\n  out: {out.decode('utf-8')}\n  err: {err.decode('utf-8')}"
        )
    logger.debug(finished_log)
    return out


async def _pipe_dump_and_load_table(
    config: DbupgradeConfig, table: str, logger: Logger
) -> None:
    """
    Dump a single table from the source and pipe it directly into the
    destination database via a shell pipeline:

        pg_dump | sed (filter) | psql (load in transaction with replica role)

    No intermediate files or in-memory buffers are used. The OS handles
    backpressure between the processes natively.

    The psql side wraps the load in a transaction with
    session_replication_role = replica so triggers don't fire during the load.
    """
    # sed filter: strip unwanted SET commands from pg_dump header.
    # These are not appropriate for the destination (e.g. transaction_timeout
    # may not exist on older PG, search_path should not be overridden).
    sed_filter = (
        "transaction_timeout"
        "|SET client_encoding"
        "|SET standard_conforming_strings"
        "|SET check_function_bodies"
        "|SET xmloption"
        "|SET client_min_messages"
        "|SET row_security"
        "|pg_catalog.set_config"
    )

    # Use shell-safe quoting so mixed-case identifiers keep their double quotes
    # when passed through bash.
    table_arg = shlex.quote(f'{config.schema_name}."{table}"')
    src_dsn = shlex.quote(config.src.root_dsn)
    dst_dsn = shlex.quote(config.dst.root_dsn)

    cmd = (
        f"pg_dump --data-only --table={table_arg} {src_dsn}"
        f" | sed -E '/{sed_filter}/d'"
        f" | psql {dst_dsn} -v ON_ERROR_STOP=1"
        f" -c 'BEGIN; SET LOCAL session_replication_role = replica;'"
        f" -f -"
        f" -c 'COMMIT;'"
    )

    p = await asyncio.create_subprocess_exec(
        "bash",
        "-c",
        f"set -o pipefail; {cmd}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await p.communicate()

    if p.returncode != 0:
        raise Exception(
            f"Pipe dump and load of table '{table}' failed with code {p.returncode}.\n"
            f"  out: {out.decode('utf-8')}\n  err: {err.decode('utf-8')}"
        )

    logger.info(f"Piped dump and load of {table} complete.")


async def dump_and_load_tables(
    config: DbupgradeConfig, tables: list[str], logger: Logger
) -> None:
    """
    Dump tables from the source and pipe them directly into the destination.
    Each table is piped independently (pg_dump | psql) with no intermediate
    files or in-memory buffers.

    Only loads into tables that are currently empty on the destination.
    """
    # Check which destination tables are empty before loading
    async with create_pool(config.dst.root_uri, min_size=1) as pool:
        to_load = []
        for t in tables:
            if await table_empty(pool, t, config.schema_name, logger):
                to_load.append(t)
            else:
                logger.warning(
                    f"Not loading {t}, table not empty. "
                    f"If this is unexpected please investigate."
                )

    logger.info(f"Piping dump and load for tables {to_load}")

    loads = [_pipe_dump_and_load_table(config, t, logger) for t in to_load]
    await asyncio.gather(*loads)


async def dump_and_load_tables_with_details(
    config: DbupgradeConfig, tables: list[str], logger: Logger
) -> list[dict]:
    """
    Like dump_and_load_tables but returns per-table detail dicts suitable for
    building a SyncTablesResult model.
    """
    import time

    details: list[dict] = []

    async with create_pool(config.dst.root_uri, min_size=1) as pool:
        to_load = []
        for t in tables:
            if await table_empty(pool, t, config.schema_name, logger):
                to_load.append(t)
            else:
                logger.warning(
                    f"Not loading {t}, table not empty. "
                    f"If this is unexpected please investigate."
                )
                details.append(
                    {
                        "name": t,
                        "loaded": False,
                        "skipped_reason": "destination table not empty",
                    }
                )

    logger.info(f"Piping dump and load for tables {to_load}")

    async def _load_one(table: str) -> dict:
        t0 = time.monotonic()
        try:
            await _pipe_dump_and_load_table(config, table, logger)
            return {
                "name": table,
                "loaded": True,
                "duration_ms": int((time.monotonic() - t0) * 1000),
            }
        except Exception as e:
            return {
                "name": table,
                "loaded": False,
                "duration_ms": int((time.monotonic() - t0) * 1000),
                "error": str(e),
            }

    load_results = await asyncio.gather(*[_load_one(t) for t in to_load])
    details.extend(load_results)
    return details


# Extension tables that need a function call after their rows are loaded,
# keyed on (extension, schema, table). apg_plan_mgmt keeps managed plans in
# shared memory, and reload() refreshes it from apg_plan_mgmt.plans.
_POST_LOAD_SQL = {
    ("apg_plan_mgmt", "apg_plan_mgmt", "plans"): "SELECT apg_plan_mgmt.reload();",
}


def _extension_table_label(ext_table: dict) -> str:
    return f"{ext_table['schema']}.{ext_table['name']}"


async def _pipe_copy_extension_table(
    config: DbupgradeConfig, ext_table: dict, columns: list[str], logger: Logger
) -> int | None:
    """
    Copy one extension-owned table's rows from the source into the
    destination through a shell pipeline:

        psql (COPY (SELECT ...) TO STDOUT) | psql (\\copy ... FROM pstdin)

    ``pg_dump --table`` can't be used here: for an extension member table it
    only writes rows if the extension registered the table as a config table,
    and otherwise writes nothing and still exits 0.

    Only the rows matching the extension's config filter are copied, for
    example PostGIS's filter excludes the SRIDs it inserts itself. Only
    ``columns`` are copied, because the table can differ between extension
    versions on the source and destination.

    Like the pg_dump path, the load runs in one transaction with
    session_replication_role = replica, so triggers don't fire.

    Returns the number of rows loaded, if psql reported it.
    """
    table = f"{quote_ident(ext_table['schema'])}.{quote_ident(ext_table['name'])}"
    cols = ", ".join(quote_ident(c) for c in columns)
    condition = ext_table.get("condition") or ""

    src_sql = f"COPY (SELECT {cols} FROM {table} {condition}) TO STDOUT"
    dst_copy = f"\\copy {table} ({cols}) FROM pstdin"
    src_dsn = shlex.quote(config.src.root_dsn)
    dst_dsn = shlex.quote(config.dst.root_dsn)

    # -q on the source so psql doesn't append a "COPY n" status line to the
    # data stream.
    cmd = (
        f"psql -X -q {src_dsn} -v ON_ERROR_STOP=1 -c {shlex.quote(src_sql)}"
        f" | psql -X {dst_dsn} -v ON_ERROR_STOP=1"
        f" -c 'BEGIN; SET LOCAL session_replication_role = replica;'"
        f" -c {shlex.quote(dst_copy)}"
        f" -c 'COMMIT;'"
    )

    p = await asyncio.create_subprocess_exec(
        "bash",
        "-c",
        f"set -o pipefail; {cmd}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await p.communicate()

    label = _extension_table_label(ext_table)
    if p.returncode != 0:
        raise Exception(
            f"Copy of extension table '{label}' failed with code {p.returncode}.\n"
            f"  out: {out.decode('utf-8')}\n  err: {err.decode('utf-8')}"
        )

    match = search(r"^COPY (\d+)$", out.decode("utf-8"), MULTILINE)
    rows = int(match.group(1)) if match else None
    logger.info(f"Copied {rows} rows into extension table {label}.")
    return rows


async def load_extension_tables_with_details(
    config: DbupgradeConfig, ext_tables: list[dict], logger: Logger
) -> list[dict]:
    """
    Copy the rows of extension-owned tables (from ``get_extension_tables``)
    from the source into the destination. Returns per-table detail dicts
    suitable for building a SyncTablesResult model.

    A table is skipped if the destination already has rows that match the
    extension's config filter, for example custom SRIDs in spatial_ref_sys or
    plans that QPM captured on the destination. The rows the extension inserts
    itself don't count.

    After apg_plan_mgmt.plans is loaded, ``apg_plan_mgmt.reload()`` runs on the
    destination so the plans take effect.
    """
    import time

    if not ext_tables:
        return []

    details: list[dict] = []
    to_load: list[tuple[dict, list[str]]] = []

    async with create_pool(config.src.root_uri, min_size=1) as src_pool, create_pool(
        config.dst.root_uri, min_size=1
    ) as dst_pool:
        for t in ext_tables:
            label = _extension_table_label(t)
            base = {
                "name": t["name"],
                "schema_name": t["schema"],
                "extension": t["extension"],
            }
            src_cols, dst_cols = await asyncio.gather(
                get_table_columns(src_pool, t["schema"], t["name"]),
                get_table_columns(dst_pool, t["schema"], t["name"]),
            )
            if not dst_cols:
                details.append(
                    {
                        **base,
                        "loaded": False,
                        "error": (
                            f"extension table {label} not found in the destination "
                            f"(is the {t['extension']} extension installed there?)"
                        ),
                    }
                )
                continue
            columns = [c for c in src_cols if c in dst_cols]
            dropped = [c for c in src_cols if c not in dst_cols]
            if dropped:
                logger.warning(
                    f"Columns {dropped} of {label} don't exist in the destination "
                    "and won't be copied."
                )
            if not columns:
                details.append(
                    {
                        **base,
                        "loaded": False,
                        "error": f"no columns of {label} exist in the destination",
                    }
                )
                continue
            condition = t.get("condition") or ""
            if not await table_empty(
                dst_pool, t["name"], quote_ident(t["schema"]), logger, condition
            ):
                logger.warning(
                    f"Not loading {label}, destination already has rows"
                    f"{' matching ' + repr(condition) if condition else ''}. "
                    "If this is unexpected please investigate."
                )
                details.append(
                    {
                        **base,
                        "loaded": False,
                        "skipped_reason": "destination table not empty",
                    }
                )
                continue
            to_load.append((t, columns))

    logger.info(
        "Copying extension tables " f"{[_extension_table_label(t) for t, _ in to_load]}"
    )

    async def _load_one(ext_table: dict, columns: list[str]) -> dict:
        t0 = time.monotonic()
        detail = {
            "name": ext_table["name"],
            "schema_name": ext_table["schema"],
            "extension": ext_table["extension"],
        }
        try:
            detail["row_count"] = await _pipe_copy_extension_table(
                config, ext_table, columns, logger
            )
            detail["loaded"] = True
        except Exception as e:
            detail["loaded"] = False
            detail["error"] = str(e)
            detail["duration_ms"] = int((time.monotonic() - t0) * 1000)
            return detail

        post_load = _POST_LOAD_SQL.get(
            (ext_table["extension"], ext_table["schema"], ext_table["name"])
        )
        if post_load:
            try:
                async with create_pool(config.dst.root_uri, min_size=1) as pool:
                    await pool.execute(post_load)
                logger.info(f"Ran {post_load} on the destination.")
            except Exception as e:
                # The rows are committed, so the table is loaded; surface the
                # failed refresh so it can be rerun by hand.
                detail["error"] = (
                    f"rows loaded, but {post_load} failed on the destination: {e}"
                )
        detail["duration_ms"] = int((time.monotonic() - t0) * 1000)
        return detail

    details.extend(await asyncio.gather(*[_load_one(t, cols) for t, cols in to_load]))
    return details


async def _dump_and_filter_schema(
    dsn: str, schema_name: str, logger: Logger, full: bool = False
) -> str:
    """
    Run pg_dump -s piped through shell grep filters to produce a clean schema.
    """
    excludes = "EXTENSION |GRANT |REVOKE |\\\\restrict |\\\\unrestrict "
    cmd = (
        f"pg_dump -s --no-owner -n {schema_name} '{dsn}'"
        " | grep -vE '^\\s*$'"
        " | grep -vE '^\\s*--'"
        f" | grep -vE '{excludes}'"
    )
    if not full:
        # Use awk to buffer multi-line commands (accumulate lines until ;)
        # and only print the command if it doesn't contain excluded keywords.
        # This avoids orphaned lines from multi-line NOT VALID or CREATE INDEX statements.
        cmd += (
            " | awk '"
            '/;[[:space:]]*$/ { buf = buf "\\n" $0;'
            " if (buf !~ /NOT VALID/ && buf !~ /CREATE (UNIQUE )?INDEX/) print buf;"
            ' buf = ""; next }'
            ' { buf = (buf == "" ? $0 : buf "\\n" $0) }'
            "'"
        )
    cmd += " | cat -s"
    p = await asyncio.create_subprocess_shell(
        cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await p.communicate()
    if p.returncode != 0:
        raise Exception(
            f"Schema dump failed, got code {p.returncode}.\n  err: {err.decode('utf-8')}"
        )
    logger.debug("Retrieved and filtered schema dump.")
    return out.decode("utf-8")


# PostgreSQL 18 stores NOT NULL as a named constraint, and pg_dump prints
# "CONSTRAINT <name> NOT NULL" for a PG18+ server whenever the name isn't the
# default one, for example a name cut at the 63-character limit. Before 18 a
# column's NOT NULL has no name, so its dump always says plain "NOT NULL".
# When exactly one side is PG18+, that side's names are dropped before
# comparing. When both are, names are compared as they are. CHECK constraints
# don't match: CHECK sits between the name and any NOT NULL inside them.
PG18_VERSION_NUM = 180000
_NAMED_NOT_NULL = re.compile(
    r'CONSTRAINT (?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*) NOT NULL\b'
)


# Objects per kind in one schema, leaving out anything an extension owns
# (STOPS-8386). NOT NULL constraints (contype 'n') aren't counted: only PG18+
# stores them as constraints. Multirange types aren't counted: PostgreSQL
# creates one per range type itself.
_OBJECT_COUNTS_QUERY = """
WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = $1),
ext AS (SELECT classid, objid FROM pg_depend WHERE deptype = 'e')
SELECT kind, count FROM (
  SELECT 'tables' AS kind, count(*) FROM pg_class c, ns
    WHERE c.relnamespace = ns.oid AND c.relkind IN ('r', 'p')
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
  UNION ALL
  SELECT 'views', count(*) FROM pg_class c, ns
    WHERE c.relnamespace = ns.oid AND c.relkind = 'v'
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
  UNION ALL
  SELECT 'materialized_views', count(*) FROM pg_class c, ns
    WHERE c.relnamespace = ns.oid AND c.relkind = 'm'
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
  UNION ALL
  SELECT 'sequences', count(*) FROM pg_class c, ns
    WHERE c.relnamespace = ns.oid AND c.relkind = 'S'
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
  UNION ALL
  SELECT 'indexes', count(*) FROM pg_class c, ns
    WHERE c.relnamespace = ns.oid AND c.relkind IN ('i', 'I')
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
      AND NOT EXISTS (
        SELECT 1 FROM pg_index i JOIN ext ON ext.classid = 'pg_class'::regclass AND ext.objid = i.indrelid
        WHERE i.indexrelid = c.oid)
  UNION ALL
  SELECT 'functions', count(*) FROM pg_proc p, ns
    WHERE p.pronamespace = ns.oid
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_proc'::regclass AND ext.objid = p.oid)
  UNION ALL
  SELECT 'constraints', count(*) FROM pg_constraint con, ns
    WHERE con.connamespace = ns.oid AND con.contype <> 'n'
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = con.conrelid)
  UNION ALL
  SELECT 'triggers', count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid, ns
    WHERE c.relnamespace = ns.oid AND NOT t.tgisinternal
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_class'::regclass AND ext.objid = c.oid)
  UNION ALL
  SELECT 'types', count(*) FROM pg_type t, ns
    WHERE t.typnamespace = ns.oid AND t.typtype IN ('c', 'e', 'd', 'r')
      AND (t.typrelid = 0 OR (SELECT relkind FROM pg_class WHERE oid = t.typrelid) = 'c')
      AND NOT EXISTS (SELECT 1 FROM ext WHERE ext.classid = 'pg_type'::regclass AND ext.objid = t.oid)
) counts;
"""

# Indexes and constraints are loaded after the schema (create-indexes,
# load-constraints), so they're only compared with --full, like the dump.
_FULL_ONLY_KINDS = ("indexes", "constraints")


async def _object_counts(uri: str, schema: str, full: bool) -> dict[str, int]:
    async with create_pool(uri, min_size=1, max_size=1) as pool:
        rows = await pool.fetch(_OBJECT_COUNTS_QUERY, schema)
    return {
        r["kind"]: int(r["count"])
        for r in rows
        if full or r["kind"] not in _FULL_ONLY_KINDS
    }


def _compare_object_counts(
    src: dict[str, int], dst: dict[str, int]
) -> tuple[dict[str, dict[str, int]], bool]:
    counts = {
        k: {"src": src.get(k, 0), "dst": dst.get(k, 0)} for k in sorted({*src, *dst})
    }
    return counts, all(c["src"] == c["dst"] for c in counts.values())


# A quoted name that's all lowercase: the same identifier as the unquoted one.
_QUOTED_LOWERCASE_NAME = re.compile(r'"([a-z_][a-z0-9_$]*)"')


def _unquote_lowercase_names(dump: str) -> str:
    """
    Drop the quotes around all-lowercase names, on both sides of the diff.

    ``"json"`` and ``json`` are the same identifier; pg_dump quotes a name
    only when it's a keyword on the server that prints it. So the same object
    prints differently across versions: a function argument named ``json``
    is unquoted from PG14 and quoted from PG17, where it's a keyword. A
    mixed-case name (``"Foo"``) is a different identifier from ``Foo``, so it
    stays as written. Text inside string literals is changed the same way on
    both sides, so it still compares equal.
    """
    return _QUOTED_LOWERCASE_NAME.sub(r"\1", dump)


def _normalize_schema_dump(dump: str) -> str:
    """Drop the names of NOT NULL constraints from a PG18+ schema dump."""
    return _NAMED_NOT_NULL.sub("NOT NULL", dump)


async def _server_version_num(uri: str) -> int:
    async with create_pool(uri, min_size=1, max_size=1) as pool:
        return int(await pool.fetchval("SHOW server_version_num;"))


async def validate_schema_dump(
    config: DbupgradeConfig, logger: Logger, full: bool = False
) -> dict:
    """
    Compare the source and destination database schemas by running pg_dump -s
    on both sides, filtered through shell grep pipelines.

    Skips databases with a table list configured (subset migrations).

    Returns a dict with 'db' and 'result' keys.
    """
    if config.tables:
        logger.info("Skipping schema diff: table list configured (subset migration).")
        return {"db": config.db, "result": "skipped"}

    (
        src_filtered,
        dst_filtered,
        src_version,
        dst_version,
        src_counts,
        dst_counts,
    ) = await asyncio.gather(
        _dump_and_filter_schema(config.src.root_dsn, config.schema_name, logger, full),
        _dump_and_filter_schema(config.dst.root_dsn, config.schema_name, logger, full),
        _server_version_num(config.src.root_uri),
        _server_version_num(config.dst.root_uri),
        _object_counts(config.src.root_uri, config.schema_name, full),
        _object_counts(config.dst.root_uri, config.schema_name, full),
    )
    # STOPS-8389: pg_dump leaves the source's invalid indexes out, and
    # CreateIndexes builds them on the destination unless they duplicate a
    # valid one. Expect exactly that.
    invalid_on_source: list[str] = []
    if full:
        to_build, duplicates = await _classify_invalid_indexes(config)
        invalid_on_source = [i["index"] for i in to_build]
        dst_filtered = _without_indexes(dst_filtered, [i["name"] for i in to_build])
        if "indexes" in src_counts:
            src_counts["indexes"] -= len(duplicates)
        if invalid_on_source:
            logger.info(
                "Schema diff: leaving out indexes that are invalid on the source "
                f"and built on the destination: {', '.join(invalid_on_source)}."
            )
    object_counts, counts_match = _compare_object_counts(src_counts, dst_counts)
    for kind, c in object_counts.items():
        if c["src"] != c["dst"]:
            logger.warning(
                f"Schema diff: {c['src']} {kind} in the source, {c['dst']} in the destination."
            )
    # A definition loaded from a dump can print differently from the source,
    # even on the same version, so the destination prints the source's
    # (STOPS-8387).
    src_filtered = await rerender_source_dump(
        config.src.root_uri,
        config.dst.root_uri,
        config.schema_name,
        src_filtered,
        logger,
    )
    # Only a PG18+ dump names NOT NULL constraints, see _NAMED_NOT_NULL.
    if (src_version >= PG18_VERSION_NUM) != (dst_version >= PG18_VERSION_NUM):
        if src_version >= PG18_VERSION_NUM:
            src_filtered = _normalize_schema_dump(src_filtered)
        else:
            dst_filtered = _normalize_schema_dump(dst_filtered)
    # Quoting that depends on the printing server's keywords.
    src_filtered = _unquote_lowercase_names(src_filtered)
    dst_filtered = _unquote_lowercase_names(dst_filtered)

    counts = {
        "object_counts": object_counts,
        "counts_match": counts_match,
        **({"invalid_on_source": invalid_on_source} if invalid_on_source else {}),
    }
    if src_filtered == dst_filtered and counts_match:
        logger.info("Schema diff passed: source and destination match.")
        return {"db": config.db, "result": "match", **counts}

    from difflib import unified_diff

    diff = "".join(
        unified_diff(
            src_filtered.splitlines(keepends=True),
            dst_filtered.splitlines(keepends=True),
            fromfile="source",
            tofile="destination",
        )
    )
    logger.warning(
        f"Schema diff FAILED: source and destination schemas differ.\n{diff}"
    )
    return {"db": config.db, "result": "mismatch", "diff": diff or None, **counts}


# Marks a statement in the indexes file that builds an index the source has
# as invalid (STOPS-8389).
INVALID_ON_SOURCE = "-- pgbelt: invalid on the source"

# Same index definition, ignoring the index's name.
_DUPLICATE_INDEX_QUERY = """
SELECT ic.relname AS name
FROM pg_index i
JOIN pg_class ic ON ic.oid = i.indexrelid
WHERE i.indrelid = $1::regclass AND i.indisvalid
  AND regexp_replace(pg_get_indexdef(i.indexrelid), '^.*? ON ', '') = $2
LIMIT 1;
"""


async def _classify_invalid_indexes(
    config: DbupgradeConfig,
) -> tuple[list[dict], list[dict]]:
    """
    The source's invalid indexes, split into the ones CreateIndexes builds on
    the destination and the ones it skips. An invalid index with the same
    definition as a valid one on its table, like the _ccnew index a failed
    REINDEX CONCURRENTLY leaves, is skipped: the destination gets the valid
    one. Each skipped index has ``duplicate_of``.
    """
    to_build, duplicates = [], []
    async with create_pool(config.src.root_uri, min_size=1) as pool:
        for i in await invalid_indexes(pool, config.schema_name):
            duplicate_of = await pool.fetchval(
                _DUPLICATE_INDEX_QUERY,
                i["table"],
                i["definition"].split(" ON ", 1)[1],
            )
            if duplicate_of:
                duplicates.append({**i, "duplicate_of": duplicate_of})
            else:
                to_build.append(i)
    return to_build, duplicates


async def _invalid_index_statements(
    config: DbupgradeConfig, logger: Logger
) -> list[str]:
    """
    CREATE INDEX statements for the source's invalid indexes, which pg_dump
    leaves out, so CreateIndexes builds them on the destination too
    (STOPS-8389). See _classify_invalid_indexes.
    """
    to_build, duplicates = await _classify_invalid_indexes(config)
    for i in duplicates:
        logger.warning(
            f"Index {i['index']} is invalid on the source and duplicates "
            f"{i['duplicate_of']}; skipping it."
        )
    for i in to_build:
        logger.warning(
            f"Index {i['index']} is invalid on the source, so pg_dump left it "
            "out; CreateIndexes will build it on the destination."
        )
    return [f"{INVALID_ON_SOURCE}\n{i['definition']};\n" for i in to_build]


def _without_indexes(dump: str, names: list[str]) -> str:
    """The dump without the CREATE INDEX statements of these indexes."""
    if not names:
        return dump
    pattern = re.compile(
        r"^CREATE (?:UNIQUE )?INDEX (?:%s) ON .*;\n?"
        # pg_dump quotes a name only when it has to.
        % "|".join(re.escape(form) for n in names for form in (n, quote_ident(n))),
        MULTILINE,
    )
    return pattern.sub("", dump)


# The head of a CREATE FUNCTION or PROCEDURE statement, up to its argument
# list's opening parenthesis.
_CREATE_ROUTINE_HEAD = re.compile(
    r"^CREATE (?:OR REPLACE )?(?:FUNCTION|PROCEDURE) [^(\n]+\(", MULTILINE
)
_ARGUMENT_MODES = {"IN", "OUT", "INOUT", "VARIADIC"}


def _argument_list_end(statement: str, start: int) -> int | None:
    """Index of the parenthesis closing the argument list opened before start."""
    depth, i, n = 1, start, len(statement)
    while i < n:
        ch = statement[i]
        if ch in "'\"":
            end = statement.find(ch, i + 1)
            while end != -1 and end + 1 < n and statement[end + 1] == ch:
                end = statement.find(ch, end + 2)  # doubled quote
            if end == -1:
                return None
            i = end + 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return None


def _split_arguments(args: str) -> list[str]:
    """Split an argument list at its top-level commas."""
    parts, depth, current, i = [], 0, "", 0
    while i < len(args):
        ch = args[i]
        if ch in "'\"":
            end = args.find(ch, i + 1)
            while end != -1 and end + 1 < len(args) and args[end + 1] == ch:
                end = args.find(ch, end + 2)
            end = len(args) - 1 if end == -1 else end
            current += args[i : end + 1]
            i = end + 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += ch
        i += 1
    parts.append(current)
    return parts


def quote_keyword_arguments(
    statement: str, keywords: set[str]
) -> tuple[str, list[str]]:
    """
    Quote argument names that are keywords on the target in a CREATE FUNCTION
    or PROCEDURE statement (STOPS-8393).

    pg_dump prints the argument list the way the source server quotes it, so
    a name that's only a keyword on the target stays unquoted, and the
    statement doesn't parse there: for example ``f(json json)`` from PG14 to
    PG17+. ``"json"`` is the same name, so quoting it changes nothing else.
    Only the argument list changes: a name is the first word of an argument
    (after IN, OUT, INOUT or VARIADIC) when a type follows it. The body is
    left as it is. Returns the statement and the names it quoted.
    """
    if not keywords:
        return statement, []
    # The statement's own first line only, never a line inside a body.
    head = _CREATE_ROUTINE_HEAD.match(
        statement, len(statement) - len(statement.lstrip())
    )
    if not head:
        return statement, []
    start = head.end()
    end = _argument_list_end(statement, start)
    if end is None:
        return statement, []
    quoted: list[str] = []
    arguments = []
    for argument in _split_arguments(statement[start:end]):
        lead = argument[: len(argument) - len(argument.lstrip())]
        words = argument.strip().split(None, 1)
        mode = ""
        if len(words) == 2 and words[0].upper() in _ARGUMENT_MODES:
            mode = words[0] + " "
            words = words[1].split(None, 1)
        if len(words) == 2 and words[0] in keywords:
            quoted.append(words[0])
            argument = f'{lead}{mode}"{words[0]}" {words[1]}'
        arguments.append(argument)
    if not quoted:
        return statement, []
    return statement[:start] + ",".join(arguments) + statement[end:], quoted


async def _target_only_keywords(config: DbupgradeConfig) -> set[str]:
    """Words the target needs quoted in argument names, if there's a target."""
    if config.dst is None or config.src is None:
        return set()
    async with create_pool(config.src.root_uri, min_size=1) as src, create_pool(
        config.dst.root_uri, min_size=1
    ) as dst:
        return set(await destination_only_keywords(src, dst))


async def dump_source_schema(config: DbupgradeConfig, logger: Logger) -> None:
    """
    Dump the schema from the source db and write a file with the complete schema,
    one with only the CREATE INDEX statements from the schema,
    one with only the NOT VALID constraints from the schema,
    and one with everything but the NOT VALID constraints and the CREATE INDEX statements.
    """
    logger.info("Dumping schema...")

    command = [
        "pg_dump",
        "--schema-only",
        "--no-owner",
        "-n",
        config.schema_name,
        config.src.root_dsn,
    ]

    # TODO: We should exclude the creation of a schema in the schema dump and load, and made that the responsibility of the user.
    # Confirm if the CREATE SCHEMA statement is included in the schema dump, and if yes, exclude it.
    # This will reveal itself in the integration test.

    out = await _execute_subprocess(command, "Retrieved source schema", logger)

    commands_raw = _parse_dump_commands(out.decode("utf-8"))

    commands = []
    for c in commands_raw:
        if "EXTENSION " not in c and "GRANT " not in c and "REVOKE " not in c:
            commands.append(c)

    # STOPS-8393: argument names that are keywords only on the target.
    keywords = await _target_only_keywords(config)
    for i, c in enumerate(commands):
        commands[i], quoted = quote_keyword_arguments(c, keywords)
        for name in quoted:
            routine = c.strip().split("(", 1)[0]
            logger.info(f"{routine}: quoted argument {name}, a keyword on the target.")

    try:
        await makedirs(schema_dir(config.schema_dump_key, config.dc))
    except FileExistsError:
        pass

    async with aopen(schema_file(config.schema_dump_key, config.dc, RAW), "w") as out:
        for command in commands:
            await out.write(command)

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INVALID), "w"
    ) as out:
        for command in commands:
            if "NOT VALID" in command:
                await out.write(command)

    # Identify unique indexes that are required by FK constraints so they
    # can be loaded with the base schema instead of being deferred.
    fk_required_indexes = _find_fk_required_unique_indexes(commands, logger)

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INDEXES), "w"
    ) as out:
        for i, command in enumerate(commands):
            is_index = "CREATE" in command and "INDEX" in command
            if is_index and i not in fk_required_indexes:
                await out.write(command)
        for statement in await _invalid_index_statements(config, logger):
            await out.write(statement)

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, NO_INVALID_NO_INDEX), "w"
    ) as out:
        for i, command in enumerate(commands):
            is_index = "CREATE" in command and "INDEX" in command
            is_not_valid = "NOT VALID" in command
            if i in fk_required_indexes:
                # FK-required unique indexes go into the base schema
                await out.write(command)
            elif not is_not_valid and not is_index:
                await out.write(command)

    logger.debug("Finished dumping schema.")


# psql reports a failed statement in a -f script as
# "psql:<file>:<line>: ERROR:  <message>" on stderr, then runs on. <line> is
# the line the statement ends on.
_PSQL_ERROR = re.compile(r"^psql:[^:]*:(\d+): ERROR:\s+(.*)$")


# Expected on every load, so not reported:
# - the dump's preamble SETs a parameter an older target doesn't have, when
#   pg_dump is newer than the target (transaction_timeout from pg_dump 17);
# - the dump creates the schema, which the target already has.
_UNRECOGNIZED_PARAMETER = re.compile(r'^unrecognized configuration parameter "[^"]+"$')


def _expected_load_error(error: str, schema: str) -> bool:
    return bool(_UNRECOGNIZED_PARAMETER.match(error)) or error in (
        f'schema "{schema}" already exists',
    )


def _schema_load_errors(stderr: str, schema: str) -> list[dict]:
    """The statements psql reported as failed while running a schema file."""
    errors = []
    for line in stderr.splitlines():
        m = _PSQL_ERROR.match(line)
        if m and not _expected_load_error(m.group(2).strip(), schema):
            errors.append({"line": int(m.group(1)), "error": m.group(2).strip()})
    return errors


async def apply_target_schema(config: DbupgradeConfig, logger: Logger) -> list[dict]:
    """
    Load the schema dumped from the source into the target excluding NOT VALID constraints and CREATE INDEX statements.

    psql runs the schema file without ON_ERROR_STOP, so a statement that fails
    on the target (for example a function that doesn't parse on a newer
    PostgreSQL version) doesn't stop the load. Those failures are logged and
    returned, so they aren't lost (STOPS-8386).
    """
    logger.info("Loading schema without constraints...")

    command = [
        "psql",
        config.dst.owner_dsn,
        "-f",
        schema_file(config.schema_dump_key, config.dc, NO_INVALID_NO_INDEX),
    ]

    p = await asyncio.create_subprocess_exec(
        command[0],
        *command[1:],
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=subprocess_env(),
    )
    out, err = await p.communicate()
    if p.returncode != 0:
        raise Exception(
            f"Couldn't load the schema, psql exited with {p.returncode}.\n"
            f"  out: {out.decode('utf-8')}\n  err: {err.decode('utf-8')}"
        )
    errors = _schema_load_errors(err.decode("utf-8"), config.schema_name)
    for e in errors:
        logger.warning(f"Schema load error at line {e['line']}: {e['error']}")
    if errors:
        logger.warning(
            f"{len(errors)} schema statement(s) failed on the target and were "
            "skipped; see the errors above."
        )
    logger.debug("Finished loading schema.")
    return errors


async def dump_dst_not_valid_constraints(
    config: DbupgradeConfig, logger: Logger
) -> None:
    """
    Dump NOT VALID Constraints from the target database.
    Used when schema is loaded in outside of pgbelt.
    """

    logger.info("Dumping target NOT VALID constraints...")

    command = [
        "pg_dump",
        "--schema-only",
        "--no-owner",
        "-n",
        config.schema_name,
        config.dst.root_dsn,
    ]

    out = await _execute_subprocess(command, "Retrieved target schema", logger)

    # No username replacement needs to be done, so replace dst user with the same.
    commands_raw = _parse_dump_commands(
        out.decode("utf-8"), config.dst.owner_user.name, config.dst.owner_user.name
    )

    commands = []
    for c in commands_raw:
        if "NOT VALID" in command:
            if config.tables:
                regex_matches = search(
                    r"ALTER TABLE [ONLY ]*(?P<table>[a-zA-Z0-9._]+)+\s+ADD CONSTRAINT (?P<constraint>[a-zA-Z0-9._]+)+.*",
                    c,
                )
                if not regex_matches:
                    continue
                table = regex_matches.groupdict()["table"]
                if config.tables and table in config.tables:
                    commands.append(c)
            else:
                commands.append(c)

    try:
        await makedirs(schema_dir(config.schema_dump_key, config.dc))
    except FileExistsError:
        pass

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INVALID), "w"
    ) as out:
        for command in commands:
            await out.write(command)

    logger.debug("Finished dumping NOT VALID constraints from the target.")


async def remove_dst_not_valid_constraints(
    config: DbupgradeConfig, logger: Logger
) -> None:
    """
    Remove the NOT VALID constraints from the schema of the target database.
    Only use if target schema was loaded in without pgbelt.
    """
    logger.info("Looking for previously dumped NOT VALID constraints...")

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INVALID), "r"
    ) as f:
        not_valid_constraints = await f.read()

    logger.info("Removing NOT VALID constraints from the target...")

    queries = ""
    for c in not_valid_constraints.split(";"):
        regex_matches = search(
            r"ALTER TABLE [ONLY ]*(?P<table>[a-zA-Z0-9._]+)+\s+ADD CONSTRAINT (?P<constraint>[a-zA-Z0-9._]+)+.*",
            c,
        )
        if not regex_matches:
            continue
        table = regex_matches.groupdict()["table"]
        constraint = regex_matches.groupdict()["constraint"]

        if (config.tables and table in config.tables) or not config.tables:
            queries = (
                queries + f"ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint};"
            )

    if queries != "":
        command = ["psql", config.dst.owner_dsn, "-c", queries]

        await _execute_subprocess(
            command, "Finished removing NOT VALID constraints from the target.", logger
        )
    else:
        logger.info("No NOT VALID detected for removal.")


async def apply_target_constraints(config: DbupgradeConfig, logger: Logger) -> None:
    """
    Load the NOT VALID constraints that were excluded from the schema. Should be called after replication during
    downtime before allowing writes into the target.
    """
    logger.info("Loading NOT VALID constraints...")

    command = [
        "psql",
        config.dst.owner_dsn,
        "-f",
        schema_file(config.schema_dump_key, config.dc, ONLY_INVALID),
    ]

    await _execute_subprocess(
        command, "Finished loading NOT VALID constraints.", logger
    )


async def remove_dst_indexes(config: DbupgradeConfig, logger: Logger) -> None:
    """
    Remove the INDEXes from the schema of the target database.
    Only use if target schema was loaded in without pgbelt.
    """
    logger.info("Looking for previously dumped CREATE INDEX statements...")

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INDEXES), "r"
    ) as f:
        create_index_statements = await f.read()

    logger.info("Removing Indexes from the target...")

    for c in create_index_statements.split(";"):
        regex_matches = search(
            r"CREATE [UNIQUE ]*INDEX (?P<index>[a-zA-Z0-9._]+)+.*",
            c,
        )
        if not regex_matches:
            continue
        index = regex_matches.groupdict()["index"]
        if config.schema_name:
            index = f"{config.schema_name}.{index}"

        # DROP the index
        # Note that the host DSN must have a statement timeout of 0.
        # Example DSN: `host=server-hostname user=user dbname=db_name options='-c statement_timeout=3600000'`
        host_dsn = config.dst.owner_dsn + " options='-c statement_timeout=0'"

        # DROP INDEX IF EXISTS so no need to catch exceptions
        command = ["psql", host_dsn, "-c", f"DROP INDEX IF EXISTS {index};"]
        logger.info(f"Dropping index {index} on the target...")
        await _execute_subprocess(
            command, f"Finished dropping index {index} on the target.", logger
        )


async def create_target_indexes(
    config: DbupgradeConfig, logger: Logger, during_sync=False
) -> None:
    """
    Create indexes on the target that were excluded from the schema during setup.
    Should be called once bulk syncing is complete, and before cutover.

    Runs in serial for now with this async code.
    TODO: make this run in parallel (beware risk of building too many indexes at once, resource heavy)
    """

    if during_sync:
        logger.warning(
            "Attempting to create indexes on the target. If indexes were not created before the cutover window, this can take a long time."
        )

    logger.info("Looking for previously dumped CREATE INDEX statements...")

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INDEXES), "r"
    ) as f:
        create_index_statements = await f.read()

    logger.info("Creating indexes on the target...")

    for c in create_index_statements.split(";"):
        # Get the Index Name
        regex_matches = search(
            r"CREATE [UNIQUE ]*INDEX (?P<index>[a-zA-Z0-9._\"]+)+.*",
            c,
        )
        if not regex_matches:
            continue
        index = regex_matches.groupdict()["index"]

        # Sometimes the index name is quoted, so remove the quotes
        index = index.replace('"', "")

        # Create the index
        # Note that the host DSN must have a statement timeout of 0.
        # Example DSN: `host=server-hostname user=user dbname=db_name options='-c statement_timeout=3600000'`
        host_dsn = config.dst.owner_dsn + " options='-c statement_timeout=0'"
        command = ["psql", host_dsn, "-c", f"{c};"]
        logger.info(f"Creating index {index} on the target...")
        try:
            await _execute_subprocess(
                command, f"Finished creating index {index} on the target.", logger
            )
        except Exception as e:
            if f'relation "{index}" already exists' in str(e):
                logger.info(f"Index {index} already exist on the target.")
            else:
                raise Exception(e)


def _inject_concurrently(statement: str) -> str:
    """Rewrite a single ``CREATE [UNIQUE] INDEX ...`` statement so the build
    runs with ``CONCURRENTLY``.

    ``CONCURRENTLY`` slots in after the ``INDEX`` keyword and before either an
    optional ``IF NOT EXISTS`` clause or the index name. Returns the input
    unchanged if it doesn't contain a CREATE INDEX, or if CONCURRENTLY is
    already present (so calling this twice is a no-op).
    """
    return re_sub(
        r"(\bCREATE\s+(?:UNIQUE\s+)?INDEX)\b(?!\s+CONCURRENTLY)",
        r"\1 CONCURRENTLY",
        statement,
        flags=IGNORECASE,
    )


async def create_target_indexes_with_details(
    config: DbupgradeConfig,
    logger: Logger,
    during_sync: bool = False,
    concurrently: bool = False,
) -> list[dict]:
    """
    Like create_target_indexes but returns per-index detail dicts suitable for
    building a CreateIndexesResult model.

    When ``concurrently`` is True, each ``CREATE INDEX`` is rewritten to
    ``CREATE INDEX CONCURRENTLY`` so the build doesn't take a ``ShareLock``
    on the table. This is the safe choice when the destination is already
    serving live traffic (e.g. post-cutover re-runs), and the only correct
    choice when concurrent writers must not be blocked. The tradeoff: a
    CONCURRENTLY build runs two heap passes plus a ``WaitForOlderSnapshots``
    barrier, so wall-clock is roughly 1.5-2x the non-CONCURRENT build under
    active write load. Note that if a CONCURRENTLY build fails midway the
    index is left ``indisvalid = false`` and must be dropped before retry --
    this function still surfaces a ``status: failed`` entry but does not
    auto-drop the invalid index.
    """
    import time

    if during_sync:
        logger.warning(
            "Attempting to create indexes on the target. If indexes were not "
            "created before the cutover window, this can take a long time."
        )

    logger.info("Looking for previously dumped CREATE INDEX statements...")

    async with aopen(
        schema_file(config.schema_dump_key, config.dc, ONLY_INDEXES), "r"
    ) as f:
        create_index_statements = await f.read()

    logger.info(
        "Creating indexes on the target%s...",
        " (CONCURRENTLY)" if concurrently else "",
    )
    details: list[dict] = []

    for c in create_index_statements.split(";"):
        regex_matches = search(
            r"CREATE [UNIQUE ]*INDEX (?P<index>[a-zA-Z0-9._\"]+)+.*",
            c,
        )
        if not regex_matches:
            continue
        index = regex_matches.groupdict()["index"].replace('"', "")

        if concurrently:
            c = _inject_concurrently(c)

        # STOPS-8389: reported, so the caller can show it.
        invalid_on_source = INVALID_ON_SOURCE in c
        marker = {"invalid_on_source": True} if invalid_on_source else {}
        if invalid_on_source:
            logger.warning(f"Index {index} is invalid on the source; building it.")

        host_dsn = config.dst.owner_dsn + " options='-c statement_timeout=0'"
        command = ["psql", host_dsn, "-c", f"{c};"]
        logger.info(f"Creating index {index} on the target...")

        t0 = time.monotonic()
        try:
            await _execute_subprocess(
                command, f"Finished creating index {index} on the target.", logger
            )
            details.append(
                {
                    "name": index,
                    "status": "created",
                    "duration_ms": int((time.monotonic() - t0) * 1000),
                    **marker,
                }
            )
        except Exception as e:
            elapsed = int((time.monotonic() - t0) * 1000)
            if f'relation "{index}" already exists' in str(e):
                logger.info(f"Index {index} already exist on the target.")
                details.append(
                    {
                        "name": index,
                        "status": "skipped_exists",
                        "duration_ms": elapsed,
                        **marker,
                    }
                )
            else:
                details.append(
                    {
                        "name": index,
                        "status": "failed",
                        "duration_ms": elapsed,
                        "error": str(e),
                        **marker,
                    }
                )
                raise

    return details
