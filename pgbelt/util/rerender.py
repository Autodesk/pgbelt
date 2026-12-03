"""
Print the source's definitions the way the destination does (STOPS-8387).

``diff-schemas`` compares ``pg_dump -s`` output, and the server prints each
stored expression itself (``pg_get_viewdef``, ``pg_get_constraintdef``,
``pg_get_indexdef``, ``pg_get_triggerdef``, ``pg_get_expr``), and the same
definition can print differently on the two sides:

- Loading a definition from its printed text can change it, on any version:
  ``x IN ('a', 'b')`` on a varchar column prints as
  ``ANY ((ARRAY['a'::character varying, ...])::text[])``, which loads back as
  ``ANY (ARRAY[('a'::character varying)::text, ...])``.
- Another major version prints differently: PG16+ leaves out a single table's
  name before its columns in a view.

Comparing the text would report those as differences on a healthy migration.
So each source definition is created on the destination, against an empty
temporary copy of its table, in a transaction that's rolled back. The destination's text then replaces the
source's in the source dump. A definition that doesn't load on the destination
keeps the source's text, so it shows in the diff.

Covered: views and materialized views, CHECK and EXCLUDE constraints on tables,
CHECK constraints on domains, indexes, trigger WHEN clauses, row-level security
policies, column defaults and generated columns. Not covered: rules and
SQL-standard function bodies (``BEGIN ATOMIC``), which are rare.
"""

import re
from logging import Logger
from typing import Awaitable
from typing import Callable
from typing import Optional

from asyncpg import Connection
from pgbelt.util.pool import connect

# Same lines diff-schemas drops from both dumps, see _dump_and_filter_schema.
_DROPPED_LINE = re.compile(
    r"^\s*$|^\s*--|EXTENSION |GRANT |REVOKE |\\restrict |\\unrestrict "
)

# Leaves out objects that belong to an extension.
_NOT_EXTENSION_TABLE = """NOT EXISTS (
    SELECT 1 FROM pg_depend d
    WHERE d.classid = 'pg_class'::regclass AND d.objid = {rel} AND d.deptype = 'e'
)"""

_QUALIFIED_TABLE = "quote_ident(n.nspname) || '.' || quote_ident(c.relname)"

_SOURCE_VIEWS = f"""
SELECT pg_get_viewdef(c.oid) AS def
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relkind IN ('v', 'm')
  AND {_NOT_EXTENSION_TABLE.format(rel="c.oid")}
ORDER BY c.oid;
"""

# pg_dump prints each as "CONSTRAINT <name> <pg_get_constraintdef>".
_SOURCE_CONSTRAINTS = f"""
SELECT
  quote_ident(con.conname) AS name,
  con.contype,
  pg_get_constraintdef(con.oid) AS def,
  CASE WHEN con.conrelid <> 0 THEN {_QUALIFIED_TABLE} END AS table_name,
  CASE WHEN con.contypid <> 0
    THEN format_type(t.typbasetype, t.typtypmod) END AS domain_base_type
FROM pg_constraint con
LEFT JOIN pg_class c ON c.oid = con.conrelid
LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_type t ON t.oid = con.contypid
WHERE con.contype IN ('c', 'x')
  AND con.connamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1)
  AND {_NOT_EXTENSION_TABLE.format(rel="con.conrelid")}
ORDER BY con.oid;
"""

# Indexes that back a constraint are printed with the constraint instead.
_SOURCE_INDEXES = f"""
SELECT quote_ident(ic.relname) AS name, {_QUALIFIED_TABLE} AS table_name,
  pg_get_indexdef(i.indexrelid) AS def
FROM pg_index i
JOIN pg_class ic ON ic.oid = i.indexrelid
JOIN pg_class c ON c.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND (i.indexprs IS NOT NULL OR i.indpred IS NOT NULL)
  AND NOT EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid)
  AND {_NOT_EXTENSION_TABLE.format(rel="c.oid")}
ORDER BY i.indexrelid;
"""

# Only a WHEN clause is an expression the server prints.
_SOURCE_TRIGGERS = f"""
SELECT quote_ident(tg.tgname) AS name, {_QUALIFIED_TABLE} AS table_name,
  pg_get_triggerdef(tg.oid, false) AS def
FROM pg_trigger tg
JOIN pg_class c ON c.oid = tg.tgrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND NOT tg.tgisinternal AND tg.tgqual IS NOT NULL
  AND {_NOT_EXTENSION_TABLE.format(rel="c.oid")}
ORDER BY tg.oid;
"""

_SOURCE_POLICIES = f"""
SELECT {_QUALIFIED_TABLE} AS table_name,
  pg_get_expr(p.polqual, p.polrelid) AS qual,
  pg_get_expr(p.polwithcheck, p.polrelid) AS with_check
FROM pg_policy p
JOIN pg_class c ON c.oid = p.polrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND {_NOT_EXTENSION_TABLE.format(rel="c.oid")}
ORDER BY p.oid;
"""

# One row per distinct expression: the text carries its casts, so it prints
# the same on any column. {generated} is attgenerated = 's' on PG12+.
_SOURCE_DEFAULTS = f"""
SELECT DISTINCT ON (expr, generated) table_name, type, expr, generated FROM (
  SELECT
    {_QUALIFIED_TABLE} AS table_name,
    format_type(a.atttypid, a.atttypmod) AS type,
    pg_get_expr(ad.adbin, ad.adrelid) AS expr,
    {{generated}} AS generated,
    ad.adrelid
  FROM pg_attrdef ad
  JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum
  JOIN pg_class c ON c.oid = ad.adrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
    AND {_NOT_EXTENSION_TABLE.format(rel="c.oid")}
) d
ORDER BY expr, generated, adrelid;
"""
_PG12_VERSION_NUM = 120000

_NOT_VALID = " NOT VALID"
# How the destination prints a table copy: pg_temp[_<n>].pgbelt_rr_<i>.
_TEMP_TABLE = re.compile(r"pg_temp(?:_\d+)?\.pgbelt_rr_\d+\b")


def _filter_lines(text: str) -> str:
    """Drop the lines diff-schemas drops, so the text matches the dump."""
    return "\n".join(
        line for line in text.splitlines() if not _DROPPED_LINE.search(line)
    )


def _view_body(viewdef: str) -> str:
    # pg_dump strips pg_get_viewdef's trailing semicolon.
    return _filter_lines(viewdef.rstrip().rstrip(";"))


def _without_not_valid(condef: str) -> str:
    return condef[: -len(_NOT_VALID)] if condef.endswith(_NOT_VALID) else condef


async def _empty_search_path(conn: Connection) -> None:
    # pg_dump prints with an empty search_path, so every name is qualified.
    await conn.execute("SELECT pg_catalog.set_config('search_path', '', false);")


class SourceDefinitions(dict):
    """Rows per kind: views, constraints, indexes, triggers, policies, defaults."""


async def source_definitions(conn: Connection, schema: str) -> SourceDefinitions:
    await _empty_search_path(conn)
    version = int(await conn.fetchval("SHOW server_version_num;"))
    generated = "a.attgenerated = 's'" if version >= _PG12_VERSION_NUM else "false"
    defs = SourceDefinitions()
    for kind, query in (
        ("views", _SOURCE_VIEWS),
        ("constraints", _SOURCE_CONSTRAINTS),
        ("indexes", _SOURCE_INDEXES),
        ("triggers", _SOURCE_TRIGGERS),
        ("policies", _SOURCE_POLICIES),
        ("defaults", _SOURCE_DEFAULTS.format(generated=generated)),
    ):
        defs[kind] = [dict(r) for r in await conn.fetch(query, schema)]
    return defs


class _Rollback(Exception):
    """Rolls back a savepoint, carrying the result out of it."""


class _Renderer:
    """Creates definitions on the destination in one rolled-back transaction."""

    def __init__(self, dst: Connection, logger: Logger):
        self.dst = dst
        self.logger = logger
        # Source table name -> empty temporary copy on the destination, or
        # None when the table isn't there.
        self.copies: dict[str, Optional[str]] = {}

    async def copy_of(self, table: str) -> Optional[str]:
        if table not in self.copies:
            name = f"pgbelt_rr_{len(self.copies)}"
            try:
                async with self.dst.transaction():  # kept: released, not rolled back
                    await self.dst.execute(
                        f"CREATE TEMPORARY TABLE {name} (LIKE {table});"
                    )
                self.copies[table] = f"pg_temp.{name}"
            except Exception as e:
                self.logger.debug(f"Couldn't copy {table} on the destination: {e}")
                self.copies[table] = None
        return self.copies[table]

    def back_to_source(self, text: str, table: str) -> str:
        """Print the copy's name as the source table's."""
        return _TEMP_TABLE.sub(table, text)

    async def attempt(
        self, render: Callable[[], Awaitable[Optional[str]]], what: str
    ) -> Optional[str]:
        """
        render() in a savepoint that's always rolled back. A failure gives
        None: the definition keeps the source's text.
        """
        try:
            async with self.dst.transaction():
                raise _Rollback(await render())
        except _Rollback as r:
            return r.args[0]
        except Exception as e:
            self.logger.debug(f"Couldn't print {what} on the destination: {e}")
            return None


async def _views(r: _Renderer, views: list) -> list[tuple[str, str]]:
    pairs = []
    for v in views:

        async def render(v=v):
            await r.dst.execute(f"CREATE TEMPORARY VIEW pgbelt_rr_view AS {v['def']}")
            return await r.dst.fetchval(
                "SELECT pg_get_viewdef('pg_temp.pgbelt_rr_view'::regclass);"
            )

        rendered = await r.attempt(render, "a view")
        if rendered is not None:
            pairs.append((_view_body(v["def"]), _view_body(rendered)))
    return pairs


async def _constraints(r: _Renderer, constraints: list) -> list[tuple[str, str]]:
    pairs = []
    for c in constraints:
        src = _without_not_valid(c["def"])
        if c["table_name"] is not None:
            copy = await r.copy_of(c["table_name"])
            if copy is None:
                continue
            # NOT VALID skips checking rows; EXCLUDE doesn't take it.
            suffix = _NOT_VALID if c["contype"] == "c" else ""

            async def render_on_table(c=c, src=src, copy=copy, suffix=suffix):
                await r.dst.execute(
                    f"ALTER TABLE {copy} ADD CONSTRAINT pgbelt_rr_con {src}{suffix};"
                )
                return await r.dst.fetchval(
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                    f" WHERE conname = 'pgbelt_rr_con' AND conrelid = '{copy}'::regclass;"
                )

            render = render_on_table

        else:

            async def render_on_domain(c=c, src=src):
                await r.dst.execute(
                    f"CREATE DOMAIN pg_temp.pgbelt_rr_domain AS {c['domain_base_type']}"
                    f" CONSTRAINT pgbelt_rr_con {src};"
                )
                return await r.dst.fetchval(
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                    " WHERE conname = 'pgbelt_rr_con'"
                    " AND contypid = 'pg_temp.pgbelt_rr_domain'::regtype;"
                )

            render = render_on_domain

        rendered = await r.attempt(render, f"constraint {c['name']}")
        if rendered is not None:
            pairs.append(
                (
                    f"CONSTRAINT {c['name']} {src}",
                    f"CONSTRAINT {c['name']} {_without_not_valid(rendered)}",
                )
            )
    return pairs


def _on_table(definition: str, table: str) -> Optional[tuple[int, int]]:
    """Where " ON [ONLY] <table> " is in an index or trigger definition."""
    for on in (f" ON ONLY {table} ", f" ON {table} "):
        at = definition.find(on)
        if at != -1:
            return at, at + len(on)
    return None


async def _on_copy(
    r: _Renderer, items: list, kind: str, read: str
) -> list[tuple[str, str]]:
    """
    Indexes and triggers: run the source's statement against the table's
    copy, under a temporary name, and keep the source's text up to the table.
    """
    pairs = []
    for item in items:
        table, src = item["table_name"], item["def"]
        on = _on_table(src, table)
        copy = await r.copy_of(table)
        if on is None or copy is None:
            continue
        head = (src[: on[0]] + " ").replace(f" {item['name']} ", " pgbelt_rr_obj ", 1)
        statement = f"{head}ON {copy} {src[on[1]:]}"

        async def render(statement=statement, copy=copy):
            await r.dst.execute(statement)
            return await r.dst.fetchval(read.format(copy=copy))

        rendered = await r.attempt(render, f"{kind} {item['name']}")
        if rendered is None:
            continue
        rendered = r.back_to_source(rendered, table)
        rendered_on = _on_table(rendered, table)
        if rendered_on is not None:
            pairs.append((src, src[: on[1]] + rendered[rendered_on[1] :]))
    return pairs


async def _policies(r: _Renderer, policies: list) -> list[tuple[str, str]]:
    pairs = []
    for p in policies:
        copy = await r.copy_of(p["table_name"])
        if copy is None:
            continue
        for clause, expr in (("USING", p["qual"]), ("WITH CHECK", p["with_check"])):
            if expr is None:
                continue
            column = "polqual" if clause == "USING" else "polwithcheck"

            async def render(clause=clause, expr=expr, copy=copy, column=column):
                await r.dst.execute(
                    f"CREATE POLICY pgbelt_rr_policy ON {copy} {clause} ({expr});"
                )
                return await r.dst.fetchval(
                    f"SELECT pg_get_expr({column}, polrelid) FROM pg_policy"
                    f" WHERE polname = 'pgbelt_rr_policy' AND polrelid = '{copy}'::regclass;"
                )

            rendered = await r.attempt(render, f"a policy on {p['table_name']}")
            if rendered is not None:
                rendered = r.back_to_source(rendered, p["table_name"])
                pairs.append((f"{clause} ({expr})", f"{clause} ({rendered})"))
    return pairs


async def _defaults(r: _Renderer, defaults: list) -> list[tuple[str, str]]:
    pairs = []
    for d in defaults:
        copy = await r.copy_of(d["table_name"])
        if copy is None:
            continue
        expr = d["expr"]
        if d["generated"]:
            column = f"pgbelt_rr_col {d['type']} GENERATED ALWAYS AS ({expr}) STORED"
            src_text = f"GENERATED ALWAYS AS ({expr}) STORED"
        else:
            column = f"pgbelt_rr_col {d['type']} DEFAULT {expr}"
            src_text = f"DEFAULT {expr}"

        async def render(column=column, copy=copy):
            await r.dst.execute(f"ALTER TABLE {copy} ADD COLUMN {column};")
            return await r.dst.fetchval(
                "SELECT pg_get_expr(ad.adbin, ad.adrelid) FROM pg_attrdef ad"
                " JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum"
                f" WHERE ad.adrelid = '{copy}'::regclass AND a.attname = 'pgbelt_rr_col';"
            )

        rendered = await r.attempt(render, f"a default on {d['table_name']}")
        if rendered is not None:
            dst_text = src_text.replace(
                expr, r.back_to_source(rendered, d["table_name"])
            )
            pairs.append((src_text, dst_text))
    return pairs


async def destination_renderings(
    dst: Connection, defs: dict, logger: Logger
) -> list[tuple[str, str]]:
    """
    (source text, destination text) pairs for the definitions that print
    differently on the destination. Nothing is left on the destination: all of
    it runs in one transaction that's rolled back.
    """
    r = _Renderer(dst, logger)
    pairs: list[tuple[str, str]] = []
    tr = dst.transaction()
    await tr.start()
    try:
        await _empty_search_path(dst)
        pairs += await _views(r, defs.get("views", []))
        pairs += await _constraints(r, defs.get("constraints", []))
        pairs += await _on_copy(
            r,
            defs.get("indexes", []),
            "index",
            "SELECT pg_get_indexdef('pg_temp.pgbelt_rr_obj'::regclass);",
        )
        pairs += await _on_copy(
            r,
            defs.get("triggers", []),
            "trigger",
            "SELECT pg_get_triggerdef(oid, false) FROM pg_trigger"
            " WHERE tgname = 'pgbelt_rr_obj' AND tgrelid = '{copy}'::regclass;",
        )
        pairs += await _policies(r, defs.get("policies", []))
        pairs += await _defaults(r, defs.get("defaults", []))
    finally:
        await tr.rollback()
    return [(src, dst_text) for src, dst_text in pairs if src != dst_text]


def apply_renderings(dump: str, pairs: list[tuple[str, str]]) -> str:
    for src_text, dst_text in pairs:
        dump = dump.replace(src_text, dst_text)
    return dump


async def rerender_source_dump(
    src_uri: str, dst_uri: str, schema: str, dump: str, logger: Logger
) -> str:
    """The source dump, with definitions printed the destination's way."""
    src = await connect(src_uri)
    try:
        defs = await source_definitions(src, schema)
    finally:
        await src.close()
    dst = await connect(dst_uri)
    try:
        pairs = await destination_renderings(dst, defs, logger)
    finally:
        await dst.close()
    if pairs:
        logger.info(
            f"Schema diff: {len(pairs)} source definition(s) print differently on "
            "the destination's version; comparing the destination's text."
        )
    return apply_renderings(dump, pairs)
