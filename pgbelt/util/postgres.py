import asyncio
from logging import Logger

from decimal import Decimal
from asyncpg import Pool
from asyncpg import Record
from asyncpg.exceptions import UndefinedObjectError

from pgbelt.util.pglogical import foreign_node_report
from pgbelt.util.pglogical import pglogical_role_status

# Extensions whose tables pgbelt must never copy. pglogical's tables hold the
# node and subscription state of each database.
EXCLUDED_EXTENSIONS = ("pglogical",)

# SQL predicate that's true when the pg_class row ``{rel_oid}`` is a member of
# an extension (pg_depend deptype 'e'). Tables created by CREATE EXTENSION
# exist on both sides and are owned by whoever installed the extension, so
# pgbelt handles them separately from regular tables.
_IS_EXTENSION_MEMBER = """EXISTS (
    SELECT 1 FROM pg_catalog.pg_depend ext_dep
    WHERE ext_dep.classid = 'pg_catalog.pg_class'::regclass
      AND ext_dep.objid = {rel_oid}
      AND ext_dep.refclassid = 'pg_catalog.pg_extension'::regclass
      AND ext_dep.deptype = 'e')"""

# The same predicate for a row of information_schema.tables aliased ``tbl``.
_EXTENSION_MEMBER_TABLE = _IS_EXTENSION_MEMBER.format(
    rel_oid="format('%I.%I', tbl.table_schema, tbl.table_name)::regclass"
)


def quote_ident(name: str) -> str:
    """Double-quote a Postgres identifier."""
    return '"' + name.replace('"', '""') + '"'


async def get_extension_tables(pool: Pool, logger: Logger) -> list[dict]:
    """
    Return the tables that belong to an extension, for example
    ``public.spatial_ref_sys`` (PostGIS) or ``apg_plan_mgmt.plans`` (Aurora
    query plan management).

    Each dict has ``schema``, ``name``, ``extension`` and ``condition``.
    ``condition`` is the filter the extension registered with
    ``pg_extension_config_dump`` (for example ``WHERE NOT (srid BETWEEN ...)``,
    which excludes the rows the extension inserts itself). It's ``""`` when the
    extension registered the table with no filter, and None when the table
    isn't an extension config table.

    Tables of the extensions in ``EXCLUDED_EXTENSIONS`` aren't returned.
    """
    logger.info("Finding extension-owned tables...")
    rows = await pool.fetch(
        """
        SELECT n.nspname AS schema,
               c.relname AS name,
               e.extname AS extension,
               cfg.condition
        FROM pg_catalog.pg_depend d
        JOIN pg_catalog.pg_class c ON c.oid = d.objid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
        LEFT JOIN LATERAL (
            SELECT coalesce(x.condition, '') AS condition
            FROM unnest(e.extconfig, e.extcondition) AS x(config_oid, condition)
            WHERE x.config_oid = c.oid
        ) cfg ON true
        WHERE d.classid = 'pg_catalog.pg_class'::regclass
          AND d.refclassid = 'pg_catalog.pg_extension'::regclass
          AND d.deptype = 'e'
          AND c.relkind IN ('r', 'p')
          AND e.extname <> ALL($1::text[])
        ORDER BY 1, 2;
        """,
        list(EXCLUDED_EXTENSIONS),
    )
    tables = [dict(r) for r in rows]
    logger.debug(f"Extension-owned tables: {tables}")
    return tables


async def get_table_columns(pool: Pool, schema: str, table: str) -> list[str]:
    """Return the names of a table's insertable columns, in column order.
    Dropped and generated columns are skipped."""
    rows = await pool.fetch(
        """
        SELECT a.attname
        FROM pg_catalog.pg_attribute a
        JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1 AND c.relname = $2
          AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
        ORDER BY a.attnum;
        """,
        schema,
        table,
    )
    return [r["attname"] for r in rows]


async def get_qpm_plan_counts(pool: Pool, logger: Logger) -> dict[str, int] | None:
    """
    If Aurora query plan management (the apg_plan_mgmt extension) is installed,
    return the number of managed plans per status, for example
    ``{"Approved": 12, "Rejected": 2}``. Return None if it isn't installed or
    the plans can't be read.
    """
    installed = await pool.fetchval(
        "SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'apg_plan_mgmt';"
    )
    if not installed:
        return None
    try:
        rows = await pool.fetch(
            "SELECT status, count(*) AS n FROM apg_plan_mgmt.dba_plans GROUP BY 1;"
        )
    except Exception as e:
        logger.warning(f"Could not read apg_plan_mgmt.dba_plans: {e}")
        return None
    return {str(r["status"]): int(r["n"]) for r in rows}


async def dump_sequences(
    pool: Pool, targeted_sequences: list[str], schema: str, logger: Logger
) -> dict[str, int]:
    """
    return a dictionary of sequence names mapped to their last values
    """
    logger.info("Dumping sequence values...")
    # Get all sequences in the schema
    seqs = await pool.fetch(
        f"""
        SELECT sequence_name
        FROM information_schema.sequences
        WHERE sequence_schema = '{schema}';
        """
    )

    # Note, in exodus migrations, we expect the sequence names to not contain the schema name when coming into targeted_sequences.

    seq_vals = {}
    final_seqs = []
    # If we get a list of targeted sequences, we only want to dump whichever of those are found in the database and schema.
    if targeted_sequences:
        final_seqs = [r[0] for r in seqs if r[0] in targeted_sequences]
    else:  # Otherwise, we want to dump all sequences found in the schema.
        final_seqs = [r[0] for r in seqs]

    for seq in final_seqs:
        res = await pool.fetchval(f'SELECT last_value FROM {schema}."{seq}";')
        seq_vals[seq.strip()] = res

    logger.debug(f"Dumped sequences: {seq_vals}")
    return seq_vals


async def detect_pk_sequences(
    pool: Pool, targeted_sequences: list[str], schema: str, logger: Logger
) -> dict[str, tuple[str, str]]:
    """
    Detect sequences that serve as defaults for primary key columns.

    Covers all the ways a sequence can back a primary key column:

    * **SERIAL / BIGSERIAL** – creates an ``integer`` / ``bigint`` column with
      an owned sequence (``deptype = 'a'`` in ``pg_depend``).
    * **IDENTITY columns** (PG 10+) – internally managed sequence
      (``deptype = 'i'``).
    * **Manual nextval() defaults** – e.g.
      ``ALTER TABLE t ALTER COLUMN id SET DEFAULT nextval('my_seq')`` on an
      ``integer`` / ``bigint`` PK column.  Detected via the ``pg_attrdef`` →
      sequence dependency in ``pg_depend``.

    Returns a dict mapping sequence_name → (table_name, column_name) for every
    primary-key sequence found in the given schema (filtered by
    targeted_sequences when provided).
    """
    logger.info("Detecting primary key sequences...")

    # This query finds every sequence in the schema that serves as the
    # default value generator for a primary key column.  It uses a UNION
    # of two strategies so that all common patterns are covered:
    #
    # Case 1 – SERIAL / BIGSERIAL / IDENTITY columns:
    #   When Postgres processes "id SERIAL PRIMARY KEY" or
    #   "id INT GENERATED ALWAYS AS IDENTITY", it creates a sequence and
    #   records an ownership dependency in pg_depend:
    #     - deptype 'a' (auto)     → SERIAL / BIGSERIAL (int/bigint)
    #     - deptype 'i' (internal) → IDENTITY columns (PG 10+)
    #   In both cases d.objid is the sequence, d.refobjid is the table,
    #   and d.refobjsubid is the column's attnum.  We then verify that
    #   the column is part of a primary key constraint (contype = 'p').
    #
    # Case 2 – Manual "DEFAULT nextval(...)" on a PK column:
    #   When someone writes:
    #     CREATE SEQUENCE my_seq;
    #     CREATE TABLE t (id bigint PRIMARY KEY DEFAULT nextval('my_seq'));
    #   Postgres stores the default expression in pg_attrdef and records a
    #   dependency from that pg_attrdef entry (d.objid / d.classid) to the
    #   sequence (d.refobjid / d.refclassid).  We resolve the pg_attrdef
    #   entry back to its table + column, then check the PK constraint the
    #   same way.
    #
    # The UNION deduplicates rows that match both cases (e.g. a SERIAL
    # column is caught by Case 1 via ownership AND Case 2 via pg_attrdef).
    query = """
        -- Case 1: SERIAL / BIGSERIAL (owned) or IDENTITY sequences.
        -- pg_depend links the sequence directly to the table column via
        -- deptype 'a' (auto/owned) or 'i' (identity).
        SELECT
            seq.relname  AS sequence_name,
            tab.relname  AS table_name,
            a.attname    AS column_name
        FROM pg_class seq
        JOIN pg_namespace ns   ON seq.relnamespace = ns.oid AND ns.nspname = $1
        JOIN pg_depend d       ON d.objid = seq.oid          -- sequence is the dependent object
                               AND d.deptype IN ('a', 'i')   -- auto-owned or identity
        JOIN pg_class tab      ON d.refobjid = tab.oid        -- referenced object is the table
        JOIN pg_attribute a    ON a.attrelid = tab.oid         -- resolve the column by attnum
                               AND a.attnum = d.refobjsubid
        JOIN pg_constraint con ON con.conrelid = tab.oid       -- table has a PK constraint...
                               AND con.contype = 'p'
                               AND a.attnum = ANY(con.conkey)  -- ...that includes this column
        WHERE seq.relkind = 'S'

        UNION

        -- Case 2: Manual nextval() defaults.
        -- The column default expression (pg_attrdef) depends on the sequence;
        -- we follow that dependency backwards from the sequence to the column.
        SELECT
            seq.relname  AS sequence_name,
            tab.relname  AS table_name,
            a.attname    AS column_name
        FROM pg_class seq
        JOIN pg_namespace ns   ON seq.relnamespace = ns.oid AND ns.nspname = $1
        JOIN pg_depend d       ON d.refobjid = seq.oid                      -- sequence is the *referenced* object
                               AND d.refclassid = 'pg_class'::regclass      -- ...in the pg_class catalog
                               AND d.classid = 'pg_attrdef'::regclass       -- dependent object is a column default
        JOIN pg_attrdef ad     ON ad.oid = d.objid                           -- resolve the default expression
        JOIN pg_class tab      ON ad.adrelid = tab.oid                       -- table the default belongs to
        JOIN pg_attribute a    ON a.attrelid = tab.oid AND a.attnum = ad.adnum  -- column the default belongs to
        JOIN pg_constraint con ON con.conrelid = tab.oid                     -- table has a PK constraint...
                               AND con.contype = 'p'
                               AND a.attnum = ANY(con.conkey)                -- ...that includes this column
        WHERE seq.relkind = 'S';
    """

    rows = await pool.fetch(query, schema)

    pk_seqs: dict[str, tuple[str, str]] = {}
    for row in rows:
        seq_name = row["sequence_name"]
        # If targeted_sequences is specified, only include those.
        if targeted_sequences and seq_name not in targeted_sequences:
            continue
        pk_seqs[seq_name] = (row["table_name"], row["column_name"])

    if pk_seqs:
        logger.info(f"Found primary key sequences: {list(pk_seqs.keys())}")
    else:
        logger.debug("No primary key sequences found.")

    return pk_seqs


def _build_pk_setval_sql(
    pk_seqs: dict[str, tuple[str, str]],
    schema: str,
    src_pk_vals: dict[str, int] | None = None,
) -> str:
    """Render the multi-statement ``setval`` block for PK sequences.

    Split out from ``set_pk_sequences_from_data`` so the SQL shape can be
    unit-tested without a live asyncpg pool. See the function it serves
    for the rationale behind the GREATEST(max(pk_col), src.last_value)
    expression.
    """
    src_pk_vals = src_pk_vals or {}
    parts: list[str] = []
    for seq_name, (table_name, col_name) in pk_seqs.items():
        # asyncpg's prepared-statement parameter binding doesn't span
        # multiple statements concatenated into a single ``execute``
        # call, so we render ``src_last`` inline. It's an integer we
        # read from pg_sequence, never operator input, which keeps
        # this injection-safe.
        src_last = int(src_pk_vals.get(seq_name) or 0)
        parts.append(
            f"SELECT setval('{schema}.\"{seq_name}\"', "
            f'GREATEST(coalesce(max("{col_name}"), 1), {src_last}), '
            f'(max("{col_name}") IS NOT null) OR ({src_last} > 1)) '
            f'FROM {schema}."{table_name}";'
        )
    return "\n".join(parts)


async def set_pk_sequences_from_data(
    pool: Pool,
    pk_seqs: dict[str, tuple[str, str]],
    schema: str,
    logger: Logger,
    src_pk_vals: dict[str, int] | None = None,
) -> None:
    """
    For sequences that back primary key columns, set each sequence value to the
    greater of ``max(<pk_col>)`` on the destination table and the source
    sequence's ``last_value``.

    Uses the standard PostgreSQL ``setval`` idiom, with ``GREATEST`` to take
    whichever of the two baselines is larger::

        SELECT setval('<schema>."<seq>"',
                      GREATEST(coalesce(max("<col>"), 1), <src_last>),
                      (max("<col>") IS NOT null) OR (<src_last> > 1))
        FROM <schema>."<table>";

    Why both?

    * ``max(<pk_col>)`` on the destination is the safest *minimum* — the next
      ``nextval()`` must not collide with an existing row.
    * The source sequence's ``last_value`` is what the source database would
      have produced on its next ``INSERT``, and is what ``belt diff-sequences``
      compares against post-sync. Rolled-back inserts, ``ON CONFLICT DO
      NOTHING`` losers, ``DELETE`` of the highest id, and ``nextval()`` caches
      all leave ``seq.last_value`` ahead of ``max(pk_col)``, so syncing only
      from the column max under-shoots the source on every realistic dataset.

    ``src_pk_vals`` maps sequence name to the source's ``last_value`` for that
    sequence (typically produced by ``dump_sequences`` on the source pool). It
    is optional for backwards compatibility; when not provided or missing a
    key, the function falls back to the DST-max-only behavior.
    """
    if not pk_seqs:
        return

    src_pk_vals = src_pk_vals or {}

    logger.info(
        f"Setting primary key sequences from table data: {list(pk_seqs.keys())}..."
    )

    sql = _build_pk_setval_sql(pk_seqs, schema, src_pk_vals)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(sql)

    logger.debug(
        "Set primary key sequences via GREATEST(max(pk_col), src.last_value): "
        f"{pk_seqs} (src_pk_vals={src_pk_vals})"
    )


async def load_sequences(
    pool: Pool, seqs: dict[str, int], schema: str, logger: Logger
) -> None:
    """
    Given a dict of sequence names mapped to values, set each sequence to the
    matching value, but only if the new value is >= the current value in the
    destination. This prevents accidentally regressing sequences (e.g. if
    sync-sequences is run after a cutover when the destination has already
    advanced past the source).
    """

    # If seqs is empty, we have nothing to do. Skip the operation.
    if not seqs:
        logger.info("No sequences to load. Skipping sequence loading.")
        return

    logger.info(f"Loading non-primary-key sequences {seqs} from schema {schema}...")

    # Fetch current destination sequence values so we only advance, never regress.
    dst_current = {}
    for seq_name in seqs:
        val = await pool.fetchval(f'SELECT last_value FROM {schema}."{seq_name}";')
        dst_current[seq_name] = val

    seqs_to_set = {}
    for seq_name, src_val in seqs.items():
        dst_val = dst_current[seq_name]
        if src_val >= dst_val:
            seqs_to_set[seq_name] = src_val
        else:
            logger.warning(
                f'Skipping sequence "{seq_name}": source value {src_val} is less than '
                f"current destination value {dst_val}. Keeping destination value."
            )

    if not seqs_to_set:
        logger.info("All sequences already at equal or higher values. Nothing to set.")
        return

    sql_template = "SELECT pg_catalog.setval('{}.\"{}\"', {}, true);"
    sql = "\n".join([sql_template.format(schema, k, v) for k, v in seqs_to_set.items()])
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(sql)

    logger.debug(f"Loaded non-primary-key sequences: {list(seqs_to_set.keys())}")


async def _estimate_tablesample_pct(pool: Pool, table: str, schema: str) -> float:
    """
    Estimate the TABLESAMPLE SYSTEM percentage needed to return at least 100
    rows.  Uses pg_class.reltuples for a fast approximation without a full
    count.  Returns a value between 0 and 100.
    """
    reltuples = await pool.fetchval(
        """
        SELECT c.reltuples
        FROM pg_class c
        JOIN pg_namespace n ON c.relnamespace = n.oid
        WHERE c.relname = $1 AND n.nspname = $2;
        """,
        table,
        schema,
    )
    if reltuples is None or reltuples <= 0:
        return 100.0
    return min(100.0, 10000.0 / reltuples)


async def compare_data(
    src_pool: Pool,
    dst_pool: Pool,
    query: str,
    tables: list[str],
    schema: str,
    logger: Logger,
) -> None:
    """
    Validate data between source and destination databases by doing the following:
    1. Get all tables with primary keys (from the source)
    2. For each of those tables, select * limit 100
    3. For each row, ensure the row in the destination is identical
    """
    pkeys, _, pkeys_raw = await analyze_table_pkeys(src_pool, schema, logger)

    pkeys_dict = {}
    # {
    #     "table1": ["pkey1", "pkey2", ...],
    #     ...
    # }
    for row in pkeys_raw:
        if row[0] in pkeys_dict:
            pkeys_dict[row[0]].append(row[3])
        else:
            pkeys_dict[row[0]] = [row[3]]

    src_old_extra_float_digits = await src_pool.fetchval("SHOW extra_float_digits;")
    await src_pool.execute("SET extra_float_digits TO 0;")

    dst_old_extra_float_digits = await dst_pool.fetchval("SHOW extra_float_digits;")
    await dst_pool.execute("SET extra_float_digits TO 0;")

    has_run = False
    for table in set(pkeys):
        # If specific table list is defined and the iterated table is not in that list, skip.
        if tables and (table not in tables):
            continue

        has_run = True  # If this runs, we have at least one table to compare. We will use this flag to throw an error if no tables are found.

        full_table_name = f'{schema}."{table}"'

        logger.debug(f"Validating table {full_table_name}...")

        # Have to wrap each pkey in double quotes due to capitalization issues.
        order_by_pkeys = ""
        for pkey in pkeys_dict[table]:
            order_by_pkeys += f'"{pkey}", '
        order_by_pkeys = order_by_pkeys[:-2]

        # Compute dynamic TABLESAMPLE percentage if the query uses it.
        tablesample_pct = 0.0
        if "{tablesample_pct}" in query:
            tablesample_pct = await _estimate_tablesample_pct(src_pool, table, schema)

        filled_query = query.format(
            table=full_table_name,
            order_by_pkeys=order_by_pkeys,
            tablesample_pct=tablesample_pct,
        )

        src_rows = await src_pool.fetch(filled_query)

        # TABLESAMPLE SYSTEM picks pages at random, so a table with rows can
        # return none, for example a source with many dead rows or a stale
        # reltuples estimate. That isn't an empty table: sample again at 10x
        # the percentage, up to 100%, so the rows compared are still random.
        while len(src_rows) == 0 and 0 < tablesample_pct < 100:
            tablesample_pct = min(100.0, tablesample_pct * 10)
            logger.debug(
                f"Sample of {full_table_name} returned no rows, "
                f"sampling {tablesample_pct}% instead."
            )
            src_rows = await src_pool.fetch(
                query.format(
                    table=full_table_name,
                    order_by_pkeys=order_by_pkeys,
                    tablesample_pct=tablesample_pct,
                )
            )

        # There is a chance tables are empty...
        if len(src_rows) == 0:
            if await dst_pool.fetchval(
                f"SELECT EXISTS (SELECT 1 FROM {full_table_name});"
            ):
                raise AssertionError(
                    f"Table {full_table_name} has 0 rows in source but nonzero rows in target... Big problem. Please investigate."
                )
            continue

        pkey_vals_dict = {}
        # {
        #     "pkey1": "1,2,3,4,5,6..."
        #     "pkey2": "'a','b','c'..."
        #     ...
        # }
        for pkey in pkeys_dict[table]:
            src_pkeys_string = ""
            for row in src_rows:
                pkey_val = row[pkey]
                if isinstance(pkey_val, int):
                    src_pkeys_string += f"{pkey_val},"
                else:
                    src_pkeys_string += f"'{pkey_val}',"
            src_pkeys_string = src_pkeys_string[:-1]
            pkey_vals_dict[pkey] = src_pkeys_string

        dst_query = f"SELECT * FROM {full_table_name} WHERE "

        for k, v in pkey_vals_dict.items():
            dst_query = dst_query + f'"{k}" IN ({v}) AND '

        # SELECT * FROM <table> WHERE <pkey1> IN (1,2,3,4,5,6...) AND <pkey2> IN ('a','b','c',...);
        comparison_query = dst_query[:-5] + f" ORDER BY {order_by_pkeys};"

        # This is pretty wild. So in the first query, if you have a compounding key (>1 PK)
        # and you limit with a number, the entropy of your keys can exceed the limit in reality.
        # So since we gathered the PKs, we should run the query again on the source to get the full
        # dataset then compare. Otherwise, this code will fail citing the row count is not equal.
        src_rows = await src_pool.fetch(comparison_query)
        dst_rows = await dst_pool.fetch(comparison_query)

        if len(src_rows) != len(dst_rows):
            raise AssertionError(
                f'Row count of the sample taken from table "{full_table_name}" '
                "does not match in source and destination!\n"
                f"Query: {dst_query}"
            )

        # Check each row for exact match
        for src_row, dst_row in zip(src_rows, dst_rows):
            if src_row != dst_row:

                # Addresses #571, AsyncPG is decoding numeric NaN as Python Decimal('NaN').
                # Decimal('NaN') != Decimal('NaN'), breaks comparison. Convert those NaNs to None.
                src_row_d = {
                    key: (
                        value
                        if not (isinstance(value, Decimal) and value.is_nan())
                        else None
                    )
                    for key, value in src_row.items()
                }
                dst_row_d = {
                    key: (
                        value
                        if not (isinstance(value, Decimal) and value.is_nan())
                        else None
                    )
                    for key, value in dst_row.items()
                }

                if src_row_d != dst_row_d:
                    raise AssertionError(
                        "Row match failure between source and destination.\n"
                        f"Table: {full_table_name}\n"
                        f"Source Row: {src_row}\n"
                        f"Dest Row: {dst_row}"
                    )

    # Just a paranoia check. If this throws, then it's possible pgbelt didn't migrate any data.
    # This was found in issue #420, and previous commands threw errors before this issue could arise.
    if not has_run:
        raise ValueError(
            "No tables were found to compare. Please reach out to the pgbelt for help, and check if your data was migrated."
        )

    await src_pool.execute(f"SET extra_float_digits TO {src_old_extra_float_digits};")
    await dst_pool.execute(f"SET extra_float_digits TO {dst_old_extra_float_digits};")
    logger.info(
        "Validation Complete. Samples match in both Source and Destination Databases!"
    )


async def compare_100_random_rows(
    src_pool: Pool, dst_pool: Pool, tables: list[str], schema: str, logger: Logger
) -> None:
    """
    Validate data between source and destination databases by doing the following:
    1. Get all tables with primary keys
    2. For each of those tables, select 100 random rows
    3. For each row, ensure the row in the destination is identical

    Uses TABLESAMPLE SYSTEM with a dynamically computed percentage based on
    the estimated row count (pg_class.reltuples), targeting at least 100 rows,
    so only a few pages are read. When the sample has more than 100 rows, 100
    of them are picked at random (ORDER BY random() over the sampled rows
    only), so a large sample doesn't favour low primary keys.
    """
    logger.info("Comparing 100 random rows...")

    query = """
    SELECT *
    FROM {table} TABLESAMPLE SYSTEM ({tablesample_pct})
    ORDER BY random()
    LIMIT 100;
    """

    await compare_data(src_pool, dst_pool, query, tables, schema, logger)


async def compare_latest_100_rows(
    src_pool: Pool, dst_pool: Pool, tables: list[str], schema: str, logger: Logger
) -> None:
    """
    Validate data between source and destination databases by comparing the latest row:
    1. Get all tables with primary keys
    2. For each of those tables, select * limit 1 order by PK DESC
    3. For each row, ensure the row in the destination is identical
    """
    logger.info("Comparing latest 100 rows...")

    query = """
    SELECT *
    FROM {table}
    ORDER BY {order_by_pkeys} DESC
    LIMIT 100;
    """

    await compare_data(src_pool, dst_pool, query, tables, schema, logger)


async def compare_tables_without_pkeys(
    src_pool: Pool,
    dst_pool: Pool,
    tables: list[str],
    schema: str,
    logger: Logger,
) -> None:
    """
    Validate data for tables without primary keys by:
    1. Getting the list of tables without primary keys
    2. For each table, selecting 100 random rows from source
    3. For each row, verifying it exists in destination by matching all columns
    """
    logger.info("Comparing tables without primary keys...")

    _, no_pkeys, _ = await analyze_table_pkeys(src_pool, schema, logger)

    # Filter by tables list if provided
    if tables:
        no_pkeys = [t for t in no_pkeys if t in tables]

    if not no_pkeys:
        logger.info("No tables without primary keys to compare.")
        return

    src_old_extra_float_digits = await src_pool.fetchval("SHOW extra_float_digits;")
    await src_pool.execute("SET extra_float_digits TO 0;")

    dst_old_extra_float_digits = await dst_pool.fetchval("SHOW extra_float_digits;")
    await dst_pool.execute("SET extra_float_digits TO 0;")

    for table in no_pkeys:
        full_table_name = f'{schema}."{table}"'
        logger.debug(f"Validating table without primary key: {full_table_name}...")

        # Compute a TABLESAMPLE percentage that targets at least 100 rows,
        # then cap the result with LIMIT 100.
        tablesample_pct = await _estimate_tablesample_pct(src_pool, table, schema)
        query = f"""
        SELECT * FROM {full_table_name} TABLESAMPLE SYSTEM ({tablesample_pct})
        LIMIT 100;
        """

        src_rows = await src_pool.fetch(query)

        if len(src_rows) == 0:
            logger.debug(f"Table {full_table_name} is empty in source.")
            continue

        # For each source row, check if it exists in destination
        for src_row in src_rows:
            # Build WHERE clause matching all columns
            where_clauses = []
            for key, value in src_row.items():
                # Handle Decimal NaN values
                if isinstance(value, Decimal) and value.is_nan():
                    value = None

                if value is None:
                    where_clauses.append(f'"{key}" IS NULL')
                elif isinstance(value, (int, float, Decimal)):
                    where_clauses.append(f'"{key}" = {value}')
                elif isinstance(value, bool):
                    where_clauses.append(f'"{key}" = {str(value).upper()}')
                elif isinstance(value, bytes):
                    hex_val = value.hex()
                    where_clauses.append(f"\"{key}\" = '\\x{hex_val}'")
                elif isinstance(value, list):
                    # Handle PostgreSQL arrays - format as '{val1, val2, ...}'
                    # Need this and not in the PK comparison because these rows are compared by row here only, not by row there also broken by column.
                    escaped_elements = []
                    for elem in value:
                        if elem is None:
                            escaped_elements.append("NULL")
                        else:
                            # Escape double quotes and backslashes in array elements
                            escaped_elem = (
                                str(elem).replace("\\", "\\\\").replace('"', '\\"')
                            )
                            escaped_elements.append(f'"{escaped_elem}"')
                    array_literal = "{" + ",".join(escaped_elements) + "}"
                    where_clauses.append(f"\"{key}\" = '{array_literal}'")
                else:
                    # Escape single quotes in string values
                    escaped_val = str(value).replace("'", "''")
                    where_clauses.append(f"\"{key}\" = '{escaped_val}'")

            where_clause = " AND ".join(where_clauses)
            check_query = (
                f"SELECT 1 FROM {full_table_name} WHERE {where_clause} LIMIT 1;"
            )

            dst_result = await dst_pool.fetch(check_query)

            if len(dst_result) == 0:
                raise AssertionError(
                    f"Row from source not found in destination.\n"
                    f"Table: {full_table_name}\n"
                    f"Source Row: {dict(src_row)}"
                )

        logger.debug(f"Table {full_table_name} validated successfully.")

    await src_pool.execute(f"SET extra_float_digits TO {src_old_extra_float_digits};")
    await dst_pool.execute(f"SET extra_float_digits TO {dst_old_extra_float_digits};")
    logger.info("Tables without primary keys validation complete!")


async def table_empty(
    pool: Pool, table: str, schema: str, logger: Logger, condition: str = ""
) -> bool:
    """
    return true if the table is empty

    ``condition`` is an optional ``WHERE ...`` clause, for example an extension
    config table's filter, so only the matching rows are considered.
    """
    logger.info(f"Checking if table {table} is empty...")
    result = await pool.fetch(f'SELECT 1 FROM {schema}."{table}" {condition} LIMIT 1;')
    return len(result) == 0


async def analyze_table_pkeys(
    pool: Pool, schema: str, logger: Logger
) -> tuple[list[str], list[str], Record]:
    """
    Return three lists of table names. the first element is all tables
    with pkeys in the config's named schema and the second is all tables
    without pkeys in that schema. The third list is the raw rows of the
    primary key query with the table name, constraint name, position and
    column name for the primary key.

    Tables that belong to an extension (for example PostGIS's spatial_ref_sys)
    are left out. The extension creates them on both sides, so they're never
    replicated, truncated or validated like regular tables. See
    ``get_extension_tables``.
    """
    logger.info("Checking table primary keys...")
    pkeys_raw = await pool.fetch(
        f"""
        SELECT kcu.table_name,
            tco.constraint_name,
            kcu.ordinal_position as position,
            kcu.column_name as key_column
        FROM information_schema.table_constraints tco
        JOIN information_schema.key_column_usage kcu
            ON kcu.constraint_name = tco.constraint_name
            AND kcu.constraint_schema = tco.constraint_schema
        JOIN information_schema.tables tbl
            ON tbl.table_schema = kcu.table_schema
            AND tbl.table_name = kcu.table_name
        WHERE tco.constraint_type = 'PRIMARY KEY'
            AND kcu.table_schema = '{schema}'
            AND tbl.table_type = 'BASE TABLE'
            AND NOT {_EXTENSION_MEMBER_TABLE}
        ORDER BY kcu.table_name,
                position;
        """
    )
    pkeys = [r[0] for r in pkeys_raw]

    # NOTE: information_schema.tables includes views and foreign tables.
    # We only want real, truncatable / replicatable relations -- every caller
    # of this function (truncate-on-reset, pglogical replication-set wiring,
    # validate-data row sampling, precheck) operates on BASE TABLEs only.
    # Without this filter, schemas that host pg_stat_statements (the default
    # in many production Postgres setups) leak the pg_stat_statements and
    # pg_stat_statements_info VIEWs into ``no_pkeys``, which then explodes
    # at TRUNCATE time with ``WrongObjectTypeError: ... is not a table``.
    all_tables = await pool.fetch(
        f"""SELECT table_name
        FROM
            information_schema.tables tbl
        WHERE
            table_schema = '{schema}'
            AND table_type = 'BASE TABLE'
            AND NOT {_EXTENSION_MEMBER_TABLE}
        ORDER BY 1;"""
    )
    no_pkeys = [r[0] for r in all_tables if r[0] not in pkeys]

    return pkeys, no_pkeys, pkeys_raw


async def run_analyze(pool: Pool, logger: Logger) -> None:
    """
    Run ANALYZE
    """
    logger.info("running ANALYZE...")
    await pool.execute("ANALYZE;")
    logger.debug("ANALYZE completed.")


async def get_login_users(pool: Pool, logger: Logger) -> list[str]:
    """
    Returns a list of all the users who can log in.
    """
    logger.debug("Finding users who can log in...")
    user_rows = await pool.fetch(
        "SELECT rolname FROM pg_catalog.pg_roles WHERE rolcanlogin;"
    )
    usernames = [r[0] for r in user_rows]
    return usernames


async def get_nologin_users(pool: Pool, logger: Logger) -> list[str]:
    """
    Returns a list of all the users who cannot log in.
    """
    logger.debug("Finding users who cannot log in...")
    user_rows = await pool.fetch(
        "SELECT rolname FROM pg_catalog.pg_roles WHERE NOT rolcanlogin;"
    )
    return [r[0] for r in user_rows]


async def disable_login_users(pool: Pool, users: list[str], logger: Logger) -> None:
    """
    Revokes login permissions from all users in the given list.
    """
    logger.info(f"Disabling login for users: {users}")
    async with pool.acquire() as conn:
        async with conn.transaction():
            for user in users:
                await conn.execute(f'ALTER ROLE "{user}" WITH NOLOGIN;')


async def enable_login_users(pool: Pool, users: list[str], logger: Logger) -> None:
    """
    Restores login permissions for all users in the given list.
    """
    logger.info(f"Enabling login for users {users}")
    async with pool.acquire() as conn:
        async with conn.transaction():
            for user in users:
                await conn.execute(f'ALTER ROLE "{user}" WITH LOGIN;')


# Objects in this database (or shared objects, dbid 0) that depend on pgbelt's
# pglogical role ($1, the config's pglogical_user) and that pgbelt's cleanup
# doesn't remove. Setup's cleanup and teardown revoke the role's privileges on
# tables and sequences and then drop the role, so anything else, for example
# default privileges granted to it with ALTER DEFAULT PRIVILEGES, makes DROP
# ROLE fail with "cannot be dropped because some objects depend on it". fix is
# a statement that removes the dependency, where there's a simple one.
PGLOGICAL_ROLE_DEPENDENCIES_QUERY = """
SELECT
  pg_describe_object(d.classid, d.objid, d.objsubid) AS object,
  d.deptype,
  CASE
    WHEN d.classid = 'pg_default_acl'::regclass THEN format(
      'ALTER DEFAULT PRIVILEGES FOR ROLE %s%s REVOKE ALL ON %s FROM %I;',
      da.defaclrole::regrole,
      CASE WHEN da.defaclnamespace <> 0
        THEN ' IN SCHEMA ' || quote_ident(dn.nspname) ELSE '' END,
      CASE da.defaclobjtype
        WHEN 'r' THEN 'TABLES' WHEN 'S' THEN 'SEQUENCES' WHEN 'f' THEN 'FUNCTIONS'
        WHEN 'T' THEN 'TYPES' WHEN 'n' THEN 'SCHEMAS'
      END,
      $1::text)
    WHEN d.classid = 'pg_namespace'::regclass AND d.deptype = 'a' THEN format(
      'REVOKE ALL ON SCHEMA %I FROM %I;',
      (SELECT nspname FROM pg_namespace WHERE oid = d.objid), $1::text)
    WHEN d.classid = 'pg_database'::regclass AND d.deptype = 'a' THEN format(
      'REVOKE ALL ON DATABASE %I FROM %I;',
      (SELECT datname FROM pg_database WHERE oid = d.objid), $1::text)
  END AS fix
FROM pg_shdepend d
LEFT JOIN pg_default_acl da
  ON d.classid = 'pg_default_acl'::regclass AND da.oid = d.objid
LEFT JOIN pg_namespace dn ON dn.oid = da.defaclnamespace
WHERE d.refclassid = 'pg_authid'::regclass
  AND d.refobjid = (SELECT oid FROM pg_roles WHERE rolname = $1)
  AND d.dbid IN (0, (SELECT oid FROM pg_database WHERE datname = current_database()))
  AND NOT (d.classid = 'pg_class'::regclass AND d.deptype = 'a')
ORDER BY 1;
"""

# DROP ROLE also fails on dependencies in other databases of the cluster, but
# those can be another migration's, so they're only counted.
PGLOGICAL_ROLE_DEPENDENCIES_IN_OTHER_DATABASES_QUERY = """
SELECT count(*)
FROM pg_shdepend d
WHERE d.refclassid = 'pg_authid'::regclass
  AND d.refobjid = (SELECT oid FROM pg_roles WHERE rolname = $1)
  AND d.dbid NOT IN (0, (SELECT oid FROM pg_database WHERE datname = current_database()));
"""


# Keyword categories a function argument name can't use unquoted: C ("can't
# be a function or type name") and R (reserved). PostgreSQL 17 made JSON a
# C keyword, for example (STOPS-8386).
_ARGUMENT_NAME_KEYWORDS_QUERY = (
    "SELECT word FROM pg_get_keywords() WHERE catcode IN ('C', 'R');"
)


async def destination_only_keywords(src_pool: Pool, dst_pool: Pool) -> list[str]:
    """Words an argument name can't use unquoted on the target, but can on the source."""
    src_words, dst_words = await asyncio.gather(
        src_pool.fetch(_ARGUMENT_NAME_KEYWORDS_QUERY),
        dst_pool.fetch(_ARGUMENT_NAME_KEYWORDS_QUERY),
    )
    return sorted({r["word"] for r in dst_words} - {r["word"] for r in src_words})


async def keyword_argument_names(
    src_pool: Pool, dst_pool: Pool, schema: str
) -> list[dict]:
    """Source functions with an argument named after a keyword the target has.

    pg_dump prints a function's arguments the way the source server formats
    them, so an argument name that's only a keyword on the target is left
    unquoted, and CREATE FUNCTION fails there (for example ``json json`` from
    PG14 to PG17+). Keywords the source has too are quoted by the source, so
    only the target's new ones are reported. pgbelt quotes these names when it
    dumps the schema for the target (``quote_keyword_arguments``).
    """
    new_keywords = await destination_only_keywords(src_pool, dst_pool)
    if not new_keywords:
        return []
    rows = await src_pool.fetch(
        """
        SELECT p.oid::regprocedure::text AS function, a.name AS argument
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        CROSS JOIN LATERAL unnest(p.proargnames) AS a(name)
        WHERE n.nspname = $1
          AND a.name = ANY($2::text[])
          AND NOT EXISTS (
            SELECT 1 FROM pg_depend d
            WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e'
          )
        ORDER BY 1, 2;
        """,
        schema,
        new_keywords,
    )
    return [dict(r) for r in rows]


async def invalid_indexes(pool: Pool, schema: str) -> list[dict]:
    """
    Indexes in the schema that PostgreSQL marks invalid (pg_index.indisvalid
    false), for example after a failed CREATE INDEX CONCURRENTLY or REINDEX
    CONCURRENTLY. pg_dump leaves them out, so the destination wouldn't get
    them (STOPS-8388). Parents of partitioned indexes are left out: they're
    invalid until every partition has the index, and pg_dump includes them.
    """
    rows = await pool.fetch(
        """
        SELECT ic.relname AS name,
            quote_ident(n.nspname) || '.' || quote_ident(ic.relname) AS index,
            quote_ident(n.nspname) || '.' || quote_ident(c.relname) AS table,
            pg_get_indexdef(i.indexrelid) AS definition
        FROM pg_index i
        JOIN pg_class ic ON ic.oid = i.indexrelid
        JOIN pg_class c ON c.oid = i.indrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND NOT i.indisvalid
          AND c.relkind <> 'p'
          AND NOT EXISTS (
            SELECT 1 FROM pg_depend d
            WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e'
          )
        ORDER BY 3, 1;
        """,
        schema,
    )
    return [dict(r) for r in rows]


async def precheck_info(
    pool: Pool,
    root_name: str,
    owner_name: str,
    target_tables: list[str],
    target_sequences: list[str],
    schema: str,
    logger: Logger,
    pglogical_role: str,
) -> dict:
    """
    Return a dictionary of information about the database used to determine
    whether belt will work on it and what can be migrated.
    """
    logger.info("Checking db requirements...")
    result = {
        "server_version": await pool.fetchval("SHOW server_version"),
        "max_replication_slots": await pool.fetchval("SHOW max_replication_slots;"),
        "max_worker_processes": await pool.fetchval("SHOW max_worker_processes;"),
        "max_wal_senders": await pool.fetchval("SHOW max_wal_senders;"),
        "shared_preload_libraries": await pool.fetchval(
            "SHOW shared_preload_libraries;"
        ),
        "tables": [],
        "sequences": [],
        "users": {},
        "extensions": [],
    }

    # server_version shows 13.14 (Debian 13.14-1.pgdg120+2) in the output. Remove the Debian part.
    result["server_version"] = result["server_version"].split(" ")[0]

    try:
        result["rds.logical_replication"] = await pool.fetchval(
            "SHOW rds.logical_replication;"
        )
    except UndefinedObjectError:
        result["rds.logical_replication"] = "Not Applicable"

    result["tables"] = await pool.fetch(
        """
        SELECT n.nspname as "Schema",
          c.relname as "Name",
          CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 's' THEN 'special' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type",
          pg_catalog.pg_get_userbyid(c.relowner) as "Owner",
          (SELECT e.extname
           FROM pg_catalog.pg_depend d
           JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
           WHERE d.classid = 'pg_catalog.pg_class'::regclass
             AND d.objid = c.oid
             AND d.refclassid = 'pg_catalog.pg_extension'::regclass
             AND d.deptype = 'e'
           LIMIT 1) as "Extension",
          EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con
                  WHERE con.conrelid = c.oid AND con.contype = 'p') as "HasPrimaryKey",
          has_table_privilege(c.oid, 'SELECT') as "RootCanSelect",
          has_table_privilege(c.oid, 'INSERT') as "RootCanInsert"
        FROM pg_catalog.pg_class c
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r','p','')
              AND n.nspname <> 'pg_catalog'
              AND n.nspname !~ '^pg_toast'
              AND n.nspname !~ '^pg_temp_'
              AND n.nspname <> 'information_schema'
              AND n.nspname <> 'pglogical'
        ORDER BY 1,2;"""
    )

    # We filter the table list if the user has specified a list of tables to target.
    if target_tables:

        result["tables"] = [t for t in result["tables"] if t["Name"] in target_tables]

        # We will not recapitalize the table names in the result["tables"] list,
        # to preserve how Postgres sees those tables in its system catalog. Easy
        # rabbit hole later if we keep patching the table names to match the user's
        # input.

    result["sequences"] = await pool.fetch(
        """
        SELECT n.nspname as "Schema",
          c.relname as "Name",
          CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'i' THEN 'index' WHEN 'S' THEN 'sequence' WHEN 's' THEN 'special' WHEN 't' THEN 'TOAST table' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' WHEN 'I' THEN 'partitioned index' END as "Type",
          pg_catalog.pg_get_userbyid(c.relowner) as "Owner"
        FROM pg_catalog.pg_class c
             LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('S','')
              AND n.nspname <> 'pg_catalog'
              AND n.nspname !~ '^pg_toast'
              AND n.nspname !~ '^pg_temp_'
              AND n.nspname <> 'information_schema'
              AND n.nspname <> 'pglogical'
        ORDER BY 1,2;"""
    )

    # We filter the table list if the user has specified a list of tables to target.
    if target_sequences:

        result["sequences"] = [
            t for t in result["sequences"] if t["Name"] in target_sequences
        ]

        # We will not recapitalize the table names in the result["tables"] list,
        # to preserve how Postgres sees those tables in its system catalog. Easy
        # rabbit hole later if we keep patching the table names to match the user's
        # input.

    users = await pool.fetch(
        f"""
        SELECT r.rolname, r.rolsuper, r.rolinherit,
          r.rolcreaterole, r.rolcreatedb, r.rolcanlogin,
          r.rolconnlimit, r.rolvaliduntil,
          ARRAY(SELECT b.rolname
                FROM pg_catalog.pg_auth_members m
                JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid)
                WHERE m.member = r.oid) as memberof
        , r.rolreplication
        , r.rolbypassrls
        , has_schema_privilege(r.rolname, '{schema}', 'CREATE') AS can_create
        FROM pg_catalog.pg_roles r
        WHERE r.rolname !~ '^pg_' AND (r.rolname = '{root_name}' OR r.rolname = '{owner_name}')
        ORDER BY 1;"""
    )

    # We only care about the root and owner users.
    for u in users:
        if u[0] == root_name:
            result["users"]["root"] = u
        if u[0] == owner_name:
            result["users"]["owner"] = u

    # default_version is the version of the extension's files installed on the
    # server. A minor engine upgrade can change it without updating the
    # installed extension (extversion), see PrecheckSide.pglogical_version_ok.
    result["extensions"] = await pool.fetch(
        """
        SELECT e.extname, e.extversion, a.default_version
        FROM pg_extension e
        LEFT JOIN pg_available_extensions a ON a.name = e.extname
        ORDER BY e.extname;
        """
    )

    result["pglogical_role"] = pglogical_role
    result["pglogical_role_status"] = await pglogical_role_status(pool, pglogical_role)
    result["pglogical_role_dependencies"] = await pool.fetch(
        PGLOGICAL_ROLE_DEPENDENCIES_QUERY, pglogical_role
    )
    result["pglogical_role_dependencies_in_other_databases"] = await pool.fetchval(
        PGLOGICAL_ROLE_DEPENDENCIES_IN_OTHER_DATABASES_QUERY, pglogical_role
    )

    # STOPS-8378: a pglogical node another tool made. Setup uses it only if
    # its interface connection string works.
    result["foreign_pglogical_node"] = await foreign_node_report(
        pool, pglogical_role, logger
    )

    result["qpm_plan_counts"] = await get_qpm_plan_counts(pool, logger)

    return result


# TODO: Need to add schema here when working on non-public schema support.
async def get_dataset_size(
    tables: list[str], schema: str, pool: Pool, logger: Logger
) -> str:
    """
    Get the total disk size of a dataset (via list of tables).

    This function ALWAYS expects a list of tables. If not, the calling function should handle that.
    """
    logger.info("Getting the targeted dataset size...")

    # Tables string must be of form "'table1', 'table2', ..."
    tables_string = ", ".join([f"'{t}'" for t in tables])

    query = f"""
    SELECT
        sum(pg_total_relation_size(schemaname || '."' || tablename || '"')) AS total_relation_size
    FROM
        pg_tables
    WHERE
        schemaname = '{schema}'
    AND tablename IN ({tables_string});
    """

    # Yes it's a duplicate, but it's a pretty one. Rather let Postgres do this than Python.
    pretty_query = f"""
    SELECT
        pg_size_pretty(sum(pg_total_relation_size(schemaname || '."' || tablename || '"'))) AS total_relation_size
    FROM
        pg_tables
    WHERE
        schemaname = '{schema}'
    AND tablename IN ({tables_string});
    """

    result = {
        "db_size": await pool.fetchval(query),
        "db_size_pretty": await pool.fetchval(pretty_query),
    }

    return result


async def initialization_progress(
    tables: list[str],
    src_schema: str,
    dst_schema: str,
    src_pool: Pool,
    dst_pool: Pool,
    src_logger: Logger,
    dst_logger: Logger,
) -> dict[str, str]:
    """
    Get the size progress of the initialization stage
    """

    src_dataset_size = await get_dataset_size(tables, src_schema, src_pool, src_logger)
    dst_dataset_size = await get_dataset_size(tables, dst_schema, dst_pool, dst_logger)

    # Eliminate None values
    if src_dataset_size["db_size"] is None:
        src_dataset_size["db_size"] = 0
    if dst_dataset_size["db_size"] is None:
        dst_dataset_size["db_size"] = 0

    # Eliminate division by zero
    if src_dataset_size["db_size"] == 0 and dst_dataset_size["db_size"] == 0:
        progress = "0 %"
    else:
        progress = f"{str(round(int(dst_dataset_size['db_size']) / int(src_dataset_size['db_size']) * 100, 1))} %"

    status = {
        "src_dataset_size": src_dataset_size["db_size_pretty"] or "0 bytes",
        "dst_dataset_size": dst_dataset_size["db_size_pretty"] or "0 bytes",
        "progress": progress,
    }
    return status


async def get_active_connections(
    pool: Pool,
    logger: Logger,
    exclude_users: list[str] | None = None,
    exclude_patterns: list[str] | None = None,
    root_user: str | None = None,
) -> dict:
    """
    Get the count and list of usernames for active client connections.

    Always excludes 'rdsadmin', 'postgres', ``root_user`` (pgbelt's own
    user, which this check connects as) and this check's own session.
    Optionally excludes additional users specified in exclude_users.
    Optionally excludes users matching LIKE patterns in exclude_patterns.

    Returns a dict with 'count', 'usernames' (count per user) and
    'connections' (count per user and application_name, so callers can
    recognise sessions such as pglogical's initial copy, ``pg1_pg2_copy``).
    """
    always_exclude = ["rdsadmin", "postgres"] + ([root_user] if root_user else [])
    all_exclude_users = always_exclude + list(exclude_users or [])

    rows = await pool.fetch(
        """
        SELECT usename, application_name, COUNT(*) AS conn_count
        FROM pg_stat_activity
        WHERE backend_type = 'client backend'
          AND pid <> pg_backend_pid()
          AND usename IS NOT NULL
          AND usename <> ALL($1::text[])
          AND NOT (usename LIKE ANY($2::text[]))
        GROUP BY usename, application_name
        ORDER BY usename, application_name;
        """,
        all_exclude_users,
        list(exclude_patterns or []),
    )

    usernames: dict[str, int] = {}
    connections = []
    total_count = 0
    for row in rows:
        username = row["usename"]
        count = row["conn_count"]
        usernames[username] = usernames.get(username, 0) + count
        connections.append(
            {
                "usename": username,
                "application_name": row["application_name"] or "",
                "count": count,
            }
        )
        total_count += count

    return {
        "count": total_count,
        "usernames": usernames,
        "connections": connections,
    }
