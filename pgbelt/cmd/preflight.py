from asyncio import gather
from collections.abc import Awaitable

from pgbelt.util.pool import create_pool
from pgbelt.cmd.helpers import run_with_configs
from pgbelt.config.models import DbupgradeConfig
from pgbelt.models.preflight import PGBELT_EXTENSIONS
from pgbelt.util.logs import get_logger
from pgbelt.util.pglogical import foreign_node_message
from pgbelt.util.pglogical import role_taken_message
from pgbelt.util.postgres import analyze_table_pkeys
from pgbelt.util.postgres import EXCLUDED_EXTENSIONS
from pgbelt.util.postgres import invalid_indexes
from pgbelt.util.postgres import keyword_argument_names
from pgbelt.util.postgres import precheck_info
from tabulate import tabulate
from typer import echo
from typer import style


def _extension_names(extensions: list) -> set[str]:
    """Names from precheck_info's extension rows (records, dicts or strings)."""
    return {e if isinstance(e, str) else e["extname"] for e in extensions}


def _compared_extension_names(extensions: list) -> set[str]:
    """Extension names the two sides must share: all but PGBELT_EXTENSIONS."""
    return _extension_names(extensions) - PGBELT_EXTENSIONS


def _pglogical_version_cell(extensions: list) -> tuple[str, str]:
    """Text and color for the pglogical version column.

    Red when the installed pglogical extension doesn't match the version of
    its files on the server: pglogical's manager tries to update it at
    startup, and where it can't (Aurora), it can't run subscriptions. See
    PrecheckSide.pglogical_version_ok.
    """
    for e in extensions:
        if isinstance(e, str) or e["extname"] != "pglogical":
            continue
        installed = e.get("extversion")
        available = e.get("default_version")
        if installed is None or available is None:
            return installed or "unknown", "yellow"
        if installed == available:
            return installed, "green"
        return f"{installed} (server has {available})", "red"
    return "not installed", "green"


def _summary_table(
    results: list[dict], compared_results: list[dict] | None = None
) -> list[list]:
    """
    Takes a dict of precheck results for all databases and returns a summary table for echo.

    The summary table alters slightly if the results are for a destination database.

    Example results format::

        [
            {
                "server_version": "9.6.20",
                "max_replication_slots": "10",
                "max_worker_processes": "10",
                "max_wal_senders": "10",
                "shared_preload_libraries": ["pg_stat_statements", ...],
                "rds.logical_replication": "on",
                "schema: "public",
                "extensions": ["uuid-ossp", ...],
                "users": { // See pgbelt.util.postgres.precheck_info results["users"] for more info.
                    "root": {
                        "rolname": "root",
                        "rolcanlogin": True,
                        "rolcreaterole": True,
                        "rolinherit": True,
                        "rolsuper": True,
                        "memberof": ["rds_superuser", ...]
                    },
                    "owner": {
                        "rolname": "owner",
                        "rolcanlogin": True,
                        "rolcreaterole": False,
                        "rolinherit": True,
                        "rolsuper": False,
                        "memberof": ["rds_superuser", ...]
                    }
                }
            },
            ...
        ]
    """

    summary_table = [
        [
            style("database", "yellow"),
            style("server_version", "yellow"),
            style("max_replication_slots", "yellow"),
            style("max_worker_processes", "yellow"),
            style("max_wal_senders", "yellow"),
            style("shared_preload_libraries", "yellow"),
            style("rds.logical_replication", "yellow"),
            style("root user ok", "yellow"),
            style("owner user ok", "yellow"),
            style("targeted schema", "yellow"),
            style("pglogical version", "yellow"),
            style("pglogical role ok", "yellow"),
            style("extensions ok", "yellow"),
        ]
    ]

    results.sort(key=lambda d: d["db"])
    compared_by_db = (
        {entry["db"]: entry for entry in compared_results}
        if compared_results is not None
        else {}
    )

    for r in results:
        root_ok = (
            r["users"]["root"]["rolcanlogin"]
            and r["users"]["root"]["rolcreaterole"]
            and r["users"]["root"]["rolinherit"]
        ) and (
            "rds_superuser" in r["users"]["root"]["memberof"]
            or r["users"]["root"]["rolsuper"]
        )

        # Interestingly enough, we can tell if this is being run for a destination database if the compared_results is not None.
        # This is because it is only set when we are ensuring all source extensions are in the destination.
        is_dest_db = compared_results is not None

        # If this is a destination database, we need to check if the owner can create objects.

        if is_dest_db:
            owner_ok = (r["users"]["owner"]["rolcanlogin"]) and (
                r["users"]["owner"]["can_create"]
            )
        else:
            owner_ok = r["users"]["owner"]["rolcanlogin"]

        shared_preload_libraries = "ok"
        missing = []
        if "pg_stat_statements" not in r["shared_preload_libraries"]:
            missing.append("pg_stat_statements")
        if "pglogical" not in r["shared_preload_libraries"]:
            missing.append("pglogical")
        if missing:
            shared_preload_libraries = ", ".join(missing) + " are missing!"

        pglogical_version, pglogical_version_color = _pglogical_version_cell(
            r["extensions"]
        )

        summary_table.append(
            [
                style(r["db"], "green"),
                style(
                    r["server_version"],
                    (
                        "green"
                        if float(
                            r["server_version"].rsplit(" ", 1)[0].rsplit(".", 1)[0]
                        )
                        >= 9.6
                        else "red"
                    ),
                ),
                style(
                    r["max_replication_slots"],
                    "green" if int(r["max_replication_slots"]) >= 2 else "red",
                ),
                style(
                    r["max_worker_processes"],
                    "green" if int(r["max_worker_processes"]) >= 2 else "red",
                ),
                style(
                    r["max_wal_senders"],
                    "green" if int(r["max_wal_senders"]) >= 10 else "red",
                ),
                style(
                    shared_preload_libraries,
                    "green" if shared_preload_libraries == "ok" else "red",
                ),
                style(
                    r["rds.logical_replication"],
                    (
                        "green"
                        if r["rds.logical_replication"] in ["on", "Not Applicable"]
                        else "red"
                    ),
                ),
                style(root_ok, "green" if root_ok else "red"),
                style(owner_ok, "green" if owner_ok else "red"),
                style(r["schema"], "green"),
                style(pglogical_version, pglogical_version_color),
                style(
                    _pglogical_role_ok(r),
                    "green" if _pglogical_role_ok(r) else "red",
                ),
            ]
        )

        # If this is a destinatino DB, we are ensuring all source extensions are in the destination.
        # If not, we don't want this column in the table.
        if is_dest_db:
            compare_entry = compared_by_db.get(r["db"])
            if compare_entry is None:
                summary_table[-1].append(style(False, "red"))
                continue
            extensions_ok = _compared_extension_names(
                r["extensions"]
            ) == _compared_extension_names(compare_entry["extensions"])
            summary_table[-1].append(
                style(extensions_ok, "green" if extensions_ok else "red")
            )

    return summary_table


def _users_table(users: dict, is_dest_db: bool = False) -> list[list]:
    """
    Takes a dict of user info and returns a table of the users for echo.

    The users table alters slightly if the results are for a destination database.

    Example users format::

        {
            "root": {
                "rolname": "root",
                "rolcanlogin": True,
                "rolcreaterole": True,
                "rolinherit": True,
                "rolsuper": True,
                "memberof": ["rds_superuser", ...]
            },
            "owner": {
                "rolname": "owner",
                "rolcanlogin": True,
                "rolcreaterole": False,
                "rolinherit": True,
                "rolsuper": False,
                "memberof": ["rds_superuser", ...]
            }
        }

    See pgbelt.util.postgres.precheck_info results["users"] for more info..
    """

    users_table = [
        [
            style("user", "yellow"),
            style("name", "yellow"),
            style("can log in", "yellow"),
            style("can make roles", "yellow"),
            style("is superuser", "yellow"),
        ]
    ]

    if is_dest_db:
        users_table[0].insert(
            5, style("can create objects in targeted schema", "yellow")
        )

    root_in_superusers = (
        "rds_superuser" in users["root"]["memberof"] and users["root"]["rolinherit"]
    ) or (users["root"]["rolsuper"])

    users_table.append(
        [
            style("root", "green"),
            style(users["root"]["rolname"], "green"),
            style(
                users["root"]["rolcanlogin"],
                "green" if users["root"]["rolcanlogin"] else "red",
            ),
            style(
                users["root"]["rolcreaterole"],
                "green" if users["root"]["rolcreaterole"] else "red",
            ),
            style(root_in_superusers, "green" if root_in_superusers else "red"),
            style("not required", "green"),
        ]
    )

    users_table.append(
        [
            style("owner", "green"),
            style(users["owner"]["rolname"], "green"),
            style(
                users["owner"]["rolcanlogin"],
                "green" if users["owner"]["rolcanlogin"] else "red",
            ),
            style("not required", "green"),
            style("not required", "green"),
            style(
                users["owner"]["can_create"],
                "green" if users["owner"]["can_create"] else "red",
            ),
        ]
    )

    return users_table


def _tables_table(
    tables: list[dict], pkeys: list[dict], owner_name: str, schema_name: str
) -> list[list]:
    """
    Takes a list of table dicts and returns a table of the tables for echo.

    Example tables format::

        [
            {
                "Name": "table_name",
                "Schema": "schema_name",
                "Owner": "owner_name"
            },
            ...
        ]
    """

    tables_table = [
        [
            style("table name", "yellow"),
            style("can replicate", "yellow"),
            style("replication type", "yellow"),
            style("schema", "yellow"),
            style("owner", "yellow"),
        ]
    ]

    for t in tables:
        extension = t.get("Extension")
        if extension in EXCLUDED_EXTENSIONS:
            extension = None
        if extension:
            # Extension tables are created by the extension on both sides and
            # copied by sync-tables, whatever their schema and owner.
            can_replicate = t.get("RootCanSelect") is not False
            replication = (
                f"dump and load ({extension} extension)"
                if can_replicate
                else "unavailable (root cannot read)"
            )
            schema_ok = owner_ok = True
        else:
            schema_ok = t["Schema"] == schema_name
            owner_ok = t["Owner"] == owner_name
            can_replicate = schema_ok and owner_ok
            replication = (
                ("pglogical" if t["Name"] in pkeys else "dump and load")
                if can_replicate
                else "unavailable"
            )
        tables_table.append(
            [
                style(t["Name"], "green"),
                style(can_replicate, "green" if can_replicate else "red"),
                style(replication, "green" if can_replicate else "red"),
                style(t["Schema"], "green" if schema_ok else "red"),
                style(t["Owner"], "green" if owner_ok else "red"),
            ]
        )

    return tables_table


def _qpm_line(side: dict) -> str:
    """One line summarizing Aurora query plan management plans, if any."""
    counts = side.get("qpm_plan_counts")
    if counts is None:
        return ""
    text = ", ".join(f"{k}: {v}" for k, v in sorted(counts.items())) or "no plans"
    return (
        style("\nQuery Plan Management (apg_plan_mgmt.dba_plans)", "yellow")
        + "\n"
        + text
        + "\n"
    )


def _pglogical_role_ok(side: dict) -> bool:
    return side.get("pglogical_role_status") != "foreign" and not side.get(
        "pglogical_role_dependencies"
    )


def _pglogical_role_lines(side: dict) -> str:
    """Problems with pgbelt's pglogical role on one side.

    - Foreign role: a role with the configured name exists and pgbelt didn't
      create it, so Setup refuses to use it.
    - Legacy role: an unmarked role named pglogical, used as older pgbelt
      versions did. Only noted.
    - Dependencies: Setup's cleanup and teardown revoke the role's privileges
      on tables and sequences, then drop the role. Anything listed makes that
      fail, so it has to be removed first.
    """
    role = side.get("pglogical_role") or "pglogical"
    status = side.get("pglogical_role_status")
    deps = side.get("pglogical_role_dependencies") or []
    lines = []
    if status == "foreign":
        lines.append(style(f"\n{role_taken_message(role)}", "red"))
    elif status == "legacy":
        lines.append(
            style(
                f"\nRole {role} exists without pgbelt's marker. Setup uses it, "
                f"as older pgbelt versions did (legacy support).",
                "yellow",
            )
        )
    if not deps:
        return "\n".join(lines) + "\n" if lines else ""
    lines.append(
        style(
            f"\npglogical role {role}: objects that would block DROP ROLE {role}",
            "red",
        )
    )
    for d in deps:
        fix = d.get("fix")
        lines.append(f"- {d['object']}" + (f"\n  fix: {fix}" if fix else ""))
    return "\n".join(lines) + "\n"


def _foreign_node_lines(side: dict) -> str:
    """A pglogical node another tool made on one side (STOPS-8378).

    Setup uses it if its interface connection string works; that's noted in
    yellow. Otherwise Setup can't run, which is red, with the fix.
    """
    node = side.get("foreign_pglogical_node")
    if not node:
        return ""
    name = node.get("name", "?")
    if node.get("interface_ok"):
        lines = [
            style(
                f"\npglogical node {name} wasn't created by pgbelt. Its interface "
                f"works, so Setup uses it instead of creating its own; teardown "
                f"never drops it.",
                "yellow",
            )
        ]
    else:
        lines = [
            style(
                "\n"
                + foreign_node_message(
                    name, node.get("interface_dsn"), node.get("interface_error")
                ),
                "red",
            )
        ]
    lines.append(f"- interface: {node.get('interface_dsn') or 'none'}")
    lines.append(
        f"- replication sets: {', '.join(node.get('replication_sets') or []) or 'none'}"
    )
    for slot in node.get("slots") or []:
        state = "active" if slot.get("active") else "inactive"
        lines.append(
            f"- slot {slot.get('slot_name')} ({slot.get('plugin') or '?'}, {state})"
        )
    for w in node.get("walsenders") or []:
        lines.append(
            f"- walsender {w.get('application_name') or '?'} as "
            f"{w.get('usename') or '?'} from {w.get('client_addr') or 'local'} "
            f"({w.get('state') or '?'})"
        )
    if node.get("uses_pglogical_role"):
        lines.append(
            f"- uses pgbelt's pglogical role {side.get('pglogical_role')}: "
            f"teardown won't revoke from or drop it"
        )
    return "\n".join(lines) + "\n"


def _keyword_argument_lines(side: dict) -> str:
    """Source functions whose argument names pgbelt quotes for the destination.

    pg_dump leaves these names unquoted, and they're keywords on the
    destination, so CREATE FUNCTION wouldn't load there as dumped. pgbelt
    quotes them when it dumps the schema (STOPS-8386, STOPS-8393).
    """
    found = side.get("keyword_argument_names") or []
    if not found:
        return ""
    lines = [
        style(
            "\nFunction arguments named after a keyword the destination has. "
            "pg_dump leaves them unquoted; pgbelt quotes them, for example "
            '"json" json, when it loads the schema. Nothing to do.',
            "yellow",
        )
    ]
    lines += [f"- {k['function']}: argument {k['argument']}" for k in found]
    return "\n".join(lines) + "\n"


def _invalid_index_lines(side: dict) -> str:
    """Invalid indexes on the source (STOPS-8388)."""
    found = side.get("invalid_indexes") or []
    if not found:
        return ""
    lines = [
        style(
            "\nInvalid indexes: pg_dump leaves them out, so the destination won't "
            "have them. The DBA and the team that owns the database decide, for "
            "each one, whether to rebuild it or drop it; the migration can't "
            "continue until each is valid or gone.",
            "red",
        )
    ]
    for i in found:
        lines += [
            f"- {i['index']} on {i['table']}: {i['definition']}",
            f"  rebuild: REINDEX INDEX CONCURRENTLY {i['index']};",
            f"  drop:    DROP INDEX CONCURRENTLY {i['index']};",
        ]
    return "\n".join(lines) + "\n"


def _sequences_table(
    sequences: list[dict], owner_name: str, schema_name: str
) -> list[list]:
    """
    Takes a list of sequence dicts and returns a table of the sequences for echo.

    Example sequences format::

        [
            {
                "Name": "sequence_name",
                "Schema": "schema_name",
                "Owner": "owner_name"
            },
            ...
        ]
    """

    sequences_table = [
        [
            style("sequence name", "yellow"),
            style("can replicate", "yellow"),
            style("schema", "yellow"),
            style("owner", "yellow"),
        ]
    ]

    for s in sequences:
        can_replicate = s["Schema"] == schema_name and s["Owner"] == owner_name
        sequences_table.append(
            [
                style(s["Name"], "green"),
                style(can_replicate, "green" if can_replicate else "red"),
                style(s["Schema"], "green" if s["Schema"] == schema_name else "red"),
                style(s["Owner"], "green" if s["Owner"] == owner_name else "red"),
            ]
        )

    return sequences_table


def _extensions_table(
    source_extensions: list[str], destination_extensions: list[str]
) -> list[list]:
    """

    Takes a list of source and destination extensions and returns a table of the extensions for echo.
    It will flag any extensions that are not in the destination database but are in the source database,
    except the ones pgbelt creates itself (PGBELT_EXTENSIONS), which are noted instead.

    Example extensions format::

        [
            "uuid-ossp",
            ...
        ]

    """

    extensions_table = [
        [
            style("extension in source DB", "yellow"),
            style("is in destination", "yellow"),
        ]
    ]

    destination_names = _extension_names(destination_extensions)
    for e in source_extensions:
        in_destination = e["extname"] in destination_names
        if not in_destination and e["extname"] in PGBELT_EXTENSIONS:
            cell = style(f"{in_destination} (pgbelt creates it)", "green")
        else:
            cell = style(in_destination, "green" if in_destination else "red")
        extensions_table.append([style(e["extname"], "green"), cell])

    return extensions_table


async def _print_prechecks(results: list[dict]) -> list[list]:
    """
    Print out the results of the prechecks in a human readable format.
    If there are multiple databases, only print the summary table.
    If there is only one database, print the summary table and more detailed info.

    Example results format::

        [
            {
                "db": "db_name",
                "src": {
                    "server_version": "9.6.20",
                    "max_replication_slots": "10",
                    "max_worker_processes": "10",
                    "max_wal_senders": "10",
                    "pg_stat_statements": "installed",
                    "pglogical": "installed",
                    "rds.logical_replication": "on",
                    "schema: "public",
                    "users": { // See pgbelt.util.postgres.precheck_info results["users"] for more info.
                        "root": {
                            "rolname": "root",
                            "rolcanlogin": True,
                            "rolcreaterole": True,
                            "rolinherit": True,
                            "rolsuper": True,
                            "memberof": ["rds_superuser", ...]
                        },
                        "owner": {
                            "rolname": "owner",
                            "rolcanlogin": True,
                            "rolcreaterole": False,
                            "rolinherit": True,
                            "rolsuper": False,
                            "memberof": ["rds_superuser", ...],
                            "can_create": True
                        }
                    }
                },
                "dst": {
                    "server_version": "9.6.20",
                    "max_replication_slots": "10",
                    "max_worker_processes": "10",
                    "max_wal_senders": "10",
                    "pg_stat_statements": "installed",
                    "pglogical": "installed",
                    "rds.logical_replication": "on",
                    "schema: "public",
                    "users": { // See pgbelt.util.postgres.precheck_info results["users"] for more info.
                        "root": {
                            "rolname": "root",
                            "rolcanlogin": True,
                            "rolcreaterole": True,
                            "rolinherit": True,
                            "rolsuper": True,
                            "memberof": ["rds_superuser", ...]
                        },
                        "owner": {
                            "rolname": "owner",
                            "rolcanlogin": True,
                            "rolcreaterole": False,
                            "rolinherit": True,
                            "rolsuper": False,
                            "memberof": ["rds_superuser", ...],
                            "can_create": True
                        }
                    }
                }
            },
            ...
        ]
    """

    src_summaries = []
    dst_summaries = []
    for r in results:
        src_summaries.append(r["src"])
        dst_summaries.append(r["dst"])

    src_summary_table = _summary_table(src_summaries)
    dst_summary_table = _summary_table(dst_summaries, compared_results=src_summaries)

    if len(results) != 1:
        # For mulitple databases, we only print the summary table.

        src_multi_display_string = (
            style("\nSource DB Configuration Summary", "blue")
            + "\n"
            + tabulate(src_summary_table, headers="firstrow")
        )
        echo(src_multi_display_string)
        dst_multi_display_string = (
            style("\nDestination DB Configuration Summary", "blue")
            + "\n"
            + tabulate(dst_summary_table, headers="firstrow")
        )
        echo(dst_multi_display_string)

        return src_multi_display_string, dst_multi_display_string

    # If we ran only on one db print more detailed info
    r = results[0]

    # TODO: We should confirm the named schema exists in the database and alert the user if it does not (red in column if not found).

    # Source DB Tables

    src_users_table = _users_table(r["src"]["users"])
    src_tables_table = _tables_table(
        r["src"]["tables"],
        r["src"]["pkeys"],
        r["src"]["users"]["owner"]["rolname"],
        r["src"]["schema"],
    )
    src_sequences_table = _sequences_table(
        r["src"]["sequences"], r["src"]["users"]["owner"]["rolname"], r["src"]["schema"]
    )

    if len(src_tables_table) == 1:
        src_tables_table = [
            [
                style(
                    "ALERT: Not able to find tables to replicate, check your config's 'schema_names'",
                    "red",
                )
            ]
        ]

    if len(src_sequences_table) == 1:
        src_sequences_table = [
            [
                style(
                    "ALERT: Not able to find sequences to replicate, check your config's 'schema_names'",
                    "red",
                )
            ]
        ]

    source_display_string = (
        style("\nSource DB Configuration Summary", "blue")
        + "\n"
        + "\n"
        + tabulate(src_summary_table, headers="firstrow")
        + "\n"
        + style("\nRequired Users Summary", "yellow")
        + "\n"
        + tabulate(src_users_table, headers="firstrow")
        + "\n"
        + style("\nTable Compatibility Summary", "yellow")
        + "\n"
        + tabulate(
            src_tables_table, headers="firstrow" if len(src_tables_table) > 1 else ""
        )
        + "\n"
        + style("\nSequence Compatibility Summary", "yellow")
        + "\n"
        + tabulate(
            src_sequences_table,
            headers="firstrow" if len(src_sequences_table) > 1 else "",
        )
        + "\n"
        + _qpm_line(r["src"])
        + _pglogical_role_lines(r["src"])
        + _foreign_node_lines(r["src"])
        + _keyword_argument_lines(r["src"])
        + _invalid_index_lines(r["src"])
    )

    echo(source_display_string)

    echo("\n" + "=" * 80)

    # Destination DB Tables

    dst_users_table = _users_table(r["dst"]["users"], is_dest_db=True)
    extenstions_table = _extensions_table(
        r["src"]["extensions"], r["dst"]["extensions"]
    )

    destination_display_string = (
        style("\nDestination DB Configuration Summary", "blue")
        + "\n"
        + "\n"
        + tabulate(dst_summary_table, headers="firstrow")
        + "\n"
        + style("\nExtension Matchup Summary", "yellow")
        + "\n"
        + tabulate(extenstions_table, headers="firstrow")
        + "\n"
        + style("\nRequired Users Summary", "yellow")
        + "\n"
        + tabulate(dst_users_table, headers="firstrow")
        + "\n"
        + _qpm_line(r["dst"])
        + _pglogical_role_lines(r["dst"])
        + _foreign_node_lines(r["dst"])
    )

    echo(destination_display_string)

    return src_summary_table, dst_summary_table


@run_with_configs(results_callback=_print_prechecks)
async def precheck(config_future: Awaitable[DbupgradeConfig]) -> dict:
    """
    Report whether your source database meets the basic requirements for pgbelt.
    Any red item in a row in the table indicates a requirement not satisfied by your db.
    This command can not check network connectivity between your source and destination!

    If a dbname is given this will also show whether the configuration of
    the root and owner users seems ok and a summary of whether each
    table and sequence in the database can be replicated.
    If a row contains any red that sequence or table can not be replicated.
    """

    conf = await config_future
    pools = await gather(
        create_pool(conf.src.root_uri, min_size=1),
        create_pool(conf.src.owner_uri, min_size=1),
        create_pool(conf.dst.root_uri, min_size=1),
    )
    src_root_pool, src_owner_pool, dst_root_pool = pools

    try:
        src_logger = get_logger(conf.db, conf.dc, "preflight.src")
        dst_logger = get_logger(conf.db, conf.dc, "preflight.dst")

        result = {}

        # Source DB Data
        result["src"] = await precheck_info(
            src_root_pool,
            conf.src.root_user.name,
            conf.src.owner_user.name,
            conf.tables,
            conf.sequences,
            conf.schema_name,
            src_logger,
            conf.src.pglogical_user.name,
        )
        result["src"]["pkeys"], _, _ = await analyze_table_pkeys(
            src_owner_pool, conf.schema_name, src_logger
        )
        result["src"]["schema"] = conf.schema_name

        # Destination DB Data
        result["dst"] = await precheck_info(
            dst_root_pool,
            conf.dst.root_user.name,
            conf.dst.owner_user.name,
            conf.tables,
            conf.sequences,
            conf.schema_name,
            dst_logger,
            conf.dst.pglogical_user.name,
        )
        # No need to analyze pkeys for the destination database (we use this to determine replication method in only the forward case).
        result["dst"]["schema"] = conf.schema_name

        # STOPS-8386: arguments the source leaves unquoted that are keywords
        # on the destination.
        result["src"]["keyword_argument_names"] = await keyword_argument_names(
            src_root_pool, dst_root_pool, conf.schema_name
        )

        # STOPS-8388: indexes pg_dump would leave out.
        result["src"]["invalid_indexes"] = await invalid_indexes(
            src_root_pool, conf.schema_name
        )

        # The precheck view code treats "db" as the name of the database pair, not the logical dbname of the database.
        result["src"]["db"] = conf.db
        result["dst"]["db"] = conf.db

        return result
    finally:
        await gather(*[p.close() for p in pools])


COMMANDS = [precheck]
