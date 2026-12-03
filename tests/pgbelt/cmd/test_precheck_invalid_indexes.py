"""STOPS-8388: precheck reports invalid indexes on the source."""

import json

from pgbelt.cmd.helpers import _build_json_output
from pgbelt.cmd.preflight import _invalid_index_lines

INVALID = {
    "name": "dup_id_uniq",
    "index": "public.dup_id_uniq",
    "table": "public.dup",
    "definition": "CREATE UNIQUE INDEX dup_id_uniq ON public.dup USING btree (id)",
}


def _side(**extra):
    return {
        "db": "d",
        "server_version": "14.22",
        "max_replication_slots": "10",
        "max_worker_processes": "10",
        "max_wal_senders": "10",
        "shared_preload_libraries": ["pglogical", "pg_stat_statements"],
        "rds.logical_replication": "on",
        "schema": "public",
        "users": {},
        "tables": [],
        "sequences": [],
        "extensions": [],
        **extra,
    }


def _json(src):
    return json.loads(
        _build_json_output(
            command_name="precheck",
            dc="dc",
            db="d",
            results=[{"src": src, "dst": _side()}],
            success=True,
            duration_ms=1,
        )
    )


def test_precheck_json_lists_invalid_indexes():
    out = _json(_side(invalid_indexes=[INVALID]))
    assert out["src"]["invalid_indexes"] == [INVALID]
    assert out["src"]["indexes_ok"] is False
    assert out["dst"]["indexes_ok"] is True


def test_no_invalid_indexes():
    out = _json(_side())
    assert out["src"]["invalid_indexes"] == []
    assert out["src"]["indexes_ok"] is True


def test_precheck_output_offers_rebuild_or_drop():
    out = _invalid_index_lines({"invalid_indexes": [INVALID]})
    assert "\x1b[31m" in out
    assert "the migration can't continue" in out
    assert "- public.dup_id_uniq on public.dup: CREATE UNIQUE INDEX" in out
    assert "rebuild: REINDEX INDEX CONCURRENTLY public.dup_id_uniq;" in out
    assert "drop:    DROP INDEX CONCURRENTLY public.dup_id_uniq;" in out
    assert _invalid_index_lines({}) == ""
