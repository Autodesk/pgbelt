"""STOPS-8386: schema load errors, keyword argument names, object counts."""

import json

import pytest
from pgbelt.cmd.helpers import _build_json_output
from pgbelt.cmd.preflight import _keyword_argument_lines
from pgbelt.util.dump import _compare_object_counts
from pgbelt.util.dump import _schema_load_errors
from pgbelt.util.postgres import keyword_argument_names


def test_schema_load_errors_are_parsed_from_psql_output():
    stderr = (
        "psql:schemas/dc/db/no_invalid_constraints_no_indexes.sql:258: ERROR:  "
        'syntax error at or near "json"\n'
        "LINE 1: CREATE FUNCTION public.json_object_delete_keys(json json, VAR...\n"
        "                                                            ^\n"
        "psql:schemas/dc/db/no_invalid_constraints_no_indexes.sql:300: NOTICE:  "
        "something harmless\n"
        "psql:schemas/dc/db/no_invalid_constraints_no_indexes.sql:412: ERROR:  "
        'relation "public.t" already exists\n'
    )
    assert _schema_load_errors(stderr, "public") == [
        {"line": 258, "error": 'syntax error at or near "json"'},
        {"line": 412, "error": 'relation "public.t" already exists'},
    ]


def test_no_errors():
    assert _schema_load_errors("", "public") == []
    assert _schema_load_errors("SET\nCREATE TABLE\n", "public") == []


def test_expected_errors_are_left_out():
    stderr = (
        "psql:f.sql:5: ERROR:  unrecognized configuration parameter "
        '"transaction_timeout"\n'
        'psql:f.sql:13: ERROR:  schema "non_public_schema" already exists\n'
        'psql:f.sql:14: ERROR:  schema "other" already exists\n'
    )
    # Only the dump's own schema is expected to exist already.
    assert _schema_load_errors(stderr, "non_public_schema") == [
        {"line": 14, "error": 'schema "other" already exists'}
    ]


def test_compare_object_counts():
    counts, ok = _compare_object_counts(
        {"functions": 3, "tables": 2}, {"functions": 2, "tables": 2, "views": 1}
    )
    assert counts == {
        "functions": {"src": 3, "dst": 2},
        "tables": {"src": 2, "dst": 2},
        "views": {"src": 0, "dst": 1},
    }
    assert ok is False
    assert _compare_object_counts({"tables": 2}, {"tables": 2})[1] is True


class _KeywordPool:
    def __init__(self, keywords, functions=()):
        self.keywords = keywords
        self.functions = functions
        self.queries = []

    async def fetch(self, query, *args):
        self.queries.append((query, args))
        if "pg_get_keywords" in query:
            return [{"word": w} for w in self.keywords]
        _schema, words = args
        return [{"function": f, "argument": a} for f, a in self.functions if a in words]


@pytest.mark.asyncio
async def test_flags_arguments_named_after_a_new_keyword():
    src = _KeywordPool(
        ["select", "between"],
        [
            ("json_object_delete_keys(json,text[])", "json"),
            ("f(integer)", "between"),
            ("g(text)", "label"),
        ],
    )
    dst = _KeywordPool(["select", "between", "json"])
    found = await keyword_argument_names(src, dst, "public")
    # "between" is a keyword on both sides, so the source quotes it.
    assert found == [
        {"function": "json_object_delete_keys(json,text[])", "argument": "json"}
    ]
    assert src.queries[-1][1] == ("public", ["json"])


@pytest.mark.asyncio
async def test_same_keywords_skip_the_function_query():
    src = _KeywordPool(["select", "json"], [("f(json)", "json")])
    dst = _KeywordPool(["select", "json"])
    assert await keyword_argument_names(src, dst, "public") == []
    assert all("pg_get_keywords" in q for q, _ in src.queries)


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


def test_precheck_json_keeps_keyword_arguments():
    found = [{"function": "f(json)", "argument": "json"}]
    out = json.loads(
        _build_json_output(
            command_name="precheck",
            dc="dc",
            db="d",
            results=[{"src": _side(keyword_argument_names=found), "dst": _side()}],
            success=True,
            duration_ms=1,
        )
    )
    assert out["src"]["keyword_argument_names"] == found
    assert out["src"]["keyword_arguments_ok"] is False
    assert out["dst"]["keyword_arguments_ok"] is True


def test_precheck_output_lists_keyword_arguments():
    out = _keyword_argument_lines(
        {"keyword_argument_names": [{"function": "f(json)", "argument": "json"}]}
    )
    assert "pgbelt quotes them" in out
    assert "\x1b[31m" not in out  # informational, not red
    assert "- f(json): argument json" in out
    assert _keyword_argument_lines({}) == ""
