"""STOPS-8389: indexes invalid on the source are built on the destination."""

import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest
from pgbelt.util import dump
from pgbelt.util.dump import INVALID_ON_SOURCE


def _config(tmp_path):
    return SimpleNamespace(
        db="db",
        dc="dc",
        schema_name="public",
        schema_dump_key="db",
        tables=[],
        src=SimpleNamespace(root_uri="src-uri"),
        dst=SimpleNamespace(owner_dsn="dst-dsn"),
    )


class _Pool:
    def __init__(self, duplicates):
        self.duplicates = duplicates

    async def fetchval(self, query, table, definition):
        return self.duplicates.get(definition)


def _invalid(name, on):
    return {
        "name": name,
        "index": f"public.{name}",
        "table": "public.t",
        "definition": f"CREATE INDEX {name} ON {on}",
    }


@pytest.mark.asyncio
async def test_invalid_indexes_become_statements_and_duplicates_are_skipped():
    @asynccontextmanager
    async def pool(*a, **k):
        # t_name_idx_ccnew has the same definition as the valid t_name_idx.
        yield _Pool({"public.t USING btree (name)": "t_name_idx"})

    invalid = [
        _invalid("t_email_idx", "public.t USING btree (email)"),
        _invalid("t_name_idx_ccnew", "public.t USING btree (name)"),
    ]
    with patch.object(dump, "create_pool", pool), patch.object(
        dump, "invalid_indexes", AsyncMock(return_value=invalid)
    ):
        statements = await dump._invalid_index_statements(
            _config(None), logging.getLogger("t")
        )
    assert statements == [
        f"{INVALID_ON_SOURCE}\nCREATE INDEX t_email_idx ON public.t USING btree (email);\n"
    ]


@pytest.mark.asyncio
async def test_create_indexes_reports_invalid_on_source(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    conf = _config(tmp_path)
    path = dump.schema_file(conf.schema_dump_key, conf.dc, dump.ONLY_INDEXES)
    (tmp_path / path).parent.mkdir(parents=True)
    (tmp_path / path).write_text(
        "CREATE INDEX t_id_idx ON public.t USING btree (id);\n"
        f"{INVALID_ON_SOURCE}\nCREATE INDEX t_email_idx ON public.t USING btree (email);\n"
    )
    with patch.object(dump, "_execute_subprocess", AsyncMock(return_value=b"")):
        details = await dump.create_target_indexes_with_details(
            conf, logging.getLogger("t")
        )
    assert [(d["name"], d.get("invalid_on_source", False)) for d in details] == [
        ("t_id_idx", False),
        ("t_email_idx", True),
    ]


def test_without_indexes_drops_only_the_named_statements():
    dump_text = (
        "CREATE INDEX t_id_idx ON public.t USING btree (id);\n"
        "CREATE INDEX t_email_idx ON public.t USING btree (email);\n"
        'CREATE UNIQUE INDEX "T_Code" ON public.t USING btree (code);\n'
        "CREATE INDEX t_email_idx_2 ON public.t USING btree (email);\n"
    )
    assert dump._without_indexes(dump_text, ["t_email_idx", "T_Code"]) == (
        "CREATE INDEX t_id_idx ON public.t USING btree (id);\n"
        "CREATE INDEX t_email_idx_2 ON public.t USING btree (email);\n"
    )
    assert dump._without_indexes(dump_text, []) == dump_text


@pytest.mark.asyncio
async def test_diff_schemas_full_expects_indexes_invalid_on_source():
    src = "CREATE INDEX t_id_idx ON public.t USING btree (id);\n"
    dst = src + "CREATE INDEX t_email_idx ON public.t USING btree (email);\n"
    built = _invalid("t_email_idx", "public.t USING btree (email)")
    dup = {
        **_invalid("t_id_idx_ccnew", "public.t USING btree (id)"),
        "duplicate_of": "t_id_idx",
    }
    config = SimpleNamespace(
        db="db",
        tables=[],
        schema_name="public",
        src=SimpleNamespace(root_dsn="src-dsn", root_uri="src-uri"),
        dst=SimpleNamespace(root_dsn="dst-dsn", root_uri="dst-uri"),
    )
    counts = {"src-uri": {"indexes": 3}, "dst-uri": {"indexes": 2}}
    dumps = {"src-dsn": src, "dst-dsn": dst}
    with patch.object(
        dump,
        "_dump_and_filter_schema",
        AsyncMock(side_effect=lambda d, *a, **k: dumps[d]),
    ), patch.object(
        dump, "_server_version_num", AsyncMock(return_value=160000)
    ), patch.object(
        dump,
        "_object_counts",
        AsyncMock(side_effect=lambda u, *a, **k: dict(counts[u])),
    ), patch.object(
        dump,
        "rerender_source_dump",
        AsyncMock(side_effect=lambda s, d, sc, text, log: text),
    ), patch.object(
        dump, "_classify_invalid_indexes", AsyncMock(return_value=([built], [dup]))
    ):
        result = await dump.validate_schema_dump(
            config, logging.getLogger("t"), full=True
        )
    assert result["result"] == "match", result
    assert result["object_counts"]["indexes"] == {"src": 2, "dst": 2}
    assert result["invalid_on_source"] == ["public.t_email_idx"]
