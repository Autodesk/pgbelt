"""diff-schemas compares PG14 and PG18 dumps without reporting named NOT NULLs."""

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest
from pgbelt.util.dump import _normalize_schema_dump
from pgbelt.util.dump import validate_schema_dump

# Lines from a real PG14 -> PG18 diff (bim360as-db, Dev, Dec 3).
PG14 = """CREATE TABLE public.category_classification_structure (
    seq bigint NOT NULL,
    classification_tree_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
"""
PG18 = """CREATE TABLE public.category_classification_structure (
    seq bigint NOT NULL,
    classification_tree_id uuid CONSTRAINT category_classification_structu_classification_tree_id_not_null NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);
"""


def test_drops_the_name_of_a_named_not_null():
    assert _normalize_schema_dump(PG18) == PG14


def test_quoted_names():
    line = '    x integer CONSTRAINT "Weird ""Name""" NOT NULL,'
    assert _normalize_schema_dump(line) == "    x integer NOT NULL,"


@pytest.mark.parametrize(
    "line",
    [
        "    CONSTRAINT t_x_chk CHECK ((x IS NOT NULL))",
        "    CONSTRAINT t_pkey PRIMARY KEY (id)",
        "    ADD CONSTRAINT t_fk FOREIGN KEY (a_id) REFERENCES public.a(id);",
        "    y integer NOT NULL,",
    ],
)
def test_other_constraints_are_unchanged(line):
    assert _normalize_schema_dump(line) == line


def _config():
    side = SimpleNamespace(root_dsn="dsn")
    return SimpleNamespace(
        db="db", tables=None, schema_name="public", src=side, dst=side
    )


@pytest.mark.asyncio
async def test_pg14_and_pg18_dumps_match():
    with patch(
        "pgbelt.util.dump._dump_and_filter_schema",
        new=AsyncMock(side_effect=[PG14, PG18]),
    ):
        result = await validate_schema_dump(_config(), logging.getLogger("t"))
    assert result == {"db": "db", "result": "match"}


@pytest.mark.asyncio
async def test_a_missing_not_null_is_still_reported():
    dst = PG18.replace(
        "classification_tree_id uuid CONSTRAINT "
        "category_classification_structu_classification_tree_id_not_null NOT NULL",
        "classification_tree_id uuid",
    )
    with patch(
        "pgbelt.util.dump._dump_and_filter_schema",
        new=AsyncMock(side_effect=[PG14, dst]),
    ):
        result = await validate_schema_dump(_config(), logging.getLogger("t"))
    assert result["result"] == "mismatch"
    assert "-    classification_tree_id uuid NOT NULL," in result["diff"]
