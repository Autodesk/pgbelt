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
    return SimpleNamespace(
        db="db",
        tables=None,
        schema_name="public",
        src=SimpleNamespace(root_dsn="src-dsn", root_uri="src-uri"),
        dst=SimpleNamespace(root_dsn="dst-dsn", root_uri="dst-uri"),
    )


async def _diff(
    src_dump, dst_dump, src_version, dst_version, counts=None, rerender=None
):
    versions = {"src-uri": src_version, "dst-uri": dst_version}
    dumps = {"src-dsn": src_dump, "dst-dsn": dst_dump}
    counts = counts or {"src-uri": {"tables": 1}, "dst-uri": {"tables": 1}}
    with patch(
        "pgbelt.util.dump._dump_and_filter_schema",
        new=AsyncMock(side_effect=lambda dsn, *a, **k: dumps[dsn]),
    ), patch(
        "pgbelt.util.dump._server_version_num",
        new=AsyncMock(side_effect=lambda uri: versions[uri]),
    ), patch(
        "pgbelt.util.dump._object_counts",
        new=AsyncMock(side_effect=lambda uri, *a, **k: counts[uri]),
    ), patch(
        "pgbelt.util.dump.rerender_source_dump",
        new=rerender or AsyncMock(side_effect=lambda s, d, schema, dump, log: dump),
    ):
        return await validate_schema_dump(_config(), logging.getLogger("t"))


@pytest.mark.asyncio
async def test_pg14_source_and_pg18_destination_match():
    result = await _diff(PG14, PG18, 140022, 180004)
    assert result["result"] == "match"


@pytest.mark.asyncio
async def test_pg18_source_and_pg14_destination_match():
    result = await _diff(PG18, PG14, 180004, 140022)
    assert result["result"] == "match"


@pytest.mark.asyncio
async def test_names_are_compared_when_both_sides_are_pg18():
    # Both PG18: a plain NOT NULL means the default name, so a named one on
    # the other side is a real difference.
    result = await _diff(PG14, PG18, 180004, 180004)
    assert result["result"] == "mismatch"
    assert "CONSTRAINT category_classification_structu" in result["diff"]


@pytest.mark.asyncio
async def test_dumps_are_not_changed_when_both_sides_are_before_pg18():
    # Before 18 there are no NOT NULL names to drop; the text is compared as is.
    result = await _diff(PG14, PG18, 140022, 160004)
    assert result["result"] == "mismatch"


@pytest.mark.asyncio
async def test_a_missing_not_null_is_still_reported():
    dst = PG18.replace(
        "classification_tree_id uuid CONSTRAINT "
        "category_classification_structu_classification_tree_id_not_null NOT NULL",
        "classification_tree_id uuid",
    )
    result = await _diff(PG14, dst, 140022, 180004)
    assert result["result"] == "mismatch"
    assert "-    classification_tree_id uuid NOT NULL," in result["diff"]


@pytest.mark.asyncio
async def test_a_missing_function_is_reported_by_the_counts():
    # STOPS-8386: the dumps can match while an object is missing, for example
    # when it's filtered from the comparison. The counts still catch it.
    counts = {
        "src-uri": {"tables": 1, "functions": 3},
        "dst-uri": {"tables": 1, "functions": 2},
    }
    result = await _diff(PG14, PG14, 140022, 140022, counts=counts)
    assert result["result"] == "mismatch"
    assert result["counts_match"] is False
    assert result["object_counts"]["functions"] == {"src": 3, "dst": 2}
    assert result["object_counts"]["tables"] == {"src": 1, "dst": 1}


@pytest.mark.asyncio
async def test_matching_dumps_and_counts_match():
    result = await _diff(PG14, PG14, 140022, 140022)
    assert result["result"] == "match"
    assert result["counts_match"] is True


@pytest.mark.asyncio
async def test_the_destination_reprints_the_source_across_major_versions():
    # STOPS-8387: a PG14 view prints differently on PG18.
    src = "CREATE VIEW public.v AS\n SELECT t.id\n   FROM public.t;\n"
    dst = "CREATE VIEW public.v AS\n SELECT id\n   FROM public.t;\n"
    rerender = AsyncMock(side_effect=lambda s, d, schema, dump, log: dst)
    result = await _diff(src, dst, 140022, 180004, rerender=rerender)
    assert result["result"] == "match"
    rerender.assert_awaited_once()
    assert rerender.await_args.args[:4] == ("src-uri", "dst-uri", "public", src)


@pytest.mark.asyncio
async def test_the_same_version_is_reprinted_too():
    # Loading from the dump can change a definition's text on any version.
    src = "    CONSTRAINT c CHECK ((ANY ((ARRAY['a'::character varying])::text[])))\n"
    dst = "    CONSTRAINT c CHECK ((ANY (ARRAY[('a'::character varying)::text])))\n"
    rerender = AsyncMock(side_effect=lambda s, d, schema, dump, log: dst)
    result = await _diff(src, dst, 140022, 140019, rerender=rerender)
    assert result["result"] == "match"
    rerender.assert_awaited_once()


def test_quoted_and_unquoted_lowercase_names_are_the_same():
    # A PG14 source prints a function argument named json unquoted; a PG17+
    # destination quotes it, because json is a keyword there.
    from pgbelt.util.dump import _unquote_lowercase_names

    src = "CREATE FUNCTION public.f(json json, VARIADIC keys text[]) RETURNS json\n"
    dst = 'CREATE FUNCTION public.f("json" json, VARIADIC keys text[]) RETURNS json\n'
    assert _unquote_lowercase_names(src) == _unquote_lowercase_names(dst)


def test_mixed_case_quoted_names_stay_quoted():
    from pgbelt.util.dump import _unquote_lowercase_names

    text = 'CREATE TABLE public."UsersCapital" ("createdAt" int, "user" int);\n'
    assert _unquote_lowercase_names(text) == (
        'CREATE TABLE public."UsersCapital" ("createdAt" int, user int);\n'
    )


@pytest.mark.asyncio
async def test_a_keyword_argument_quoted_on_one_side_matches():
    src = "CREATE FUNCTION public.f(json json) RETURNS json\n"
    dst = 'CREATE FUNCTION public.f("json" json) RETURNS json\n'
    result = await _diff(src, dst, 140022, 180004)
    assert result["result"] == "match"
