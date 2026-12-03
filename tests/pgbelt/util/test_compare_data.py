"""Tests for pgbelt.util.postgres.compare_data's handling of empty samples."""

import logging
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest
from pgbelt.util.postgres import compare_100_random_rows
from pgbelt.util.postgres import compare_latest_100_rows

TABLE = 'public."t"'


class _FakePool:
    """Answers the queries compare_data runs, keyed on what they look like."""

    def __init__(self, rows, sample_rows=None, reltuples=1_000_000.0):
        self.rows = rows  # the table's rows, ordered by primary key
        self.sample_rows = rows if sample_rows is None else sample_rows
        self.reltuples = reltuples
        self.queries = []

    async def fetchval(self, query, *args):
        self.queries.append(query)
        if "extra_float_digits" in query:
            return "1"
        if "reltuples" in query:
            return self.reltuples
        if "EXISTS" in query:
            return bool(self.rows)
        raise AssertionError(f"unexpected fetchval: {query}")

    async def execute(self, query, *args):
        self.queries.append(query)

    async def fetch(self, query, *args):
        self.queries.append(query)
        if "TABLESAMPLE" in query:
            return self.sample_rows[:100]
        if " IN (" in query:
            ids = {int(i) for i in query.split(" IN (")[1].split(")")[0].split(",")}
            return [r for r in self.rows if r["id"] in ids]
        return self.rows[:100]


def _rows(n):
    return [{"id": i, "v": f"row{i}"} for i in range(1, n + 1)]


@pytest.fixture
def one_table():
    pkeys_raw = [("t", None, None, "id")]
    with patch(
        "pgbelt.util.postgres.analyze_table_pkeys",
        new=AsyncMock(return_value=(["t"], [], pkeys_raw)),
    ):
        yield


@pytest.mark.asyncio
async def test_empty_sample_on_a_table_with_rows_compares_first_rows(one_table):
    # The source's sample found no rows, but the table has some.
    src = _FakePool(_rows(5), sample_rows=[])
    dst = _FakePool(_rows(5))
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    assert any(
        q.startswith(f"SELECT * FROM {TABLE} ORDER BY") and "TABLESAMPLE" not in q
        for q in src.queries
    )
    # Compared by primary key on the destination.
    assert any(" IN (1,2,3,4,5)" in q for q in dst.queries)


@pytest.mark.asyncio
async def test_empty_sample_still_finds_a_real_mismatch(one_table):
    src = _FakePool(_rows(5), sample_rows=[])
    dst = _FakePool(_rows(4))
    with pytest.raises(AssertionError, match="does not match"):
        await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_empty_tables_on_both_sides_pass(one_table):
    src = _FakePool([])
    dst = _FakePool([])
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_empty_source_with_rows_on_the_destination_fails(one_table):
    src = _FakePool([])
    # The destination's own sample would also be empty; existence is checked.
    dst = _FakePool(_rows(3), sample_rows=[])
    with pytest.raises(AssertionError, match="0 rows in source but nonzero"):
        await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_full_sample_is_not_retried(one_table):
    # reltuples <= 0 samples 100%, so an empty result really is an empty table.
    src = _FakePool([], reltuples=0.0)
    dst = _FakePool([])
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    assert not any("TABLESAMPLE" not in q and "ORDER BY" in q for q in src.queries)


@pytest.mark.asyncio
async def test_latest_100_unchanged_for_an_empty_source(one_table):
    src = _FakePool([])
    dst = _FakePool(_rows(2))
    with pytest.raises(AssertionError, match="0 rows in source but nonzero"):
        await compare_latest_100_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_a_row_that_differs_is_reported(one_table):
    src = _FakePool(_rows(3))
    dst_rows = _rows(3)
    dst_rows[1] = {"id": 2, "v": "changed"}
    dst = _FakePool(dst_rows)
    with pytest.raises(AssertionError, match="Row match failure"):
        await compare_latest_100_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_numeric_nan_on_both_sides_matches(one_table):
    # Decimal('NaN') != Decimal('NaN'), so NaNs are compared as None (#571).
    src = _FakePool([{"id": 1, "n": Decimal("NaN")}])
    dst = _FakePool([{"id": 1, "n": Decimal("NaN")}])
    await compare_latest_100_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_numeric_nan_against_a_number_is_reported(one_table):
    src = _FakePool([{"id": 1, "n": Decimal("NaN")}])
    dst = _FakePool([{"id": 1, "n": Decimal("1.5")}])
    with pytest.raises(AssertionError, match="Row match failure"):
        await compare_latest_100_rows(src, dst, [], "public", logging.getLogger("t"))
