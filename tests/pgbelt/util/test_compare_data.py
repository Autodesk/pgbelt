"""Tests for pgbelt.util.postgres.compare_data's handling of empty samples."""

import logging
import re
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest
from pgbelt.util.postgres import compare_100_random_rows
from pgbelt.util.postgres import compare_latest_100_rows

TABLE = 'public."t"'


class _FakePool:
    """Answers the queries compare_data runs, keyed on what they look like."""

    def __init__(self, rows, empty_below_pct=0.0, reltuples=1_000_000.0):
        self.rows = rows  # the table's rows, ordered by primary key
        # Samples under this percentage find no rows, like TABLESAMPLE SYSTEM
        # landing only on pages without live rows.
        self.empty_below_pct = empty_below_pct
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
            pct = float(
                re.search(r"TABLESAMPLE SYSTEM \(([0-9.e-]+)\)", query).group(1)
            )
            return [] if pct < self.empty_below_pct else self.rows[:100]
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


def _sample_pcts(pool):
    return [
        float(re.search(r"TABLESAMPLE SYSTEM \(([0-9.e-]+)\)", q).group(1))
        for q in pool.queries
        if "TABLESAMPLE" in q
    ]


@pytest.mark.asyncio
async def test_random_100_picks_random_rows_within_the_sample(one_table):
    src = _FakePool(_rows(5))
    dst = _FakePool(_rows(5))
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    sampled = [q for q in src.queries if "TABLESAMPLE" in q]
    assert len(sampled) == 1
    assert "ORDER BY random()" in sampled[0]


@pytest.mark.asyncio
async def test_empty_sample_on_a_table_with_rows_samples_more(one_table):
    # reltuples 1e6 gives a 0.01% sample. Samples under 1% find no rows.
    src = _FakePool(_rows(5), empty_below_pct=1.0)
    dst = _FakePool(_rows(5))
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    assert _sample_pcts(src) == pytest.approx([0.01, 0.1, 1.0])
    # Still sampled: no unsampled query on the source.
    assert not any(
        "ORDER BY" in q and "TABLESAMPLE" not in q and " IN (" not in q
        for q in src.queries
    )
    # The sampled rows were compared by primary key on the destination.
    assert any(" IN (1,2,3,4,5)" in q for q in dst.queries)


@pytest.mark.asyncio
async def test_empty_sample_still_finds_a_real_mismatch(one_table):
    src = _FakePool(_rows(5), empty_below_pct=1.0)
    dst = _FakePool(_rows(4))
    with pytest.raises(AssertionError, match="does not match"):
        await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_empty_tables_on_both_sides_pass(one_table):
    src = _FakePool([])
    dst = _FakePool([])
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    # 0.01% up to 100%, then it stops.
    assert _sample_pcts(src) == pytest.approx([0.01, 0.1, 1.0, 10.0, 100.0])


@pytest.mark.asyncio
async def test_empty_source_with_rows_on_the_destination_fails(one_table):
    src = _FakePool([])
    # The destination's own sample would also be empty; existence is checked.
    dst = _FakePool(_rows(3), empty_below_pct=101.0)
    with pytest.raises(AssertionError, match="0 rows in source but nonzero"):
        await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))


@pytest.mark.asyncio
async def test_full_sample_is_not_retried(one_table):
    # reltuples <= 0 samples 100%, so an empty result really is an empty table.
    src = _FakePool([], reltuples=0.0)
    dst = _FakePool([])
    await compare_100_random_rows(src, dst, [], "public", logging.getLogger("t"))
    assert _sample_pcts(src) == pytest.approx([100.0])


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
