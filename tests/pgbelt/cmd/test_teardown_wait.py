"""STOPS-8392: teardown's wait can be shortened for tests."""

import pytest
from pgbelt.cmd.teardown import DEFAULT_TEARDOWN_WAIT_SECONDS
from pgbelt.cmd.teardown import teardown_wait_seconds


def test_default_is_15_seconds(monkeypatch):
    monkeypatch.delenv("PGBELT_TEARDOWN_WAIT_SECONDS", raising=False)
    assert teardown_wait_seconds() == DEFAULT_TEARDOWN_WAIT_SECONDS == 15.0


@pytest.mark.parametrize("raw,expected", [("0", 0.0), ("2.5", 2.5), ("30", 30.0)])
def test_override(monkeypatch, raw, expected):
    monkeypatch.setenv("PGBELT_TEARDOWN_WAIT_SECONDS", raw)
    assert teardown_wait_seconds() == expected


@pytest.mark.parametrize("raw", ["", "soon", "-1"])
def test_invalid_values_keep_the_default(monkeypatch, raw):
    monkeypatch.setenv("PGBELT_TEARDOWN_WAIT_SECONDS", raw)
    assert teardown_wait_seconds() == DEFAULT_TEARDOWN_WAIT_SECONDS
