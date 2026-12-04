"""Tests for the human-readable precheck tables in pgbelt.cmd.preflight."""

from pgbelt.cmd.preflight import _compared_extension_names
from pgbelt.cmd.preflight import _extension_names
from pgbelt.cmd.preflight import _extensions_table
from pgbelt.cmd.preflight import _pglogical_version_cell


def _ext(name, installed=None, available=None):
    return {"extname": name, "extversion": installed, "default_version": available}


class TestPglogicalVersionCell:
    def test_matching_versions_are_green(self):
        assert _pglogical_version_cell([_ext("pglogical", "2.4.8", "2.4.8")]) == (
            "2.4.8",
            "green",
        )

    def test_mismatch_is_red_and_shows_both_versions(self):
        text, color = _pglogical_version_cell([_ext("pglogical", "2.4.5", "2.4.8")])
        assert color == "red"
        assert "2.4.5" in text and "2.4.8" in text

    def test_not_installed_is_green(self):
        assert _pglogical_version_cell([_ext("uuid-ossp", "1.1", "1.1")]) == (
            "not installed",
            "green",
        )

    def test_unknown_versions_are_yellow(self):
        assert _pglogical_version_cell(["pglogical"]) == ("not installed", "green")
        assert _pglogical_version_cell([_ext("pglogical")])[1] == "yellow"


class TestExtensionComparisons:
    def test_names_ignore_versions(self):
        src = [_ext("pglogical", "2.4.5", "2.4.8"), _ext("uuid-ossp", "1.1", "1.1")]
        dst = [_ext("pglogical", "2.4.8", "2.4.8"), _ext("uuid-ossp", "1.1", "1.1")]
        assert _extension_names(src) == _extension_names(dst)

    def test_extensions_table_matches_on_name(self):
        src = [_ext("pglogical", "2.4.5", "2.4.8"), _ext("postgis", "3.4", "3.4")]
        dst = [_ext("pglogical", "2.4.8", "2.4.8")]
        rows = _extensions_table(src, dst)
        # Header, then one row per source extension: name, is in destination.
        assert "True" in rows[1][1]
        assert "False" in rows[2][1]

    def test_extensions_pgbelt_creates_are_noted_not_flagged(self):
        src = [_ext("pglogical", "2.4.8", "2.4.8"), _ext("dblink", "1.2", "1.2")]
        rows = _extensions_table(src, [])
        for row in rows[1:]:
            assert "pgbelt creates it" in row[1]
            assert "\x1b[32m" in row[1]  # green

    def test_compared_names_leave_out_extensions_pgbelt_creates(self):
        src = [_ext("pglogical"), _ext("dblink"), _ext("uuid-ossp")]
        assert _compared_extension_names(src) == {"uuid-ossp"}
        assert _compared_extension_names(src) == _compared_extension_names(
            [_ext("uuid-ossp")]
        )
