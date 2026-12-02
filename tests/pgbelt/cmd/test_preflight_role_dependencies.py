"""Tests for the human-readable precheck output in pgbelt.cmd.preflight."""
from pgbelt.cmd.preflight import _pglogical_role_lines
from pgbelt.cmd.preflight import _pglogical_role_ok


class TestPglogicalRoleLines:
    def test_nothing_when_no_dependencies(self):
        assert _pglogical_role_lines({"pglogical_role_dependencies": []}) == ""
        assert _pglogical_role_lines({}) == ""

    def test_lists_each_dependency_with_its_fix(self):
        out = _pglogical_role_lines(
            {
                "pglogical_role_dependencies": [
                    {
                        "object": "default privileges on new relations belonging "
                        "to role owner in schema public",
                        "deptype": "a",
                        "fix": "ALTER DEFAULT PRIVILEGES FOR ROLE owner IN SCHEMA "
                        "public REVOKE ALL ON TABLES FROM pglogical;",
                    },
                    {"object": "function public.f()", "deptype": "o", "fix": None},
                ]
            }
        )
        assert "DROP ROLE pglogical" in out
        assert "- default privileges on new relations" in out
        assert "fix: ALTER DEFAULT PRIVILEGES FOR ROLE owner" in out
        assert "- function public.f()" in out
        assert out.count("fix:") == 1

    def test_foreign_role_is_flagged(self):
        side = {"pglogical_role": "pgbelt", "pglogical_role_status": "foreign"}
        out = _pglogical_role_lines(side)
        assert "Role pgbelt already exists and wasn't created by pgbelt" in out
        assert "\x1b[31m" in out
        assert _pglogical_role_ok(side) is False

    def test_legacy_role_is_noted_but_ok(self):
        side = {"pglogical_role": "pglogical", "pglogical_role_status": "legacy"}
        out = _pglogical_role_lines(side)
        assert "legacy support" in out
        assert "\x1b[31m" not in out
        assert _pglogical_role_ok(side) is True

    def test_own_or_absent_role_prints_nothing(self):
        for status in ("pgbelt", "absent", None):
            side = {"pglogical_role": "pgbelt", "pglogical_role_status": status}
            assert _pglogical_role_lines(side) == ""
            assert _pglogical_role_ok(side) is True
