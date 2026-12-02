"""Tests for the human-readable precheck output in pgbelt.cmd.preflight."""
from pgbelt.cmd.preflight import _pglogical_role_lines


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
