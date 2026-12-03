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


class TestPrecheckJsonRoleStatus:
    """The precheck JSON keeps the pglogical role's status (STOPS-8376)."""

    @staticmethod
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
            "pglogical_role": "pgbelt",
            **extra,
        }

    def _json(self, status):
        import json

        from pgbelt.cmd.helpers import _build_json_output

        side = self._side(pglogical_role_status=status)
        return json.loads(
            _build_json_output(
                command_name="precheck",
                dc="dc",
                db="d",
                results=[{"src": side, "dst": self._side()}],
                success=True,
                duration_ms=1,
            )
        )

    def test_foreign_role_fails_pglogical_role_ok(self):
        out = self._json("foreign")
        assert out["src"]["pglogical_role_status"] == "foreign"
        assert out["src"]["pglogical_role_ok"] is False

    def test_each_status_is_kept(self):
        for status in ("absent", "pgbelt", "legacy"):
            out = self._json(status)
            assert out["src"]["pglogical_role_status"] == status
            assert out["src"]["pglogical_role_ok"] is True
