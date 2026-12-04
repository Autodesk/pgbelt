"""Precheck output for a pglogical node pgbelt didn't create (STOPS-8378)."""

import json

from pgbelt.cmd.helpers import _build_json_output
from pgbelt.cmd.preflight import _foreign_node_lines

RED = "\x1b[31m"


def _node(**extra) -> dict:
    return {
        "name": "serv_res_id_1785",
        "interface_name": "serv_res_id_1785",
        "interface_dsn": "host=src.example dbname=app user=dms password=***",
        "interface_ok": True,
        "interface_error": None,
        "replication_sets": ["default", "default_insert_only", "ddl_sql"],
        "slots": [{"slot_name": "dms_slot", "plugin": "pglogical", "active": True}],
        "walsenders": [
            {
                "application_name": "dms-task",
                "usename": "dms",
                "state": "streaming",
                "client_addr": "10.0.0.5",
            }
        ],
        "uses_pglogical_role": False,
        **extra,
    }


class TestForeignNodeLines:
    def test_nothing_without_a_foreign_node(self):
        assert _foreign_node_lines({}) == ""
        assert _foreign_node_lines({"foreign_pglogical_node": None}) == ""

    def test_working_interface_is_noted_and_listed(self):
        out = _foreign_node_lines({"foreign_pglogical_node": _node()})
        assert RED not in out
        assert "Setup uses it instead of creating its own" in out
        assert "- interface: host=src.example dbname=app user=dms password=***" in out
        assert "- replication sets: default, default_insert_only, ddl_sql" in out
        assert "- slot dms_slot (pglogical, active)" in out
        assert "- walsender dms-task as dms from 10.0.0.5 (streaming)" in out

    def test_broken_interface_is_red_with_the_fix(self):
        out = _foreign_node_lines(
            {
                "foreign_pglogical_node": _node(
                    interface_dsn="dummy",
                    interface_ok=False,
                    interface_error='missing "=" after "dummy" in connection info string',
                    slots=[],
                    walsenders=[],
                )
            }
        )
        assert RED in out
        assert "pglogical node serv_res_id_1785, which pgbelt didn't create" in out
        assert "(dummy) doesn't work: missing" in out
        assert "Give the node a working interface" in out
        assert "SELECT pglogical.drop_node('serv_res_id_1785');" in out

    def test_shared_role_is_noted(self):
        out = _foreign_node_lines(
            {
                "pglogical_role": "pglogical",
                "foreign_pglogical_node": _node(uses_pglogical_role=True),
            }
        )
        assert "uses pgbelt's pglogical role pglogical" in out


class TestPrecheckJsonForeignNode:
    @staticmethod
    def _side(**extra) -> dict:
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

    def _json(self, **src_extra) -> dict:
        return json.loads(
            _build_json_output(
                command_name="precheck",
                dc="dc",
                db="d",
                results=[{"src": self._side(**src_extra), "dst": self._side()}],
                success=True,
                duration_ms=1,
            )
        )

    def test_no_node_is_ok(self):
        out = self._json(foreign_pglogical_node=None)
        assert out["src"]["foreign_pglogical_node"] is None
        assert out["src"]["pglogical_node_ok"] is True
        # Output from older pgbelt versions has no field at all.
        assert self._json()["dst"]["pglogical_node_ok"] is True

    def test_working_node_is_ok(self):
        out = self._json(foreign_pglogical_node=_node())
        node = out["src"]["foreign_pglogical_node"]
        assert node["name"] == "serv_res_id_1785"
        assert node["slots"][0]["slot_name"] == "dms_slot"
        assert node["walsenders"][0]["usename"] == "dms"
        assert out["src"]["pglogical_node_ok"] is True

    def test_broken_node_fails(self):
        out = self._json(
            foreign_pglogical_node=_node(
                interface_dsn="dummy", interface_ok=False, interface_error="bad"
            )
        )
        assert out["src"]["pglogical_node_ok"] is False
        assert out["src"]["foreign_pglogical_node"]["interface_error"] == "bad"
