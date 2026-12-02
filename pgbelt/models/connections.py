from __future__ import annotations


from pydantic import BaseModel

from pgbelt.models.base import CommandResult


class ConnectionGroup(BaseModel):
    """Connections from one user with one application_name."""

    user: str
    application_name: str = ""
    count: int


class ConnectionsSide(BaseModel):
    """Connection summary for one side of a database pair.

    Leaves out rdsadmin, postgres, pgbelt's root user and the check's own
    session. ``by_user_and_application`` is empty in output from older pgbelt
    versions.
    """

    total_connections: int
    by_user: dict[str, int] = {}
    by_user_and_application: list[ConnectionGroup] = []


class ConnectionsRow(BaseModel):
    """Connection info for a single database pair."""

    db: str
    source: ConnectionsSide
    destination: ConnectionsSide


class ConnectionsResult(CommandResult):
    """JSON output for ``belt connections``."""

    command: str = "connections"
    exclude_users: list[str] = []
    exclude_patterns: list[str] = []
    results: list[ConnectionsRow] = []
