from __future__ import annotations

from typing import Literal
from typing import Optional

from pydantic import BaseModel
from pydantic import computed_field

from pgbelt.models.base import CommandResult

# Extensions pgbelt creates on both sides itself, when it needs them and only
# if they're missing: Setup creates pglogical, check-connectivity creates
# dblink. Precheck leaves them out when it compares the two sides'
# extensions, so a source that already has pglogical (for example from AWS
# DMS's pglogical CDC) matches a destination that doesn't have it yet.
PGBELT_EXTENSIONS = frozenset({"pglogical", "dblink"})


class RoleInfo(BaseModel):
    """Role/user details from pg_roles."""

    rolname: str
    rolcanlogin: bool
    rolcreaterole: bool
    rolinherit: bool
    rolsuper: bool
    memberof: list[str] = []
    can_create: Optional[bool] = None


class RelationInfo(BaseModel):
    """A table or sequence discovered in the schema."""

    name: str
    schema_name: str
    owner: str
    object_type: str

    @computed_field
    @property
    def can_replicate(self) -> bool:
        """True when schema and owner match the targeted migration config."""
        return True  # Actual check requires runtime context; populated by caller.


class TableReplicationInfo(BaseModel):
    """Table with replication-method classification (source side only).

    Tables that belong to an extension (``extension`` is set, for example
    ``postgis`` for ``spatial_ref_sys``) are always ``dump_and_load``,
    whatever their schema or owner: the extension creates them on both sides
    and ``sync-tables`` copies their rows. They're ``unavailable`` only when
    the root user can't read them on the source or write them on the
    destination, or they're missing from the destination; ``note`` says why.
    """

    name: str
    schema_name: str
    owner: str
    has_primary_key: bool
    replication_method: str  # "pglogical" | "dump_and_load" | "unavailable"
    extension: Optional[str] = None
    note: Optional[str] = None


class ExtensionInfo(BaseModel):
    """Installed Postgres extension.

    ``extversion`` is the installed version and ``default_version`` the
    version of the extension's files on the server. Both are None in output
    from older pgbelt versions.
    """

    extname: str
    extversion: Optional[str] = None
    default_version: Optional[str] = None
    in_other_side: Optional[bool] = None

    @computed_field
    @property
    def created_by_pgbelt(self) -> bool:
        """Whether pgbelt creates this extension itself (PGBELT_EXTENSIONS).

        It doesn't need to be on the other side before Setup.
        """
        return self.extname in PGBELT_EXTENSIONS


class InvalidIndexInfo(BaseModel):
    """An index PostgreSQL marks invalid (pg_index.indisvalid false).

    ``index`` and ``table`` are qualified and quoted; ``definition`` is
    pg_get_indexdef's (STOPS-8388).
    """

    name: str
    index: str
    table: str
    definition: str


class KeywordArgumentInfo(BaseModel):
    """A source function argument named after a keyword the target has.

    ``function`` is the function's signature (``oid::regprocedure``),
    ``argument`` the argument's name (STOPS-8386).
    """

    function: str
    argument: str


class RoleDependencyInfo(BaseModel):
    """An object that depends on a role, from pg_shdepend.

    ``object`` is pg_describe_object's description, for example "default
    privileges on new relations belonging to role owner in schema public".
    ``deptype`` is pg_shdepend's (``a`` for a privilege, ``o`` for ownership).
    ``fix`` is a statement that removes the dependency, where there's a simple
    one.
    """

    object: str
    deptype: str
    fix: Optional[str] = None


class ReplicationSlotInfo(BaseModel):
    """A replication slot in the database that isn't pgbelt's (STOPS-8378)."""

    slot_name: str
    plugin: Optional[str] = None
    active: bool = False


class WalsenderInfo(BaseModel):
    """An active walsender for the database that isn't pgbelt's (STOPS-8378)."""

    application_name: str = ""
    usename: Optional[str] = None
    state: Optional[str] = None
    client_addr: Optional[str] = None


class ForeignPglogicalNodeInfo(BaseModel):
    """The database's pglogical node, made by another tool (STOPS-8378).

    pglogical allows one node per database, so Setup uses this node instead of
    creating its own, but only if ``interface_ok``: pglogical connects to the
    database with the node's interface connection string to copy and re-sync
    tables. ``interface_dsn`` has its password replaced by ``***``.
    ``uses_pglogical_role`` is true when the node, or a replication
    connection that isn't pgbelt's, uses pgbelt's pglogical role; teardown
    then leaves the role alone.
    """

    name: str
    interface_name: Optional[str] = None
    interface_dsn: Optional[str] = None
    interface_ok: bool
    interface_error: Optional[str] = None
    replication_sets: list[str] = []
    slots: list[ReplicationSlotInfo] = []
    walsenders: list[WalsenderInfo] = []
    uses_pglogical_role: bool = False


class PrecheckSide(BaseModel):
    """Precheck data for one side (source or destination) of a migration pair."""

    db: str
    schema_name: str
    server_version: str
    max_replication_slots: str
    max_worker_processes: str
    max_wal_senders: str
    shared_preload_libraries: list[str] = []
    rds_logical_replication: str
    root_user: RoleInfo
    owner_user: RoleInfo
    tables: list[TableReplicationInfo] = []
    sequences: list[RelationInfo] = []
    extensions: list[ExtensionInfo] = []
    # Managed plan count per status from apg_plan_mgmt.dba_plans, when Aurora
    # query plan management is installed. None otherwise.
    qpm_plan_counts: Optional[dict[str, int]] = None
    # pgbelt's pglogical role: the config's pglogical_user. A role named
    # pglogical that pgbelt didn't create isn't touched.
    pglogical_role: Optional[str] = None
    # Whether that role exists and who created it: absent, pgbelt (has the
    # comment Setup puts on the role it creates), legacy (no comment but named
    # pglogical, accepted as older pgbelt versions did) or foreign (no
    # comment, any other name: someone else's role, which Setup refuses to
    # use). None in output from older pgbelt versions.
    pglogical_role_status: Optional[
        Literal["absent", "pgbelt", "legacy", "foreign"]
    ] = None
    # Objects that depend on pgbelt's pglogical role and that its cleanup
    # doesn't remove, so DROP ROLE would fail. See pglogical_role_ok.
    pglogical_role_dependencies: list[RoleDependencyInfo] = []
    # Dependencies on the pglogical role in other databases of the cluster.
    # Only counted: they can belong to another migration.
    pglogical_role_dependencies_in_other_databases: int = 0
    # Source functions with an argument named after a keyword only the
    # destination has: CREATE FUNCTION wouldn't load there as pg_dump prints
    # it. pgbelt quotes these names when it dumps the schema (STOPS-8393);
    # keyword_arguments_ok says whether there are any (STOPS-8386).
    keyword_argument_names: list[KeywordArgumentInfo] = []
    # Indexes PostgreSQL marks invalid: pg_dump leaves them out. See
    # indexes_ok (STOPS-8388).
    invalid_indexes: list[InvalidIndexInfo] = []
    # A pglogical node pgbelt didn't create, None if there's none. See
    # pglogical_node_ok (STOPS-8378).
    foreign_pglogical_node: Optional[ForeignPglogicalNodeInfo] = None

    @computed_field
    @property
    def pglogical_node_ok(self) -> bool:
        """Whether Setup can use this database's pglogical node (STOPS-8378).

        True if there's no node, it's pgbelt's, or another tool's node has a
        working interface connection string.
        """
        node = self.foreign_pglogical_node
        return node is None or node.interface_ok

    @computed_field
    @property
    def indexes_ok(self) -> bool:
        """Whether no index is invalid (STOPS-8388)."""
        return not self.invalid_indexes

    @computed_field
    @property
    def keyword_arguments_ok(self) -> bool:
        """Whether every function would load on the destination (STOPS-8386)."""
        return not self.keyword_argument_names

    @computed_field
    @property
    def root_ok(self) -> bool:
        return (
            self.root_user.rolcanlogin
            and self.root_user.rolcreaterole
            and self.root_user.rolinherit
            and ("rds_superuser" in self.root_user.memberof or self.root_user.rolsuper)
        )

    @computed_field
    @property
    def pglogical_role_ok(self) -> bool:
        """Whether pgbelt can use its pglogical role here and drop it later.

        False if a role with the configured name exists that pgbelt didn't
        create (Setup refuses to use it), or if objects depend on the role:
        Setup's cleanup and teardown revoke the role's privileges on tables
        and sequences, then drop the role, which fails if anything else
        depends on it, for example default privileges granted to it with
        ALTER DEFAULT PRIVILEGES.
        """
        return (
            self.pglogical_role_status != "foreign"
            and not self.pglogical_role_dependencies
        )

    @computed_field
    @property
    def shared_preload_ok(self) -> bool:
        return (
            "pglogical" in self.shared_preload_libraries
            and "pg_stat_statements" in self.shared_preload_libraries
        )

    @computed_field
    @property
    def pglogical_version_ok(self) -> Optional[bool]:
        """Whether the installed pglogical extension matches the server's files.

        When they differ, pglogical's manager runs ``ALTER EXTENSION pglogical
        UPDATE`` at startup. Where that fails (on Aurora: ``must be owner of
        extension pglogical``), the manager exits and restarts every few
        minutes, so this database can't run pglogical subscriptions: back
        replication on a source, forward replication on a destination.

        True when the versions match, or pglogical isn't installed (Setup
        creates it at the default version). None when the versions aren't
        known, for example in output from older pgbelt versions.
        """
        ext = next((e for e in self.extensions if e.extname == "pglogical"), None)
        if ext is None:
            return True
        if ext.extversion is None or ext.default_version is None:
            return None
        return ext.extversion == ext.default_version


class PrecheckResult(CommandResult):
    """JSON output for ``belt precheck``."""

    command: str = "precheck"
    src: Optional[PrecheckSide] = None
    dst: Optional[PrecheckSide] = None

    @computed_field
    @property
    def extensions_match(self) -> Optional[bool]:
        """Whether both sides have the same extensions.

        Leaves out PGBELT_EXTENSIONS, which pgbelt creates itself where
        they're missing.
        """
        if self.src is None or self.dst is None:
            return None
        src_names = {e.extname for e in self.src.extensions} - PGBELT_EXTENSIONS
        dst_names = {e.extname for e in self.dst.extensions} - PGBELT_EXTENSIONS
        return src_names == dst_names
