"""Source database connectors.

Supports Oracle (cx_Oracle/oracledb), PostgreSQL (psycopg2), and a SQLite
reference connector used for local development and testing.  The Oracle and
Postgres connectors lazily import their drivers so they can be skipped in
environments where they aren't installed.
"""
from __future__ import annotations

import abc
import logging
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

log = logging.getLogger(__name__)


# ----------------------------------------------------------------------------
# Dataclasses for the schema graph
# ----------------------------------------------------------------------------
@dataclass
class Column:
    name: str
    data_type: str
    nullable: bool = True
    char_length: Optional[int] = None
    numeric_precision: Optional[int] = None
    numeric_scale: Optional[int] = None
    default: Optional[str] = None
    ordinal: int = 0


@dataclass
class ForeignKey:
    name: str
    columns: List[str]
    ref_schema: str
    ref_table: str
    ref_columns: List[str]


@dataclass
class Table:
    schema: str
    name: str
    kind: str = "TABLE"  # TABLE | VIEW | MATERIALIZED_VIEW
    row_count: int = 0
    columns: List[Column] = field(default_factory=list)
    primary_key: List[str] = field(default_factory=list)
    unique_keys: List[List[str]] = field(default_factory=list)
    foreign_keys: List[ForeignKey] = field(default_factory=list)
    check_constraints: List[str] = field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.schema}.{self.name}"


# ----------------------------------------------------------------------------
# Connector interface
# ----------------------------------------------------------------------------
class BaseConnector(abc.ABC):
    """Minimal abstract connector interface used by the discovery engine."""

    dialect: str = "generic"

    def __init__(self, name: str, **conn_kwargs: Any) -> None:
        self.name = name
        self.conn_kwargs = conn_kwargs

    # Context manager ---------------------------------------------------------
    def __enter__(self) -> "BaseConnector":
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    @abc.abstractmethod
    def connect(self) -> None: ...

    @abc.abstractmethod
    def close(self) -> None: ...

    @abc.abstractmethod
    def list_schemas(self) -> List[str]: ...

    @abc.abstractmethod
    def list_tables(self, schema: str) -> List[Table]: ...

    @abc.abstractmethod
    def describe_table(self, table: Table) -> Table: ...

    @abc.abstractmethod
    def fetch(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Tuple[Any, ...]]: ...

    @abc.abstractmethod
    def column_names(self, sql: str) -> List[str]: ...

    # Utility -----------------------------------------------------------------
    def quote(self, identifier: str) -> str:
        return f'"{identifier}"'

    def quote_table(self, schema: str, table: str) -> str:
        return f"{self.quote(schema)}.{self.quote(table)}"


# ----------------------------------------------------------------------------
# SQLite reference connector (used for local dev + tests)
# ----------------------------------------------------------------------------
class SQLiteConnector(BaseConnector):
    dialect = "sqlite"

    def connect(self) -> None:
        path = self.conn_kwargs.get("database") or self.conn_kwargs.get("path") or ":memory:"
        self._conn = sqlite3.connect(path)
        self._conn.row_factory = sqlite3.Row

    def close(self) -> None:
        if getattr(self, "_conn", None):
            self._conn.close()
            self._conn = None

    def list_schemas(self) -> List[str]:
        return ["main"]

    def list_tables(self, schema: str) -> List[Table]:
        cur = self._conn.execute(
            "SELECT name, type FROM sqlite_master WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%'"
        )
        rows = cur.fetchall()
        tables: List[Table] = []
        for r in rows:
            kind = "VIEW" if r["type"] == "view" else "TABLE"
            tables.append(Table(schema=schema, name=r["name"], kind=kind))
        return tables

    def describe_table(self, table: Table) -> Table:
        # Columns
        cur = self._conn.execute(f"PRAGMA table_info({self.quote(table.name)})")
        pk_cols: List[Tuple[int, str]] = []
        for i, row in enumerate(cur.fetchall()):
            col = Column(
                name=row["name"],
                data_type=row["type"] or "TEXT",
                nullable=not bool(row["notnull"]),
                default=row["dflt_value"],
                ordinal=i,
            )
            table.columns.append(col)
            if row["pk"]:
                pk_cols.append((row["pk"], row["name"]))
        table.primary_key = [c[1] for c in sorted(pk_cols)]

        # Foreign keys
        cur = self._conn.execute(f"PRAGMA foreign_key_list({self.quote(table.name)})")
        fk_map: Dict[int, ForeignKey] = {}
        for row in cur.fetchall():
            fid = row["id"]
            if fid not in fk_map:
                fk_map[fid] = ForeignKey(
                    name=f"fk_{table.name}_{fid}",
                    columns=[],
                    ref_schema=table.schema,
                    ref_table=row["table"],
                    ref_columns=[],
                )
            fk_map[fid].columns.append(row["from"])
            fk_map[fid].ref_columns.append(row["to"])
        table.foreign_keys = list(fk_map.values())

        # Unique indexes
        cur = self._conn.execute(f"PRAGMA index_list({self.quote(table.name)})")
        for idx in cur.fetchall():
            if idx["unique"]:
                info = self._conn.execute(
                    f"PRAGMA index_info({self.quote(idx['name'])})"
                ).fetchall()
                cols = [i["name"] for i in info]
                if cols and cols != table.primary_key:
                    table.unique_keys.append(cols)

        # Row count
        try:
            table.row_count = self._conn.execute(
                f"SELECT COUNT(*) FROM {self.quote(table.name)}"
            ).fetchone()[0]
        except Exception as exc:
            log.warning("row_count failed for %s: %s", table.fqn, exc)
        return table

    def fetch(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Tuple[Any, ...]]:
        cur = self._conn.execute(sql, params or [])
        return cur.fetchall()

    def column_names(self, sql: str) -> List[str]:
        cur = self._conn.execute(f"SELECT * FROM ({sql}) LIMIT 0")
        return [d[0] for d in cur.description]


# ----------------------------------------------------------------------------
# PostgreSQL connector
# ----------------------------------------------------------------------------
class PostgresConnector(BaseConnector):
    dialect = "postgres"

    def connect(self) -> None:
        import psycopg2  # type: ignore
        import psycopg2.extras  # type: ignore

        dsn = self.conn_kwargs.get("dsn")
        self._conn = psycopg2.connect(dsn) if dsn else psycopg2.connect(**self.conn_kwargs)
        self._conn.set_session(readonly=True, autocommit=True)

    def close(self) -> None:
        if getattr(self, "_conn", None):
            self._conn.close()
            self._conn = None

    def list_schemas(self) -> List[str]:
        sql = (
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name NOT IN ('pg_catalog','information_schema','pg_toast') "
            "AND schema_name NOT LIKE 'pg_%'"
        )
        return [r[0] for r in self.fetch(sql)]

    def list_tables(self, schema: str) -> List[Table]:
        sql = (
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = %s"
        )
        result = []
        for name, ttype in self.fetch(sql, [schema]):
            kind = "VIEW" if ttype == "VIEW" else "TABLE"
            result.append(Table(schema=schema, name=name, kind=kind))
        return result

    def describe_table(self, table: Table) -> Table:
        col_sql = (
            "SELECT column_name, data_type, is_nullable, character_maximum_length, "
            "numeric_precision, numeric_scale, column_default, ordinal_position "
            "FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
            "ORDER BY ordinal_position"
        )
        for row in self.fetch(col_sql, [table.schema, table.name]):
            table.columns.append(
                Column(
                    name=row[0],
                    data_type=row[1],
                    nullable=(row[2] == "YES"),
                    char_length=row[3],
                    numeric_precision=row[4],
                    numeric_scale=row[5],
                    default=row[6],
                    ordinal=row[7],
                )
            )

        # PK
        pk_sql = (
            "SELECT kcu.column_name "
            "FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu USING (constraint_name, constraint_schema) "
            "WHERE tc.constraint_type='PRIMARY KEY' AND tc.table_schema=%s AND tc.table_name=%s "
            "ORDER BY kcu.ordinal_position"
        )
        table.primary_key = [r[0] for r in self.fetch(pk_sql, [table.schema, table.name])]

        # FKs
        fk_sql = (
            "SELECT tc.constraint_name, kcu.column_name, ccu.table_schema, ccu.table_name, ccu.column_name "
            "FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu USING (constraint_name, constraint_schema) "
            "JOIN information_schema.constraint_column_usage ccu USING (constraint_name, constraint_schema) "
            "WHERE tc.constraint_type='FOREIGN KEY' AND tc.table_schema=%s AND tc.table_name=%s"
        )
        fk_map: Dict[str, ForeignKey] = {}
        for cname, col, ref_schema, ref_table, ref_col in self.fetch(
            fk_sql, [table.schema, table.name]
        ):
            if cname not in fk_map:
                fk_map[cname] = ForeignKey(
                    name=cname, columns=[], ref_schema=ref_schema, ref_table=ref_table, ref_columns=[]
                )
            fk_map[cname].columns.append(col)
            fk_map[cname].ref_columns.append(ref_col)
        table.foreign_keys = list(fk_map.values())

        # Row count (estimated from pg_class for speed)
        try:
            cnt = self.fetch(
                "SELECT reltuples::BIGINT FROM pg_class WHERE oid = %s::regclass",
                [f"{table.schema}.{table.name}"],
            )
            table.row_count = int(cnt[0][0]) if cnt else 0
        except Exception:
            table.row_count = 0
        return table

    def fetch(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Tuple[Any, ...]]:
        with self._conn.cursor() as cur:
            cur.execute(sql, params or [])
            try:
                return cur.fetchall()
            except Exception:
                return []

    def column_names(self, sql: str) -> List[str]:
        with self._conn.cursor() as cur:
            cur.execute(f"SELECT * FROM ({sql}) sub LIMIT 0")
            return [d[0] for d in cur.description]

    def quote(self, identifier: str) -> str:
        return f'"{identifier}"'


# ----------------------------------------------------------------------------
# Oracle connector (lazy driver import)
# ----------------------------------------------------------------------------
class OracleConnector(BaseConnector):
    dialect = "oracle"

    def connect(self) -> None:
        try:
            import oracledb  # type: ignore

            self._driver = oracledb
        except ImportError:
            import cx_Oracle as oracledb  # type: ignore

            self._driver = oracledb
        dsn = self._driver.makedsn(
            self.conn_kwargs["host"],
            self.conn_kwargs.get("port", 1521),
            service_name=self.conn_kwargs["service_name"],
        )
        pool_min = self.conn_kwargs.get("pool_min", 2)
        pool_max = self.conn_kwargs.get("pool_max", 10)
        self._pool = self._driver.SessionPool(
            user=self.conn_kwargs["user"],
            password=self.conn_kwargs["password"],
            dsn=dsn,
            min=pool_min,
            max=pool_max,
            increment=1,
            threaded=True,
        )
        self._conn = self._pool.acquire()

    def close(self) -> None:
        if getattr(self, "_conn", None):
            self._pool.release(self._conn)
            self._pool.close()
            self._conn = None

    def list_schemas(self) -> List[str]:
        sql = "SELECT username FROM all_users WHERE oracle_maintained = 'N'"
        return [r[0] for r in self.fetch(sql)]

    def list_tables(self, schema: str) -> List[Table]:
        sql = (
            "SELECT object_name, object_type FROM all_objects "
            "WHERE owner = :1 AND object_type IN ('TABLE','VIEW','MATERIALIZED VIEW')"
        )
        result = []
        for name, otype in self.fetch(sql, [schema]):
            kind = {"TABLE": "TABLE", "VIEW": "VIEW", "MATERIALIZED VIEW": "MATERIALIZED_VIEW"}[otype]
            result.append(Table(schema=schema, name=name, kind=kind))
        return result

    def describe_table(self, table: Table) -> Table:
        col_sql = (
            "SELECT column_name, data_type, nullable, data_length, data_precision, data_scale, data_default, column_id "
            "FROM all_tab_columns WHERE owner=:1 AND table_name=:2 ORDER BY column_id"
        )
        for row in self.fetch(col_sql, [table.schema, table.name]):
            table.columns.append(
                Column(
                    name=row[0],
                    data_type=row[1],
                    nullable=(row[2] == "Y"),
                    char_length=row[3],
                    numeric_precision=row[4],
                    numeric_scale=row[5],
                    default=str(row[6]) if row[6] is not None else None,
                    ordinal=row[7],
                )
            )
        pk_sql = (
            "SELECT cols.column_name FROM all_constraints cons "
            "JOIN all_cons_columns cols ON cons.constraint_name = cols.constraint_name "
            "WHERE cons.constraint_type='P' AND cons.owner=:1 AND cons.table_name=:2 ORDER BY cols.position"
        )
        table.primary_key = [r[0] for r in self.fetch(pk_sql, [table.schema, table.name])]

        fk_sql = (
            "SELECT cons.constraint_name, cols.column_name, r_cons.owner, r_cons.table_name, r_cols.column_name "
            "FROM all_constraints cons "
            "JOIN all_cons_columns cols ON cons.constraint_name = cols.constraint_name "
            "JOIN all_constraints r_cons ON cons.r_constraint_name = r_cons.constraint_name "
            "JOIN all_cons_columns r_cols ON r_cons.constraint_name = r_cols.constraint_name "
            "AND cols.position = r_cols.position "
            "WHERE cons.constraint_type='R' AND cons.owner=:1 AND cons.table_name=:2"
        )
        fk_map: Dict[str, ForeignKey] = {}
        for cname, col, rowner, rtable, rcol in self.fetch(fk_sql, [table.schema, table.name]):
            if cname not in fk_map:
                fk_map[cname] = ForeignKey(
                    name=cname, columns=[], ref_schema=rowner, ref_table=rtable, ref_columns=[]
                )
            fk_map[cname].columns.append(col)
            fk_map[cname].ref_columns.append(rcol)
        table.foreign_keys = list(fk_map.values())

        # Row count via num_rows (estimated from stats)
        try:
            cnt = self.fetch(
                "SELECT num_rows FROM all_tables WHERE owner=:1 AND table_name=:2",
                [table.schema, table.name],
            )
            table.row_count = int(cnt[0][0]) if cnt and cnt[0][0] is not None else 0
        except Exception:
            table.row_count = 0
        return table

    def fetch(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Tuple[Any, ...]]:
        cur = self._conn.cursor()
        try:
            cur.execute(sql, params or [])
            return cur.fetchall()
        finally:
            cur.close()

    def column_names(self, sql: str) -> List[str]:
        cur = self._conn.cursor()
        try:
            cur.execute(f"SELECT * FROM ({sql}) WHERE ROWNUM = 0")
            return [d[0] for d in cur.description]
        finally:
            cur.close()


# ----------------------------------------------------------------------------
# Factory
# ----------------------------------------------------------------------------
_REGISTRY = {
    "sqlite": SQLiteConnector,
    "postgres": PostgresConnector,
    "postgresql": PostgresConnector,
    "oracle": OracleConnector,
}


def get_connector(source_type: str, name: str, **conn_kwargs: Any) -> BaseConnector:
    """Return a connector instance for the given source type."""
    key = source_type.lower()
    if key not in _REGISTRY:
        raise ValueError(f"Unsupported source type: {source_type}")
    return _REGISTRY[key](name=name, **conn_kwargs)
