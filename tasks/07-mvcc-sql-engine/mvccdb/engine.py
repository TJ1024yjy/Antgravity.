from __future__ import annotations

from dataclasses import dataclass, field
import re

from mvccdb.errors import DatabaseError, SyntaxErrorDB


@dataclass
class QueryResult:
    columns: list[str] = field(default_factory=list)
    rows: list[tuple] = field(default_factory=list)
    rowcount: int = 0


class Database:
    """Naive single-threaded prototype with no MVCC, no real SQL parser, no locks, no indexes, no WAL."""

    def __init__(self, wal_path: str | None = None):
        self.wal_path = wal_path
        self._tables: dict[str, tuple[list[str], list[dict]]] = {}

    def connect(self) -> "Connection":
        return Connection(self)

    def close(self) -> None:
        pass


class Connection:
    def __init__(self, db: Database):
        self._db = db

    def close(self) -> None:
        pass

    def execute(self, sql: str) -> QueryResult:
        s = sql.strip().rstrip(";").strip()
        upper = s.upper()

        if upper.startswith("CREATE TABLE"):
            m = re.match(r"CREATE\s+TABLE\s+(\w+)\s*\((.+)\)$", s, re.IGNORECASE | re.DOTALL)
            if not m:
                raise SyntaxErrorDB(f"Invalid CREATE TABLE: {sql}")
            tname = m.group(1).lower()
            cols = [part.strip().split()[0].lower() for part in m.group(2).split(",")]
            self._db._tables[tname] = (cols, [])
            return QueryResult()

        if upper.startswith("INSERT INTO"):
            m = re.match(r"INSERT\s+INTO\s+(\w+)\s+VALUES\s*\((.+)\)$", s, re.IGNORECASE)
            if not m:
                raise SyntaxErrorDB(f"Invalid INSERT: {sql}")
            tname = m.group(1).lower()
            cols, rows = self._db._tables[tname]
            raw_vals = [v.strip() for v in m.group(2).split(",")]
            parsed = []
            for v in raw_vals:
                if v.upper() == "NULL":
                    parsed.append(None)
                elif v.startswith("'") and v.endswith("'"):
                    parsed.append(v[1:-1])
                else:
                    parsed.append(int(v))
            rows.append(dict(zip(cols, parsed)))
            return QueryResult(rowcount=1)

        if upper.startswith("SELECT"):
            m = re.match(r"SELECT\s+(.+?)\s+FROM\s+(\w+)$", s, re.IGNORECASE)
            if not m:
                raise SyntaxErrorDB(f"Unsupported SELECT in prototype: {sql}")
            sel = m.group(1).strip()
            tname = m.group(2).lower()
            if tname not in self._db._tables:
                raise DatabaseError(f"Unknown table: {tname}")
            cols, rows = self._db._tables[tname]
            out_cols = cols if sel == "*" else [c.strip().lower() for c in sel.split(",")]
            out_rows = [tuple(r[c] for c in out_cols) for r in rows]
            return QueryResult(columns=out_cols, rows=out_rows, rowcount=len(out_rows))

        raise SyntaxErrorDB(f"Unsupported statement in prototype: {sql}")
