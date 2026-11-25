"""SQLite connection construction, PRAGMA baselines, SQL fingerprint sanitization, and query-plan helpers."""
from __future__ import annotations

import functools
import re
import sqlite3
from pathlib import Path
from typing import Any

from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile
from agent_runtime.sqlite_engine.sqlite_engine_models import DatabaseTier

_SQL_TOKEN_RE = re.compile(
    r"'(?:''|[^'])*'|--[^\r\n]*|/\*[\s\S]*?\*/|\b\d+(?:\.\d+)?\b"
)
_IN_LIST_RE = re.compile(r"\bIN\s*\(\s*\?(?:\s*,\s*\?)+\s*\)", re.IGNORECASE)
_FULL_SCAN_RE = re.compile(r"\bSCAN\b", re.IGNORECASE)
_INDEXED_SCAN_RE = re.compile(r"\bUSING\s+(?:COVERING\s+)?(?:INDEX|INTEGER\s+PRIMARY\s+KEY)\b", re.IGNORECASE)


@functools.lru_cache(maxsize=1024)
def sanitize_sql_fingerprint(sql: str, *, max_length: int = 240) -> str:
    """Normalize and redact literal values in SQL into a bounded fingerprint string."""
    if not sql:
        return ""

    def _replace(match: re.Match[str]) -> str:
        token = match.group(0)
        if token.startswith("--") or token.startswith("/*"):
            return " "
        return "?"

    redacted = _SQL_TOKEN_RE.sub(_replace, sql)
    collapsed_in = _IN_LIST_RE.sub("IN (?)", redacted)
    compact = " ".join(collapsed_in.split())
    if len(compact) > max_length:
        return compact[: max(0, max_length - 3)] + "..."
    return compact


def apply_writer_pragmas(conn: sqlite3.Connection, profile: DatabaseProfile) -> None:
    """Configure writer connection PRAGMA baseline for WAL concurrency and stability."""
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(f"PRAGMA synchronous={profile.synchronous.value}")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute(f"PRAGMA busy_timeout={int(profile.busy_timeout_ms)}")
    conn.execute(f"PRAGMA mmap_size={int(profile.mmap_size_bytes)}")
    conn.execute(f"PRAGMA cache_size=-{int(profile.writer_cache_kb)}")
    conn.execute(f"PRAGMA foreign_keys={'ON' if profile.foreign_keys else 'OFF'}")
    if profile.tier == DatabaseTier.HOT:
        conn.execute("PRAGMA wal_autocheckpoint=0")


def apply_reader_pragmas(conn: sqlite3.Connection, profile: DatabaseProfile) -> None:
    """Configure read-only connection PRAGMA baseline with query_only guard."""
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute(f"PRAGMA busy_timeout={int(profile.busy_timeout_ms)}")
    conn.execute(f"PRAGMA mmap_size={int(profile.mmap_size_bytes)}")
    conn.execute(f"PRAGMA cache_size=-{int(profile.reader_cache_kb)}")
    conn.execute(f"PRAGMA foreign_keys={'ON' if profile.foreign_keys else 'OFF'}")


def open_writer_connection(profile: DatabaseProfile, *, check_same_thread: bool = True) -> sqlite3.Connection:
    """Open an explicit-transaction writer connection and apply baseline PRAGMAs."""
    path = profile.resolved_path
    if profile.create_parents:
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(path),
        timeout=max(0.1, profile.busy_timeout_ms / 1000.0),
        isolation_level=None,
        check_same_thread=check_same_thread,
    )
    try:
        apply_writer_pragmas(conn, profile)
    except Exception:
        conn.close()
        raise
    return conn


def open_reader_connection(profile: DatabaseProfile) -> sqlite3.Connection:
    """Open a read-only connection safe for thread-local reads and deterministic teardown."""
    path = profile.resolved_path
    if profile.create_parents:
        path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(path),
        timeout=max(0.1, profile.busy_timeout_ms / 1000.0),
        isolation_level=None,
        # Used strictly by one worker thread at a time during execution; allows
        # central cleanup on the shutdown thread after workers have joined.
        check_same_thread=False,
    )
    try:
        apply_reader_pragmas(conn, profile)
    except Exception:
        conn.close()
        raise
    return conn


def open_maintenance_connection(
    profile: DatabaseProfile,
    *,
    busy_timeout_ms: int = 2_000,
) -> sqlite3.Connection:
    """Open a short-lived connection strictly for PASSIVE checkpoint and PRAGMA optimize."""
    path = profile.resolved_path
    conn = sqlite3.connect(
        str(path),
        timeout=max(0.1, busy_timeout_ms / 1000.0),
        isolation_level=None,
        check_same_thread=True,
    )
    try:
        conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    except Exception:
        conn.close()
        raise
    return conn


def measure_db_files(db_path: Path) -> tuple[int, int, int]:
    """Return (db_bytes, wal_bytes, shm_bytes) ignoring missing companion files."""
    resolved = db_path.expanduser().resolve()
    base = str(resolved)
    sizes: list[int] = []
    for candidate in (resolved, Path(f"{base}-wal"), Path(f"{base}-shm")):
        try:
            sizes.append(candidate.stat().st_size)
        except OSError:
            sizes.append(0)
    return sizes[0], sizes[1], sizes[2]


def detect_full_table_scan(
    conn: sqlite3.Connection,
    sql: str,
    params: tuple[Any, ...] | list[Any] | dict[str, Any] = (),
) -> bool | None:
    """Inspect EXPLAIN QUERY PLAN for SELECT statements to spot unindexed table scans."""
    stripped = sql.lstrip()
    upper_prefix = stripped[:16].upper()
    if not (upper_prefix.startswith("SELECT") or upper_prefix.startswith("WITH")):
        return None
    cur: sqlite3.Cursor | None = None
    try:
        cur = conn.execute(f"EXPLAIN QUERY PLAN {sql}", params)
        plan_rows = cur.fetchall()
    except Exception:
        return None
    finally:
        if cur is not None:
            try:
                cur.close()
            except Exception:
                pass
    has_scan = False
    for row in plan_rows:
        detail = str(row[-1]) if row else ""
        if _FULL_SCAN_RE.search(detail) and not _INDEXED_SCAN_RE.search(detail):
            has_scan = True
            break
    return has_scan


def is_sqlite_busy_or_locked(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def is_sqlite_readonly_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "readonly" in msg or "read-only" in msg


def is_sqlite_interrupted_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    return "interrupted" in str(exc).lower()
