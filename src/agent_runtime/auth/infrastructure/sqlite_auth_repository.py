# -*- coding: utf-8 -*-
"""运行时账号密码认证的 SQLite 仓储实现。"""
from __future__ import annotations

import asyncio
import sqlite3
from collections import OrderedDict
from concurrent.futures import Future
from contextlib import contextmanager
from itertools import count
from pathlib import Path
from threading import RLock
from time import monotonic
from typing import Any, Callable, Iterator, NamedTuple, TypeVar
from weakref import WeakValueDictionary

from agent_runtime.auth.models import AuthenticatedRuntimeSession, RuntimeAccount, RuntimeAuthCheckResult, RuntimeDeviceSession
from agent_runtime.infrastructure.asyncio_diagnostics import BlockingPool, monitored_to_thread
from agent_runtime.infrastructure.sqlite_maintenance import configure_sqlite_connection
from agent_runtime.infrastructure.sqlite_repository_binding import LazyDatabaseBinding
from agent_runtime.sqlite_engine import CallContext, DatabaseHandle, DatabaseTier, SqliteEngineClosedError, SqliteEngineService

SESSION_CACHE_TTL_SECONDS = 15.0
SESSION_CACHE_MAX_ENTRIES = 512


class _DbFile(NamedTuple):
    path: Path
    identity: tuple[int, int, int | None] | None

    @classmethod
    def at(cls, path: Path) -> _DbFile:
        try:
            stat = path.stat()
        except FileNotFoundError:
            return cls(path, None)
        return cls(path, (stat.st_dev, stat.st_ino, getattr(stat, 'st_birthtime_ns', None)))


class _Target(NamedTuple):
    file: _DbFile
    db: DatabaseHandle | None


_Key = tuple[_DbFile, str]
_Rows = tuple[RuntimeDeviceSession | None, RuntimeAccount | None]
_Evaluate = Callable[[RuntimeDeviceSession | None, RuntimeAccount | None, bool], RuntimeAuthCheckResult]


class _Generation:
    # Held only by in-flight checks. Invalid/unknown tokens leave no entries behind.
    _ids = count()

    def __init__(self) -> None:
        self.read_id = next(self._ids)
        self.renewal: Future[None] | None = None


class _Renewal(NamedTuple):
    done: Future[None]
    owner: bool


class _AuthRows:
    """Single Runtime process. The lock protects only bounded memory, never SQLite or an await."""

    def __init__(self) -> None:
        self.lock = RLock()
        self.rows: OrderedDict[_Key, tuple[float, AuthenticatedRuntimeSession]] = OrderedDict()
        self.accounts: OrderedDict[_DbFile, None] = OrderedDict()
        self.active: WeakValueDictionary[_Key, _Generation] = WeakValueDictionary()

    def has_accounts(self, file: _DbFile) -> bool:
        with self.lock:
            return file in self.accounts

    def remember_accounts(self, file: _DbFile) -> None:
        if file.identity is not None:
            with self.lock:
                self.accounts[file] = None
                if len(self.accounts) > SESSION_CACHE_MAX_ENTRIES:
                    self.accounts.popitem(last=False)

    def lookup(self, key: _Key) -> tuple[_Generation, AuthenticatedRuntimeSession | None]:
        with self.lock:
            generation = self.active.get(key)
            if generation is None:
                self.active[key] = generation = _Generation()
            entry = self.rows.get(key)
            if entry is not None:
                if monotonic() < entry[0]:
                    self.rows.move_to_end(key)  # LRU only: never slide the TTL on a hit.
                    return generation, entry[1]
                del self.rows[key]
            return generation, None

    def _put(self, key: _Key, row: AuthenticatedRuntimeSession) -> None:
        self.rows[key] = monotonic() + SESSION_CACHE_TTL_SECONDS, row
        self.rows.move_to_end(key)
        if len(self.rows) > SESSION_CACHE_MAX_ENTRIES:
            self.rows.popitem(last=False)

    def decide(self, key: _Key, generation: _Generation, rows: _Rows, checked: RuntimeAuthCheckResult,
               *, loaded: bool) -> RuntimeAuthCheckResult | _Renewal | None:
        with self.lock:
            # A read taken before a logout/renewal cannot repopulate or authorize afterwards.
            if self.active.get(key) is not generation:
                return None
            if checked.session is None:
                self.rows.pop(key, None)
                return checked
            session, account = rows
            assert session is not None and account is not None
            if loaded:
                self._put(key, AuthenticatedRuntimeSession(account, session))  # persisted rows, not the proposal
            if checked.session.session == session:
                return checked
            if generation.renewal is not None:
                return _Renewal(generation.renewal, False)
            generation.renewal = Future()
            return _Renewal(generation.renewal, True)

    def invalidate(self, key: _Key) -> None:
        with self.lock:
            self.active.pop(key, None)
            self.rows.pop(key, None)

    def finish_write(self, key: _Key, generation: _Generation, checked: RuntimeAuthCheckResult | None) -> None:
        with self.lock:
            if self.active.get(key) is generation:
                self.invalidate(key)
                if checked is not None and checked.session is not None:
                    self._put(key, checked.session)
        assert generation.renewal is not None
        generation.renewal.set_result(None)


_CACHE = _AuthRows()


_T = TypeVar('_T')
_ACCOUNT = ('account_id', 'username', 'password_hash', 'status', 'created_at', 'updated_at')
_SESSION = ('session_id', 'account_id', 'token_hash', 'device_id', 'client_kind', 'user_agent',
            'created_at', 'last_seen_at', 'expires_at', 'revoked_at')
_HAS_ACCOUNTS = 'SELECT 1 FROM runtime_accounts LIMIT 1'
_BY_USERNAME = f"SELECT {', '.join(_ACCOUNT)} FROM runtime_accounts WHERE username = ?"
_INSERT_ACCOUNT = f"INSERT INTO runtime_accounts ({', '.join(_ACCOUNT)}) VALUES (?, ?, ?, ?, ?, ?)"
_INSERT_SESSION = f"INSERT INTO runtime_device_sessions ({', '.join(_SESSION)}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
_TOUCH = ('UPDATE runtime_device_sessions SET last_seen_at = ?, expires_at = ? '
          'WHERE session_id = ? AND revoked_at IS NULL')
_PAIR = (f"SELECT {', '.join('s.' + c for c in _SESSION)}, {', '.join('a.' + c for c in _ACCOUNT)} "
         'FROM runtime_device_sessions s LEFT JOIN runtime_accounts a ON a.account_id = s.account_id '
         'WHERE s.token_hash = ?')


def _values(entity: RuntimeAccount | RuntimeDeviceSession, columns: tuple[str, ...]) -> tuple[Any, ...]:
    return tuple(getattr(entity, name) for name in columns)


def _pair(row: tuple[Any, ...] | sqlite3.Row | None) -> tuple[RuntimeDeviceSession | None, RuntimeAccount | None]:
    if row is None:
        return None, None
    n = len(_SESSION)
    return RuntimeDeviceSession(*row[:n]), RuntimeAccount(*row[n:]) if row[n] is not None else None


def _renew(token_hash: str, evaluate: _Evaluate) -> Callable[[sqlite3.Connection], RuntimeAuthCheckResult]:
    def update(conn: sqlite3.Connection) -> RuntimeAuthCheckResult:
        rows = _pair(conn.execute(_PAIR, (token_hash,)).fetchone())
        checked = evaluate(*rows, True)
        if checked.session is not None and checked.session.session != rows[0]:
            session = checked.session.session
            conn.execute(_TOUCH, (session.last_seen_at, session.expires_at, session.session_id))
        return checked
    return update


def _revoke_hash(conn: sqlite3.Connection, token_hash: str, revoked_at: str) -> bool:
    return conn.execute(
        'UPDATE runtime_device_sessions SET revoked_at = ? WHERE token_hash = ? AND revoked_at IS NULL',
        (revoked_at, token_hash),
    ).rowcount > 0


class SqliteRuntimeAuthRepository:
    """把运行时本地账号与设备会话保存到运行时数据目录。

    该仓储只服务于“访问当前运行时”的账号密码认证，不承担云账号、跨运行时同步
    或组织级用户体系职责。数据文件跟随当前运行时数据根目录落本机。
    """

    def __init__(self, data_dir_accessor: Callable[[], str], *,
                 sqlite_engine: SqliteEngineService | None = None, tier: DatabaseTier = DatabaseTier.HOT) -> None:
        self._data_dir_accessor = data_dir_accessor
        self._engine = sqlite_engine
        self._tier = tier
        self._binding: LazyDatabaseBinding | None = None
        self._bound_path: Path | None = None
        self._handle: DatabaseHandle | None = None
        self._lock = RLock()
        self._initialized_file: _DbFile | None = None

    def has_accounts(self) -> bool:
        self._require_standalone()
        while True:
            file = self._current_file()
            if _CACHE.has_accounts(file):
                return True
            found = self._read_sync(file.path, _HAS_ACCOUNTS, ()) is not None
            current = self._current_file()
            if current.path != file.path or (file.identity is not None and current != file):
                continue
            if found:
                _CACHE.remember_accounts(current)
            return found or _CACHE.has_accounts(current)

    def create_account(self, account: RuntimeAccount) -> RuntimeAccount:
        self._require_standalone()
        file = self._current_file()
        with self._lock, self._connect(file.path) as conn:
            conn.execute(_INSERT_ACCOUNT, _values(account, _ACCOUNT))
            conn.commit()
            _CACHE.remember_accounts(file if file.identity is not None else _DbFile.at(file.path))
        return account

    def get_account_by_username(self, username: str) -> RuntimeAccount | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM runtime_accounts WHERE username = ?",
                (username,),
            ).fetchone()
        return _account_from_row(row)

    def get_account_by_id(self, account_id: str) -> RuntimeAccount | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM runtime_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
        return _account_from_row(row)

    def create_session(self, session: RuntimeDeviceSession) -> RuntimeDeviceSession:
        with self._lock, self._connect() as conn:
            conn.execute(_INSERT_SESSION, _values(session, _SESSION))
            conn.commit()
        return session

    def get_session_by_token_hash(self, token_hash: str) -> RuntimeDeviceSession | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM runtime_device_sessions WHERE token_hash = ?",
                (token_hash,),
            ).fetchone()
        return _session_from_row(row)

    def _update_by_id(self, sql: str, params: tuple) -> None:
        self._require_standalone()
        file = self._current_file()
        with self._lock, self._connect(file.path) as conn:
            row = conn.execute(sql + ' RETURNING token_hash', params).fetchone()
            conn.commit()
            if row is not None:
                _CACHE.invalidate((file, row[0]))

    def touch_session(self, session_id: str, last_seen_at: str, expires_at: str) -> None:
        self._update_by_id(_TOUCH, (last_seen_at, expires_at, session_id))

    def revoke_session(self, session_id: str, revoked_at: str) -> None:
        self._update_by_id('UPDATE runtime_device_sessions SET revoked_at = ? WHERE session_id = ?',
                           (revoked_at, session_id))

    def revoke_token_hash(self, token_hash: str, revoked_at: str) -> bool:
        self._require_standalone()
        file = self._current_file()
        changed = self._tx_sync(file.path, lambda conn: _revoke_hash(conn, token_hash, revoked_at))
        _CACHE.invalidate((file, token_hash))
        return changed

    def _current_file(self) -> _DbFile:
        return _DbFile.at(self._db_path().resolve())

    async def _afile(self) -> _DbFile:
        file = await monitored_to_thread(self._current_file, caller='runtime_auth',
                                          operation='auth.config', pool=BlockingPool.DB_CORE)
        if self._engine is not None and self._engine.is_closed:
            raise SqliteEngineClosedError('SqliteEngineService is closed.')
        return file

    async def _database(self) -> _Target:
        while True:
            file = await self._afile()
            if self._engine is None:
                return _Target(file, None)
            if self._bound_path != file.path:
                self._bound_path, self._handle = file.path, None
                self._binding = LazyDatabaseBinding(
                    self._engine, name='runtime_auth', path=lambda path=file.path: path,
                    tier=self._tier, schema=self._ensure_schema,
                )
            if self._handle is not None:
                return _Target(file, self._handle)
            binding = self._binding
            assert binding is not None
            handle = await binding.get()
            current = await self._afile()
            if binding is self._binding and current.path == file.path:
                self._handle = handle
                return _Target(current, handle)

    def _read_sync(self, path: Path, sql: str, params: tuple) -> tuple | None:
        with self._lock, self._connect(path) as conn:
            row = conn.execute(sql, params).fetchone()
            return tuple(row) if row is not None else None

    def _tx_sync(self, path: Path, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        with self._lock, self._connect(path) as conn:
            conn.execute('BEGIN IMMEDIATE')
            return fn(conn)

    async def _read(self, target: _Target, sql: str, params: tuple, operation: str, *,
                    singleflight_key: str | None = None) -> tuple | None:
        if target.db is None:
            return await monitored_to_thread(self._read_sync, target.file.path, sql, params, caller='runtime_auth',
                                             operation=operation, pool=BlockingPool.DB_CORE)
        result = await target.db.query_one(sql, params, ctx=CallContext('runtime_auth', operation),
                                           singleflight_key=singleflight_key)
        return result.rows[0] if result.rows else None

    async def _tx(self, target: _Target, fn: Callable[[sqlite3.Connection], _T], operation: str) -> _T:
        if target.db is None:
            return await monitored_to_thread(self._tx_sync, target.file.path, fn, caller='runtime_auth',
                                             operation=operation, pool=BlockingPool.DB_CORE)
        result, _ = await target.db.write_transaction(fn, ctx=CallContext('runtime_auth', operation))
        return result

    async def ahas_accounts(self) -> bool:
        while True:
            target = await self._database()
            if _CACHE.has_accounts(target.file):
                return True
            found = await self._read(target, _HAS_ACCOUNTS, (), 'auth.has_accounts') is not None
            current = await self._afile()
            if current.path != target.file.path or (target.file.identity is not None and current != target.file):
                continue
            if found:
                _CACHE.remember_accounts(current)
            return found or _CACHE.has_accounts(current)

    async def acreate_first_account(self, account: RuntimeAccount, session: RuntimeDeviceSession) -> None:
        def create(conn: sqlite3.Connection) -> None:
            if conn.execute(_HAS_ACCOUNTS).fetchone() is not None:
                raise ValueError('运行时账号已初始化，请直接登录。')
            conn.execute(_INSERT_ACCOUNT, _values(account, _ACCOUNT))
            conn.execute(_INSERT_SESSION, _values(session, _SESSION))

        target = await self._database()
        await self._tx(target, create, 'auth.create_first_account')
        file = target.file
        if file.identity is None:
            file = await monitored_to_thread(_DbFile.at, file.path, caller='runtime_auth',
                                             operation='auth.config', pool=BlockingPool.DB_CORE)
        _CACHE.remember_accounts(file)

    async def aget_account_by_username(self, username: str) -> RuntimeAccount | None:
        row = await self._read(await self._database(), _BY_USERNAME, (username,), 'auth.account_by_name')
        return RuntimeAccount(*row) if row is not None else None

    async def acreate_session(self, account: RuntimeAccount, session: RuntimeDeviceSession) -> None:
        def create(conn: sqlite3.Connection) -> None:
            # Password verification takes place outside the DB; validate that the same account
            # is still current before publishing a new session.
            row = conn.execute(_BY_USERNAME, (account.username,)).fetchone()
            if row is None or RuntimeAccount(*row) != account:
                raise ValueError('账号或密码错误。')
            conn.execute(_INSERT_SESSION, _values(session, _SESSION))

        await self._tx(await self._database(), create, 'auth.create_session')

    def check_session(self, token_hash: str, *, renew: bool, evaluate: _Evaluate) -> RuntimeAuthCheckResult:
        self._require_standalone()
        while True:
            file = self._current_file()
            key = file, token_hash
            generation, hit = _CACHE.lookup(key)
            if hit is None:
                rows = _pair(self._read_sync(file.path, _PAIR, (token_hash,)))
                if self._current_file() != file:
                    continue
            else:
                rows = hit.session, hit.account
            decision = _CACHE.decide(key, generation, rows, evaluate(*rows, renew), loaded=hit is None)
            if isinstance(decision, RuntimeAuthCheckResult):
                return decision
            if isinstance(decision, _Renewal):
                if decision.owner:
                    updated = None
                    try:
                        updated = self._tx_sync(file.path, _renew(token_hash, evaluate))
                    finally:
                        _CACHE.finish_write(key, generation, updated)
                else:
                    decision.done.result()  # no connection/DB lock held while waiting
            # Recheck the current root, generation and time after any write or wait.

    async def acheck_session(self, token_hash: str, *, renew: bool, evaluate: _Evaluate) -> RuntimeAuthCheckResult:
        if self._engine is None:
            return await monitored_to_thread(self.check_session, token_hash, renew=renew, evaluate=evaluate,
                                             caller='runtime_auth', operation='auth.check_session', pool=BlockingPool.DB_CORE)
        while True:
            target = await self._database()
            key = target.file, token_hash
            generation, hit = _CACHE.lookup(key)
            if hit is None:
                rows = _pair(await self._read(target, _PAIR, (token_hash,), 'auth.read_session',
                                              singleflight_key=f'auth.rows:{generation.read_id}'))
                if await self._afile() != target.file:
                    continue
            else:
                rows = hit.session, hit.account
            decision = _CACHE.decide(key, generation, rows, evaluate(*rows, renew), loaded=hit is None)
            if isinstance(decision, RuntimeAuthCheckResult):
                return decision
            if isinstance(decision, _Renewal):
                if decision.owner:
                    # A disconnected client must not abandon the cache fence before commit.
                    await asyncio.shield(self._arenew(target, key, generation, evaluate))
                else:
                    await asyncio.shield(asyncio.wrap_future(decision.done))

    async def _arenew(self, target: _Target, key: _Key, generation: _Generation, evaluate: _Evaluate) -> None:
        updated = None
        try:
            updated = await self._tx(target, _renew(key[1], evaluate), 'auth.renew_session')
        finally:
            _CACHE.finish_write(key, generation, updated)

    async def arevoke_token_hash(self, token_hash: str, revoked_at: str) -> bool:
        target = await self._database()

        async def commit() -> bool:
            changed = await self._tx(target, lambda conn: _revoke_hash(conn, token_hash, revoked_at),
                                     'auth.revoke_session')
            _CACHE.invalidate((target.file, token_hash))
            return changed

        return await asyncio.shield(commit())

    def _require_standalone(self) -> None:
        if self._engine is not None:
            raise RuntimeError('Use the async auth API with an injected SQLite engine.')

    @contextmanager
    def _connect(self, path: Path | None = None) -> Iterator[sqlite3.Connection]:
        self._require_standalone()
        # All callers hold _lock, so a successful schema initialization is published once.
        db_path = self._db_path().resolve() if path is None else path
        file = _DbFile.at(db_path)
        needs_schema = self._initialized_file != file or file.identity is None
        if needs_schema:
            db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(db_path), timeout=30)
        try:
            conn.row_factory = sqlite3.Row
            configure_sqlite_connection(conn, is_long_lived=False)
            conn.execute("PRAGMA foreign_keys=ON")
            if needs_schema:
                with conn:
                    conn.execute('BEGIN IMMEDIATE')
                    self._ensure_schema(conn)
                self._initialized_file = file if file.identity is not None else _DbFile.at(db_path)
            with conn:
                yield conn
        finally:
            conn.close()

    def _db_path(self) -> Path:
        return Path(self._data_dir_accessor()).expanduser() / "runtime_auth.sqlite3"

    @staticmethod
    def _ensure_schema(conn: sqlite3.Connection) -> None:
        for statement in (
            """
            CREATE TABLE IF NOT EXISTS runtime_accounts (
                account_id TEXT PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )""",
            """CREATE TABLE IF NOT EXISTS runtime_device_sessions (
                session_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                token_hash TEXT NOT NULL UNIQUE,
                device_id TEXT,
                client_kind TEXT NOT NULL,
                user_agent TEXT,
                created_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                revoked_at TEXT,
                FOREIGN KEY(account_id) REFERENCES runtime_accounts(account_id)
            )""",
            'CREATE INDEX IF NOT EXISTS idx_runtime_device_sessions_account ON runtime_device_sessions(account_id)',
            'CREATE INDEX IF NOT EXISTS idx_runtime_device_sessions_token ON runtime_device_sessions(token_hash)',
        ):
            conn.execute(statement)


def _account_from_row(row: sqlite3.Row | None) -> RuntimeAccount | None:
    if row is None:
        return None
    return RuntimeAccount(
        account_id=row["account_id"],
        username=row["username"],
        password_hash=row["password_hash"],
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _session_from_row(row: sqlite3.Row | None) -> RuntimeDeviceSession | None:
    if row is None:
        return None
    return RuntimeDeviceSession(
        session_id=row["session_id"],
        account_id=row["account_id"],
        token_hash=row["token_hash"],
        device_id=row["device_id"],
        client_kind=row["client_kind"],
        user_agent=row["user_agent"],
        created_at=row["created_at"],
        last_seen_at=row["last_seen_at"],
        expires_at=row["expires_at"],
        revoked_at=row["revoked_at"],
    )
