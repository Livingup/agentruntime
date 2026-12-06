"""Dedicated single-thread WAL maintenance worker for PASSIVE checkpoint and PRAGMA optimize."""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from agent_runtime.sqlite_engine.infrastructure.connection_factory import (
    measure_db_files,
    open_maintenance_connection,
)
from agent_runtime.sqlite_engine.infrastructure.telemetry import SqliteTelemetryRegistry
from agent_runtime.sqlite_engine.sqlite_engine_config import DatabaseProfile, WalCheckpointConfig
from agent_runtime.sqlite_engine.sqlite_engine_models import (
    MaintenanceLeasePort,
    WalAlertRecord,
    WalStatusSnapshot,
)


_IDLE_TRUNCATE_RETRY_SECONDS = 60.0


@dataclass(slots=True)
class _HotWalTarget:
    profile: DatabaseProfile
    get_last_write_mono: Callable[[], float]
    on_wal_update: Callable[..., None]
    get_write_epoch: Callable[[], int] | None = None
    io_lock: threading.Lock = field(default_factory=threading.Lock)
    last_optimize_mono: float = 0.0
    last_alert_mono: float = 0.0
    last_checkpointed_epoch: int = -1
    last_checkpointed_last_write_mono: float = -1.0
    last_checkpointed_wal_bytes: int = -1
    last_truncated_epoch: int = -1
    last_truncate_attempt_mono: float = -_IDLE_TRUNCATE_RETRY_SECONDS


class WalMaintenanceWorker:
    """Single daemon thread running bounded PASSIVE WAL checkpoints without stalling business pools."""

    def __init__(
        self,
        *,
        config: WalCheckpointConfig,
        telemetry: SqliteTelemetryRegistry,
        maintenance_lease: MaintenanceLeasePort,
    ) -> None:
        self._config = config
        self._telemetry = telemetry
        self._maintenance_lease = maintenance_lease
        self._lock = threading.Lock()
        self._targets: dict[str, _HotWalTarget] = {}
        self._stop_event = threading.Event()
        self._closed = False
        self._thread: threading.Thread | None = None

    def register_hot_database(
        self,
        profile: DatabaseProfile,
        *,
        get_last_write_mono: Callable[[], float],
        on_wal_update: Callable[..., None],
        get_write_epoch: Callable[[], int] | None = None,
    ) -> None:
        with self._lock:
            self._targets[profile.db_id] = _HotWalTarget(
                profile=profile,
                get_last_write_mono=get_last_write_mono,
                on_wal_update=on_wal_update,
                get_write_epoch=get_write_epoch,
            )

    def unregister_hot_database(self, db_id: str) -> None:
        with self._lock:
            target = self._targets.pop(db_id, None)
        if target is not None:
            # An earlier sweep may already have snapshotted this target.
            with target.io_lock:
                pass

    def _is_registered(self, target: _HotWalTarget) -> bool:
        with self._lock:
            return self._targets.get(target.profile.db_id) is target

    def start(self) -> None:
        if not self._config.enabled:
            return
        with self._lock:
            if self._closed:
                return
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="sqlite-maint-0",
                daemon=True,
            )
            self._thread.start()

    def close(self, *, timeout_seconds: float = 2.0) -> None:
        with self._lock:
            self._closed = True
            self._stop_event.set()
            thread = self._thread
            self._thread = None
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(0.1, timeout_seconds))

    def checkpoint_now(
        self, db_id: str, *, mode: str = "PASSIVE", expected_profile: DatabaseProfile | None = None,
    ) -> WalStatusSnapshot:
        mode_upper = mode.upper()
        if mode_upper not in {"PASSIVE", "FULL", "RESTART", "TRUNCATE"}:
            raise ValueError(f"Unsupported checkpoint mode '{mode}'.")
        with self._lock:
            target = self._targets.get(db_id)
        if target is None or (expected_profile is not None and target.profile is not expected_profile):
            raise KeyError(f"Hot database '{db_id}' is not registered in WalMaintenanceWorker.")
        return self._run_checkpoint(target, mode=mode_upper)

    def _run_loop(self) -> None:
        interval = self._config.checkpoint_interval_seconds
        while not self._stop_event.is_set():
            self._sweep_once()
            if self._stop_event.wait(timeout=interval):
                break

    def _sweep_once(self) -> None:
        with self._lock:
            targets = list(self._targets.values())
        now_mono = time.perf_counter()
        for target in targets:
            if self._stop_event.is_set():
                return
            try:
                _, wal_b, _ = measure_db_files(target.profile.resolved_path)
                target.on_wal_update(wal_size_bytes=wal_b)
                write_epoch = target.get_write_epoch() if target.get_write_epoch is not None else None
                last_write = target.get_last_write_mono()
                idle_s = (now_mono - last_write) if last_write > 0 else 0.0
                has_uncheckpointed_writes = (
                    (write_epoch is not None and write_epoch != target.last_checkpointed_epoch)
                    or last_write != target.last_checkpointed_last_write_mono
                    or wal_b != target.last_checkpointed_wal_bytes
                )
                is_idle_truncate_ready = (
                    idle_s >= self._config.idle_checkpoint_seconds
                    and wal_b >= self._config.idle_wal_min_bytes
                    and (write_epoch is None or target.last_truncated_epoch != write_epoch or wal_b > 0)
                    and (now_mono - target.last_truncate_attempt_mono) >= _IDLE_TRUNCATE_RETRY_SECONDS
                )

                if is_idle_truncate_ready:
                    target.last_truncate_attempt_mono = now_mono
                    snapshot = self._run_checkpoint(
                        target,
                        mode="TRUNCATE",
                        busy_timeout_ms=0,
                        suppress_soft_blocked_alert=True,
                    )
                    if snapshot.busy == 0:
                        target.last_checkpointed_epoch = write_epoch if write_epoch is not None else -1
                        target.last_checkpointed_last_write_mono = last_write
                        target.last_checkpointed_wal_bytes = snapshot.wal_size_bytes
                        if snapshot.wal_size_bytes == 0 and write_epoch is not None:
                            target.last_truncated_epoch = write_epoch
                    elif has_uncheckpointed_writes:
                        passive_snap = self._run_checkpoint(target, mode="PASSIVE")
                        target.last_checkpointed_epoch = write_epoch if write_epoch is not None else -1
                        target.last_checkpointed_last_write_mono = last_write
                        target.last_checkpointed_wal_bytes = passive_snap.wal_size_bytes
                elif has_uncheckpointed_writes and (
                    wal_b >= self._config.wal_soft_limit_bytes
                    or (idle_s >= self._config.idle_checkpoint_seconds and wal_b >= self._config.idle_wal_min_bytes)
                ):
                    snapshot = self._run_checkpoint(target, mode="PASSIVE")
                    target.last_checkpointed_epoch = write_epoch if write_epoch is not None else -1
                    target.last_checkpointed_last_write_mono = last_write
                    target.last_checkpointed_wal_bytes = snapshot.wal_size_bytes

                if (now_mono - target.last_optimize_mono) >= self._config.optimize_interval_seconds:
                    if target.profile.resolved_path.exists():
                        self._run_optimize(target)
                    target.last_optimize_mono = now_mono
            except Exception:
                # Maintenance failures are non-fatal; alerts are raised only on concrete WAL pressure.
                pass

    def _run_checkpoint(
        self,
        target: _HotWalTarget,
        *,
        mode: str,
        busy_timeout_ms: int | None = None,
        suppress_soft_blocked_alert: bool = False,
    ) -> WalStatusSnapshot:
        with target.io_lock:
            if not self._is_registered(target):
                raise KeyError(target.profile.db_id)
            return self._checkpoint_registered(
                target,
                mode=mode,
                busy_timeout_ms=busy_timeout_ms,
                suppress_soft_blocked_alert=suppress_soft_blocked_alert,
            )

    def _checkpoint_registered(
        self,
        target: _HotWalTarget,
        *,
        mode: str,
        busy_timeout_ms: int | None = None,
        suppress_soft_blocked_alert: bool = False,
    ) -> WalStatusSnapshot:
        profile = target.profile
        _, wal_before_b, _ = measure_db_files(profile.resolved_path)
        t0 = time.perf_counter()
        busy = 0
        log_frames = 0
        ckpt_frames = 0
        effective_timeout_ms = self._config.maintenance_busy_timeout_ms if busy_timeout_ms is None else busy_timeout_ms
        with self._maintenance_lease.operation_lease(profile.resolved_path):
            if profile.resolved_path.exists():
                conn = open_maintenance_connection(
                    profile,
                    busy_timeout_ms=effective_timeout_ms,
                )
                try:
                    cur = conn.execute(f"PRAGMA wal_checkpoint({mode})")
                    try:
                        row = cur.fetchone()
                        if row is not None:
                            busy = int(row[0])
                            log_frames = int(row[1])
                            ckpt_frames = int(row[2])
                    finally:
                        cur.close()
                finally:
                    conn.close()

        duration_ms = max(0.0, (time.perf_counter() - t0) * 1000.0)
        self._telemetry.record_wal_checkpoint(duration_ms)
        db_b, wal_b, shm_b = measure_db_files(profile.resolved_path)
        target.on_wal_update(
            wal_size_bytes=wal_b,
            checkpoint_increment=1,
            blocked_increment=0 if suppress_soft_blocked_alert else (1 if busy > 0 else 0),
        )

        now_mono = time.perf_counter()
        now_epoch = time.time()
        hard_breached = wal_b >= self._config.wal_hard_limit_bytes or wal_before_b >= self._config.wal_hard_limit_bytes
        observed_wal_b = max(wal_b, wal_before_b) if hard_breached else wal_b
        blocked_above_soft = (not suppress_soft_blocked_alert) and busy > 0 and wal_b >= self._config.wal_soft_limit_bytes
        if (hard_breached or blocked_above_soft) and (now_mono - target.last_alert_mono) >= 1.0:
            target.last_alert_mono = now_mono
            reason = (
                f"wal_hard_limit_exceeded({observed_wal_b}>={self._config.wal_hard_limit_bytes})"
                if hard_breached
                else f"wal_checkpoint_blocked(busy={busy},wal_bytes={wal_b})"
            )
            self._telemetry.emit_wal_alert(
                WalAlertRecord(
                    db_id=profile.db_id,
                    wal_size_bytes=observed_wal_b,
                    wal_hard_limit_bytes=self._config.wal_hard_limit_bytes,
                    checkpoint_busy=busy,
                    longest_open_read_tx_ms=self._telemetry.inflight.longest_open_read_tx_ms(),
                    reason=reason,
                    timestamp=now_epoch,
                )
            )

        return WalStatusSnapshot(
            db_id=profile.db_id,
            wal_size_bytes=wal_b,
            shm_size_bytes=shm_b,
            db_size_bytes=db_b,
            busy=busy,
            log_frames=log_frames,
            checkpointed_frames=ckpt_frames,
            duration_ms=round(duration_ms, 3),
            timestamp=now_epoch,
        )

    def _run_optimize(self, target: _HotWalTarget) -> None:
        with target.io_lock:
            if self._is_registered(target):
                self._optimize_registered(target)

    def _optimize_registered(self, target: _HotWalTarget) -> None:
        with self._maintenance_lease.operation_lease(target.profile.resolved_path):
            conn = open_maintenance_connection(
                target.profile,
                busy_timeout_ms=self._config.maintenance_busy_timeout_ms,
            )
            try:
                conn.execute("PRAGMA optimize")
            finally:
                conn.close()
