"""Bounded best-effort delivery to optional external observers, independent of disk I/O."""
from __future__ import annotations

from collections import deque
from collections.abc import Callable
import threading

from agent_runtime.perf_monitor.perf_monitor_models import PerfSink


class PerfSinkMailbox:
    """No worker until an export is needed. Never call user code under a monitor lock."""

    def __init__(self, sinks: tuple[PerfSink, ...], *, capacity: int) -> None:
        self._sinks = sinks
        self._capacity = capacity
        self._cv = threading.Condition()
        self._queue: deque[tuple[tuple[PerfSink, ...], Callable[[PerfSink], None]]] = deque()
        self._worker: threading.Thread | None = None
        self._closed = False
        self._errors = 0
        self._drops = 0

    def register(self, sink: PerfSink) -> None:
        with self._cv:
            if not self._closed and not any(sink is item for item in self._sinks):
                self._sinks += (sink,)

    def unregister(self, sink: PerfSink) -> None:
        with self._cv:
            self._sinks = tuple(item for item in self._sinks if item is not sink)

    def counts(self) -> tuple[int, int]:
        with self._cv:
            return self._errors, self._drops

    def post(self, fn: Callable[[PerfSink], None]) -> None:
        with self._cv:
            if self._closed or not self._sinks:
                return
            if len(self._queue) >= self._capacity:
                self._drops += 1
                return
            if self._worker is None:
                try:
                    worker = threading.Thread(target=self._run, name='perf-sink-delivery', daemon=True)
                    worker.start()
                    self._worker = worker
                except Exception:
                    self._errors += 1
                    self._drops += 1
                    return
            self._queue.append((self._sinks, fn))
            self._cv.notify()

    def _run(self) -> None:
        while True:
            with self._cv:
                self._cv.wait_for(lambda: self._queue or self._closed)
                if not self._queue:
                    return
                sinks, fn = self._queue.popleft()
            for sink in sinks:
                try:
                    fn(sink)
                except Exception:
                    with self._cv:
                        self._errors += 1

    def close(self, *, timeout_seconds: float) -> None:
        with self._cv:
            self._closed = True
            self._sinks = ()
            worker = self._worker
            self._cv.notify_all()
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=max(0.0, timeout_seconds))
        # A synchronous third-party callback cannot be forcibly killed. Bound its
        # pending work and let that single daemon exit when the callback returns.
        with self._cv:
            self._drops += len(self._queue)
            self._queue.clear()
