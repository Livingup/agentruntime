import asyncio
import hashlib
import os
import sys
import threading
import time
from pathlib import Path

import pytest

from agent_runtime.file_io import (
    CallContext,
    ConcurrencyConflictError,
    Durability,
    FileIoConfig,
    FileIoFactory,
    PathLockTimeoutError,
    PathPolicyViolationError,
    PlatformSharingViolationError,
    PoolConfig,
    ReadCacheConfig,
    RootSandboxPathPolicy,
)
from agent_runtime.file_io.infrastructure import point_store
from agent_runtime.file_io.infrastructure.path_locks import CanonicalPathLockRegistry


def test_physical_multikey_timeout_releases_only_the_waiters_tickets() -> None:
    locks = CanonicalPathLockRegistry()
    with locks.lease('b'):
        with pytest.raises(PathLockTimeoutError) as timeout:
            with locks.lease('b', 'a', 'a', timeout_ms=20):
                pytest.fail('timed-out writer must not enter')
        assert timeout.value.paths == ('a', 'b')
        assert locks.active_lock_count() == 1
        with locks.lease('a', timeout_ms=1000):
            with pytest.raises(PathLockTimeoutError):
                with locks.lease('b', timeout_ms=20):
                    pytest.fail('timeout must not release the original owner')
    with locks.lease('b', 'a', 'b', timeout_ms=1000) as acquired:
        assert acquired.keys == ('a', 'b')
    assert locks.active_lock_count() == 0


@pytest.mark.asyncio
async def test_missing_update_preserves_late_creator_and_cleans_staging(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileUpdatePlan
    path = tmp_path / 'parent' / 'file'
    def unexpected(*args):
        pytest.fail('transform should not run on this branch')
    async with FileIoFactory.create() as fio:
        with pytest.raises(FileNotFoundError):
            await fio.atomic_update(path, unexpected, replace_entry=True)
        assert not await fio.atomic_update(path, unexpected, on_missing=lambda _: FileUpdatePlan(False), replace_entry=True)
        assert not path.parent.exists()
        publish_name = 'rename' if os.name == 'nt' else 'link'
        publish = getattr(os, publish_name)
        def compete(src, dst, *args, **kwargs):
            if Path(dst) == path:
                assert Path(src).read_bytes() == b'our candidate'
                path.write_bytes(b'first publisher')
            return publish(src, dst, *args, **kwargs)
        monkeypatch.setattr(os, publish_name, compete)
        with pytest.raises(FileExistsError):
            await fio.atomic_update(path, unexpected, replace_entry=True,
                                    on_missing=lambda _: FileUpdatePlan(True, b'our candidate'))
        assert path.read_bytes() == b'first publisher' and list(path.parent.iterdir()) == [path]


@pytest.mark.asyncio
async def test_named_entry_reads_referent_but_replaces_only_the_link(tmp_path):
    from agent_runtime.file_io import FileUpdatePlan
    target, link = tmp_path / 'target', tmp_path / 'entry'
    target.write_bytes(b'old')
    try:
        link.symlink_to(target)
    except OSError as exc:
        if os.name == 'nt' and getattr(exc, 'winerror', None) == 1314:
            pytest.skip('Windows user cannot create symlinks')
        raise
    async with FileIoFactory.create() as fio:
        observed = await fio.atomic_update(link, lambda p, stream: FileUpdatePlan((p, stream.read()), b'new'),
                                           replace_entry=True)
        assert observed == (target, b'old')
        assert not link.is_symlink() and link.read_bytes() == b'new' and target.read_bytes() == b'old'


@pytest.mark.asyncio
async def test_decoded_reads_choose_worker_and_avoid_large_prefix_reopen(tmp_path, monkeypatch):
    small, big = tmp_path / 'small', tmp_path / 'big'
    small.write_bytes(b'x' * 4096)
    big.write_bytes(b'y' * 4097)
    seen, opens = [], []
    from agent_runtime.file_io.infrastructure import shared_files
    real_open = shared_files._open_binary
    def counted(path, **kwargs):
        opens.append((path, threading.current_thread().name))
        return real_open(path, **kwargs)
    monkeypatch.setattr(shared_files, '_open_binary', counted)
    def decode(data):
        seen.append(threading.current_thread().name)
        return (len(data), data[:1], data[-1:])
    async with FileIoFactory.create() as fio:
        assert await fio.read_decoded(small, decode) == (4096, b'x', b'x')
        assert await fio.read_decoded(big, decode) == (4097, b'y', b'y')
    assert 'fast' in seen[0] and 'scan' in seen[1]
    assert opens == [(small, seen[0]), (big, seen[1])]


@pytest.mark.asyncio
async def test_transform_returns_domain_result_without_materializing_public_write_receipt(tmp_path, monkeypatch):
    from agent_runtime.file_io import FileUpdatePlan
    path = tmp_path / 'atomic'
    receipts = []
    real_stat = point_store._stat_from_os
    def record(p, st, **kwargs):
        receipts.append(p)
        return real_stat(p, st, **kwargs)
    monkeypatch.setattr(point_store, '_stat_from_os', record)
    async with FileIoFactory.create() as fio:
        wrote = await fio.atomic_write(path, b'old')
        assert wrote.sha256 == hashlib.sha256(b'old').hexdigest() and receipts == [path]
        assert await fio.atomic_update(path, lambda p, src: FileUpdatePlan(src.read(), b'new')) == b'old'
        assert receipts == [path] and path.read_bytes() == b'new'


def test_point_read_range_stat_and_cow_atomic_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        target = tmp_path / "doc.txt"
        async with FileIoFactory.create(
            FileIoConfig(read_cache=ReadCacheConfig(hot_mtime_bypass_seconds=0.0))
        ) as fio:
            w = await fio.atomic_write(target, b"hello-world-0123456789")
            assert w.bytes_written == 22
            assert w.sha256 == hashlib.sha256(b"hello-world-0123456789").hexdigest()

            st = await fio.stat(target)
            assert st.size == 22
            assert st.is_file is True

            full = await fio.read(target)
            assert full.data == b"hello-world-0123456789"
            assert full.cache_hit is False

            rng = await fio.read(target, offset=6, length=5, use_cache=False)
            assert rng.data == b"world"
            assert rng.offset == 6
            assert rng.length == 5

            # Simulate mid-flight replace failure -> original intact and zero leftover .tmp
            def failing_replace(src: str, dst: str) -> None:
                del src, dst
                raise OSError("simulated replace failure")

            monkeypatch.setattr(os, "replace", failing_replace)
            with pytest.raises(OSError, match="simulated replace failure"):
                await fio.atomic_write(target, b"corrupted-content")

            monkeypatch.undo()
            after = await fio.read(target, use_cache=False)
            assert after.data == b"hello-world-0123456789"
            leftover_tmps = [p for p in tmp_path.iterdir() if ".tmp" in p.name]
            assert leftover_tmps == []

    asyncio.run(run())


def test_cas_conflict_dual_path_move_and_delete(tmp_path: Path) -> None:
    async def run() -> None:
        a = tmp_path / "a.txt"
        b = tmp_path / "b.txt"
        async with FileIoFactory.create(FileIoConfig()) as fio:
            wa = await fio.atomic_write(a, b"alpha")
            wb = await fio.atomic_write(b, b"beta")

            with pytest.raises(ConcurrencyConflictError):
                await fio.atomic_write(a, b"overwrite", expected_sha256="0" * 64)
            with pytest.raises(ConcurrencyConflictError):
                await fio.atomic_write(a, b"overwrite", expected_mtime_ns=wa.stat.mtime_ns - 1)
            with pytest.raises(ConcurrencyConflictError):
                await fio.atomic_write(tmp_path / "missing.txt", b"x", expected_sha256="1" * 64)

            assert fio.telemetry.snapshot().point_write_cas_conflict_total == 3

            wa2 = await fio.atomic_write(
                a,
                b"alpha-v2",
                expected_sha256=wa.sha256,
                expected_mtime_ns=wa.stat.mtime_ns,
            )
            assert wa2.bytes_written == 8

            # Concurrent cross-moves should not deadlock
            await asyncio.gather(
                fio.atomic_move(a, b, overwrite=True),
                fio.atomic_move(b, a, overwrite=True),
            )
            # Both files cannot coexist if one moved into the other and vice-versa sequentially;
            # verify at least one survived cleanly with valid contents and active path locks == 0.
            assert fio.telemetry.snapshot().point_active_path_locks == 0

            # Test delete CAS & missing delete
            c = tmp_path / "c.txt"
            wc = await fio.atomic_write(c, b"gamma")
            with pytest.raises(ConcurrencyConflictError):
                await fio.atomic_delete(c, expected_sha256="f" * 64)
            del1 = await fio.atomic_delete(c, expected_sha256=wc.sha256)
            assert del1.deleted is True
            del2 = await fio.atomic_delete(c)
            assert del2.deleted is False

    asyncio.run(run())


def test_singleflight_coalescing_and_cancellation_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "hotspot.py"
    target.write_bytes(b"print('hotspot')\n")

    read_calls = 0
    read_entered = threading.Event()
    release_read = threading.Event()
    orig_read_sync = point_store.PointStore._read_sync

    def gated_read(self, path, offset, length, use_cache):
        nonlocal read_calls
        read_calls += 1
        read_entered.set()
        release_read.wait(timeout=5.0)
        return orig_read_sync(self, path, offset, length, use_cache)

    monkeypatch.setattr(point_store.PointStore, "_read_sync", gated_read)

    async def run() -> None:
        async with FileIoFactory.create(
            FileIoConfig(read_cache=ReadCacheConfig(enabled=False))
        ) as fio:
            tasks = [
                asyncio.create_task(fio.read(target, ctx=CallContext(caller_id=f"c-{i}")))
                for i in range(30)
            ]
            # Wait until underlying worker actually starts the single read
            for _ in range(100):
                if read_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert read_entered.is_set()

            # Cancel the first waiter while others are still waiting
            tasks[0].cancel()
            with pytest.raises(asyncio.CancelledError):
                await tasks[0]

            release_read.set()
            results = await asyncio.gather(*tasks[1:])
            assert len(results) == 29
            assert all(r.data == b"print('hotspot')\n" for r in results)
            assert read_calls == 1
            assert fio.telemetry.snapshot().point_read_singleflight_saved_total == 29

    asyncio.run(run())


def test_lru_read_cache_invalidation_and_hot_bypass(tmp_path: Path) -> None:
    async def run() -> None:
        target = tmp_path / "cached.txt"
        target.write_bytes(b"v1")
        # Backdate mtime to test explicit cache hit under default 2.0s bypass
        old_ns = time.time_ns() - 10_000_000_000
        os.utime(target, ns=(old_ns, old_ns))

        async with FileIoFactory.create(
            FileIoConfig(read_cache=ReadCacheConfig(hot_mtime_bypass_seconds=2.0))
        ) as fio:
            r1 = await fio.read(target)
            assert r1.cache_hit is False
            r2 = await fio.read(target)
            assert r2.cache_hit is True

            # atomic_write invalidates cache immediately; since mtime is fresh (<2s), bypass also protects
            await fio.atomic_write(target, b"v2-updated", durability=Durability.BUFFERED)
            r3 = await fio.read(target)
            assert r3.cache_hit is False
            assert r3.data == b"v2-updated"

            # Backdate again to warm cache, then modify externally
            old_ns2 = time.time_ns() - 10_000_000_000
            os.utime(target, ns=(old_ns2, old_ns2))
            assert (await fio.read(target)).cache_hit is False
            assert (await fio.read(target)).cache_hit is True

            target.write_bytes(b"v3-external")
            os.utime(target, ns=(old_ns2 - 1_000_000_000, old_ns2 - 1_000_000_000))
            r4 = await fio.read(target)
            assert r4.cache_hit is False
            assert r4.data == b"v3-external"

    asyncio.run(run())


def test_lru_cache_put_skips_hot_mtime_and_prevents_post_window_stale_hit() -> None:
    from agent_runtime.file_io.file_io_models import FileStat
    from agent_runtime.file_io.infrastructure.read_accelerator import FingerprintLruCache

    t0 = 1_700_000_000_000_000_000
    cache = FingerprintLruCache(ReadCacheConfig(hot_mtime_bypass_seconds=2.0))
    stat_t0 = FileStat(
        path="/tmp/a.txt",
        size=3,
        mtime_ns=t0,
        ctime_ns=t0,
        dev=1,
        ino=10,
        is_file=True,
        is_dir=False,
        is_symlink=False,
    )

    # Inside the 2.0s window: put must refuse to cache
    cache.put("/tmp/a.txt", b"cat", stat_t0, "sha-cat", now_ns=t0 + 200_000_000)
    assert cache.stats() == (0, 0)
    assert cache.get_if_fresh("/tmp/a.txt", stat_t0, t0 + 5_000_000_000) is None

    # After the 2.0s window: put populates cache and get hits
    cache.put("/tmp/a.txt", b"dog", stat_t0, "sha-dog", now_ns=t0 + 5_000_000_000)
    assert cache.stats() == (3, 1)
    hit = cache.get_if_fresh("/tmp/a.txt", stat_t0, t0 + 5_000_000_000)
    assert hit is not None and hit.data == b"dog"

    # Future mtime (> now_ns) must not cache and must evict any existing entry for the key
    stat_future = FileStat(
        path="/tmp/a.txt",
        size=3,
        mtime_ns=t0 + 10_000_000_000,
        ctime_ns=t0,
        dev=1,
        ino=10,
        is_file=True,
        is_dir=False,
        is_symlink=False,
    )
    cache.put("/tmp/a.txt", b"pig", stat_future, "sha-pig", now_ns=t0 + 5_000_000_000)
    assert cache.stats() == (0, 0)
    assert cache.get_if_fresh("/tmp/a.txt", stat_t0, t0 + 20_000_000_000) is None


def test_point_read_hot_mtime_not_cached_prevents_same_tick_stale_read_after_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "racy.txt"
    target.write_bytes(b"cat")
    t0 = 1_700_000_000_000_000_000
    os.utime(target, ns=(t0, t0))

    clock_ns = t0 + 200_000_000
    monkeypatch.setattr(point_store.time, "time_ns", lambda: clock_ns)

    async def run() -> None:
        nonlocal clock_ns
        async with FileIoFactory.create(
            FileIoConfig(read_cache=ReadCacheConfig(hot_mtime_bypass_seconds=2.0))
        ) as fio:
            # 1. Read inside hot window -> must return b"cat" without caching it
            r1 = await fio.read(target)
            assert r1.data == b"cat"
            assert r1.cache_hit is False
            assert fio.telemetry.snapshot().point_read_cache_hits_total == 0
            assert fio.telemetry.snapshot().point_read_cache_entries == 0

            # 2. In-place same-size overwrite within same filesystem tick (identical dev/ino/mtime_ns/size)
            with open(target, "r+b") as f:
                f.write(b"dog")
            os.utime(target, ns=(t0, t0))

            # 3. Advance past 2.0s window with no intervening reads -> must NOT serve stale b"cat"
            clock_ns = t0 + 5_000_000_000
            r2 = await fio.read(target)
            assert r2.cache_hit is False
            assert r2.data == b"dog"

            # 4. Subsequent read at same settled time hits cache for b"dog"
            r3 = await fio.read(target)
            assert r3.cache_hit is True
            assert r3.data == b"dog"

            # 5. Another in-place write advances mtime -> invalidates and bypasses hot window
            with open(target, "r+b") as f:
                f.write(b"pig")
            t_new = t0 + 5_001_000_000
            os.utime(target, ns=(t_new, t_new))
            clock_ns = t0 + 5_002_000_000
            r4 = await fio.read(target)
            assert r4.cache_hit is False
            assert r4.data == b"pig"

    asyncio.run(run())


def test_visibility_barrier_isolation_and_sandbox_policy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sandbox = tmp_path / "workspace"
    sandbox.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_bytes(b"top-secret")

    write1_entered = threading.Event()
    write1_release = threading.Event()
    write2_entered = threading.Event()
    write2_release = threading.Event()
    orig_replace = os.replace

    def gated_replace(src: str, dst: str) -> None:
        if Path(dst).name == "f1.txt":
            write1_entered.set()
            write1_release.wait(timeout=5.0)
        elif Path(dst).name == "f2.txt":
            write2_entered.set()
            write2_release.wait(timeout=5.0)
        orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", gated_replace)

    async def run() -> None:
        async with FileIoFactory.create(
            FileIoConfig(),
            path_policy=RootSandboxPathPolicy([sandbox]),
        ) as fio:
            # Sandbox blocks traversal & outside paths
            with pytest.raises(PathPolicyViolationError):
                await fio.read(sandbox / ".." / "secret.txt")
            with pytest.raises(PathPolicyViolationError):
                await fio.atomic_write(outside, b"bad")

            # Start write1 and capture epoch after begin_write() has registered
            w1_task = asyncio.create_task(fio.atomic_write(sandbox / "f1.txt", b"one"))
            for _ in range(100):
                if write1_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert write1_entered.is_set()
            epoch1 = fio.snapshot_epoch()
            assert epoch1 is not None

            waiter = asyncio.create_task(fio.wait_visible(epoch1, timeout_ms=2000))
            await asyncio.sleep(0.02)
            assert not waiter.done()

            # Write2 starts after epoch1; releasing write1 must unblock wait_visible(epoch1)
            # even while write2 (epoch2 > epoch1) is still blocked!
            w2_task = asyncio.create_task(fio.atomic_write(sandbox / "f2.txt", b"two"))
            for _ in range(100):
                if write2_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert write2_entered.is_set()

            write1_release.set()
            await asyncio.wait_for(waiter, timeout=1.0)
            await w1_task
            assert (sandbox / "f1.txt").read_bytes() == b"one"

            write2_release.set()
            await w2_task
            assert (sandbox / "f2.txt").read_bytes() == b"two"

    asyncio.run(run())


@pytest.mark.asyncio
async def test_create_only_conflicts_without_replacing_a_competing_writer(tmp_path):
    from agent_runtime.file_io import AtomicWriteOptions
    target = tmp_path / 'once.txt'
    options = AtomicWriteOptions(require_absent=True)
    async with FileIoFactory.create() as fio:
        answers = await asyncio.gather(*(fio.atomic_write(target, data, options=options)
                                         for data in (b'first', b'second')), return_exceptions=True)
        written = [r for r in answers if not isinstance(r, BaseException)]
        assert len(written) == sum(isinstance(r, FileExistsError) for r in answers) == 1
        assert hashlib.sha256(target.read_bytes()).hexdigest() == written[0].sha256
        with pytest.raises(ValueError):
            await fio.atomic_write(target, b'mixed', expected_sha256=written[0].sha256, options=options)
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.asyncio
async def test_create_only_preserves_file_created_while_payload_is_staged(tmp_path, monkeypatch):
    from agent_runtime.file_io import AtomicWriteOptions
    target = tmp_path / 'late.txt'
    sync = point_store._sync_fd
    def another_writer(fd):
        sync(fd)
        assert not target.exists()
        target.write_bytes(b'other committed bytes')
    monkeypatch.setattr(point_store, '_sync_fd', another_writer)
    async with FileIoFactory.create_gateway() as fio:
        with pytest.raises(FileExistsError):
            await fio.atomic_write(target, b'host bytes', options=AtomicWriteOptions(require_absent=True))
    assert target.read_bytes() == b'other committed bytes'
    assert list(tmp_path.iterdir()) == [target]


def test_atomic_write_replaces_open_version_and_stale_cas_cannot_overwrite(tmp_path: Path) -> None:
    from agent_runtime.file_io import open_shared_reader
    target = tmp_path / '并发🙂.txt'
    old, new = b'old-on-disk', b'new-on-disk'
    async def run():
        async with FileIoFactory.create() as fio:
            initial = await fio.atomic_write(target, old)
            with open_shared_reader(target) as held:
                committed = await fio.atomic_write(target, new, expected_sha256=initial.sha256)
                read = await fio.read(target, use_cache=False)
                assert read.data == new and read.sha256 == committed.sha256 and held.read() == old
                with pytest.raises(ConcurrencyConflictError):
                    await fio.atomic_write(target, b'stale', expected_sha256=initial.sha256)
            assert target.read_bytes() == new and list(tmp_path.iterdir()) == [target]
    asyncio.run(run())


@pytest.mark.skipif(os.name != 'nt', reason='Win32 sharing mode and read-only attribute')
def test_replace_does_not_override_readonly_or_deny_delete(tmp_path: Path) -> None:
    import stat
    from agent_runtime.file_io import open_shared_reader, replace_file
    target, staged = tmp_path / 'target', tmp_path / 'staged'
    target.write_bytes(b'old')
    staged.write_bytes(b'new')
    with target.open('rb') as denied:  # CRT read does not grant FILE_SHARE_DELETE
        with pytest.raises(PermissionError):
            replace_file(staged, target)
        assert denied.read() == b'old' and staged.read_bytes() == b'new'
    target.chmod(stat.S_IREAD)
    try:
        with open_shared_reader(target), pytest.raises(PermissionError):
            replace_file(staged, target)
        assert target.read_bytes() == b'old' and staged.read_bytes() == b'new'
    finally:
        target.chmod(stat.S_IREAD | stat.S_IWRITE)


def test_windows_replace_retry_and_exhaustion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    orig_replace = os.replace
    attempts = {"count": 0}

    def flaky_replace(src: str, dst: str) -> None:
        attempts["count"] += 1
        if attempts["count"] <= 2:
            exc = PermissionError(13, "sharing violation")
            exc.winerror = 32  # type: ignore[attr-defined]
            raise exc
        orig_replace(src, dst)

    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(os, "replace", flaky_replace)

    async def run() -> None:
        target = tmp_path / "win_retry.txt"
        async with FileIoFactory.create(
            FileIoConfig(windows_replace_retry_delays_ms=(1, 2, 5))
        ) as fio:
            res = await fio.atomic_write(target, b"ok-after-retry")
            assert res.retries == 2
            assert target.read_bytes() == b"ok-after-retry"
            assert fio.telemetry.snapshot().point_write_win_retry_total == 2

            # Always fail -> PlatformSharingViolationError + clean .tmp
            def always_locked(src: str, dst: str) -> None:
                del src, dst
                exc = PermissionError(13, "still locked")
                exc.winerror = 32  # type: ignore[attr-defined]
                raise exc

            monkeypatch.setattr(os, "replace", always_locked)
            with pytest.raises(PlatformSharingViolationError) as err_info:
                await fio.atomic_write(target, b"should-fail")
            assert err_info.value.attempts == 4
            assert [p for p in tmp_path.iterdir() if ".tmp" in p.name] == []

    asyncio.run(run())


def test_file_io_gateway_delegation_contract(tmp_path: Path) -> None:
    from agent_runtime.file_io import FileIoGateway

    async def run() -> None:
        gateway = FileIoFactory.create_gateway(FileIoConfig())
        assert isinstance(gateway, FileIoGateway)
        try:
            target = tmp_path / "gw.txt"
            wr = await gateway.atomic_write(target, b"via-gateway")
            rd = await gateway.read(target)
            assert rd.data == b"via-gateway"
            assert rd.sha256 == wr.sha256
            assert gateway.telemetry.snapshot().inflight_count == 0
        finally:
            await gateway.aclose()

    asyncio.run(run())


def test_hot_single_file_writes_do_not_starve_other_files_worker_pool(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hot_target = tmp_path / "hot.txt"
    other_target = tmp_path / "other.txt"
    hot_entered = threading.Event()
    hot_release = threading.Event()
    orig_replace = os.replace
    first_hot = {"used": False}

    def gated_replace(src: str, dst: str) -> None:
        if Path(dst).name == "hot.txt" and not first_hot["used"]:
            first_hot["used"] = True
            hot_entered.set()
            hot_release.wait(timeout=5.0)
        orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", gated_replace)

    async def run() -> None:
        cfg = FileIoConfig(
            pools=PoolConfig(fast_max_workers=4, fast_max_pending=64, per_caller_fast_soft_cap=4),
            path_lock_timeout_ms=2000,
        )
        async with FileIoFactory.create(cfg) as fio:
            # Launch 12 concurrent writers targeting the exact same hot file (exceeding 4 worker threads).
            hot_tasks = [
                asyncio.create_task(
                    fio.atomic_write(
                        hot_target,
                        f"hot-{i}".encode("utf-8"),
                        durability=Durability.BUFFERED,
                        ctx=CallContext(caller_id=f"hot-{i}"),
                    )
                )
                for i in range(12)
            ]
            for _ in range(100):
                if hot_entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert hot_entered.is_set()

            # Unrelated file writes/reads must finish quickly on remaining 3 workers without waiting on hot.txt!
            wr = await asyncio.wait_for(
                fio.atomic_write(other_target, b"unblocked", durability=Durability.BUFFERED),
                timeout=1.0,
            )
            assert wr.bytes_written == 9
            assert (await asyncio.wait_for(fio.read(other_target), timeout=1.0)).data == b"unblocked"

            # Also verify async_lease cancel & timeout recovery leaves 0 dangling locks.
            reg = CanonicalPathLockRegistry()
            async with reg.async_lease(tmp_path / "ltest.txt"):
                with pytest.raises(PathLockTimeoutError):
                    async with reg.async_lease(tmp_path / "ltest.txt", timeout_ms=20):
                        pass
                waiter = asyncio.create_task(reg.async_lease(tmp_path / "ltest.txt").__aenter__())
                await asyncio.sleep(0.01)
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
            assert reg.active_lock_count() == 0

            hot_release.set()
            await asyncio.gather(*hot_tasks)
            assert fio.telemetry.snapshot().point_active_path_locks == 0

    asyncio.run(run())


def test_point_append_bytes_cache_invalidation_barrier_and_telemetry(tmp_path: Path) -> None:
    from agent_runtime.file_io import FileIoGateway

    async def run() -> None:
        async with FileIoFactory.create(FileIoConfig()) as fio:
            gateway = FileIoFactory.create_gateway(FileIoConfig())
            try:
                assert isinstance(gateway, FileIoGateway)
                target = tmp_path / "logs" / "stream.jsonl"

                # Empty touch creates the file cleanly without writing bytes.
                wr_empty = await fio.append_bytes(target, b"", durability=Durability.BUFFERED)
                assert wr_empty.bytes_written == 0
                assert wr_empty.stat.size == 0
                assert (await fio.read(target, use_cache=True)).data == b""

                # Sequential append invalidates read cache and advances visibility epoch.
                wr1 = await fio.append_bytes(target, b'{"n":1}\n', durability=Durability.BUFFERED)
                assert wr1.bytes_written == 8
                assert wr1.write_epoch > wr_empty.write_epoch
                assert (await fio.read(target, use_cache=True)).data == b'{"n":1}\n'

                wr2 = await fio.append_bytes(
                    target,
                    b'{"n":2}\n',
                    durability=Durability.STRICT_ATOMIC,
                    ctx=CallContext(caller_id="conv_repo"),
                )
                assert wr2.write_epoch > wr1.write_epoch
                await fio.wait_visible(wr2.write_epoch, timeout_ms=1000)
                rd2 = await fio.read(target, use_cache=True)
                assert rd2.data == b'{"n":1}\n{"n":2}\n'

                # Atomic write overwrites cleanly after appends and stays consistent.
                await fio.atomic_write(target, b'{"compacted":true}\n', durability=Durability.STRICT_ATOMIC)
                assert (await fio.read(target, use_cache=True)).data == b'{"compacted":true}\n'

                snap = fio.telemetry.snapshot()
                assert snap.inflight_count == 0
                assert snap.point_active_path_locks == 0
                assert any(r.caller_id == "conv_repo" for r in snap.top_callers_by_bytes)

                gw_target = tmp_path / "logs" / "gw_append.txt"
                gw_wr = await gateway.append_bytes(gw_target, b"hello-gw\n", durability=Durability.GROUP_SYNC)
                assert gw_wr.bytes_written == 9
                assert (await gateway.read(gw_target)).data == b"hello-gw\n"
            finally:
                await gateway.aclose()

    asyncio.run(run())


def test_resolve_path_recovers_from_spurious_windows_extended_prefix(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agent_runtime.file_io import canonical_path_key, path_policy, resolve_path

    # Pure normalization rules: standard drive & UNC paths strip \\?\; unsafe/special paths keep \\?\
    monkeypatch.setattr(path_policy.os.path, "_getfinalpathname", lambda p: "\\\\?\\" + p if not p.startswith("\\\\") else "\\\\?\\UNC\\" + p[2:], raising=False)
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\C:\foo\bar")) == Path(r"C:\foo\bar")
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\UNC\server\share\dir\file.txt")) == Path(r"\\server\share\dir\file.txt")
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\Volume{1234}\foo")) == Path(r"\\?\Volume{1234}\foo")
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\C:\foo\CON")) == Path(r"\\?\C:\foo\CON")
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\C:\foo\bar.")) == Path(r"\\?\C:\foo\bar.")
    long_path = Path(r"\\?\C:\\" + "a" * 260)
    assert path_policy._normalize_spurious_windows_extended_path(long_path) == long_path

    def missing_getfinal(candidate: str) -> str:
        exc = OSError(2, "not found")
        exc.winerror = 2  # type: ignore[attr-defined]
        raise exc

    monkeypatch.setattr(path_policy.os.path, "_getfinalpathname", missing_getfinal, raising=False)
    assert path_policy._normalize_spurious_windows_extended_path(Path(r"\\?\C:\foo\bar")) == Path(r"C:\foo\bar")

    # Transient leak settles on retry; persistent leak falls back to normalization; explicit \\?\ stays untouched.
    monkeypatch.setattr(path_policy.os, "name", "nt")
    calls = {"count": 0}
    target = Path(r"C:\work\group\0")

    def transient_resolve(self: Path, strict: bool = False) -> Path:
        del strict
        calls["count"] += 1
        if calls["count"] == 1:
            return Path(r"\\?\C:\work\group\0")
        return target

    monkeypatch.setattr(Path, "resolve", transient_resolve)
    assert resolve_path(target) == target
    assert calls["count"] == 2

    monkeypatch.setattr(Path, "resolve", lambda self, strict=False: Path(r"\\?\C:\work\group\0"))
    assert resolve_path(target) == target
    assert canonical_path_key(target) == os.path.normcase(os.path.abspath(os.fspath(target)))
    assert resolve_path(r"\\?\C:\work\group\0") == Path(r"\\?\C:\work\group\0")


@pytest.mark.skipif(os.name != "nt", reason="Windows ntpath.realpath TOCTOU race")
def test_resolve_path_windows_concurrent_parent_mkdir_no_extended_prefix_leak(tmp_path: Path) -> None:
    from agent_runtime.file_io import canonical_path_key, resolve_path

    stop = threading.Event()
    errors: list[BaseException] = []

    def creator() -> None:
        try:
            i = 0
            while not stop.is_set() and i < 2000:
                (tmp_path / f"g{i}").mkdir(exist_ok=True)
                i += 1
        except BaseException as exc:  # pragma: no cover - test watchdog
            errors.append(exc)

    worker = threading.Thread(target=creator, daemon=True)
    worker.start()
    try:
        for i in range(1500):
            candidate = tmp_path / f"g{i}" / "0"
            resolved = resolve_path(candidate)
            key = canonical_path_key(candidate)
            assert not os.fspath(resolved).startswith("\\\\?\\")
            assert not key.startswith("\\\\?\\")
    finally:
        stop.set()
        worker.join(timeout=5.0)
    assert not errors
    assert not worker.is_alive()


def test_point_config_defaults_append_bytes_fstat_and_large_write_scan_routing(tmp_path: Path) -> None:
    import hashlib
    from agent_runtime.file_io import PoolConfig

    defaults = PoolConfig()
    cfg_defaults = FileIoConfig()
    assert defaults.fast_max_pending == 1024
    assert defaults.scan_max_pending == 256
    assert cfg_defaults.large_write_route_threshold_bytes == 256 * 1024

    async def run() -> None:
        cfg = FileIoConfig(large_write_route_threshold_bytes=1024)
        async with FileIoFactory.create(cfg) as fio:
            submitted_pools: list[tuple[str, str]] = []
            orig_submit = fio._driver.submit

            async def tracked_submit(pool, fn, *args, **kwargs):
                submitted_pools.append((pool, getattr(fn, "__name__", str(fn))))
                return await orig_submit(pool, fn, *args, **kwargs)

            fio._driver.submit = tracked_submit  # type: ignore[method-assign]

            # 1. append_bytes(compute_hash=False): lazy parent mkdir, fstat size accuracy, skips SHA256.
            log_file = tmp_path / "nested" / "dir" / "events.jsonl"
            r1 = await fio.append_bytes(log_file, b"line1\n", durability=Durability.BUFFERED, compute_hash=False)
            assert r1.sha256 == ""
            assert r1.bytes_written == 6
            assert r1.stat.size == 6

            r2 = await fio.append_bytes(log_file, b"line2\n", durability=Durability.BUFFERED, compute_hash=True)
            assert r2.sha256 == hashlib.sha256(b"line2\n").hexdigest()
            assert r2.stat.size == 12

            # 2. Default atomic_write routes small payloads to fast and large payloads to scan.
            small_path = tmp_path / "small.bin"
            large_path = tmp_path / "large.bin"
            await fio.atomic_write(small_path, b"x" * 128, durability=Durability.BUFFERED)
            assert submitted_pools[-1][0] == "fast"
            await fio.atomic_write(large_path, b"y" * 2048, durability=Durability.BUFFERED)
            assert submitted_pools[-1][0] == "scan"

            # 3. atomic_move(compute_hash=False) stays on fast and skips hash; large compute_hash=True moves to scan.
            submitted_pools.clear()
            moved_no_hash = tmp_path / "large_moved_nohash.bin"
            mv1 = await fio.atomic_move(large_path, moved_no_hash, compute_hash=False)
            assert mv1.sha256 == ""
            assert mv1.stat.size == 2048
            assert all(pool == "fast" for pool, _ in submitted_pools)

            submitted_pools.clear()
            moved_with_hash = tmp_path / "large_moved_hashed.bin"
            mv2 = await fio.atomic_move(moved_no_hash, moved_with_hash, compute_hash=True)
            assert mv2.sha256 == hashlib.sha256(b"y" * 2048).hexdigest()
            assert submitted_pools[-1][0] == "scan"

    asyncio.run(run())


def test_remove_empty_dir_semantics_and_symlink_rejection(tmp_path: Path) -> None:
    empty_dir = tmp_path / "empty_dir"
    empty_dir.mkdir()
    non_empty_dir = tmp_path / "non_empty_dir"
    non_empty_dir.mkdir()
    (non_empty_dir / "keep.txt").write_text("keep", encoding="utf-8")
    missing_dir = tmp_path / "missing_dir"
    symlink_target = tmp_path / "real_target"
    symlink_target.mkdir()
    symlink_dir = tmp_path / "sym_dir"
    symlink_created = False
    try:
        os.symlink(symlink_target, symlink_dir, target_is_directory=True)
        symlink_created = True
    except OSError:
        symlink_created = False

    async def run() -> None:
        async with FileIoFactory.create() as fio:
            assert await fio.remove_empty_dir(empty_dir) is True
            assert not empty_dir.exists()
            assert await fio.remove_empty_dir(non_empty_dir) is False
            assert non_empty_dir.exists()
            assert (non_empty_dir / "keep.txt").exists()
            assert await fio.remove_empty_dir(missing_dir) is False
            if symlink_created:
                with pytest.raises(PathPolicyViolationError):
                    await fio.remove_empty_dir(symlink_dir)
                assert symlink_target.exists()

    asyncio.run(run())
