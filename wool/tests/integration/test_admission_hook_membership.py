"""End-to-end tests for the ``on_admission`` hook across membership changes (#487).

These are targeted standalone tests rather than pairwise scenarios: the
hook's contract is temporal — a worker joining, leaving, rejoining, or
being refreshed while a pool runs — and the scenario matrix composes
static arrangements resolved once at build time. Each test drives a
durable pool fed by its own ``LocalDiscovery`` namespace with real
``LocalWorker`` processes, publishing and dropping workers mid-run.
Worker-side ordering is witnessed through ``record_event``, which logs
``"<label> <pid>"`` lines from the worker that ran it.
"""

import asyncio
import uuid
import warnings
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextlib import suppress
from dataclasses import replace
from pathlib import Path

import pytest

import wool
from wool.runtime.discovery.local import LocalDiscovery
from wool.runtime.loadbalancer.roundrobin import RoundRobinLoadBalancer
from wool.runtime.worker.local import LocalWorker
from wool.runtime.worker.pool import WorkerPool

from . import routines
from .conftest import _DirectDiscovery
from .conftest import _stop_all
from .conftest import poll_dispatch_until_pid
from .conftest import poll_until

pytestmark = pytest.mark.integration

_TIMEOUT = 30


@asynccontextmanager
async def _namespace(count: int) -> AsyncIterator[tuple]:
    """Start ``count`` unannounced workers and open a fresh namespace.

    Yields ``(discovery, publisher, workers)``. Nothing is published:
    each test announces the workers it wants, when it wants them. Every
    worker is stopped on exit.
    """
    workers = [LocalWorker() for _ in range(count)]
    try:
        for worker in workers:
            await worker.start()
        with LocalDiscovery(f"admission-hook-{uuid.uuid4().hex[:12]}") as discovery:
            publisher = discovery.publisher
            async with publisher:
                try:
                    yield discovery, publisher, workers
                finally:
                    for worker in workers:
                        with suppress(KeyError):
                            await publisher.publish("worker-dropped", worker.metadata)
    finally:
        await _stop_all(workers)


def _pool(discovery, hook) -> WorkerPool:
    """Build an eager, durable pool over ``discovery`` running ``hook``."""
    return WorkerPool(
        discovery=_DirectDiscovery(discovery),
        loadbalancer=RoundRobinLoadBalancer,
        lazy=False,
        on_admission=hook,
    )


def _member_uids() -> set[uuid.UUID]:
    """Return the uids the ambient pool's proxy currently holds.

    Membership is read rather than probed by dispatch: a routed
    dispatch in flight when discovery drops its worker can hang rather
    than fail, so eviction is observed without one.
    """
    proxy = wool.__proxy__.get()
    assert proxy is not None
    return {metadata.uid for metadata in proxy.workers}


def _log(path: Path) -> list[tuple[str, int]]:
    """Parse a ``record_event`` log into ``(label, pid)`` pairs."""
    if not path.exists():
        return []
    entries = []
    for line in path.read_text().splitlines():
        label, pid = line.split()
        entries.append((label, int(pid)))
    return entries


class TestWorkerPool:
    @pytest.mark.asyncio
    async def test_on_admission_should_run_hook_for_late_joining_worker(self, tmp_path):
        """Test a worker discovered mid-run is set up before routed work.

        Given:
            A running durable pool over a LocalDiscovery namespace that
            admitted one worker at start, with an on_admission hook that
            records each admitted uid and, for a late worker, waits on a
            test-controlled event before recording a worker-side "hook"
            event through its handle
        When:
            A second worker is started and published while the pool
            runs, and routed record_event dispatches are issued across
            both workers while its hook is still blocked
        Then:
            It should run the hook exactly once for the late worker, hold
            the routed dispatches to it until the hook finished, and log
            the late worker's "hook" event before any of its "routed"
            events
        """
        log = tmp_path / "events.log"
        admitted: list[uuid.UUID] = []
        started: dict[uuid.UUID, asyncio.Event] = {}
        release = asyncio.Event()
        late_uid: uuid.UUID | None = None

        async def hook(worker: wool.AdmittedWorker) -> None:
            admitted.append(worker.uid)
            started.setdefault(worker.uid, asyncio.Event()).set()
            if worker.uid == late_uid:
                await release.wait()
            await worker.dispatch(routines.record_event, str(log), "hook")

        async with asyncio.timeout(_TIMEOUT):
            async with _namespace(2) as (discovery, publisher, (early, late)):
                await publisher.publish("worker-added", early.metadata)
                async with _pool(discovery, hook):
                    # Arrange
                    await poll_until(
                        lambda: _log(log),
                        lambda entries: ("hook", early.metadata.pid) in entries,
                        description="the early worker's hook never ran",
                        timeout=15.0,
                    )
                    late_uid = late.metadata.uid
                    started[late_uid] = asyncio.Event()

                    # Act
                    await publisher.publish("worker-added", late.metadata)
                    await asyncio.wait_for(started[late_uid].wait(), timeout=15)
                    routed = [
                        asyncio.create_task(routines.record_event(str(log), "routed"))
                        for _ in range(4)
                    ]
                    await poll_until(
                        lambda: _log(log).count(("routed", early.metadata.pid)),
                        lambda count: count == 2,
                        description="the early worker's routed share never ran",
                        timeout=15.0,
                    )
                    held = ("routed", late.metadata.pid) not in _log(log)
                    release.set()
                    await asyncio.gather(*routed)

                    # Assert
                    assert held
                    assert admitted.count(late_uid) == 1
                    entries = _log(log)
                    late_entries = [
                        label for label, pid in entries if pid == late.metadata.pid
                    ]
                    assert late_entries == ["hook", "routed", "routed"]

    @pytest.mark.asyncio
    async def test_on_admission_should_cancel_hook_when_worker_dropped(self):
        """Test dropping a worker mid-hook cancels it and retires its handle.

        Given:
            A running durable pool over two published workers, with an
            on_admission hook that stashes each handle and, for one
            worker, blocks until cancelled while recording the
            cancellation
        When:
            The blocked worker is dropped from discovery
        Then:
            It should cancel that worker's hook, raise WorkerDeparted
            from a dispatch through its stashed handle, and keep routing
            dispatches to the remaining worker
        """
        handles: dict[uuid.UUID, wool.AdmittedWorker] = {}
        blocked = asyncio.Event()
        cancelled = asyncio.Event()

        async with asyncio.timeout(_TIMEOUT):
            async with _namespace(2) as (discovery, publisher, (kept, dropped)):

                async def hook(worker: wool.AdmittedWorker) -> None:
                    handles[worker.uid] = worker
                    if worker.uid != dropped.metadata.uid:
                        return
                    blocked.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                        raise

                await publisher.publish("worker-added", kept.metadata)
                await publisher.publish("worker-added", dropped.metadata)
                async with _pool(discovery, hook):
                    # Arrange
                    await asyncio.wait_for(blocked.wait(), timeout=15)
                    handle = handles[dropped.metadata.uid]

                    # Act
                    await publisher.publish("worker-dropped", dropped.metadata)

                    # Assert
                    await asyncio.wait_for(cancelled.wait(), timeout=15)
                    with pytest.raises(wool.WorkerDeparted) as departed:
                        await handle.dispatch(routines.worker_pid)
                    assert departed.value.uid == dropped.metadata.uid
                    pids = [await routines.worker_pid() for _ in range(4)]
                    assert pids == [kept.metadata.pid] * 4

    @pytest.mark.asyncio
    async def test_on_admission_should_rerun_hook_on_readmission_only(self):
        """Test a re-added worker reruns the hook and a refresh does not.

        Given:
            A running durable pool over one published worker whose
            on_admission hook has run once, counting runs per uid
        When:
            The worker is dropped, re-published with the same metadata,
            and then refreshed by a worker-updated event that points its
            uid at a second live worker
        Then:
            It should run the hook a second time for the re-admission
            and not again for the refresh, which dispatch is observed to
            follow
        """
        runs: Counter[uuid.UUID] = Counter()

        async def hook(worker: wool.AdmittedWorker) -> None:
            runs[worker.uid] += 1

        async with asyncio.timeout(_TIMEOUT):
            async with _namespace(2) as (discovery, publisher, (worker, spare)):
                uid = worker.metadata.uid
                await publisher.publish("worker-added", worker.metadata)
                async with _pool(discovery, hook):
                    # Arrange
                    await poll_until(
                        lambda: runs[uid],
                        lambda count: count == 1,
                        description="the initial admission's hook never ran",
                    )

                    # Act — re-admission
                    await publisher.publish("worker-dropped", worker.metadata)
                    await poll_until(
                        _member_uids,
                        lambda uids: uid not in uids,
                        description="worker-dropped never evicted the worker",
                        timeout=15.0,
                    )
                    await publisher.publish("worker-added", worker.metadata)

                    # Assert — re-admission
                    await poll_until(
                        lambda: runs[uid],
                        lambda count: count == 2,
                        description="the re-admission's hook never ran",
                        timeout=15.0,
                    )

                    # Act — refresh
                    updated = replace(spare.metadata, uid=uid)
                    await publisher.publish("worker-updated", updated)
                    await poll_dispatch_until_pid(
                        spare.metadata.pid,
                        "the worker-updated event never propagated",
                    )

                    # Assert — refresh
                    assert runs == Counter({uid: 2})

    @pytest.mark.asyncio
    async def test___aexit___should_cancel_pending_hook_without_warning(self):
        """Test exiting the pool promptly cancels a hook still running.

        Given:
            A running durable pool over one published worker whose
            on_admission hook blocks until cancelled, recording the
            cancellation
        When:
            The pool's context is exited while the hook is still blocked
        Then:
            It should complete the exit promptly, cancel the hook, and
            emit no AdmissionHookWarning
        """
        blocked = asyncio.Event()
        cancelled = asyncio.Event()

        async def hook(worker: wool.AdmittedWorker) -> None:
            blocked.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        async with asyncio.timeout(_TIMEOUT):
            async with _namespace(1) as (discovery, publisher, (worker,)):
                await publisher.publish("worker-added", worker.metadata)
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    pool = _pool(discovery, hook)
                    await pool.__aenter__()
                    try:
                        # Arrange
                        await asyncio.wait_for(blocked.wait(), timeout=15)
                    except BaseException:
                        await pool.__aexit__(None, None, None)
                        raise

                    # Act
                    async with asyncio.timeout(10):
                        await pool.__aexit__(None, None, None)

                # Assert
                assert cancelled.is_set()
                assert not [
                    w
                    for w in caught
                    if issubclass(w.category, wool.AdmissionHookWarning)
                ]
