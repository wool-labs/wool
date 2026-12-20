"""End-to-end tests for the ``on_admission`` hook of `wool.WorkerPool` (#487).

The unit suite pins the proxy's bookkeeping — when the hook starts, what
it holds, and how it ends. Only real workers can witness what the hook
promises on the far side of the wire: that its own work reaches a
worker before anything the balancer routes there, that a slow hook on
one worker leaves the others serving, and that a stream opened through
the handle keeps running on its worker after the hook returns.

Worker-side order is observed through a log file each worker appends
to, so the assertions read what the workers did rather than when the
client saw replies. Pools are entered with ``lazy=False`` so the proxy
starts, and the hooks run, at entry rather than at the first dispatch.
"""

import asyncio
import warnings

import pytest

import wool

from . import routines
from .conftest import poll_until

pytestmark = pytest.mark.integration

#: The same bound the other integration modules run under, so a worker
#: child that wedges before reporting its metadata, or a hook that never
#: releases, fails the test rather than hanging it.
_INTEGRATION_TIMEOUT = 30


def _read_log(path) -> list[tuple[str, int]]:
    """Return the ``(label, pid)`` entries of a worker-side log, in order."""
    if not path.exists():
        return []
    entries = []
    for line in path.read_text().splitlines():
        label, pid = line.rsplit(" ", 1)
        entries.append((label, int(pid)))
    return entries


class TestWorkerPool:
    @pytest.mark.asyncio
    async def test___init___should_run_hook_work_before_routed_dispatch_on_each_worker(
        self, retry_grpc_internal, tmp_path
    ):
        """Test the hook's work reaches each worker before routed work.

        Given:
            A pool of two workers whose ``on_admission`` hook records an
            event on its worker through the handle, after a gate the
            test holds closed.
        When:
            Routed dispatches that record events are issued while every
            hook is held, and the gate is then opened.
        Then:
            Every worker should log its hook event before any routed
            event, and every worker should have served routed work.
        """

        async def body():
            # Arrange
            log = tmp_path / f"order-{id(body)}.log"
            gate = asyncio.Event()
            entered = set()

            async def hook(worker: wool.AdmittedWorker) -> None:
                entered.add(worker.uid)
                await gate.wait()
                await worker.dispatch(routines.record_event, str(log), "hook")

            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(
                    spawn=2, lazy=False, on_admission=hook
                ) as pool:
                    await poll_until(
                        lambda: len(entered),
                        lambda count: count == 2,
                        description="both hooks never started",
                        timeout=15.0,
                    )
                    routed = [
                        asyncio.create_task(
                            pool.dispatch(routines.record_event, str(log), "routed")
                        )
                        for _ in range(8)
                    ]
                    await asyncio.sleep(0.2)

                    # Act
                    gate.set()
                    await asyncio.gather(*routed)

            # Assert
            entries = _read_log(log)
            hook_pids = {pid for label, pid in entries if label == "hook"}
            routed_pids = {pid for label, pid in entries if label == "routed"}
            assert len(hook_pids) == 2
            assert routed_pids == hook_pids
            for pid in hook_pids:
                labels = [label for label, p in entries if p == pid]
                assert labels[0] == "hook"
                assert labels.count("hook") == 1

        await retry_grpc_internal(body)

    @pytest.mark.asyncio
    async def test___init___should_not_delay_other_workers_when_one_hook_is_slow(
        self, retry_grpc_internal
    ):
        """Test a hook held on one worker leaves the other worker serving.

        Given:
            A pool of two workers whose ``on_admission`` hook blocks, on
            an event the test controls, for the first worker admitted
            only.
        When:
            Routed dispatches are issued while that hook is blocked.
        Then:
            One should complete on the other worker while the first
            worker's hook is still blocked, and the rest should complete
            once it is released.
        """

        async def body():
            # Arrange
            release = asyncio.Event()
            pids = {}
            order = []
            finished = set()

            async def hook(worker: wool.AdmittedWorker) -> None:
                order.append(worker.uid)
                try:
                    pids[worker.uid] = await worker.dispatch(routines.worker_pid)
                    if order[0] == worker.uid:
                        await release.wait()
                finally:
                    finished.add(worker.uid)

            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(
                    spawn=2, lazy=False, on_admission=hook
                ) as pool:
                    await poll_until(
                        lambda: (len(pids), len(finished)),
                        lambda state: state == (2, 1),
                        description="the unblocked hook never finished",
                        timeout=15.0,
                    )
                    slow, fast = order
                    routed = [
                        asyncio.create_task(pool.dispatch(routines.worker_pid))
                        for _ in range(4)
                    ]

                    # Act
                    done, _ = await asyncio.wait(
                        routed, return_when=asyncio.FIRST_COMPLETED
                    )
                    first = next(iter(done)).result()
                    slow_hook_running = slow not in finished
                    release.set()
                    results = await asyncio.gather(*routed)

            # Assert
            assert first == pids[fast]
            assert slow_hook_running
            assert set(results) <= {pids[slow], pids[fast]}

        await retry_grpc_internal(body)


class TestAdmittedWorker:
    @pytest.mark.asyncio
    async def test_dispatch_should_keep_stream_open_after_hook_returns(
        self, retry_grpc_internal, tmp_path
    ):
        """Test a stream opened through the handle outlives the hook.

        Given:
            A pool of two workers whose ``on_admission`` hook opens an
            anchor stream through the handle, waits for it to report
            ready, stashes it, and returns.
        When:
            Routed dispatches run after every hook has returned, and the
            stashed streams are then closed.
        Then:
            The routed dispatches should succeed with every anchor still
            open, and closing the streams should close the anchor on
            each worker.
        """

        async def body():
            # Arrange
            log = tmp_path / f"anchor-{id(body)}.log"
            streams = {}
            finished = set()

            async def hook(worker: wool.AdmittedWorker) -> None:
                stream = worker.dispatch(routines.admission_anchor, str(log), "anchor")
                assert await anext(stream) == "ready"
                streams[worker.uid] = stream
                finished.add(worker.uid)

            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(
                    spawn=2, lazy=False, on_admission=hook
                ) as pool:
                    await poll_until(
                        lambda: len(finished),
                        lambda count: count == 2,
                        description="both hooks never returned",
                        timeout=15.0,
                    )

                    # Act
                    routed = await asyncio.gather(
                        *(pool.dispatch(routines.worker_pid) for _ in range(4))
                    )
                    while_held = _read_log(log)
                    for stream in streams.values():
                        await stream.aclose()
                    after_close = await poll_until(
                        lambda: _read_log(log),
                        lambda entries: (
                            sum(label == "anchor-close" for label, _ in entries) == 2
                        ),
                        description="anchors never closed on their workers",
                    )

            # Assert
            opened = {pid for label, pid in while_held if label == "anchor-open"}
            closed = {pid for label, pid in after_close if label == "anchor-close"}
            assert len(opened) == 2
            assert not any(label == "anchor-close" for label, _ in while_held)
            assert set(routed) <= opened
            assert closed == opened

        await retry_grpc_internal(body)

    @pytest.mark.asyncio
    async def test_dispatch_should_reach_only_its_worker_for_both_routine_shapes(
        self, retry_grpc_internal, tmp_path
    ):
        """Test coroutine and async-generator dispatch land on the handle's worker.

        Given:
            A pool of two workers whose ``on_admission`` hook dispatches
            a coroutine routine and an async-generator routine through
            the handle, several times each.
        When:
            Every hook has returned.
        Then:
            Each worker uid should map to a single pid, the generator
            should have run on that same pid, the two uids should map to
            different pids, and ``asend`` through the handle should echo.
        """

        async def body():
            # Arrange
            log = tmp_path / f"shapes-{id(body)}.log"
            coroutine_pids = {}
            stream_pids = {}
            echoes = {}

            async def hook(worker: wool.AdmittedWorker) -> None:
                coroutine_pids[worker.uid] = {
                    await worker.dispatch(routines.worker_pid) for _ in range(3)
                }
                label = f"shape-{worker.uid}"
                stream = worker.dispatch(routines.admission_anchor, str(log), label)
                await anext(stream)
                await stream.aclose()
                stream_pids[worker.uid] = {
                    pid for entry, pid in _read_log(log) if entry == f"{label}-open"
                }
                echo = worker.dispatch(routines.echo_send, 1)
                await anext(echo)
                echoes[worker.uid] = await echo.asend("ping")
                await echo.aclose()

            # Act
            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(spawn=2, lazy=False, on_admission=hook):
                    await poll_until(
                        lambda: len(echoes),
                        lambda count: count == 2,
                        description="both hooks never returned",
                        timeout=15.0,
                    )

            # Assert
            assert len(coroutine_pids) == 2
            for uid, pids in coroutine_pids.items():
                assert len(pids) == 1
                assert stream_pids[uid] == pids
                assert echoes[uid] == "ping"
            first, second = coroutine_pids.values()
            assert first != second

        await retry_grpc_internal(body)


class TestAdmissionHookWarning:
    @pytest.mark.asyncio
    async def test_hook_failure_should_warn_and_release_routed_dispatch(
        self, retry_grpc_internal
    ):
        """Test a failing hook warns and leaves its worker serving.

        Given:
            A pool of two workers whose ``on_admission`` hook raises.
        When:
            Routed dispatches are issued after both hooks have failed.
        Then:
            An `AdmissionHookWarning` naming each worker's uid should be
            emitted, and the routed dispatches should succeed on both
            workers.
        """

        async def body():
            # Arrange
            uids = set()

            async def hook(worker: wool.AdmittedWorker) -> None:
                uids.add(worker.uid)
                raise RuntimeError("hook failed")

            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                    async with wool.WorkerPool(
                        spawn=2, lazy=False, on_admission=hook
                    ) as pool:
                        await poll_until(
                            lambda: [
                                w
                                for w in caught
                                if issubclass(w.category, wool.AdmissionHookWarning)
                            ],
                            lambda found: len(found) == 2,
                            description="hooks never warned",
                            timeout=15.0,
                        )

                        # Act
                        routed = await asyncio.gather(
                            *(pool.dispatch(routines.worker_pid) for _ in range(6))
                        )

            # Assert
            hook_warnings = [
                str(w.message)
                for w in caught
                if issubclass(w.category, wool.AdmissionHookWarning)
            ]
            assert len(hook_warnings) == 2
            for uid in uids:
                assert any(str(uid) in message for message in hook_warnings)
            assert all("hook failed" in message for message in hook_warnings)
            assert len(set(routed)) == 2

        await retry_grpc_internal(body)
