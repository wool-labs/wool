import asyncio
import uuid

import pytest
from pytest_mock import MockerFixture

import wool
import wool.runtime.worker.proxy as wp
from wool import protocol
from wool.runtime.discovery.base import DiscoveryEvent
from wool.runtime.worker.admission import AdmissionHookWarning
from wool.runtime.worker.admission import AdmittedWorker
from wool.runtime.worker.admission import WorkerDeparted
from wool.runtime.worker.connection import TransientRpcError
from wool.runtime.worker.connection import WorkerConnection
from wool.runtime.worker.metadata import WorkerMetadata


@wool.routine
async def _add(a=0, b=0):
    """Return the sum of two arguments."""
    return a + b


@wool.routine
async def _count(n=0):
    """Yield the integers below ``n``."""
    for i in range(n):
        yield i


async def _undecorated():
    """Return nothing; carries no ``wool.routine`` marker."""


def _worker(port: int) -> WorkerMetadata:
    """Build admissible worker metadata on a distinct address."""
    return WorkerMetadata(
        uid=uuid.uuid4(),
        address=f"127.0.0.1:{port}",
        pid=port,
        version=protocol.__version__,
    )


def _connection(mocker: MockerFixture, *frames):
    """Build a mock connection whose every dispatch streams ``frames``."""

    async def stream():
        for frame in frames:
            yield frame

    connection = mocker.MagicMock(spec=WorkerConnection)
    connection.dispatch = mocker.AsyncMock(
        side_effect=lambda task, *, timeout=None: stream()
    )
    connection.close = mocker.AsyncMock()
    return connection


def _connect(mocker: MockerFixture, connections: dict[str, object]) -> None:
    """Patch `WorkerConnection` to hand out a connection per worker address."""
    mocker.patch.object(
        wp,
        "WorkerConnection",
        side_effect=lambda address, *args, **kwargs: connections[address],
    )


class _Recorder:
    """An admission hook recording every handle it receives.

    When ``body`` is given it is awaited with each handle before the
    hook returns, so a test can run work inside the hook.
    """

    def __init__(self, body=None):
        self.handles: list[AdmittedWorker] = []
        self._body = body
        self._changed = asyncio.Event()

    async def __call__(self, handle: AdmittedWorker) -> None:
        self.handles.append(handle)
        self._changed.set()
        if self._body is not None:
            await self._body(handle)

    async def wait(self, count: int, *, timeout: float = 2.0) -> list[AdmittedWorker]:
        async with asyncio.timeout(timeout):
            while len(self.handles) < count:
                self._changed.clear()
                await self._changed.wait()
        return self.handles

    def of(self, metadata: WorkerMetadata) -> AdmittedWorker:
        return next(h for h in self.handles if h.uid == metadata.uid)


class _QueueDiscovery:
    """A discovery stream a test feeds one event at a time."""

    def __init__(self):
        self._queue: asyncio.Queue[DiscoveryEvent] = asyncio.Queue()

    def add(self, metadata: WorkerMetadata) -> None:
        self._queue.put_nowait(DiscoveryEvent("worker-added", metadata=metadata))

    def drop(self, metadata: WorkerMetadata) -> None:
        self._queue.put_nowait(DiscoveryEvent("worker-dropped", metadata=metadata))

    def __aiter__(self):
        return self._events()

    async def _events(self):
        while True:
            yield await self._queue.get()


async def _until(predicate, *, timeout: float = 2.0) -> None:
    """Yield to the event loop until ``predicate()`` holds, or fail."""
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0)


async def _started(proxy_factory, recorder, workers):
    """Start a proxy over static ``workers`` and wait for every admission."""
    proxy = proxy_factory(workers=workers, on_admission=recorder, lazy=False)
    await proxy.start()
    await recorder.wait(len(workers))
    return proxy


class TestAdmittedWorker:
    @pytest.mark.asyncio
    async def test_metadata_should_return_the_admitted_workers_metadata(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test the handle carries the admitted worker's metadata.

        Given:
            A started proxy with one static worker and an admission hook.
        When:
            The hook's handle is read for its metadata.
        Then:
            It should equal the metadata the worker was admitted with.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker)})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        result = recorder.handles[0].metadata

        # Assert
        assert result == worker

    @pytest.mark.asyncio
    async def test_uid_should_return_the_admitted_workers_uid(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test the handle carries the admitted worker's uid.

        Given:
            A started proxy with one static worker and an admission hook.
        When:
            The hook's handle is read for its uid.
        Then:
            It should equal the worker's uid.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker)})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        result = recorder.handles[0].uid

        # Assert
        assert result == worker.uid

    @pytest.mark.asyncio
    async def test___repr___should_name_the_workers_uid(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test the handle's repr identifies its worker.

        Given:
            A started proxy with one static worker and an admission hook.
        When:
            The hook's handle is rendered with repr.
        Then:
            It should name the worker's uid.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker)})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        result = repr(recorder.handles[0])

        # Assert
        assert result == f"AdmittedWorker(uid={worker.uid})"

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_type_error_when_routine_undecorated(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a handle refuses a callable that is not a routine.

        Given:
            A handle on an admitted worker.
        When:
            A plain coroutine function is dispatched through it.
        Then:
            It should raise TypeError without reaching the connection.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker)
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act & assert
        with pytest.raises(TypeError):
            recorder.handles[0].dispatch(_undecorated)
        connection.dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_dispatch_should_return_the_targeted_workers_result(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a coroutine routine dispatched through a handle.

        Given:
            A started proxy with two admitted workers, the round-robin
            balancer's first pick being the first, and a handle on the
            second.
        When:
            A coroutine routine is dispatched through the second
            worker's handle and awaited.
        Then:
            It should return the second worker's result, without
            dispatching to the first worker.
        """
        # Arrange
        first, second = _worker(50100), _worker(50101)
        first_connection = _connection(mocker, "first")
        second_connection = _connection(mocker, "second")
        _connect(
            mocker,
            {first.address: first_connection, second.address: second_connection},
        )
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [first, second])

        # Act
        result = await recorder.of(second).dispatch(_add, 1, 2)

        # Assert
        assert result == "second"
        second_connection.dispatch.assert_awaited_once()
        first_connection.dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_dispatch_should_send_nothing_until_awaited(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a handle dispatch is as lazy as a routine call.

        Given:
            A handle on an admitted worker.
        When:
            A coroutine routine is dispatched through it but not awaited.
        Then:
            It should not have reached the connection.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker, 3)
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        pending = recorder.handles[0].dispatch(_add, 1, 2)
        await asyncio.sleep(0)

        # Assert
        connection.dispatch.assert_not_called()
        pending.close()

    @pytest.mark.asyncio
    async def test_dispatch_should_send_the_routine_and_its_arguments(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test the task a handle sends describes the routine call.

        Given:
            A handle on an admitted worker.
        When:
            A coroutine routine is dispatched through it with positional
            and keyword arguments.
        Then:
            It should send a task carrying the routine and every
            argument.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker, 3)
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        await recorder.handles[0].dispatch(_add, 1, b=2)

        # Assert
        task = connection.dispatch.call_args.args[0]
        assert task.callable is _add
        assert task.args == (1,)
        assert task.kwargs == {"b": 2}

    @pytest.mark.asyncio
    async def test_dispatch_should_send_a_task_naming_the_owning_proxy(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test nested routines of a handle dispatch route through the pool.

        Given:
            A handle on a worker admitted by a started proxy.
        When:
            A coroutine routine is dispatched through the handle.
        Then:
            It should send a task whose proxy is the owning proxy, so
            the routine's nested calls are balanced across the pool.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker, 3)
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        proxy = await _started(proxy_factory, recorder, [worker])

        # Act
        await recorder.handles[0].dispatch(_add, 1, 2)

        # Assert
        task = connection.dispatch.call_args.args[0]
        assert task.proxy is proxy

    @pytest.mark.asyncio
    async def test_dispatch_should_yield_every_frame_when_routine_is_a_generator(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test an async generator routine iterated through a handle.

        Given:
            A handle on an admitted worker whose connection streams
            three frames.
        When:
            An async generator routine is dispatched through the handle
            and iterated to exhaustion.
        Then:
            It should yield each frame in order.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker, 0, 1, 2)})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])

        # Act
        result = [frame async for frame in recorder.handles[0].dispatch(_count, 3)]

        # Assert
        assert result == [0, 1, 2]

    @pytest.mark.asyncio
    async def test_dispatch_should_relay_asend_when_routine_is_a_generator(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a value sent into a handle's stream reaches the worker.

        Given:
            A handle on an admitted worker whose connection stream
            echoes every value sent into it.
        When:
            An async generator routine is dispatched through the handle,
            advanced once, and sent a value.
        Then:
            It should return the worker's echo of the sent value.
        """
        # Arrange
        worker = _worker(50100)

        async def echo():
            sent = yield "ready"
            while True:
                sent = yield f"echo:{sent}"

        connection = _connection(mocker)
        connection.dispatch.side_effect = lambda task, *, timeout=None: echo()
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])
        stream = recorder.handles[0].dispatch(_count, 3)
        await anext(stream)

        # Act
        result = await stream.asend("ping")

        # Assert
        assert result == "echo:ping"
        await stream.aclose()

    @pytest.mark.asyncio
    async def test_dispatch_should_relay_athrow_when_routine_is_a_generator(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test an exception thrown into a handle's stream reaches the worker.

        Given:
            A handle on an admitted worker whose connection stream
            catches a thrown ValueError and yields a report of it.
        When:
            An async generator routine is dispatched through the handle,
            advanced once, and thrown a ValueError.
        Then:
            It should return the worker's report of the exception.
        """
        # Arrange
        worker = _worker(50100)

        async def catcher():
            try:
                yield "ready"
            except ValueError as exc:
                yield f"caught:{exc}"

        connection = _connection(mocker)
        connection.dispatch.side_effect = lambda task, *, timeout=None: catcher()
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])
        stream = recorder.handles[0].dispatch(_count, 3)
        await anext(stream)

        # Act
        result = await stream.athrow(ValueError("boom"))

        # Assert
        assert result == "caught:boom"
        await stream.aclose()

    @pytest.mark.asyncio
    async def test_dispatch_should_close_the_worker_stream_on_aclose(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test closing a handle's stream closes the worker's stream.

        Given:
            A handle on an admitted worker whose connection stream
            records being closed.
        When:
            An async generator routine is dispatched through the handle,
            advanced once, and closed.
        Then:
            It should close the connection's stream.
        """
        # Arrange
        worker = _worker(50100)
        closed = asyncio.Event()

        async def endless():
            try:
                while True:
                    yield "frame"
            finally:
                closed.set()

        connection = _connection(mocker)
        connection.dispatch.side_effect = lambda task, *, timeout=None: endless()
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        await _started(proxy_factory, recorder, [worker])
        stream = recorder.handles[0].dispatch(_count, 3)
        await anext(stream)

        # Act
        await stream.aclose()

        # Assert
        assert closed.is_set()

    @pytest.mark.asyncio
    async def test_dispatch_should_complete_when_called_inside_the_running_hook(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test the admission hold does not apply to the hook's own handle.

        Given:
            A proxy whose admission hook dispatches through its handle
            and then stays running until released.
        When:
            The proxy starts and admits the worker.
        Then:
            It should complete the hook's dispatch while the hook is
            still running.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker, "warmed")})
        results: list = []
        dispatched, release = asyncio.Event(), asyncio.Event()

        async def body(handle):
            results.append(await handle.dispatch(_add, 1, 2))
            dispatched.set()
            await release.wait()

        recorder = _Recorder(body)
        proxy = proxy_factory(workers=[worker], on_admission=recorder, lazy=False)

        # Act
        await proxy.start()
        await asyncio.wait_for(dispatched.wait(), timeout=2)

        # Assert
        assert results == ["warmed"]
        release.set()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_transient_error_without_trying_another_worker(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a backpressure rejection through a handle is not retried.

        Given:
            A started proxy with two admitted workers, the second of
            which rejects every dispatch with a TransientRpcError.
        When:
            A coroutine routine is dispatched through the second
            worker's handle.
        Then:
            It should raise the TransientRpcError without dispatching to
            the first worker, and keep the second worker in the pool.
        """
        # Arrange
        first, second = _worker(50100), _worker(50101)
        first_connection = _connection(mocker, "first")
        second_connection = _connection(mocker)
        second_connection.dispatch.side_effect = TransientRpcError()
        _connect(
            mocker,
            {first.address: first_connection, second.address: second_connection},
        )
        recorder = _Recorder()
        proxy = await _started(proxy_factory, recorder, [first, second])

        # Act & assert
        with pytest.raises(TransientRpcError):
            await recorder.of(second).dispatch(_add, 1, 2)
        first_connection.dispatch.assert_not_called()
        assert second.uid in {metadata.uid for metadata in proxy.workers}

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_worker_departed_when_proxy_stopped(
        self, mocker: MockerFixture
    ):
        """Test a handle outlives its admission only to report departure.

        Given:
            A handle on a worker admitted by a proxy that has since
            stopped.
        When:
            A coroutine routine is dispatched through the handle.
        Then:
            It should raise WorkerDeparted carrying the worker's uid.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker, 3)
        _connect(mocker, {worker.address: connection})
        recorder = _Recorder()
        proxy = wp.WorkerProxy(workers=[worker], on_admission=recorder, lazy=False)
        await proxy.start()
        await recorder.wait(1)
        await proxy.stop()

        # Act & assert
        with pytest.raises(WorkerDeparted) as caught:
            await recorder.handles[0].dispatch(_add, 1, 2)
        assert caught.value.uid == worker.uid
        connection.dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_worker_departed_when_discovery_drops_worker(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a handle on a dropped worker reports its departure.

        Given:
            A started proxy whose discovery admitted a worker and then
            dropped it.
        When:
            A coroutine routine is dispatched through the worker's
            handle.
        Then:
            It should raise WorkerDeparted carrying the worker's uid.
        """
        # Arrange
        worker = _worker(50100)
        connection = _connection(mocker, 3)
        _connect(mocker, {worker.address: connection})
        discovery = _QueueDiscovery()
        recorder = _Recorder()
        proxy = proxy_factory(
            discovery=discovery, on_admission=recorder, lazy=False, quorum=0
        )
        await proxy.start()
        discovery.add(worker)
        await recorder.wait(1)
        discovery.drop(worker)
        await _until(lambda: not proxy.workers)

        # Act & assert
        with pytest.raises(WorkerDeparted) as caught:
            await recorder.handles[0].dispatch(_add, 1, 2)
        assert caught.value.uid == worker.uid
        connection.dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_worker_departed_when_worker_readmitted(
        self, mocker: MockerFixture, proxy_factory
    ):
        """Test a handle from an earlier admission stays departed.

        Given:
            A started proxy whose discovery admitted a worker, dropped
            it, and admitted it again, issuing a handle per admission.
        When:
            A coroutine routine is dispatched through the first
            admission's handle.
        Then:
            It should raise WorkerDeparted, while the second admission's
            handle still dispatches to the worker.
        """
        # Arrange
        worker = _worker(50100)
        _connect(mocker, {worker.address: _connection(mocker, 3)})
        discovery = _QueueDiscovery()
        recorder = _Recorder()
        proxy = proxy_factory(
            discovery=discovery, on_admission=recorder, lazy=False, quorum=0
        )
        await proxy.start()
        discovery.add(worker)
        await recorder.wait(1)
        discovery.drop(worker)
        await _until(lambda: not proxy.workers)
        discovery.add(worker)
        stale, current = await recorder.wait(2)

        # Act & assert
        with pytest.raises(WorkerDeparted) as caught:
            await stale.dispatch(_add, 1, 2)
        assert caught.value.uid == worker.uid
        assert await current.dispatch(_add, 1, 2) == 3


class TestWorkerDeparted:
    def test___init___should_carry_the_uid(self):
        """Test the exception records which worker departed.

        Given:
            A worker uid.
        When:
            WorkerDeparted is constructed with it.
        Then:
            It should expose the uid and name it in its message.
        """
        # Arrange
        uid = uuid.uuid4()

        # Act
        error = WorkerDeparted(uid)

        # Assert
        assert error.uid == uid
        assert str(uid) in str(error)

    def test___init___should_build_a_wool_error(self):
        """Test the exception joins wool's error hierarchy.

        Given:
            A worker uid.
        When:
            WorkerDeparted is constructed with it.
        Then:
            It should be a wool.WoolError.
        """
        # Act
        error = WorkerDeparted(uuid.uuid4())

        # Assert
        assert isinstance(error, wool.WoolError)


class TestAdmissionHookWarning:
    def test___init___should_build_a_wool_warning(self):
        """Test the warning joins wool's warning hierarchy.

        Given:
            A message.
        When:
            AdmissionHookWarning is constructed with it.
        Then:
            It should be a wool.WoolWarning.
        """
        # Act
        warning = AdmissionHookWarning("hook failed")

        # Assert
        assert isinstance(warning, wool.WoolWarning)
