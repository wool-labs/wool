"""Comprehensive tests for WorkerProxy client-side coordinator.

Tests validate WorkerProxy behavior through observable public APIs only,
without accessing private state. All tests use mock discovery and gRPC stubs
to avoid network overhead and ensure deterministic behavior.
"""

import asyncio
import contextvars
import copy
import gc
import inspect
import logging
import pickle
import threading
import uuid
import warnings
import weakref
from collections.abc import Iterable
from contextlib import AsyncExitStack
from contextlib import contextmanager
from contextlib import suppress
from dataclasses import replace
from types import MappingProxyType

import cloudpickle
import pytest
from hypothesis import HealthCheck
from hypothesis import assume
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st
from packaging.version import Version
from pytest_mock import MockerFixture

import wool
import wool.runtime.worker.proxy as wp
import wool.utilities.throttle as wt
from tests.helpers import _unique
from wool import protocol
from wool.runtime.discovery.base import DiscoveryEvent
from wool.runtime.discovery.exceptions import DiscoveryNamespaceNotFound
from wool.runtime.discovery.local import LocalDiscovery
from wool.runtime.discovery.pool import SubscriberMeta
from wool.runtime.loadbalancer.base import LoadBalancerLike
from wool.runtime.loadbalancer.base import NoWorkersAvailable
from wool.runtime.routine.task import Task
from wool.runtime.worker.auth import WorkerCredentialsProvider
from wool.runtime.worker.auth import credentials_scope
from wool.runtime.worker.base import ChannelOptions
from wool.runtime.worker.connection import HandshakeError
from wool.runtime.worker.connection import RpcError
from wool.runtime.worker.connection import TransientRpcError
from wool.runtime.worker.connection import WorkerConnection
from wool.runtime.worker.connection import channel_pool_hold
from wool.runtime.worker.connection import channel_pool_stats
from wool.runtime.worker.exceptions import UnparsableVersionWarning
from wool.runtime.worker.metadata import WorkerMetadata
from wool.runtime.worker.proxy import WorkerProxy
from wool.runtime.worker.proxy import is_version_compatible
from wool.runtime.worker.proxy import parse_version

from .conftest import MockDiscoveryService


async def _drain_until(predicate, *, timeout=2.0):
    """Yield the event loop until predicate() holds, or fail.

    The sentinel consumes discovery events strictly in order, so waiting
    for the last event's observable effect implies all earlier events
    were processed.

    Raises `AssertionError` when the predicate does not hold within
    ``timeout``: a caller that drains to establish a precondition would
    otherwise proceed on an unmet one, and pass for the wrong reason.
    """
    deadline = asyncio.get_event_loop().time() + timeout
    while not predicate():
        if asyncio.get_event_loop().time() > deadline:
            raise AssertionError(
                f"drain timed out after {timeout}s: the awaited condition "
                f"never held, so the state it was establishing is absent"
            )
        await asyncio.sleep(0)


async def _run_hook(hook, *arguments):
    """Invoke an optional balancer hook, awaiting an awaitable result.

    A hook may be ``None`` (a no-op), a plain callable, or a callable
    returning an awaitable — the awaitable form lets a hook suspend the
    generator (e.g., to simulate slow success bookkeeping under
    cancellation).
    """
    if hook is None:
        return
    result = hook(*arguments)
    if inspect.isawaitable(result):
        await result


def make_delegating_balancer(
    *, on_task=None, on_yield=None, on_throw=None, on_success=None
):
    """Build a delegating balancer that yields workers in context order.

    The returned balancer's ``delegate`` walks ``context.workers`` in
    insertion order, yielding each worker's uid for the proxy to
    resolve and dispatch to. Four optional hooks observe the handshake
    without altering control flow: ``on_task(task)`` fires once with the
    routed task before any candidate is offered, ``on_yield(metadata)``
    fires before each candidate is offered — with the record the
    balancer read, so tests can assert on the candidate it chose —
    ``on_throw(exception, context)`` fires when the proxy reports a
    dispatch failure via ``athrow``, and ``on_success(sent)`` fires when
    the proxy acknowledges a successful dispatch via ``asend``, carrying
    the proxy's echo verbatim (a uid). Any hook may return an awaitable,
    which is awaited before the generator continues.
    """

    class DelegatingBalancer:
        async def delegate(self, task, *, context):
            await _run_hook(on_task, task)
            for uid, (metadata, _) in list(context.workers.items()):
                await _run_hook(on_yield, metadata)
                try:
                    sent = yield uid
                except Exception as exception:
                    await _run_hook(on_throw, exception, context)
                    continue
                if sent is not None:
                    await _run_hook(on_success, sent)
                    return

    return DelegatingBalancer()


def make_dispatching_balancer(*, marker="ok", on_dispatch=None):
    """Build a legacy dispatching balancer that yields a single marker.

    The returned balancer implements only the deprecated ``dispatch``
    method — the `DispatchingLoadBalancerLike` protocol — yielding
    ``marker`` once as its streamed result. The optional
    ``on_dispatch(task)`` hook fires before the result stream is produced
    so a test can record the dispatched task; it may return an awaitable,
    which is awaited before the stream is returned.
    """

    class DispatchingBalancer:
        async def dispatch(self, task, *, context, timeout=None):
            await _run_hook(on_dispatch, task)

            async def _stream():
                yield marker

            return _stream()

    return DispatchingBalancer()


def _dispatch_deprecations(caught):
    """Return the recorded `DispatchingLoadBalancerLike` deprecation warnings.

    Filters a ``warnings.catch_warnings(record=True)`` list down to the
    proxy's dispatch-protocol ``DeprecationWarning``, so an assertion on the
    fire-once guarantee is not perturbed by unrelated deprecation warnings.
    """
    return [
        warning
        for warning in caught
        if issubclass(warning.category, DeprecationWarning)
        and "DispatchingLoadBalancerLike" in str(warning.message)
    ]


class SpyStream:
    """Async result-stream double that records ``aclose`` invocations.

    Yields the supplied items, then reports each ``aclose`` call to the
    ``on_close`` callback so a test can assert the proxy released an
    orphaned stream.
    """

    def __init__(self, items=(), *, on_close):
        self._items = iter(items)
        self._on_close = on_close

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self._items)
        except StopIteration:
            raise StopAsyncIteration

    async def aclose(self):
        self._on_close()


class _SteppedDiscovery:
    """Discovery stream that hands the sentinel one event at a time.

    ``apply`` publishes a single event and returns only once the
    sentinel has finished applying it. The sentinel consumes the stream
    strictly in order and asks for the next event only after applying
    the current one, so its next ``__anext__`` call is the
    acknowledgement. This lets a test observe the pool after every
    single event rather than only after the stream drains.
    """

    def __init__(self):
        self._pending: asyncio.Queue = asyncio.Queue()
        self._requested = asyncio.Event()
        self._requests = 0
        self._published = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        self._requests += 1
        self._requested.set()
        return await self._pending.get()

    async def apply(self, event, *, timeout=5.0):
        """Publish one event and return once the sentinel has applied it."""
        self._published += 1
        await self._pending.put(event)
        async with asyncio.timeout(timeout):
            while self._requests <= self._published:
                self._requested.clear()
                await self._requested.wait()


@st.composite
def _worker_event_sequence(draw):
    """Generate a lease cap and a sequence of worker lifecycle events.

    Draws an optional lease alongside up to twelve
    ``(event_type, uid_slot, mutate)`` tuples over a pool of three uid
    slots. ``mutate`` selects between a changed record and an equal copy
    of that uid's last record, so a refresh that changes nothing is
    drawn as readily as one that does.

    :param draw:
        Hypothesis draw function

    :returns:
        Tuple of ``(lease, events)``
    """
    lease = draw(st.one_of(st.none(), st.integers(min_value=1, max_value=3)))
    events = draw(
        st.lists(
            st.tuples(
                st.sampled_from(("worker-added", "worker-updated", "worker-dropped")),
                st.integers(min_value=0, max_value=2),
                st.booleans(),
            ),
            max_size=12,
        )
    )
    return lease, events


# ============================================================================
# Test Fixtures
# ============================================================================


@pytest.fixture
def mock_load_balancer_factory(mocker: MockerFixture):
    """Create a mock delegating load balancer factory for testing.

    Returns a tuple of (factory, load_balancer). The mock load balancer
    has an empty ``delegate`` async generator that terminates immediately
    — tests that actually exercise dispatch should override it.
    """
    mock_load_balancer_factory = mocker.MagicMock()
    mock_load_balancer = mocker.MagicMock(spec=LoadBalancerLike)

    async def _empty_delegate(task, *, context):
        if False:
            yield  # pragma: no cover

    mock_load_balancer.delegate = mocker.MagicMock(side_effect=_empty_delegate)
    mock_load_balancer_factory.return_value = mock_load_balancer
    return mock_load_balancer_factory, mock_load_balancer


@pytest.fixture
def mock_worker_stub(mocker: MockerFixture):
    """Create a mock gRPC worker stub for testing.

    Provides a mock :class:`WorkerStub` with async dispatch functionality
    for testing worker communication scenarios.
    """
    mock_worker_stub = mocker.MagicMock(spec=protocol.WorkerStub)
    mock_worker_stub.dispatch = mocker.AsyncMock()
    return mock_worker_stub


@pytest.fixture
def mock_wool_task(mocker: MockerFixture):
    """Create a mock :class:`Task` for testing.

    Provides a mock task with protobuf serialization capabilities for
    testing task dispatch and processing scenarios.
    """
    mock_task = mocker.MagicMock(spec=Task)
    mock_task.to_protobuf = mocker.MagicMock()
    return mock_task


@pytest.fixture
def spy_loadbalancer_with_workers(mocker: MockerFixture):
    """Create a spy-wrapped delegating load balancer.

    Provides a `LoadBalancerLike` implementation that yields workers
    straight from the context in iteration order, wrapped with a spy so
    tests can assert that ``delegate`` was called.
    """
    loadbalancer = make_delegating_balancer()
    loadbalancer.delegate = mocker.spy(loadbalancer, "delegate")
    return loadbalancer


@pytest.fixture
def spy_discovery_with_events(mocker: MockerFixture):
    """Create a spy-wrapped discovery service with realistic event behavior.

    Provides a discovery service that yields events from a predefined list,
    while being wrapped with spies to verify method calls and behavior.
    """

    class SpyableDiscovery:
        """Discovery service with real event streaming that can be spied upon."""

        def __init__(self, events=None):
            self._events = events or []
            self._index = 0

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self._index >= len(self._events):
                raise StopAsyncIteration
            event = self._events[self._index]
            self._index += 1
            return event

        def add_event(self, event: DiscoveryEvent):
            """Add event to be yielded by the discovery service."""
            self._events.append(event)

    # Create default worker info for testing; advertise the ambient
    # protocol version so the worker passes the sentinel admission gate.
    metadata = WorkerMetadata(
        uid=uuid.uuid4(),
        address="127.0.0.1:50051",
        pid=1234,
        version=protocol.__version__,
    )

    # Create discovery with default worker-added event
    events = [DiscoveryEvent("worker-added", metadata=metadata)]
    discovery = SpyableDiscovery(events)

    # Wrap methods with spies
    discovery.__anext__ = mocker.spy(discovery, "__anext__")
    discovery.add_event = mocker.spy(discovery, "add_event")

    return discovery, metadata


@pytest.fixture
def mock_worker_connection(mocker: MockerFixture):
    """Create a mock WorkerConnection for testing with spy fixtures.

    Provides a mock :class:`WorkerConnection` with dispatch capabilities
    for testing worker communication scenarios.
    """
    mock_connection = mocker.MagicMock(spec=WorkerConnection)

    async def mock_dispatch_success(task, *, timeout=None):
        async def _result_generator():
            yield "test_result"

        return _result_generator()

    mock_connection.dispatch = mock_dispatch_success

    return mock_connection


@pytest.fixture
def mock_proxy_session(mocker: MockerFixture):
    """Create a mock wool session context manager.

    Provides a mock proxy session for testing context manager behavior
    and session token handling in wool proxy scenarios.
    """
    mock_proxy_token = mocker.MagicMock()
    mock_proxy_session = mocker.patch.object(wp.wool, "__proxy__")
    mock_proxy_session.set.return_value = mock_proxy_token
    return mock_proxy_session


# ============================================================================
# Module-Level Function Tests
# ============================================================================


def test_parse_version_with_valid_string():
    """Test parsing a valid PEP 440 version string.

    Given:
        A valid version string "1.2.3".
    When:
        parse_version is called with the string.
    Then:
        It should return a Version instance equal to Version("1.2.3").
    """
    # Act
    result = parse_version("1.2.3")

    # Assert
    assert result == Version("1.2.3")


def test_parse_version_with_invalid_string():
    """Test parsing an invalid version string.

    Given:
        An invalid version string "abc".
    When:
        parse_version is called with the string.
    Then:
        It should return None.
    """
    # Act
    result = parse_version("abc")

    # Assert
    assert result is None


def test_parse_version_with_empty_string():
    """Test parsing an empty version string.

    Given:
        An empty version string "".
    When:
        parse_version is called with the string.
    Then:
        It should return None.
    """
    # Act
    result = parse_version("")

    # Assert
    assert result is None


def test_is_version_compatible_same_major():
    """Test version compatibility with same major version.

    Given:
        A client version "1.0.0" and a server version "1.0.0".
    When:
        is_version_compatible is called.
    Then:
        It should return True since client <= server within same major.
    """
    # Arrange
    client = Version("1.0.0")
    server = Version("1.0.0")

    # Act
    result = is_version_compatible(client, server)

    # Assert
    assert result is True


def test_is_version_compatible_newer_minor():
    """Test version compatibility when server has newer minor version.

    Given:
        A client version "1.0.0" and a server version "1.2.0".
    When:
        is_version_compatible is called.
    Then:
        It should return True since client <= server within same major.
    """
    # Arrange
    client = Version("1.0.0")
    server = Version("1.2.0")

    # Act
    result = is_version_compatible(client, server)

    # Assert
    assert result is True


def test_is_version_compatible_different_major():
    """Test version incompatibility with different major versions.

    Given:
        A client version "1.0.0" and a server version "2.0.0".
    When:
        is_version_compatible is called.
    Then:
        It should return False since major versions differ.
    """
    # Arrange
    client = Version("1.0.0")
    server = Version("2.0.0")

    # Act
    result = is_version_compatible(client, server)

    # Assert
    assert result is False


_version_suffixes = st.sampled_from(["", "a1", "b2", "rc3", ".post1", ".dev2"])

_versions = st.builds(
    lambda release, suffix: Version(".".join(map(str, release)) + suffix),
    st.tuples(
        st.integers(min_value=0, max_value=99),
        st.integers(min_value=0, max_value=99),
        st.integers(min_value=0, max_value=99),
    ),
    _version_suffixes,
)

_same_major_version_pairs = st.builds(
    lambda major, tail_a, tail_b: (
        Version(f"{major}.{tail_a[0]}.{tail_a[1]}{tail_a[2]}"),
        Version(f"{major}.{tail_b[0]}.{tail_b[1]}{tail_b[2]}"),
    ),
    st.integers(min_value=0, max_value=99),
    st.tuples(
        st.integers(min_value=0, max_value=99),
        st.integers(min_value=0, max_value=99),
        _version_suffixes,
    ),
    st.tuples(
        st.integers(min_value=0, max_value=99),
        st.integers(min_value=0, max_value=99),
        _version_suffixes,
    ),
)


@given(text=st.one_of(st.text(max_size=30), _versions.map(str)))
@settings(max_examples=200)
def test_parse_version_should_return_version_or_none_when_text_arbitrary(text):
    """Test parse_version tolerates arbitrary input without raising.

    Given:
        Arbitrary text, biased to include stringified valid versions.
    When:
        parse_version is called.
    Then:
        It should return None or a Version whose string form re-parses
        to an equal Version, never raising.
    """
    # Act
    result = parse_version(text)

    # Assert
    assert result is None or parse_version(str(result)) == result


@given(version=_versions)
@settings(max_examples=100)
def test_is_version_compatible_should_accept_equal_versions(version):
    """Test equal versions are always mutually compatible.

    Given:
        Any generated PEP 440 version.
    When:
        is_version_compatible is called with it as both client and
        server.
    Then:
        It should return True.
    """
    # Act & assert
    assert is_version_compatible(version, version) is True


@given(pair=_same_major_version_pairs)
@settings(max_examples=100)
def test_is_version_compatible_should_accept_only_lower_client_when_same_major(pair):
    """Test same-major compatibility holds in exactly one direction.

    Given:
        Two distinct generated versions sharing a major version.
    When:
        is_version_compatible is evaluated in both directions.
    Then:
        It should return True only when the client is the lower
        version — there is no forward-compatibility guarantee.
    """
    # Arrange
    version_a, version_b = pair
    assume(version_a != version_b)
    lower, higher = sorted((version_a, version_b))

    # Act & assert
    assert is_version_compatible(lower, higher) is True
    assert is_version_compatible(higher, lower) is False


@given(client=_versions, server=_versions)
@settings(max_examples=200)
def test_is_version_compatible_should_reject_differing_majors(client, server):
    """Test major-version fencing regardless of ordering.

    Given:
        Two generated versions with differing major versions.
    When:
        is_version_compatible is evaluated in both directions.
    Then:
        It should return False both ways.
    """
    # Arrange
    assume(client.major != server.major)

    # Act & assert
    assert is_version_compatible(client, server) is False
    assert is_version_compatible(server, client) is False


_gate_worker_versions = st.one_of(
    st.builds(
        lambda release: ".".join(map(str, release)),
        st.tuples(
            st.integers(min_value=0, max_value=3),
            st.integers(min_value=0, max_value=3),
            st.integers(min_value=0, max_value=3),
        ),
    ),
    st.sampled_from(["1.0.0a1", "not-a-version", ""]),
)


@st.composite
def _gate_worker_lists(draw, min_size=1, max_size=6):
    """Build static worker lists with mixed versions and secure flags."""
    specs = draw(
        st.lists(
            st.tuples(_gate_worker_versions, st.booleans()),
            min_size=min_size,
            max_size=max_size,
        )
    )
    return [
        WorkerMetadata(
            uid=uuid.uuid4(),
            address=f"127.0.0.1:{51000 + index}",
            pid=8000 + index,
            version=version,
            secure=secure,
        )
        for index, (version, secure) in enumerate(specs)
    ]


@st.composite
def _gate_event_scenarios(draw):
    """Draw a local version, lease, uid pool, and an event stream.

    Each add/update event carries an independently drawn version and
    secure flag, so the same uid can cross the compatibility boundary in
    either direction across successive events — the transitions a
    universe of fixed-metadata records could never express.
    """
    local_version = draw(st.sampled_from(["1.0.0", "1.2.0"]))
    lease = draw(st.one_of(st.none(), st.integers(min_value=1, max_value=3)))
    size = draw(st.integers(min_value=1, max_value=4))
    slots = [
        (uuid.uuid4(), f"127.0.0.1:{52000 + index}", 8100 + index)
        for index in range(size)
    ]
    specs = draw(
        st.lists(
            st.tuples(
                st.sampled_from(("worker-added", "worker-updated", "worker-dropped")),
                st.integers(min_value=0, max_value=size - 1),
                _gate_worker_versions,
                st.booleans(),
            ),
            max_size=12,
        )
    )
    events = [
        DiscoveryEvent(
            kind,
            metadata=WorkerMetadata(
                uid=slots[index][0],
                address=slots[index][1],
                pid=slots[index][2],
                version=version,
                secure=secure,
            ),
        )
        for kind, index, version, secure in specs
    ]
    return local_version, lease, events


def _gate_predicate(local_version):
    """Build the public admission predicate for an insecure proxy."""
    local = parse_version(local_version)
    assert local is not None

    def compatible(metadata):
        version = parse_version(metadata.version)
        return (
            not metadata.secure
            and version is not None
            and is_version_compatible(local, version)
        )

    return compatible


# ============================================================================
# Test Classes
# ============================================================================


def _recording_loadbalancer(mocker, *, suppress=False):
    """Build a load-balancer context manager that records how it is exited.

    Returns the manager class and the list its exit arguments are appended
    to; the manager yields a `LoadBalancerLike` mock and its exit returns
    ``suppress``.
    """
    balancer = mocker.MagicMock(spec=wp.LoadBalancerLike)
    balancer.dispatch = mocker.AsyncMock()
    exits: list[tuple] = []

    class Recording:
        async def __aenter__(self):
            return balancer

        async def __aexit__(self, *args):
            exits.append(args)
            return suppress

    return Recording, exits


def _loadbalancer_context(*, on_enter=None, on_exit=None):
    """Build a load balancer context manager whose enter and exit await the hooks.

    The proxy enters its load balancer but never its discovery
    subscriber, so the balancer is the dependency whose entry and exit
    a test can park on or fail.
    """

    class LoadBalancer:
        async def __aenter__(self):
            if on_enter is not None:
                await on_enter()
            return self

        async def __aexit__(self, *args):
            if on_exit is not None:
                await on_exit()

        async def delegate(self, task, *, context):
            for uid in context.workers:
                yield uid

    return LoadBalancer


async def _channel_pool_snapshot():
    """Report the running loop's partition of the channel pool."""
    return channel_pool_stats()


async def _warm_channel(task):
    """Cache one idle channel in the running loop's partition.

    Dispatches *task* through a throwaway `WorkerConnection` and drains
    the stream, so the channel the dispatch opened is left idle in the
    calling loop's partition of the channel pool. The task is copied
    under a fresh id, so the same fixture task can warm several loops.
    """
    connection = WorkerConnection(
        "localhost:50051", options=ChannelOptions(max_concurrent_streams=10)
    )
    async for _ in await connection.dispatch(replace(task, id=uuid.uuid4())):
        pass


@contextmanager
def _held_channel(handle, task):
    """Hold *handle*'s loop warm with one channel for the block.

    Enters `channel_pool_hold` and warms one channel on the handle's
    loop, yielding that loop's counters, and releases the hold on that
    same loop when the block exits — the only loop that may release it,
    and the release that retires the channel it kept warm.
    """
    stack = AsyncExitStack()

    async def take():
        await stack.enter_async_context(channel_pool_hold())
        await _warm_channel(task)
        return channel_pool_stats()

    try:
        yield handle.run(take())
    finally:
        handle.run(stack.aclose())


def _failing_discovery(
    namespace: str,
    *,
    died: asyncio.Event | None = None,
    gate: asyncio.Event | None = None,
    prime: Iterable[DiscoveryEvent] = (),
):
    """Return a discovery subscriber whose stream raises `DiscoveryNamespaceNotFound`.

    Setting ``died`` lets a caller wait for the source to have failed
    without reaching into the proxy for the task carrying it. Passing
    ``gate`` makes the stream suspend until it is set before raising,
    and ``prime`` yields its events before either.
    """
    prime = list(prime)

    class _FailingDiscovery:
        def __aiter__(self):
            return self._gen()

        async def _gen(self):
            for event in prime:
                yield event
            try:
                if gate is not None:
                    await gate.wait()
                raise DiscoveryNamespaceNotFound(namespace)
            finally:
                if died is not None:
                    died.set()
            yield  # pragma: no cover — makes this an async generator

    return _FailingDiscovery()


def _decline(task):
    """Decline a dispatch, as a legacy balancer does out of the proxy's sight."""
    raise NoWorkersAvailable()


@contextmanager
def _loop_errors():
    """Collect what the running loop reports to its exception handler.

    Catches "Task was destroyed but it is pending" and unretrieved task
    exceptions, which a pending task garbage-collected inside the block
    reports there rather than raising.
    """
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    reported: list[dict] = []
    loop.set_exception_handler(lambda _, context: reported.append(context))
    try:
        yield reported
        gc.collect()
    finally:
        loop.set_exception_handler(previous)


class _Wrapping:
    """Re-yield a `LocalDiscovery.Subscriber`, optionally after suspending.

    Sets ``died``, when given, once the wrapped stream has ended.
    """

    def __init__(
        self,
        namespace: str,
        *,
        suspend_first: bool,
        died: asyncio.Event | None = None,
    ):
        self._namespace = namespace
        self._suspend_first = suspend_first
        self._died = died

    def __aiter__(self):
        return self._gen()

    async def _gen(self):
        try:
            if self._suspend_first:
                await asyncio.sleep(0)
            async for event in LocalDiscovery.Subscriber(self._namespace):
                yield event
        finally:
            if self._died is not None:
                self._died.set()


def _traceback_depth(error: BaseException) -> int:
    """Count the frames the exception's traceback currently pins."""
    frames, traceback = 0, error.__traceback__
    while traceback is not None:
        frames, traceback = frames + 1, traceback.tb_next
    return frames


#: Uids `_recording_admission_hook` has been called with. The hook is a
#: module-level function, so it pickles by reference and a restored copy
#: would record here too.
_ADMISSION_HOOK_CALLS: list[uuid.UUID] = []


def _recording_admission_hook(worker):
    """Record the admitted worker's uid in `_ADMISSION_HOOK_CALLS`."""
    _ADMISSION_HOOK_CALLS.append(worker.uid)


def _admission_worker(offset):
    """Build compatible worker metadata at an address distinct per offset."""
    return WorkerMetadata(
        uid=uuid.uuid4(),
        address=f"127.0.0.1:{50200 + offset}",
        pid=9100 + offset,
        version=protocol.__version__,
    )


def _recording_connection(mocker: MockerFixture, label, record):
    """Build a mock connection that appends ``label`` to ``record`` per dispatch.

    Each dispatch returns a stream yielding ``label``, so a test can
    tell which worker served it.
    """
    connection = mocker.MagicMock(spec=WorkerConnection)

    async def _dispatch(task, *, timeout=None):
        record.append(label)

        async def _stream():
            yield label

        return _stream()

    connection.dispatch = _dispatch
    return connection


def _patch_connections(mocker: MockerFixture, connections):
    """Make the proxy connect to ``connections``, keyed by worker address."""
    mocker.patch.object(
        wp,
        "WorkerConnection",
        side_effect=lambda address, **_: connections[address],
    )


class _PinnedBalancer:
    """Delegating balancer offering ``uids`` in order, whatever the context holds.

    ``offered[uid]`` is set as each candidate is offered. The proxy acts
    on the offer without suspending in between, so a test woken by it
    observes the dispatch already parked on that candidate.
    """

    def __init__(self, *uids):
        self.uids = uids
        self.offered = {uid: asyncio.Event() for uid in uids}

    async def delegate(self, task, *, context):
        for uid in self.uids:
            self.offered[uid].set()
            try:
                sent = yield uid
            except Exception:
                continue
            if sent is not None:
                return


async def _start_hooked_proxy(
    *, mocker: MockerFixture, workers, connections, loadbalancer, on_admission
):
    """Start a proxy over ``workers`` with ``on_admission``, once all are pooled.

    ``connections`` pair with ``workers`` in order.
    """
    _patch_connections(
        mocker, {m.address: c for m, c in zip(workers, connections, strict=True)}
    )
    proxy = WorkerProxy(
        discovery=wp.ReducibleAsyncIterator(
            [DiscoveryEvent("worker-added", metadata=m) for m in workers]
        ),
        loadbalancer=loadbalancer,
        lazy=False,
        quorum=len(workers),
        on_admission=on_admission,
    )
    await proxy.start()
    return proxy


class TestWorkerProxy:
    """Comprehensive test suite for WorkerProxy."""

    def test___init___discovery_and_loadbalancer(
        self, mock_discovery_service, mock_load_balancer_factory
    ):
        """Test create a proxy with both services configured.

        Given:
            A discovery service and load balancer factory
        When:
            WorkerProxy is initialized
        Then:
            It should create a proxy with both services configured
        """
        # Arrange
        mock_factory, mock_load_balancer = mock_load_balancer_factory

        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, loadbalancer=mock_factory)

        # Assert
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started

    def test___init___discovery_only(
        self, mocker: MockerFixture, mock_discovery_service
    ):
        """Test create proxy with default RoundRobinLoadBalancer.

        Given:
            A discovery service
        When:
            WorkerProxy is initialized
        Then:
            It should create proxy with default RoundRobinLoadBalancer
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Assert
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started

    def test___init___uri_only(self, mocker: MockerFixture):
        """Test a pool-URI proxy borrows its namespace through a subscriber.

        Given:
            A pool URI string
        When:
            WorkerProxy is initialized
        Then:
            It should construct unstarted, with a LocalDiscovery.Subscriber
            built for the pool URI
        """
        # Arrange
        subscriber = mocker.patch.object(
            wp.LocalDiscovery, "Subscriber", return_value=mocker.MagicMock()
        )

        # Act
        proxy = WorkerProxy("pool-1")

        # Assert
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started
        subscriber.assert_called_once_with("pool-1")

    def test___init___invalid_arguments(self):
        """Test raise ValueError.

        Given:
            No valid constructor arguments
        When:
            WorkerProxy is initialized
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match=(
                "Must specify either a workerpool URI, discovery event stream, "
                "or a sequence of workers"
            ),
        ):
            WorkerProxy()  # type: ignore[call-overload]

    def test___init___uri_and_loadbalancer(
        self, mock_load_balancer_factory, mocker: MockerFixture
    ):
        """Test create a proxy with URI filtering and provided load balancer.

        Given:
            A pool URI and load balancer factory
        When:
            WorkerProxy is initialized
        Then:
            It should create a proxy with URI filtering and provided load balancer
        """
        # Arrange
        mock_factory, mock_load_balancer = mock_load_balancer_factory
        mock_local_discovery_service = mocker.MagicMock()
        mocker.patch.object(
            wp, "LocalDiscovery", return_value=mock_local_discovery_service
        )

        # Act
        proxy = WorkerProxy("test-pool", loadbalancer=mock_factory)

        # Assert
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started

    def test___init___workers_parameter_creates_reducible_iterator(self):
        """Test create a ReducibleAsyncIterator with worker-added events.

        Given:
            A list of WorkerMetadata objects
        When:
            WorkerProxy is initialized with workers parameter
        Then:
            It should create a ReducibleAsyncIterator with worker-added events
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(), address="127.0.0.1:50051", pid=1234, version="1.0.0"
            ),
            WorkerMetadata(
                uid=uuid.uuid4(), address="127.0.0.1:50052", pid=1235, version="1.0.0"
            ),
        ]

        # Act
        proxy = WorkerProxy(workers=workers, quorum=None)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    def test___init___invalid_multiple_parameters_raises_error(self):
        """Test raise ValueError with appropriate message.

        Given:
            Multiple conflicting initialization parameters
        When:
            WorkerProxy is initialized with conflicting parameters
        Then:
            It should raise ValueError with appropriate message
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(), address="127.0.0.1:50051", pid=1234, version="1.0.0"
            )
        ]
        discovery = LocalDiscovery("test-pool").subscriber

        # Act & assert
        with pytest.raises(ValueError, match="Must specify exactly one of"):
            WorkerProxy(pool_uri="test-pool", discovery=discovery, workers=workers)

    def test___init___no_parameters_raises_error(self):
        """Test raise ValueError with appropriate message.

        Given:
            No initialization parameters
        When:
            WorkerProxy is initialized without any parameters
        Then:
            It should raise ValueError with appropriate message
        """
        # Act & assert
        with pytest.raises(ValueError, match="Must specify either a workerpool URI"):
            WorkerProxy()

    def test___init___should_raise_when_discovery_is_a_callable(self):
        """Test a callable discovery is rejected at construction.

        Given:
            A zero-argument callable returning a discovery subscriber.
        When:
            WorkerProxy is initialized with it as discovery.
        Then:
            It should raise TypeError saying discovery takes no callable
            form.
        """
        # Arrange
        subscriber = wp.ReducibleAsyncIterator([])

        # Act & assert
        with pytest.raises(TypeError, match="no callable form"):
            WorkerProxy(discovery=lambda: subscriber, lazy=False)

    def test___init___should_raise_when_discovery_is_not_a_subscriber(self):
        """Test a non-subscriber discovery is rejected at construction.

        Given:
            A discovery value that is neither callable nor iterable.
        When:
            WorkerProxy is initialized with it as discovery.
        Then:
            It should raise TypeError naming DiscoverySubscriberLike.
        """
        # Arrange
        invalid_discovery = object()

        # Act & assert
        with pytest.raises(TypeError, match="Expected an object with __aiter__"):
            WorkerProxy(discovery=invalid_discovery)  # pyright: ignore[reportArgumentType]

    def test___init___should_raise_when_discovery_is_an_async_generator(self):
        """Test an async generator discovery is rejected at construction.

        Given:
            The async generator a subscriber returns, rather than the
            subscriber itself.
        When:
            WorkerProxy is initialized with it as discovery.
        Then:
            It should raise TypeError saying discovery takes a
            subscriber, not the generator one returns.
        """

        # Arrange
        async def events():
            yield None

        # Act & assert
        with pytest.raises(TypeError, match="not the async generator one returns"):
            WorkerProxy(discovery=events())  # pyright: ignore[reportArgumentType]

    def test___init___should_accept_a_self_iterating_subscriber(self):
        """Test a subscriber that is its own iterator is accepted.

        Given:
            A subscriber whose __aiter__ returns self, which is the
            shape DiscoverySubscriberLike documents as conforming.
        When:
            WorkerProxy is initialized with it as discovery.
        Then:
            It should accept it, since rejecting every object with
            __anext__ would reject this one too.
        """

        # Arrange
        class SelfIterating:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

        subscriber = SelfIterating()

        # Act
        proxy = WorkerProxy(discovery=subscriber)  # pyright: ignore[reportArgumentType]

        # Assert
        assert proxy is not None

    def test___init___with_sync_cm_loadbalancer_warns(self, mock_discovery_service):
        """Test UserWarning for sync CM loadbalancer.

        Given:
            A sync context manager instance as loadbalancer.
        When:
            WorkerProxy is instantiated.
        Then:
            It should emit a UserWarning mentioning 'loadbalancer'.
        """

        # Arrange
        class SyncCM:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

        # Act & assert
        with pytest.warns(UserWarning, match="loadbalancer"):
            WorkerProxy(discovery=mock_discovery_service, loadbalancer=SyncCM())

    def test___init___with_async_cm_loadbalancer_warns(self, mock_discovery_service):
        """Test UserWarning for async CM loadbalancer.

        Given:
            An async context manager instance as loadbalancer.
        When:
            WorkerProxy is instantiated.
        Then:
            It should emit a UserWarning mentioning 'loadbalancer'.
        """

        # Arrange
        class AsyncCM:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

        # Act & assert
        with pytest.warns(UserWarning, match="loadbalancer"):
            WorkerProxy(discovery=mock_discovery_service, loadbalancer=AsyncCM())

    def test___init___with_callable_loadbalancer_no_warning(
        self, mock_discovery_service
    ):
        """Test no UserWarning for callable loadbalancer.

        Given:
            A callable (non-CM) as loadbalancer.
        When:
            WorkerProxy is instantiated.
        Then:
            It should not emit a UserWarning.
        """
        # Arrange, act, & assert
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            WorkerProxy(
                discovery=mock_discovery_service,
                loadbalancer=wp.RoundRobinLoadBalancer,
            )

        user_warnings = [w for w in caught if issubclass(w.category, UserWarning)]
        assert user_warnings == []

    def test___init___with_default_lazy(self, mock_discovery_service):
        """Test WorkerProxy defaults to lazy initialization.

        Given:
            A discovery service.
        When:
            WorkerProxy is instantiated with default parameters.
        Then:
            It should have lazy set to True.
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Assert
        assert proxy.lazy is True

    def test___init___with_lazy_false(self, mock_discovery_service):
        """Test WorkerProxy accepts explicit lazy=False.

        Given:
            A discovery service and lazy=False.
        When:
            WorkerProxy is instantiated.
        Then:
            It should have lazy set to False.
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Assert
        assert proxy.lazy is False

    @pytest.mark.asyncio
    async def test___aenter___lifecycle(self, mock_discovery_service):
        """Test it starts and stops correctly.

        Given:
            A non-lazy WorkerProxy configured with discovery service
        When:
            The proxy is used as a context manager
        Then:
            It starts and stops correctly
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)
        entered = False
        exited = False

        # Act
        async with proxy as p:
            entered = True
            assert p is not None
            assert p.started
        exited = True

        # Assert
        assert entered
        assert exited
        assert not proxy.started

    @pytest.mark.asyncio
    async def test___aexit___cleanup_on_error(self, mock_discovery_service):
        """Test cleanup still occurs and exception propagates.

        Given:
            A WorkerProxy used as context manager
        When:
            An exception occurs within the context
        Then:
            Cleanup still occurs and exception propagates
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)
        exception_caught = False

        # Act & assert
        try:
            async with proxy:
                raise ValueError("Test error")
        except ValueError:
            exception_caught = True

        # Assert - cleanup occurred despite exception
        assert exception_caught
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_start_sets_started_flag(
        self,
        mock_discovery_service,
        mock_proxy_session,
        proxy_factory,
    ):
        """Test set the started flag to True.

        Given:
            A non-lazy unstarted WorkerProxy instance
        When:
            Start is called
        Then:
            It should set the started flag to True
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act
        await proxy.start()

        # Assert
        assert proxy.started

    @pytest.mark.asyncio
    async def test_enter_with_lazy_proxy(self, mock_discovery_service):
        """Test enter defers startup for lazy proxies.

        Given:
            A lazy WorkerProxy that has not been entered.
        When:
            enter() is called.
        Then:
            It should remain un-started.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act
        await proxy.enter()

        # Assert
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_enter_with_non_lazy_proxy(
        self,
        mock_discovery_service,
        mock_proxy_session,
        proxy_factory,
    ):
        """Test enter eagerly starts a non-lazy proxy.

        Given:
            A non-lazy WorkerProxy that has not been entered.
        When:
            enter() is called.
        Then:
            It should set started to True.
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act
        await proxy.enter()

        # Assert
        assert proxy.started

    @pytest.mark.asyncio
    async def test_enter_already_entered_raises_error(self, mock_discovery_service):
        """Test enter raises on reentrant call.

        Given:
            A lazy WorkerProxy that has already been entered.
        When:
            enter() is called a second time.
        Then:
            It should raise RuntimeError.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)
        await proxy.enter()

        # Act & assert
        with pytest.raises(RuntimeError, match="cannot be invoked more than once"):
            await proxy.enter()

    @pytest.mark.asyncio
    async def test_enter_after_exit_raises_error(self, mock_discovery_service):
        """Test enter raises after a full enter/exit cycle.

        Given:
            A lazy WorkerProxy that has been entered and exited.
        When:
            enter() is called again.
        Then:
            It should raise RuntimeError because the context is single-use.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)
        await proxy.enter()
        await proxy.exit()

        # Act & assert
        with pytest.raises(RuntimeError, match="cannot be invoked more than once"):
            await proxy.enter()

    @pytest.mark.asyncio
    async def test_stop_clears_state(self, mock_discovery_service, mock_proxy_session):
        """Test clear workers and reset the started flag to False.

        Given:
            A started WorkerProxy with registered workers.
        When:
            stop() is called.
        Then:
            It should clear workers and reset the started flag to False.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()

        # Act
        await proxy.stop()

        # Assert - verify observable behavior through public API
        assert not proxy.started
        assert len(proxy.workers) == 0

    @pytest.mark.asyncio
    async def test_stop_should_close_pooled_channels_when_last_proxy_on_loop(
        self,
        mock_discovery_service,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
    ):
        """Test the last proxy to stop on a loop closes the loop's channels.

        Given:
            Two started proxies on the same event loop and an idle
            channel the module-level pool cached for a dispatch made
            while both were started.
        When:
            The proxies are stopped one after the other.
        Then:
            It should leave the channel open after the first stop and
            close it exactly once after the second, emptying the pool,
            so a proxy nested inside another never closes channels the
            outer one still uses.
        """
        # Arrange
        outer = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)
        inner = WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
        await outer.start()
        await inner.start()
        connection = WorkerConnection(
            "localhost:50051", options=ChannelOptions(max_concurrent_streams=10)
        )
        async for _ in await connection.dispatch(sample_task):
            pass

        # Act
        await inner.stop()
        closed_after_inner = pooled_channel.close.await_count
        entries_after_inner = channel_pool_stats().total_entries
        await outer.stop()

        # Assert
        assert closed_after_inner == 0
        assert entries_after_inner == 1
        pooled_channel.close.assert_awaited_once()
        assert channel_pool_stats().total_entries == 0

    @pytest.mark.asyncio
    async def test_start_should_release_channel_pool_hold_when_loadbalancer_invalid(
        self,
        mock_discovery_service,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
    ):
        """Test a failed start hands back the channel-pool hold it took.

        Given:
            A non-lazy proxy whose load balancer is not a
            `LoadBalancerLike`, so ``start`` raises after taking its
            channel-pool hold.
        When:
            A fresh hold is taken after the failed start, a dispatch
            caches a channel under it, and that hold is released.
        Then:
            It should close the cached channel and empty the pool —
            which only happens when the failed start's rollback gave its
            own hold back, leaving the fresh one as the last.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=object(),  # type: ignore[arg-type]
            lazy=False,
            quorum=0,
        )

        # Act
        with pytest.raises(TypeError):
            await proxy.start()
        # The probe hold.
        async with channel_pool_hold():
            connection = WorkerConnection(
                "localhost:50051", options=ChannelOptions(max_concurrent_streams=10)
            )
            async for _ in await connection.dispatch(sample_task):
                pass

        # Assert
        assert not proxy.started
        pooled_channel.close.assert_awaited_once()
        assert channel_pool_stats().total_entries == 0

    @pytest.mark.asyncio
    async def test_stop_should_release_channel_pool_hold_when_teardown_raises(
        self,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
    ):
        """Test a raising teardown still hands the channel-pool hold back.

        Given:
            A started proxy holding the loop's only channel-pool hold,
            with one idle cached channel and a load balancer context
            manager whose exit raises.
        When:
            The proxy is stopped and the error observed.
        Then:
            It should still close the cached channel, since the hold's
            release is guaranteed by the exit stack rather than by the
            teardowns before it completing.
        """

        # Arrange
        async def fail():
            raise RuntimeError("teardown failed")

        proxy = WorkerProxy(
            discovery=MockDiscoveryService(),
            loadbalancer=_loadbalancer_context(on_exit=fail),
            lazy=False,
            quorum=0,
        )
        await proxy.start()
        connection = WorkerConnection(
            "localhost:50051", options=ChannelOptions(max_concurrent_streams=10)
        )
        async for _ in await connection.dispatch(sample_task):
            pass

        # Act
        with pytest.raises(RuntimeError, match="teardown failed"):
            await proxy.stop()

        # Assert
        pooled_channel.close.assert_awaited_once()
        assert channel_pool_stats().total_entries == 0

    @pytest.mark.asyncio
    async def test_start_should_start_when_another_loop_holds_a_warm_channel(
        self,
        mock_discovery_service,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
        channel_pool_loop,
        proxy_factory,
    ):
        """Test a proxy starts while another loop holds the channel pool.

        Given:
            A background loop holding a channel-pool hold and one warm
            channel of its own
        When:
            A proxy is started on the test loop
        Then:
            It should start and report ``started``, leaving the other
            loop's counters exactly as they were -- a hold taken
            elsewhere is no longer grounds to refuse the start
        """
        # Arrange
        with _held_channel(channel_pool_loop, sample_task) as background:
            assert background.total_entries == 1
            proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)

            # Act
            await proxy.start()

            # Assert
            assert proxy.started
            assert channel_pool_loop.run(_channel_pool_snapshot()) == background
            assert channel_pool_stats().total_entries == 0

    @pytest.mark.asyncio
    async def test_stop_should_leave_another_loops_channel_open_when_it_still_holds(
        self,
        mock_discovery_service,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        channel_per_call,
        channel_pool_loop,
    ):
        """Test stopping a proxy retires only the stopping loop's channels.

        Given:
            A started proxy and one warm channel on a background loop,
            and a started proxy and its own warm channel on the test loop
        When:
            The test loop's proxy is stopped
        Then:
            It should close only the test loop's channel and empty that
            loop's partition, leaving the background loop still reporting
            one cached, unclosed channel
        """
        # Arrange
        started: dict[str, WorkerProxy] = {}

        async def start_on_background():
            proxy = WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
            await proxy.start()
            await _warm_channel(sample_task)
            started["proxy"] = proxy
            return channel_pool_stats()

        async def stop_on_background():
            await started["proxy"].stop()

        assert channel_pool_loop.run(start_on_background()).total_entries == 1
        background_channel = channel_per_call[-1][1]
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()
        await _warm_channel(sample_task)
        local_channel = channel_per_call[-1][1]
        assert local_channel is not background_channel
        assert channel_pool_stats().total_entries == 1

        try:
            # Act
            await proxy.stop()

            # Assert
            assert channel_pool_stats().total_entries == 0
            local_channel.close.assert_awaited_once()
            background_channel.close.assert_not_awaited()
            assert channel_pool_loop.run(_channel_pool_snapshot()).total_entries == 1
        finally:
            channel_pool_loop.run(stop_on_background())

    @pytest.mark.asyncio
    async def test_stop_should_empty_its_own_loop_when_the_whole_lifecycle_runs_there(
        self,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
        channel_pool_loop,
    ):
        """Test a proxy's whole lifecycle stays inside one background loop.

        Given:
            A proxy started, dispatched through, and stopped entirely on
            a background loop
        When:
            That lifecycle completes
        Then:
            It should report one cached channel on that loop while
            started and none after the stop, with the test loop's own
            partition empty throughout
        """
        # Arrange
        assert channel_pool_stats().total_entries == 0

        async def lifecycle():
            proxy = WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
            await proxy.start()
            await _warm_channel(sample_task)
            while_started = channel_pool_stats()
            await proxy.stop()
            return while_started, channel_pool_stats(), proxy.started

        # Act
        while_started, after_stop, still_started = channel_pool_loop.run(lifecycle())

        # Assert
        assert while_started.total_entries == 1
        assert after_stop.total_entries == 0
        assert not still_started
        assert channel_pool_stats().total_entries == 0

    @pytest.mark.asyncio
    async def test_stop_should_raise_when_awaited_on_another_loop(
        self,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        pooled_channel,
        channel_pool_loop,
    ):
        """Test stopping a proxy from a foreign loop is refused before it unwinds.

        Given:
            A proxy started on a background loop, with one warm channel
            in that loop's partition
        When:
            ``stop`` is awaited on the test loop instead
        Then:
            It should raise `RuntimeError` naming the loop and leave the
            proxy started with its channel still cached — nothing having
            been torn down on the wrong loop, so no foreign-loop error
            is chained behind the refusal
        """
        # Arrange
        started: dict[str, WorkerProxy] = {}

        async def start_on_background():
            proxy = WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
            await proxy.start()
            await _warm_channel(sample_task)
            started["proxy"] = proxy
            return channel_pool_stats()

        async def stop_on_background():
            await started["proxy"].stop()

        assert channel_pool_loop.run(start_on_background()).total_entries == 1

        try:
            # Act & assert
            with pytest.raises(
                RuntimeError, match="on a loop other than the one that started it"
            ) as refusal:
                await started["proxy"].stop()

            assert refusal.value.__context__ is None
            assert started["proxy"].started
            assert channel_pool_loop.run(_channel_pool_snapshot()).total_entries == 1
        finally:
            channel_pool_loop.run(stop_on_background())

    @pytest.mark.asyncio
    async def test_stop_should_close_one_channel_per_loop_when_both_dial_one_target(
        self,
        mock_discovery_service,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        channel_per_call,
        channel_pool_loop,
    ):
        """Test two loops dialing one worker each retire their own channel.

        Given:
            A started proxy and a warm channel on a background loop and
            on the test loop, both dialing the same target
        When:
            Both proxies are stopped, each on its own loop
        Then:
            It should have built two distinct channels for the one
            target and closed each exactly once, so a channel is shared
            per loop rather than per worker
        """
        # Arrange
        started: dict[str, WorkerProxy] = {}

        async def start_on_background():
            proxy = WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
            await proxy.start()
            await _warm_channel(sample_task)
            started["proxy"] = proxy

        async def stop_on_background():
            await started["proxy"].stop()

        channel_pool_loop.run(start_on_background())
        background_channel = channel_per_call[-1][1]
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()
        await _warm_channel(sample_task)
        local_channel = channel_per_call[-1][1]

        # Act
        await proxy.stop()
        channel_pool_loop.run(stop_on_background())

        # Assert
        assert [target for target, _ in channel_per_call] == [
            "localhost:50051",
            "localhost:50051",
        ]
        assert local_channel is not background_channel
        local_channel.close.assert_awaited_once()
        background_channel.close.assert_awaited_once()

    @given(count=st.integers(min_value=1, max_value=4))
    @settings(
        max_examples=25,
        deadline=None,
        suppress_health_check=[
            HealthCheck.function_scoped_fixture,
            HealthCheck.too_slow,
        ],
    )
    @pytest.mark.asyncio
    async def test_stop_should_leave_another_loop_untouched_for_any_proxy_count(
        self,
        count,
        mock_proxy_session,
        sample_task,
        dispatching_stub,
        channel_per_call,
        channel_pool_loop,
    ):
        """Test hold isolation does not depend on how many proxies hold.

        Given:
            A background loop holding a channel-pool hold and one warm
            channel throughout, and any one to four proxies started,
            dispatched through, and stopped on the test loop
        When:
            Every one of those proxies has been stopped
        Then:
            It should leave the background loop's counters and its
            channel's close count exactly as they were before, and end
            with the test loop's own partition empty
        """
        # Arrange
        with _held_channel(channel_pool_loop, sample_task) as before:
            background_channel = channel_per_call[-1][1]
            closes_before = background_channel.close.await_count
            proxies = [
                WorkerProxy(discovery=MockDiscoveryService(), lazy=False, quorum=0)
                for _ in range(count)
            ]
            for proxy in proxies:
                await proxy.start()
            await _warm_channel(sample_task)

            # Act
            for proxy in proxies:
                await proxy.stop()

            # Assert
            assert channel_pool_stats().total_entries == 0
            assert channel_pool_loop.run(_channel_pool_snapshot()) == before
            assert background_channel.close.await_count == closes_before

    @pytest.mark.asyncio
    async def test_start_should_close_connection_when_worker_dropped(
        self, mock_proxy_session, proxy_factory, closable_connection
    ):
        """Test a departed worker's connection is closed by the proxy.

        Given:
            A started proxy that admitted one worker over a connection
            whose close is observable.
        When:
            Discovery reports the worker dropped.
        Then:
            It should remove the worker and close its connection exactly
            once, retiring the worker's channel now rather than after the
            pool's idle TTL.
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        connection = closable_connection()
        discovery = wp.ReducibleAsyncIterator(
            [
                DiscoveryEvent("worker-added", metadata=metadata),
                DiscoveryEvent("worker-dropped", metadata=metadata),
            ]
        )
        proxy = proxy_factory(discovery=discovery, lazy=False, quorum=0)

        # Act
        await proxy.start()
        await _drain_until(lambda: connection.close.await_count == 1)

        # Assert
        assert metadata not in proxy.workers
        connection.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_start_should_close_connection_when_worker_dropped_after_a_refresh(
        self, mock_proxy_session, proxy_factory, mocker: MockerFixture
    ):
        """Test a refresh that leaves the channel key alone keeps the handle.

        Given:
            A started proxy that admitted one worker and then received a
            refresh carrying the same address, options, and identity.
        When:
            Discovery reports the worker dropped.
        Then:
            It should have built one connection, kept it across the
            refresh, and closed it on the drop.
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        connections: list = []

        def connect(*args, **kwargs):
            connection = mocker.MagicMock(spec=WorkerConnection)
            connection.close = mocker.AsyncMock()
            connections.append(connection)
            return connection

        mocker.patch.object(wp, "WorkerConnection", side_effect=connect)
        discovery = wp.ReducibleAsyncIterator(
            [
                DiscoveryEvent("worker-added", metadata=metadata),
                DiscoveryEvent("worker-updated", metadata=replace(metadata, pid=9001)),
                DiscoveryEvent("worker-dropped", metadata=metadata),
            ]
        )
        proxy = proxy_factory(discovery=discovery, lazy=False, quorum=0)

        # Act
        await proxy.start()
        await _drain_until(
            lambda: bool(connections) and connections[0].close.await_count == 1
        )

        # Assert
        assert len(connections) == 1
        assert metadata not in proxy.workers

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("change", "peers"),
        [
            pytest.param(
                lambda metadata: replace(metadata, address="127.0.0.1:50101"),
                None,
                id="address",
            ),
            pytest.param(
                lambda metadata: replace(
                    metadata, options=ChannelOptions(keepalive_time_ms=90000)
                ),
                None,
                id="options",
            ),
            pytest.param(
                lambda metadata: replace(metadata, identity="beta.svc"),
                ["alpha.svc", "beta.svc"],
                id="identity",
            ),
        ],
    )
    async def test_start_should_rebuild_connection_when_refresh_changes_the_channel_key(
        self,
        mock_proxy_session,
        proxy_factory,
        worker_credentials,
        mocker: MockerFixture,
        change,
        peers,
    ):
        """Test a refresh that changes the channel key replaces the handle.

        Given:
            A started proxy that admitted one worker, gated on a peers
            policy accepting two names when the field that changes is
            the worker's identity.
        When:
            Discovery refreshes the worker with a different address,
            different channel options, or a different accepted identity.
        Then:
            It should build a second connection from the refreshed
            metadata, hold that one for the worker, and leave the
            displaced one unclosed, for the pool's idle TTL.
        """
        # Arrange
        before = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
            secure=peers is not None,
            identity="alpha.svc",
            options=ChannelOptions(keepalive_time_ms=60000),
        )
        after = change(before)
        connections: list = []
        built: list[tuple] = []

        def connect(*args, **kwargs):
            connection = mocker.MagicMock(spec=WorkerConnection)
            connection.close = mocker.AsyncMock()
            connections.append(connection)
            built.append((args[0], kwargs.get("options"), kwargs.get("peer")))
            return connection

        mocker.patch.object(wp, "WorkerConnection", side_effect=connect)
        discovery = wp.ReducibleAsyncIterator(
            [
                DiscoveryEvent("worker-added", metadata=before),
                DiscoveryEvent("worker-updated", metadata=after),
            ]
        )
        credentials = (
            WorkerCredentialsProvider(lambda: worker_credentials, peers=peers)
            if peers is not None
            else None
        )
        proxy = proxy_factory(
            discovery=discovery, credentials=credentials, lazy=False, quorum=0
        )

        # Act
        await proxy.start()
        await _drain_until(lambda: len(connections) == 2)

        # Assert
        assert proxy.workers == [after]
        assert built == [
            (before.address, before.options, before.identity if peers else None),
            (after.address, after.options, after.identity if peers else None),
        ]
        connections[0].close.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_start_should_close_connection_when_admission_gate_evicts_worker(
        self, mock_proxy_session, proxy_factory, closable_connection
    ):
        """Test a worker evicted by the admission gate has its connection closed.

        Given:
            A started proxy that admitted a worker whose later update
            advertises an incompatible protocol version.
        When:
            The sentinel processes that update.
        Then:
            It should evict the worker and close its connection exactly
            once.
        """
        # Arrange
        uid = uuid.uuid4()
        admitted = WorkerMetadata(
            uid=uid, address="127.0.0.1:50100", pid=9000, version=protocol.__version__
        )
        incompatible = WorkerMetadata(
            uid=uid, address="127.0.0.1:50100", pid=9000, version="999.0.0"
        )
        connection = closable_connection()
        discovery = wp.ReducibleAsyncIterator(
            [
                DiscoveryEvent("worker-added", metadata=admitted),
                DiscoveryEvent("worker-updated", metadata=incompatible),
            ]
        )
        proxy = proxy_factory(discovery=discovery, lazy=False, quorum=0)

        # Act
        await proxy.start()
        await _drain_until(lambda: connection.close.await_count == 1)

        # Assert
        assert proxy.workers == []
        connection.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_dispatch_should_close_connection_when_worker_evicted_on_error(
        self, mock_proxy_session, mock_wool_task, proxy_factory, mocker: MockerFixture
    ):
        """Test a non-transient failure closes the evicted worker's connection.

        Given:
            A delegating balancer with two workers, the first of whose
            connections raises a non-transient RpcError on dispatch.
        When:
            dispatch() fails over to the second worker.
        Then:
            It should evict the first worker and close its connection
            exactly once, leaving the survivor's open.
        """
        # Arrange
        failing = mocker.MagicMock(spec=WorkerConnection)
        failing.dispatch = mocker.AsyncMock(side_effect=RpcError())
        failing.close = mocker.AsyncMock()
        streams: list = []
        survivor = _make_success_connection(mocker, streams)
        survivor.close = mocker.AsyncMock()
        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing, survivor],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
            factory=proxy_factory,
        )

        # Act
        results = [r async for r in await proxy.dispatch(mock_wool_task)]

        # Assert
        assert results == ["ok"]
        assert metadata_list[0] not in proxy.workers
        failing.close.assert_awaited_once()
        survivor.close.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_dispatch_should_evict_from_its_snapshot_when_worker_fails_after_stop(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a failure observed after a stop evicts without the reset state.

        Given:
            A started proxy with one worker whose dispatch parks until
            released and then raises a non-transient RpcError.
        When:
            The proxy is stopped while that dispatch is parked, and the
            dispatch is then released.
        Then:
            It should raise NoWorkersAvailable rather than fail on the
            collaborators the stop nulled, and close the connection it
            dispatched over.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()

        async def dispatch(task, *, timeout=None):
            parked.set()
            await gate.wait()
            raise RpcError()

        failing = mocker.MagicMock(spec=WorkerConnection)
        failing.dispatch = mocker.AsyncMock(side_effect=dispatch)
        failing.close = mocker.AsyncMock()
        proxy, _ = await _make_proxy_with_workers(
            connections=[failing],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )
        dispatching = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act
        await proxy.stop()
        gate.set()

        # Assert
        with pytest.raises(NoWorkersAvailable):
            await dispatching
        failing.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_start_should_continue_when_closing_a_departed_connection_raises(
        self, mock_proxy_session, proxy_factory, closable_connection, caplog
    ):
        """Test a close that fails on departure does not kill the sentinel.

        Given:
            A started proxy whose admitted worker's connection raises
            from close.
        When:
            Discovery reports that worker dropped, then admits another.
        Then:
            It should still admit the later worker, so the failed close
            neither ended the sentinel nor left the proxy unusable, and
            report the failed close at warning level naming the departed
            worker.
        """
        # Arrange
        first = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        second = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50101",
            pid=9001,
            version=protocol.__version__,
        )
        connection = closable_connection(close_error=RuntimeError("close failed"))
        discovery = wp.ReducibleAsyncIterator(
            [
                DiscoveryEvent("worker-added", metadata=first),
                DiscoveryEvent("worker-dropped", metadata=first),
                DiscoveryEvent("worker-added", metadata=second),
            ]
        )
        proxy = proxy_factory(discovery=discovery, lazy=False)

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            await proxy.start()
            await _drain_until(lambda: second in proxy.workers)

        # Assert
        assert proxy.workers == [second]
        connection.close.assert_awaited_once()
        assert proxy.started
        records = [
            record
            for record in caplog.records
            if record.name == "wool.runtime.worker.proxy"
            and record.levelno == logging.WARNING
        ]
        assert [str(first.uid) in record.getMessage() for record in records] == [True]

    @pytest.mark.asyncio
    async def test_start_should_forward_failure_when_dependency_context_suppresses(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a suppressing dependency cannot turn a failed start into a started proxy.

        Given:
            A proxy whose load balancer is an async context manager that
            returns True from its exit, and a start step after the
            balancer's entry that fails.
        When:
            The proxy is started.
        Then:
            It should raise the start failure regardless of the
            suppression and leave the proxy un-started.
        """
        # Arrange
        manager, exits = _recording_loadbalancer(mocker, suppress=True)
        mocker.patch.object(
            wp, "LoadBalancerContext", side_effect=RuntimeError("start failed")
        )
        proxy = WorkerProxy(
            discovery=MockDiscoveryService(),
            loadbalancer=manager,
            lazy=False,
            quorum=0,
        )

        # Act
        with pytest.raises(RuntimeError, match="start failed") as excinfo:
            await proxy.start()

        # Assert
        assert not proxy.started
        assert len(exits) == 1
        assert exits[0][1] is excinfo.value

    @pytest.mark.asyncio
    async def test_stop_should_raise_runtime_error_when_called_concurrently(
        self, mock_proxy_session
    ):
        """Test a second stop during an unwind raises the documented error.

        Given:
            A started proxy whose load balancer context blocks on
            exit, so a stop stays suspended inside its unwind.
        When:
            A second stop is called while the first is suspended.
        Then:
            It should raise RuntimeError rather than unwinding twice,
            and the first stop should complete once the exit unblocks.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()

        async def on_exit():
            parked.set()
            await gate.wait()

        proxy = WorkerProxy(
            discovery=MockDiscoveryService(),
            loadbalancer=_loadbalancer_context(on_exit=on_exit),
            lazy=False,
            quorum=0,
        )
        await proxy.start()
        first = asyncio.create_task(proxy.stop())
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act & assert
        with pytest.raises(RuntimeError, match="stopping"):
            await proxy.stop()
        gate.set()
        await first
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_start_should_raise_when_called_during_stop_unwind(
        self, mock_proxy_session
    ):
        """Test a start during an unwind raises rather than racing it.

        Given:
            A started proxy whose load balancer context blocks on
            exit, so a stop stays suspended inside its unwind.
        When:
            Start is called while the stop is suspended.
        Then:
            It should raise RuntimeError naming the stopping state, and
            the first stop should complete once the exit unblocks,
            leaving the proxy stopped.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()

        async def on_exit():
            parked.set()
            await gate.wait()

        proxy = WorkerProxy(
            discovery=MockDiscoveryService(),
            loadbalancer=_loadbalancer_context(on_exit=on_exit),
            lazy=False,
            quorum=0,
        )
        await proxy.start()
        first = asyncio.create_task(proxy.stop())
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act & assert
        with pytest.raises(RuntimeError, match="stopping"):
            await proxy.start()
        gate.set()
        await first
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_start_should_raise_when_called_during_failed_start_unwind(
        self, mock_proxy_session, closable_connection
    ):
        """Test a start during a failed start's unwind raises rather than racing it.

        Given:
            A proxy whose subscriber reports no worker on its first
            iteration and one on its second, and whose load balancer
            context blocks on its first exit, so a failed start stays
            suspended inside its rollback.
        When:
            Start is called while the rollback is suspended, and again
            once the failed start has returned.
        Then:
            It should raise RuntimeError naming the starting state, the
            first start should fail once the exit unblocks, leaving the
            proxy un-started with no workers, and the later start should
            succeed.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        closable_connection()
        iterations = 0

        class Discovery:
            def __aiter__(self):
                nonlocal iterations
                iterations += 1
                events = (
                    []
                    if iterations == 1
                    else [DiscoveryEvent("worker-added", metadata=metadata)]
                )
                return wp.ReducibleAsyncIterator(events).__aiter__()

        async def on_exit():
            if iterations == 1:
                parked.set()
                await gate.wait()

        proxy = WorkerProxy(
            discovery=Discovery(),
            loadbalancer=_loadbalancer_context(on_exit=on_exit),
            lazy=False,
            quorum=1,
            quorum_timeout=0.2,
        )
        first = asyncio.create_task(proxy.start())
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act & assert
        with pytest.raises(RuntimeError, match="starting"):
            await proxy.start()
        gate.set()
        with pytest.raises(TimeoutError):
            await first
        assert not proxy.started
        assert proxy.workers == []
        await proxy.start()
        assert proxy.started
        assert proxy.workers == [metadata]
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_raise_when_proxy_stopped(
        self, mock_discovery_service, mock_proxy_session, proxy_factory
    ):
        """Test a stopped proxy cannot be started again.

        Given:
            A proxy that was started and then stopped.
        When:
            Start is called again.
        Then:
            It should raise RuntimeError naming the stopped state and
            leave the proxy un-started.
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()
        await proxy.stop()

        # Act & assert
        with pytest.raises(RuntimeError, match="stopped"):
            await proxy.start()
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_stop_should_raise_when_proxy_already_stopped(
        self, mock_discovery_service, mock_proxy_session, proxy_factory
    ):
        """Test a stopped proxy cannot be stopped again.

        Given:
            A proxy that was started and then stopped.
        When:
            Stop is called again.
        Then:
            It should raise RuntimeError naming the stopped state and
            leave the proxy stopped.
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()
        await proxy.stop()

        # Act & assert
        with pytest.raises(RuntimeError, match="stopped"):
            await proxy.stop()
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_lazy_proxy_stopped(
        self, mock_discovery_service, mock_proxy_session, mock_wool_task, proxy_factory
    ):
        """Test a lazy dispatch after stop does not restart the proxy.

        Given:
            A lazy proxy that was started and then stopped.
        When:
            A task is dispatched through it.
        Then:
            It should raise RuntimeError naming the stopped state rather
            than starting the proxy again.
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=True, quorum=0)
        await proxy.start()
        await proxy.stop()

        # Act & assert
        with pytest.raises(RuntimeError, match="stopped"):
            await proxy.dispatch(mock_wool_task)
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_lazy_proxy_is_starting(
        self, mock_proxy_session, mock_wool_task, proxy_factory
    ):
        """Test a lazy dispatch during an explicit start raises rather than racing it.

        Given:
            A lazy proxy whose load balancer context blocks on entry,
            so an explicit start stays suspended inside it.
        When:
            A task is dispatched through the proxy while the start is
            suspended.
        Then:
            It should raise RuntimeError naming the starting state rather
            than start the proxy a second time, and the first start
            should complete once the entry unblocks.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()

        async def on_enter():
            parked.set()
            await gate.wait()

        proxy = proxy_factory(
            discovery=MockDiscoveryService(),
            loadbalancer=_loadbalancer_context(on_enter=on_enter),
            lazy=True,
            quorum=0,
        )
        first = asyncio.create_task(proxy.start())
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act & assert
        with pytest.raises(RuntimeError, match="starting"):
            await proxy.dispatch(mock_wool_task)
        gate.set()
        await first
        assert proxy.started

    @pytest.mark.asyncio
    async def test_start_should_raise_when_called_concurrently(
        self, mock_proxy_session, proxy_factory
    ):
        """Test a second start during a start in progress raises.

        Given:
            A proxy whose load balancer context blocks on entry, so a
            start stays suspended inside it.
        When:
            Start is called again while the first is suspended.
        Then:
            It should raise RuntimeError naming the starting state, and
            the first start should complete once the entry unblocks.
        """
        # Arrange
        gate = asyncio.Event()
        parked = asyncio.Event()

        async def on_enter():
            parked.set()
            await gate.wait()

        proxy = proxy_factory(
            discovery=MockDiscoveryService(),
            loadbalancer=_loadbalancer_context(on_enter=on_enter),
            lazy=False,
            quorum=0,
        )
        first = asyncio.create_task(proxy.start())
        await asyncio.wait_for(parked.wait(), timeout=2.0)

        # Act & assert
        with pytest.raises(RuntimeError, match="starting"):
            await proxy.start()
        gate.set()
        await first
        assert proxy.started

    @pytest.mark.asyncio
    async def test_start_already_started_raises_error(
        self,
        mock_discovery_service,
        mock_proxy_session,
        proxy_factory,
    ):
        """Test raise RuntimeError.

        Given:
            A non-lazy WorkerProxy that is already started
        When:
            Start is called again
        Then:
            It should raise RuntimeError
        """
        # Arrange
        proxy = proxy_factory(discovery=mock_discovery_service, lazy=False, quorum=0)
        await proxy.start()

        # Act & assert
        with pytest.raises(RuntimeError, match="Proxy already started"):
            await proxy.start()

    @pytest.mark.asyncio
    async def test_exit_not_started_raises_error(self, mock_discovery_service):
        """Test raise RuntimeError.

        Given:
            A non-lazy WorkerProxy that is not started.
        When:
            exit() is called.
        Then:
            It should raise RuntimeError.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act & assert
        with pytest.raises(RuntimeError, match="Proxy not started"):
            await proxy.exit()

    @pytest.mark.asyncio
    async def test_exit_with_unstarted_lazy_proxy(self, mock_discovery_service):
        """Test exit is a no-op on an un-started lazy proxy.

        Given:
            A lazy WorkerProxy that was never started.
        When:
            exit() is called.
        Then:
            It should return without raising.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act & assert — should not raise
        await proxy.exit()

    @pytest.mark.asyncio
    async def test_exit_stops_started_lazy_proxy(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test exit stops a lazy proxy that was started.

        Given:
            A lazy WorkerProxy that was entered and subsequently started.
        When:
            exit() is called.
        Then:
            It should stop the proxy and set started to False.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, quorum=0)
        await proxy.enter()
        await proxy.start()
        assert proxy.started

        # Act
        await proxy.exit()

        # Assert
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_exit_should_stop_proxy_when_called_from_another_context(
        self, mock_discovery_service
    ):
        """Test exit from a foreign context still stops the proxy.

        Given:
            A lazy WorkerProxy entered and started in one contextvars
            context, as a routine's task does, so its token belongs to
            that context.
        When:
            exit() runs in a task of its own, whose context is a copy, as
            a pool finalizer's task is.
        Then:
            It should discard the foreign token rather than raise, still
            stop the proxy, and leave this context's binding untouched,
            since the token was never valid where the reset ran.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, quorum=0)
        await proxy.enter()
        await proxy.start()
        assert proxy.started

        # Act
        await asyncio.create_task(proxy.exit())

        # Assert
        assert not proxy.started
        assert wool.__proxy__.get() is proxy

    @pytest.mark.asyncio
    async def test___aenter___enter_starts_proxy(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test automatically start the proxy.

        Given:
            A non-lazy unstarted WorkerProxy
        When:
            The async context manager is entered
        Then:
            It should automatically start the proxy
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act & assert
        async with proxy as p:
            assert p.started

    @pytest.mark.asyncio
    async def test___aexit___exit_stops_proxy(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test automatically stop the proxy.

        Given:
            A non-lazy WorkerProxy within async context
        When:
            The async context manager exits
        Then:
            It should automatically stop the proxy
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act
        async with proxy:
            pass

        # Assert
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_start_stop_with_sync_cm_loadbalancer(
        self, mock_discovery_service, mock_proxy_session, mocker: MockerFixture
    ):
        """Test start/stop with sync context manager load balancer.

        Given:
            A non-lazy WorkerProxy with a load balancer provided as a
            sync context manager.
        When:
            start() then stop() are called.
        Then:
            The context manager's __enter__ is called on start and
            __exit__ on stop.
        """
        # Arrange
        mock_lb = mocker.MagicMock(spec=wp.LoadBalancerLike)
        mock_lb.dispatch = mocker.AsyncMock()

        class SyncCM:
            def __init__(self):
                self.entered = False
                self.exited = False

            def __enter__(self):
                self.entered = True
                return mock_lb

            def __exit__(self, *args):
                self.exited = True

        cm = SyncCM()
        proxy = WorkerProxy(
            discovery=mock_discovery_service, loadbalancer=cm, lazy=False, quorum=0
        )

        # Act
        await proxy.start()
        assert cm.entered
        assert proxy.started

        await proxy.stop()

        # Assert
        assert cm.exited
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_start_stop_with_async_cm_loadbalancer(
        self, mock_discovery_service, mock_proxy_session, mocker: MockerFixture
    ):
        """Test start/stop with async context manager load balancer.

        Given:
            A non-lazy WorkerProxy with a load balancer provided as an
            async context manager.
        When:
            start() then stop() are called.
        Then:
            The async context manager's __aenter__ is called on start
            and __aexit__ on stop.
        """
        # Arrange
        mock_lb = mocker.MagicMock(spec=wp.LoadBalancerLike)
        mock_lb.dispatch = mocker.AsyncMock()

        class AsyncCM:
            def __init__(self):
                self.entered = False
                self.exited = False

            async def __aenter__(self):
                self.entered = True
                return mock_lb

            async def __aexit__(self, *args):
                self.exited = True

        cm = AsyncCM()
        proxy = WorkerProxy(
            discovery=mock_discovery_service, loadbalancer=cm, lazy=False, quorum=0
        )

        # Act
        await proxy.start()
        assert cm.entered
        assert proxy.started

        await proxy.stop()

        # Assert
        assert cm.exited
        assert not proxy.started

    @pytest.mark.asyncio
    async def test___aexit___should_forward_exception_to_loadbalancer_context(
        self, mock_discovery_service, mock_proxy_session, mocker: MockerFixture
    ):
        """Test the body's exception reaches the load balancer's exit.

        Given:
            A started proxy whose load balancer is an async context
            manager recording the exception info its ``__aexit__``
            receives.
        When:
            The proxy's ``async with`` block raises.
        Then:
            It should exit the load balancer with that exception, as a
            plain ``async with`` over the manager would.
        """
        # Arrange
        manager, exits = _recording_loadbalancer(mocker)
        error = ValueError("body failed")
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=manager,
            lazy=False,
            quorum=0,
        )

        # Act
        with pytest.raises(ValueError):
            async with proxy:
                raise error

        # Assert
        assert not proxy.started
        assert len(exits) == 1
        assert exits[0][:2] == (ValueError, error)
        assert exits[0][2] is not None

    @pytest.mark.asyncio
    async def test_start_should_exit_loadbalancer_context_with_failure_when_rolled_back(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a failed start hands its exception to the entered contexts.

        Given:
            A proxy whose load balancer is an async context manager
            recording the exception info its ``__aexit__`` receives, and
            a ``start`` step after the load balancer's entry that fails.
        When:
            The proxy is started.
        Then:
            It should raise, leave the proxy un-started, and exit the
            load balancer with that same exception.
        """
        # Arrange
        manager, exits = _recording_loadbalancer(mocker)
        mocker.patch.object(
            wp, "LoadBalancerContext", side_effect=RuntimeError("start failed")
        )
        proxy = WorkerProxy(
            discovery=MockDiscoveryService(),
            loadbalancer=manager,
            lazy=False,
            quorum=0,
        )

        # Act
        with pytest.raises(RuntimeError, match="start failed") as excinfo:
            await proxy.start()

        # Assert
        assert not proxy.started
        assert len(exits) == 1
        assert exits[0][:2] == (RuntimeError, excinfo.value)

    @pytest.mark.asyncio
    async def test_start_with_awaitable_loadbalancer(
        self,
        mock_discovery_service,
        mock_proxy_session,
        proxy_factory,
        mocker: MockerFixture,
    ):
        """Test start with an awaitable load balancer.

        Given:
            A non-lazy WorkerProxy with a load balancer provided as a
            bare awaitable (coroutine object).
        When:
            start() is called.
        Then:
            The awaitable is resolved to the load balancer instance
            and the proxy starts successfully.
        """
        # Arrange
        mock_lb = mocker.MagicMock(spec=wp.LoadBalancerLike)
        mock_lb.dispatch = mocker.AsyncMock()

        async def make_lb():
            return mock_lb

        proxy = proxy_factory(
            discovery=mock_discovery_service,
            loadbalancer=make_lb(),
            lazy=False,
            quorum=0,
        )

        # Act
        await proxy.start()

        # Assert
        assert proxy.started

    @pytest.mark.asyncio
    async def test_discovers_workers_from_service(self, mock_discovery_service):
        """Test the proxy discovers them.

        Given:
            A WorkerProxy with mock discovery service
        When:
            Workers are injected into discovery
        Then:
            The proxy discovers them
        """
        # Arrange
        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            tags=frozenset(["test"]),
            extra=MappingProxyType({}),
        )

        # Inject worker before starting proxy
        await mock_discovery_service.start()
        mock_discovery_service.inject_worker_added(worker1)

        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act
        async with proxy:
            # Give discovery time to propagate
            await asyncio.sleep(0.1)

        await mock_discovery_service.stop()

    @pytest.mark.asyncio
    async def test_handles_worker_added_dynamically(self, mock_discovery_service):
        """Test the proxy adds it to available workers.

        Given:
            A WorkerProxy that is already running
        When:
            A new worker is discovered
        Then:
            The proxy adds it to available workers
        """
        # Arrange
        await mock_discovery_service.start()
        proxy = WorkerProxy(discovery=mock_discovery_service)

        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            tags=frozenset(["test"]),
            extra=MappingProxyType({}),
        )

        # Act
        async with proxy:
            # Add worker after proxy started
            mock_discovery_service.inject_worker_added(worker1)
            await asyncio.sleep(0.1)

        await mock_discovery_service.stop()

    @pytest.mark.asyncio
    async def test_handles_worker_removed(self, mock_discovery_service):
        """Test the proxy removes it from available workers.

        Given:
            A WorkerProxy with discovered workers
        When:
            A worker is removed from discovery
        Then:
            The proxy removes it from available workers
        """
        # Arrange
        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            tags=frozenset(["test"]),
            extra=MappingProxyType({}),
        )

        await mock_discovery_service.start()
        mock_discovery_service.inject_worker_added(worker1)
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act
        async with proxy:
            await asyncio.sleep(0.1)
            # Remove worker
            mock_discovery_service.inject_worker_removed(worker1)
            await asyncio.sleep(0.1)

        await mock_discovery_service.stop()

    @pytest.mark.asyncio
    async def test_handles_worker_updated(self, mock_proxy_session):
        """Test the proxy handles worker-updated events.

        Given:
            A non-lazy, started WorkerProxy with a discovered worker.
        When:
            A "worker-updated" event is received for that worker.
        Then:
            The worker metadata is updated without error.
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version=protocol.__version__,
        )

        events = [
            DiscoveryEvent("worker-added", metadata=metadata),
            DiscoveryEvent("worker-updated", metadata=metadata),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert metadata in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_sentinel_passes_metadata_options_to_connection(
        self, mocker: MockerFixture
    ):
        """Test sentinel creates WorkerConnection with metadata options.

        Given:
            A non-lazy WorkerProxy with a discovery stream yielding a
            worker-added event whose metadata has
            options=ChannelOptions(keepalive_time_ms=60000)
        When:
            The sentinel processes the event
        Then:
            It should create WorkerConnection with
            options=ChannelOptions(keepalive_time_ms=60000) from the
            event metadata
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        channel_opts = ChannelOptions(keepalive_time_ms=60000)
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            options=channel_opts,
        )
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        events = [DiscoveryEvent("worker-added", metadata=metadata)]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        mock_conn_cls.assert_called_once_with(metadata.address, options=channel_opts)

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_sentinel_passes_none_options_for_legacy_workers(
        self, mocker: MockerFixture
    ):
        """Test sentinel creates WorkerConnection with options=None for legacy workers.

        Given:
            A non-lazy WorkerProxy with a discovery stream yielding a
            worker-added event whose metadata has options=None
        When:
            The sentinel processes the event
        Then:
            It should create WorkerConnection with options=None
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            options=None,
        )
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        events = [DiscoveryEvent("worker-added", metadata=metadata)]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        mock_conn_cls.assert_called_once_with(metadata.address, options=None)

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_sentinel_passes_updated_options_on_worker_updated(
        self, mocker: MockerFixture
    ):
        """Test sentinel creates WorkerConnection with updated metadata options.

        Given:
            A non-lazy WorkerProxy with a discovery stream yielding a
            worker-added event followed by a worker-updated event whose
            metadata has options=ChannelOptions(keepalive_time_ms=90000)
        When:
            The sentinel processes the events
        Then:
            It should create WorkerConnection with
            options=ChannelOptions(keepalive_time_ms=90000) for the
            updated event and refresh the pool entry with the updated
            record
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_uid = uuid.uuid4()
        initial_opts = ChannelOptions(keepalive_time_ms=60000)
        updated_opts = ChannelOptions(keepalive_time_ms=90000)
        initial_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            options=initial_opts,
        )
        updated_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            options=updated_opts,
        )
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        events = [
            DiscoveryEvent("worker-added", metadata=initial_metadata),
            DiscoveryEvent("worker-updated", metadata=updated_metadata),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: updated_metadata in proxy.workers)

        # Assert
        assert mock_conn_cls.call_count == 2
        _, updated_kwargs = mock_conn_cls.call_args_list[1]
        assert updated_kwargs["options"] == updated_opts
        assert updated_metadata in proxy.workers
        assert initial_metadata not in proxy.workers

        # Cleanup
        await proxy.stop()

    def test___init___with_zero_lease_raises(self, mock_discovery_service):
        """Test zero lease is rejected.

        Given:
            A discovery service and lease of 0
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match="Lease must be a positive, non-zero integer",
        ):
            WorkerProxy(discovery=mock_discovery_service, lease=0)

    def test___init___with_negative_lease_raises(self, mock_discovery_service):
        """Test negative lease is rejected.

        Given:
            A discovery service and lease of -1
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match="Lease must be a positive, non-zero integer",
        ):
            WorkerProxy(discovery=mock_discovery_service, lease=-1)

    def test___init___with_positive_lease_accepted(self, mock_discovery_service):
        """Test positive lease is accepted.

        Given:
            A discovery service and lease of 5
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, lease=5)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    @pytest.mark.asyncio
    async def test_start_caps_discovered_workers_at_lease(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel respects lease cap on worker-added events.

        Given:
            A non-lazy WorkerProxy with lease=2 and a discovery stream
            with 3 worker-added events
        When:
            The sentinel processes all events
        Then:
            It should accept only 2 workers, ignoring the 3rd
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(3)
        ]
        events = [DiscoveryEvent("worker-added", metadata=w) for w in workers]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=2, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 2)

        # Assert
        assert len(proxy.workers) == 2

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_accepts_all_workers_when_lease_none(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel accepts all workers when lease is None.

        Given:
            A non-lazy WorkerProxy with lease=None and a discovery
            stream with 3 worker-added events
        When:
            The sentinel processes all events
        Then:
            It should accept all 3 workers
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(3)
        ]
        events = [DiscoveryEvent("worker-added", metadata=w) for w in workers]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=None, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 3)

        # Assert
        assert len(proxy.workers) == 3

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_accepts_worker_after_drop_frees_capacity(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test drop restores capacity for a subsequent worker-added event.

        Given:
            A non-lazy WorkerProxy with lease=2, at capacity with 2
            workers, then one worker is dropped followed by a new
            worker-added
        When:
            The proxy processes all events
        Then:
            It should accept the new worker after the drop
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        worker2 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        worker3 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.3:50051",
            pid=1003,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=worker1),
            DiscoveryEvent("worker-added", metadata=worker2),
            DiscoveryEvent("worker-dropped", metadata=worker1),
            DiscoveryEvent("worker-added", metadata=worker3),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=2, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 2)

        # Assert — worker3 was accepted after worker1 was dropped
        assert len(proxy.workers) == 2
        assert worker2 in proxy.workers
        assert worker3 in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_drops_update_for_rejected_worker(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test worker-updated for a cap-rejected worker is silently dropped.

        Given:
            A non-lazy WorkerProxy with lease=1 and a discovery stream
            where worker2 is rejected by the cap, then a worker-updated
            event arrives for worker2
        When:
            The proxy processes all events
        Then:
            It should not add worker2 via the update event
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        worker2 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=worker1),
            DiscoveryEvent("worker-added", metadata=worker2),  # rejected
            DiscoveryEvent("worker-updated", metadata=worker2),  # dropped
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=1, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Assert — only worker1 is present; worker2 was never admitted
        assert len(proxy.workers) == 1
        assert worker1 in proxy.workers
        assert worker2 not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_refresh_worker_when_updated_metadata_changes(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test worker-updated with changed metadata refreshes the pool entry.

        Given:
            A non-lazy WorkerProxy with a discovered worker and a
            worker-updated event carrying the same uid with a changed
            address, pid, and tags
        When:
            The sentinel processes the update event
        Then:
            It should replace the worker's stale metadata with the
            updated record without changing the pool size
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_uid = uuid.uuid4()
        initial_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            tags=frozenset(["cpu"]),
        )
        updated_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.2:50052",
            pid=1002,
            version="1.0.0",
            tags=frozenset(["gpu"]),
        )
        events = [
            DiscoveryEvent("worker-added", metadata=initial_metadata),
            DiscoveryEvent("worker-updated", metadata=updated_metadata),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: updated_metadata in proxy.workers)

        # Assert
        assert updated_metadata in proxy.workers
        assert initial_metadata not in proxy.workers
        assert len(proxy.workers) == 1

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_refresh_worker_when_updated_at_capacity(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel refreshes changed metadata even at capacity.

        Given:
            A non-lazy WorkerProxy with lease=2, already at capacity,
            receiving a worker-updated event whose same-uid metadata
            changed
        When:
            The sentinel processes the update event
        Then:
            It should refresh the worker's entry with the updated
            record without being blocked by the cap
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker1 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        worker2 = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        updated1 = WorkerMetadata(
            uid=worker1.uid,
            address="192.168.1.9:50059",
            pid=1009,
            version="1.0.0",
            tags=frozenset(["updated"]),
        )
        events = [
            DiscoveryEvent("worker-added", metadata=worker1),
            DiscoveryEvent("worker-added", metadata=worker2),
            DiscoveryEvent("worker-updated", metadata=updated1),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=2, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: updated1 in proxy.workers)

        # Assert
        assert len(proxy.workers) == 2
        assert updated1 in proxy.workers
        assert worker1 not in proxy.workers
        assert worker2 in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_readmit_worker_when_updated_after_drop(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a post-drop update re-admits the worker it names.

        Given:
            A non-lazy WorkerProxy whose discovered worker is dropped
            and then updated with a same-uid changed record, followed
            by an unrelated worker-added event
        When:
            The sentinel processes all events
        Then:
            It should re-admit the worker from the post-drop update —
            the sentinel reconciles an update like an add — so both the
            re-admitted worker (carrying the updated record) and the
            unrelated worker are pooled
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_uid = uuid.uuid4()
        initial_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        updated_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.2:50052",
            pid=1002,
            version="1.0.0",
        )
        beacon = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.3:50053",
            pid=1003,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=initial_metadata),
            DiscoveryEvent("worker-dropped", metadata=initial_metadata),
            DiscoveryEvent("worker-updated", metadata=updated_metadata),
            DiscoveryEvent("worker-added", metadata=beacon),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: beacon in proxy.workers)

        # Assert — the post-drop update re-admits the worker under its
        # updated record; the original record is gone, replaced by it.
        assert len(proxy.workers) == 2
        assert beacon in proxy.workers
        assert updated_metadata in proxy.workers
        assert initial_metadata not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_refresh_readded_worker_when_pool_at_capacity(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a same-uid re-announcement bypasses the lease cap.

        Given:
            A non-lazy WorkerProxy with lease=2 at capacity, receiving
            a worker-added event re-announcing an admitted uid with
            changed fields, then a drop freeing capacity and an
            unrelated worker-added event
        When:
            The sentinel processes all events
        Then:
            It should replace the re-announced worker's entry with the
            new record while the pool stays within the lease
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_a = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        worker_b = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50052",
            pid=1002,
            version="1.0.0",
        )
        readded_a = WorkerMetadata(
            uid=worker_a.uid,
            address="192.168.1.9:50059",
            pid=1009,
            version="1.0.0",
        )
        beacon = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.3:50053",
            pid=1003,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=worker_a),
            DiscoveryEvent("worker-added", metadata=worker_b),
            DiscoveryEvent("worker-added", metadata=readded_a),  # at capacity
            DiscoveryEvent("worker-dropped", metadata=worker_b),
            DiscoveryEvent("worker-added", metadata=beacon),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=2, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: beacon in proxy.workers)

        # Assert — the admission gate applies only to pool-growing
        # adds: re-announcing an already-admitted uid replaces that
        # worker's entry in place without consuming a lease slot.
        assert len(proxy.workers) == 2
        assert readded_a in proxy.workers
        assert worker_a not in proxy.workers
        assert beacon in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_run_admission_hook_once_per_worker_present_at_start(
        self, mock_proxy_session
    ):
        """Test the admission hook runs once for each worker present at start.

        Given:
            A non-lazy WorkerProxy with an async on_admission hook and a
            discovery stream announcing two compatible workers
        When:
            The proxy is started
        Then:
            It should call the hook exactly once per admitted worker,
            with a handle naming that worker
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        calls: list[uuid.UUID] = []

        async def hook(worker):
            calls.append(worker.uid)

        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(
                [
                    DiscoveryEvent("worker-added", metadata=worker_a),
                    DiscoveryEvent("worker-added", metadata=worker_b),
                ]
            ),
            lazy=False,
            quorum=2,
            on_admission=hook,
        )

        # Act
        await proxy.start()
        await _drain_until(lambda: len(calls) == 2)

        # Assert
        assert calls == [worker_a.uid, worker_b.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_run_admission_hook_when_worker_joins_after_start(
        self, mock_proxy_session
    ):
        """Test the admission hook runs for a worker admitted after start.

        Given:
            A started WorkerProxy with an on_admission hook that has
            already run for its first worker
        When:
            Discovery announces a second worker after the proxy started
        Then:
            It should call the hook once for the late joiner
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        calls: list[uuid.UUID] = []

        async def hook(worker):
            calls.append(worker.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, lazy=False, quorum=0, on_admission=hook)
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_a))
        await _drain_until(lambda: calls == [worker_a.uid])

        # Act
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_b))
        await _drain_until(lambda: len(calls) == 2)

        # Assert
        assert calls == [worker_a.uid, worker_b.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_run_admission_hook_when_hook_is_plain_function(
        self, mock_proxy_session
    ):
        """Test a synchronous admission hook is called like an async one.

        Given:
            A started WorkerProxy whose on_admission hook is a plain
            function
        When:
            Discovery announces a compatible worker
        Then:
            It should call the hook once with a handle naming the worker
        """
        # Arrange
        worker = _admission_worker(0)
        calls: list[uuid.UUID] = []

        def hook(admitted):
            calls.append(admitted.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, lazy=False, quorum=0, on_admission=hook)
        await proxy.start()

        # Act
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker))
        await _drain_until(lambda: len(calls) == 1)

        # Assert
        assert calls == [worker.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_not_rerun_admission_hook_when_held_worker_updated(
        self, mock_proxy_session
    ):
        """Test a refresh of a held worker does not run the hook again.

        Given:
            A started WorkerProxy with an on_admission hook that has run
            for its one admitted worker
        When:
            Discovery sends a worker-updated event for that worker,
            followed by a worker-added event for a second worker
        Then:
            It should call the hook only for the second worker — a hook
            scheduled by the refresh would have run before the second
            worker's
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        calls: list[uuid.UUID] = []

        async def hook(worker):
            calls.append(worker.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, lazy=False, quorum=0, on_admission=hook)
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_a))
        await _drain_until(lambda: calls == [worker_a.uid])
        refreshed_a = replace(worker_a, pid=worker_a.pid + 1)

        # Act
        await stream.apply(DiscoveryEvent("worker-updated", metadata=refreshed_a))
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_b))
        await _drain_until(lambda: worker_b.uid in calls)

        # Assert
        assert proxy.workers == [refreshed_a, worker_b]
        assert calls == [worker_a.uid, worker_b.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_rerun_admission_hook_when_worker_readmitted_after_drop(
        self, mock_proxy_session
    ):
        """Test a worker dropped and admitted again runs the hook again.

        Given:
            A started WorkerProxy with an on_admission hook that has run
            for its one admitted worker
        When:
            Discovery drops the worker and then announces it again
        Then:
            It should call the hook a second time for the re-admitted
            worker
        """
        # Arrange
        worker = _admission_worker(0)
        calls: list[uuid.UUID] = []

        async def hook(admitted):
            calls.append(admitted.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, lazy=False, quorum=0, on_admission=hook)
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker))
        await _drain_until(lambda: calls == [worker.uid])

        # Act
        await stream.apply(DiscoveryEvent("worker-dropped", metadata=worker))
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker))
        await _drain_until(lambda: len(calls) == 2)

        # Assert
        assert proxy.workers == [worker]
        assert calls == [worker.uid, worker.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_rerun_admission_hook_when_worker_readmitted_by_gate(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a worker evicted by the gate and re-admitted runs the hook again.

        Given:
            A started WorkerProxy with an on_admission hook that has run
            for its one admitted worker
        When:
            A worker-updated event makes the worker version-incompatible,
            evicting it, and a further update makes it compatible again
        Then:
            It should call the hook a second time for the re-admitted
            worker
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker = replace(_admission_worker(0), version="1.0.0")
        incompatible = replace(worker, version="2.0.0")
        compatible = replace(worker, version="1.0.0", pid=worker.pid + 1)
        calls: list[uuid.UUID] = []

        async def hook(admitted):
            calls.append(admitted.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(
            discovery=stream,
            credentials=None,
            lazy=False,
            quorum=0,
            on_admission=hook,
        )
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker))
        await _drain_until(lambda: calls == [worker.uid])

        # Act
        await stream.apply(DiscoveryEvent("worker-updated", metadata=incompatible))
        assert proxy.workers == []
        await stream.apply(DiscoveryEvent("worker-updated", metadata=compatible))
        await _drain_until(lambda: len(calls) == 2)

        # Assert
        assert proxy.workers == [compatible]
        assert calls == [worker.uid, worker.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_not_run_admission_hook_when_lease_refuses_worker(
        self, mock_proxy_session
    ):
        """Test a worker the lease refuses never reaches the hook.

        Given:
            A started WorkerProxy with lease=1 and an on_admission hook,
            already holding one worker
        When:
            Discovery announces a second worker, then drops the first
            and announces a third
        Then:
            It should call the hook for the first and third workers
            only — the refused second worker is never admitted
        """
        # Arrange
        worker_a = _admission_worker(0)
        refused = _admission_worker(1)
        worker_c = _admission_worker(2)
        calls: list[uuid.UUID] = []

        async def hook(admitted):
            calls.append(admitted.uid)

        stream = _SteppedDiscovery()
        proxy = WorkerProxy(
            discovery=stream, lease=1, lazy=False, quorum=0, on_admission=hook
        )
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_a))
        await _drain_until(lambda: calls == [worker_a.uid])

        # Act
        await stream.apply(DiscoveryEvent("worker-added", metadata=refused))
        await stream.apply(DiscoveryEvent("worker-dropped", metadata=worker_a))
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_c))
        await _drain_until(lambda: worker_c.uid in calls)

        # Assert
        assert proxy.workers == [worker_c]
        assert calls == [worker_a.uid, worker_c.uid]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_meet_quorum_when_admission_hook_still_running(
        self, mock_proxy_session
    ):
        """Test a worker counts toward quorum while its hook runs.

        Given:
            A non-lazy WorkerProxy with quorum=1 and an on_admission
            hook that blocks until released, and a discovery stream
            announcing one worker
        When:
            The proxy is started
        Then:
            It should complete the start with the worker in workers
            while the hook is still running
        """
        # Arrange
        worker = _admission_worker(0)
        hook_started = asyncio.Event()
        hook_finished = asyncio.Event()

        async def hook(admitted):
            hook_started.set()
            await asyncio.Event().wait()
            hook_finished.set()

        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(
                [DiscoveryEvent("worker-added", metadata=worker)]
            ),
            lazy=False,
            quorum=1,
            on_admission=hook,
        )

        # Act
        async with asyncio.timeout(5):
            await proxy.start()
            await hook_started.wait()

        # Assert
        assert proxy.workers == [worker]
        assert not hook_finished.is_set()

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_send_immediately_when_no_admission_hook(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a proxy without an admission hook dispatches as before.

        Given:
            A started WorkerProxy with the default on_admission of None
            and one worker
        When:
            dispatch() is called
        Then:
            It should send the task to the worker's connection and
            return its stream
        """
        # Arrange
        worker = _admission_worker(0)
        sent: list[str] = []
        proxy = await _start_hooked_proxy(
            mocker=mocker,
            workers=[worker],
            connections=[_recording_connection(mocker, "A", sent)],
            loadbalancer=_PinnedBalancer(worker.uid),
            on_admission=None,
        )

        # Act
        async with asyncio.timeout(5):
            stream = await proxy.dispatch(mock_wool_task)
            results = [result async for result in stream]

        # Assert
        assert results == ["A"]
        assert sent == ["A"]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_hold_routed_dispatch_until_admission_hook_finishes(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a dispatch routed to a worker waits for that worker's hook.

        Given:
            A started WorkerProxy whose on_admission hook for its one
            worker blocks until released, and a balancer routing to that
            worker
        When:
            dispatch() is called while the hook runs, and the hook is
            then released
        Then:
            It should not reach the worker's connection until the hook
            finishes, then send the task there
        """
        # Arrange
        worker = _admission_worker(0)
        order: list[str] = []
        release = asyncio.Event()

        async def hook(admitted):
            await release.wait()
            order.append("hook")

        balancer = _PinnedBalancer(worker.uid)
        proxy = await _start_hooked_proxy(
            mocker=mocker,
            workers=[worker],
            connections=[_recording_connection(mocker, "dispatch", order)],
            loadbalancer=balancer,
            on_admission=hook,
        )

        # Act
        dispatching = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await balancer.offered[worker.uid].wait()
        held = list(order)
        release.set()
        async with asyncio.timeout(5):
            stream = await dispatching
            results = [result async for result in stream]

        # Assert
        assert held == []
        assert order == ["hook", "dispatch"]
        assert results == ["dispatch"]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_not_delay_other_worker_when_admission_hook_slow(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a blocked hook on one worker does not hold another's dispatch.

        Given:
            A started WorkerProxy over workers A and B whose on_admission
            hook blocks indefinitely for A and returns at once for B,
            and a balancer routing to B
        When:
            dispatch() is called
        Then:
            It should complete on B while A's hook is still running
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        sent: list[str] = []
        a_started = asyncio.Event()
        a_finished = asyncio.Event()

        async def hook(admitted):
            if admitted.uid == worker_a.uid:
                a_started.set()
                await asyncio.Event().wait()
                a_finished.set()

        proxy = await _start_hooked_proxy(
            mocker=mocker,
            workers=[worker_a, worker_b],
            connections=[
                _recording_connection(mocker, "A", sent),
                _recording_connection(mocker, "B", sent),
            ],
            loadbalancer=_PinnedBalancer(worker_b.uid),
            on_admission=hook,
        )
        await a_started.wait()

        # Act
        async with asyncio.timeout(5):
            stream = await proxy.dispatch(mock_wool_task)
            results = [result async for result in stream]

        # Assert
        assert results == ["B"]
        assert sent == ["B"]
        assert not a_finished.is_set()

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_warn_and_proceed_when_admission_hook_raises(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a failing hook warns and releases the dispatch it held.

        Given:
            A started WorkerProxy whose on_admission hook for its one
            worker raises once released, and a dispatch held on that
            worker
        When:
            The hook is released and raises
        Then:
            It should emit an AdmissionHookWarning naming the worker's
            uid, send the held dispatch to that worker, and keep the
            worker in the pool
        """
        # Arrange
        worker = _admission_worker(0)
        sent: list[str] = []
        release = asyncio.Event()

        async def hook(admitted):
            await release.wait()
            raise RuntimeError("hook failed")

        balancer = _PinnedBalancer(worker.uid)
        proxy = await _start_hooked_proxy(
            mocker=mocker,
            workers=[worker],
            connections=[_recording_connection(mocker, "A", sent)],
            loadbalancer=balancer,
            on_admission=hook,
        )
        dispatching = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await balancer.offered[worker.uid].wait()

        # Act
        with pytest.warns(wool.AdmissionHookWarning, match=str(worker.uid)):
            release.set()
            async with asyncio.timeout(5):
                stream = await dispatching
                results = [result async for result in stream]

        # Assert
        assert results == ["A"]
        assert sent == ["A"]
        assert proxy.workers == [worker]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_warn_and_proceed_when_admission_hook_times_out(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a hook bounded by asyncio.timeout warns when the bound expires.

        Given:
            A started WorkerProxy whose on_admission hook waits under an
            asyncio.timeout, and a dispatch held on its worker
        When:
            The hook's timeout expires
        Then:
            It should emit an AdmissionHookWarning naming the worker's
            uid and the TimeoutError, and send the held dispatch to that
            worker
        """
        # Arrange
        worker = _admission_worker(0)
        sent: list[str] = []
        deadlines: list[asyncio.Timeout] = []
        hook_started = asyncio.Event()

        async def hook(admitted):
            async with asyncio.timeout(None) as deadline:
                deadlines.append(deadline)
                hook_started.set()
                await asyncio.Event().wait()

        balancer = _PinnedBalancer(worker.uid)
        proxy = await _start_hooked_proxy(
            mocker=mocker,
            workers=[worker],
            connections=[_recording_connection(mocker, "A", sent)],
            loadbalancer=balancer,
            on_admission=hook,
        )
        await hook_started.wait()
        dispatching = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await balancer.offered[worker.uid].wait()

        # Act
        with pytest.warns(wool.AdmissionHookWarning) as caught:
            deadlines[0].reschedule(asyncio.get_running_loop().time())
            async with asyncio.timeout(5):
                stream = await dispatching
                results = [result async for result in stream]

        # Assert
        (warning,) = caught
        assert str(worker.uid) in str(warning.message)
        assert "TimeoutError" in str(warning.message)
        assert results == ["A"]
        assert sent == ["A"]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_move_to_next_candidate_when_worker_evicted_in_hook(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test evicting a worker mid-hook cancels it and moves its dispatch on.

        Given:
            A started WorkerProxy over workers A and B whose on_admission
            hook blocks indefinitely for A, and a dispatch held on A by
            a balancer offering A then B
        When:
            Discovery drops A while its hook runs
        Then:
            It should cancel A's hook, which observes CancelledError,
            and send the dispatch to B without reaching A
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        sent: list[str] = []
        a_started = asyncio.Event()
        a_tasks: list[asyncio.Task] = []
        a_cancelled: list[bool] = []

        async def hook(admitted):
            if admitted.uid != worker_a.uid:
                return
            a_tasks.append(asyncio.current_task())
            a_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                a_cancelled.append(True)
                raise

        _patch_connections(
            mocker,
            {
                worker_a.address: _recording_connection(mocker, "A", sent),
                worker_b.address: _recording_connection(mocker, "B", sent),
            },
        )
        balancer = _PinnedBalancer(worker_a.uid, worker_b.uid)
        stream = _SteppedDiscovery()
        proxy = WorkerProxy(
            discovery=stream,
            loadbalancer=balancer,
            lazy=False,
            quorum=0,
            on_admission=hook,
        )
        await proxy.start()
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_a))
        await stream.apply(DiscoveryEvent("worker-added", metadata=worker_b))
        await a_started.wait()
        dispatching = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await balancer.offered[worker_a.uid].wait()

        # Act
        await stream.apply(DiscoveryEvent("worker-dropped", metadata=worker_a))
        async with asyncio.timeout(5):
            results = [result async for result in await dispatching]
            await asyncio.wait(a_tasks)

        # Assert
        assert results == ["B"]
        assert sent == ["B"]
        assert a_cancelled == [True]
        assert a_tasks[0].cancelled()

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_stop_should_cancel_pending_admission_hooks_without_warning(
        self, mock_proxy_session
    ):
        """Test stopping the proxy cancels running hooks quietly.

        Given:
            A started WorkerProxy over two workers whose on_admission
            hooks both block indefinitely
        When:
            stop() is called while the hooks run
        Then:
            It should cancel both hooks, whose cleanup runs, leave none
            of their tasks pending, and emit no AdmissionHookWarning
        """
        # Arrange
        worker_a, worker_b = _admission_worker(0), _admission_worker(1)
        hook_tasks: list[asyncio.Task] = []
        cleaned_up: list[uuid.UUID] = []
        both_started = asyncio.Event()

        async def hook(admitted):
            hook_tasks.append(asyncio.current_task())
            if len(hook_tasks) == 2:
                both_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned_up.append(admitted.uid)

        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(
                [
                    DiscoveryEvent("worker-added", metadata=worker_a),
                    DiscoveryEvent("worker-added", metadata=worker_b),
                ]
            ),
            lazy=False,
            quorum=2,
            on_admission=hook,
        )
        await proxy.start()
        await both_started.wait()

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await proxy.stop()

        # Assert
        assert sorted(cleaned_up) == sorted([worker_a.uid, worker_b.uid])
        assert all(task.cancelled() for task in hook_tasks)
        assert not set(hook_tasks) & asyncio.all_tasks()
        assert not [
            warning
            for warning in caught
            if issubclass(warning.category, wool.AdmissionHookWarning)
        ]

    @given(_worker_event_sequence())
    @settings(
        max_examples=50,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_workers_should_mirror_uid_keyed_model_when_events_interleave(
        self, mock_proxy_session, mocker: MockerFixture, scenario
    ):
        """Test the workers list against a uid-keyed reference model.

        Given:
            A non-lazy WorkerProxy under a drawn lease cap and a drawn
            sequence of worker-added, worker-updated, and worker-dropped
            events over a pool of three uids — two of which share an
            address, so uid-keyed matching is exercised against a
            colliding address — each event carrying either a mutated
            record or an equal copy of that uid's last record
        When:
            The sentinel consumes the events in order alongside a plain
            uid-keyed dict model implementing the documented semantics:
            an add and an update reconcile membership identically —
            admitting or replacing subject to the lease — a drop evicts
            by uid regardless of the record it carries, and the lease
            gates only pool-growing admissions
        Then:
            After every event the workers list should equal the model
            exactly — one entry per live uid, carrying that uid's
            last-written record
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        lease, events = scenario
        bases = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                # Slots 0 and 1 deliberately share an address so a drop
                # or refresh that matched on address rather than uid
                # would corrupt the model.
                address=f"192.168.1.{min(slot, 1)}:50051",
                pid=1000 + slot,
                version="1.0.0",
            )
            for slot in range(3)
        ]
        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, lease=lease, lazy=False, quorum=0)
        await proxy.start()
        model: dict[uuid.UUID, WorkerMetadata] = {}

        # Act & assert
        try:
            for event_type, slot, mutate in events:
                last = model.get(bases[slot].uid)
                base = bases[slot] if last is None else last
                record = replace(base, pid=base.pid + 1) if mutate else replace(base)
                admitted = record.uid in model

                await stream.apply(DiscoveryEvent(event_type, metadata=record))

                if event_type in ("worker-added", "worker-updated"):
                    if lease is None or admitted or len(model) < lease:
                        model[record.uid] = record
                else:
                    model.pop(record.uid, None)

                assert proxy.workers == list(model.values())
        finally:
            # Cleanup
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_use_refreshed_connection_when_metadata_updates(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test dispatch routes through the connection built from an update.

        Given:
            A non-lazy WorkerProxy with a delegating balancer whose
            discovered worker is refreshed by a worker-updated event
            carrying a changed address
        When:
            A task is dispatched after the refresh is visible
        Then:
            It should dispatch through the connection built from the
            updated metadata and never touch the stale connection
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_uid = uuid.uuid4()
        initial_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        updated_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.2:50052",
            pid=1002,
            version="1.0.0",
        )
        stale_connection = mocker.MagicMock(spec=WorkerConnection)
        stale_connection.dispatch = mocker.AsyncMock()
        success_streams: list = []
        fresh_connection = _make_success_connection(mocker, success_streams)
        mocker.patch.object(
            wp, "WorkerConnection", side_effect=[stale_connection, fresh_connection]
        )
        events = [
            DiscoveryEvent("worker-added", metadata=initial_metadata),
            DiscoveryEvent("worker-updated", metadata=updated_metadata),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=make_delegating_balancer(),
            lazy=False,
        )
        await proxy.start()
        await _drain_until(lambda: updated_metadata in proxy.workers)

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [result async for result in stream]

        # Assert
        assert results == ["ok"]
        assert stale_connection.dispatch.await_count == 0

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_evict_worker_by_uid_when_refreshed_mid_dispatch(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test non-transient eviction removes a concurrently refreshed worker.

        Given:
            Two workers behind a delegating balancer, a gated discovery
            stream holding a same-uid changed-record update for the
            first worker, and a first-worker connection that releases
            the gate, awaits the refresh, and then raises a
            non-transient RpcError
        When:
            dispatch() is called and fails over
        Then:
            It should evict the first worker by uid — neither the stale
            nor the refreshed record remains — while the balancer
            observes only the surviving worker and dispatch succeeds on
            it
        """
        # Arrange
        gate = asyncio.Event()
        worker_a = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        worker_b = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50101",
            pid=9001,
            version=protocol.__version__,
        )
        refreshed_a = WorkerMetadata(
            uid=worker_a.uid,
            address="127.0.0.1:50109",
            pid=9009,
            version=protocol.__version__,
        )
        proxy = None
        stale_connection = mocker.MagicMock(spec=WorkerConnection)

        async def _stale_dispatch(task, *, timeout=None):
            gate.set()
            await _drain_until(lambda: refreshed_a in proxy.workers)
            raise RpcError()

        stale_connection.dispatch = _stale_dispatch
        success_streams: list = []
        survivor_connection = _make_success_connection(mocker, success_streams)
        fresh_connection = mocker.MagicMock(spec=WorkerConnection)
        fresh_connection.dispatch = mocker.AsyncMock()
        observed_pools: list = []
        discovery = _GatedDiscovery(
            initial=[
                DiscoveryEvent("worker-added", metadata=worker_a),
                DiscoveryEvent("worker-added", metadata=worker_b),
            ],
            deferred=[DiscoveryEvent("worker-updated", metadata=refreshed_a)],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=[stale_connection, survivor_connection, fresh_connection],
            loadbalancer=make_delegating_balancer(
                on_throw=lambda _, context: observed_pools.append(
                    [m for m, _ in context.workers.values()]
                )
            ),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[worker_a, worker_b],
        )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [result async for result in stream]

        # Assert
        assert results == ["ok"]
        assert len(proxy.workers) == 1
        assert worker_b in proxy.workers
        assert refreshed_a not in proxy.workers
        assert worker_a not in proxy.workers
        assert observed_pools == [[worker_b]]
        assert fresh_connection.dispatch.await_count == 0

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_keep_refreshed_worker_when_failure_transient(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a transient failure neither evicts nor clobbers a refresh.

        Given:
            Two workers behind a delegating balancer, a gated discovery
            stream holding a same-uid changed-record update for the
            first worker, and a first-worker connection that releases
            the gate, awaits the refresh, and then raises a
            TransientRpcError
        When:
            dispatch() is called
        Then:
            It should leave the refreshed entry in the pool keyed by
            the updated record and succeed on the second worker
        """
        # Arrange
        gate = asyncio.Event()
        worker_a = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        worker_b = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50101",
            pid=9001,
            version=protocol.__version__,
        )
        refreshed_a = WorkerMetadata(
            uid=worker_a.uid,
            address="127.0.0.1:50109",
            pid=9009,
            version=protocol.__version__,
        )
        proxy = None
        stale_connection = mocker.MagicMock(spec=WorkerConnection)

        async def _stale_dispatch(task, *, timeout=None):
            gate.set()
            await _drain_until(lambda: refreshed_a in proxy.workers)
            raise TransientRpcError()

        stale_connection.dispatch = _stale_dispatch
        success_streams: list = []
        survivor_connection = _make_success_connection(mocker, success_streams)
        fresh_connection = mocker.MagicMock(spec=WorkerConnection)
        fresh_connection.dispatch = mocker.AsyncMock()
        discovery = _GatedDiscovery(
            initial=[
                DiscoveryEvent("worker-added", metadata=worker_a),
                DiscoveryEvent("worker-added", metadata=worker_b),
            ],
            deferred=[DiscoveryEvent("worker-updated", metadata=refreshed_a)],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=[stale_connection, survivor_connection, fresh_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[worker_a, worker_b],
        )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [result async for result in stream]

        # Assert
        assert results == ["ok"]
        assert len(proxy.workers) == 2
        assert refreshed_a in proxy.workers
        assert worker_a not in proxy.workers
        assert worker_b in proxy.workers
        assert fresh_connection.dispatch.await_count == 0

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_use_fresh_connection_when_selection_precedes_refresh(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a uid selected before a refresh dispatches to the fresh entry.

        Given:
            A balancer that selects a worker's uid and only then lets a
            same-uid changed-record update land, so its selection was
            made against a pool state that no longer exists
        When:
            dispatch() is called
        Then:
            It should dispatch through the refreshed worker's
            connection and never touch the superseded one — the proxy
            resolves the uid against the live pool at dispatch time, so
            a selection cannot carry a stale address
        """
        # Arrange
        gate = asyncio.Event()
        worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        refreshed = WorkerMetadata(
            uid=worker.uid,
            address="127.0.0.1:50109",
            pid=9009,
            version=protocol.__version__,
        )
        proxy = None
        stale_connection = mocker.MagicMock(spec=WorkerConnection)
        stale_connection.dispatch = mocker.AsyncMock()
        success_streams: list = []
        fresh_connection = _make_success_connection(mocker, success_streams)

        async def _land_refresh(_):
            # Fires after the balancer has read the pool and chosen a
            # candidate, but before the proxy resolves it.
            gate.set()
            await _drain_until(lambda: refreshed in proxy.workers)

        discovery = _GatedDiscovery(
            initial=[DiscoveryEvent("worker-added", metadata=worker)],
            deferred=[DiscoveryEvent("worker-updated", metadata=refreshed)],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=[stale_connection, fresh_connection],
            loadbalancer=make_delegating_balancer(on_yield=_land_refresh),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[worker],
        )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [result async for result in stream]

        # Assert
        assert results == ["ok"]
        assert len(success_streams) == 1
        assert stale_connection.dispatch.await_count == 0

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_skip_candidate_when_uid_no_longer_pooled(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a departed candidate is skipped rather than dispatched to.

        Given:
            Two pooled workers and a balancer that selects both, with
            the first dropped from the pool after selection but before
            the proxy resolves it
        When:
            dispatch() is called
        Then:
            It should skip the departed worker without dispatching to
            it and without reporting a failure against it — a worker
            that has left the pool has not failed anything — and
            dispatch should succeed on the survivor
        """
        # Arrange
        gate = asyncio.Event()
        departed = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        survivor = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50101",
            pid=9001,
            version=protocol.__version__,
        )
        proxy = None
        departed_connection = mocker.MagicMock(spec=WorkerConnection)
        departed_connection.dispatch = mocker.AsyncMock()
        success_streams: list = []
        survivor_connection = _make_success_connection(mocker, success_streams)
        throws: list = []

        async def _drop_first(metadata):
            if metadata != departed:
                return
            gate.set()
            await _drain_until(lambda: departed not in proxy.workers)

        discovery = _GatedDiscovery(
            initial=[
                DiscoveryEvent("worker-added", metadata=departed),
                DiscoveryEvent("worker-added", metadata=survivor),
            ],
            deferred=[DiscoveryEvent("worker-dropped", metadata=departed)],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=[departed_connection, survivor_connection],
            loadbalancer=make_delegating_balancer(
                on_yield=_drop_first,
                on_throw=lambda exception, _: throws.append(exception),
            ),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[departed, survivor],
        )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [result async for result in stream]

        # Assert
        assert results == ["ok"]
        assert departed_connection.dispatch.await_count == 0
        assert len(success_streams) == 1
        assert throws == []

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_every_candidate_departed(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test exhausting the balancer on departed uids raises.

        Given:
            A single pooled worker and a balancer that selects it, with
            the worker dropped from the pool after selection but before
            the proxy resolves it
        When:
            dispatch() is called
        Then:
            It should raise NoWorkersAvailable once the balancer is
            exhausted, having dispatched to nothing — skipping a
            departed candidate must not loop forever
        """
        # Arrange
        gate = asyncio.Event()
        departed = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        proxy = None
        departed_connection = mocker.MagicMock(spec=WorkerConnection)
        departed_connection.dispatch = mocker.AsyncMock()
        throws: list = []

        async def _drop_it(_):
            gate.set()
            await _drain_until(lambda: departed not in proxy.workers)

        discovery = _GatedDiscovery(
            initial=[DiscoveryEvent("worker-added", metadata=departed)],
            deferred=[DiscoveryEvent("worker-dropped", metadata=departed)],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=[departed_connection],
            loadbalancer=make_delegating_balancer(
                on_yield=_drop_it,
                on_throw=lambda exception, _: throws.append(exception),
            ),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[departed],
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        assert departed_connection.dispatch.await_count == 0
        assert throws == []

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_evict_worker_when_legacy_record_stale(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a legacy balancer's stale-record eviction takes effect.

        Given:
            A started proxy with one worker and a legacy
            DispatchingLoadBalancerLike whose dispatch removes the
            worker using a same-uid record with changed fields and then
            raises NoWorkersAvailable
        When:
            dispatch() is called
        Then:
            It should propagate NoWorkersAvailable and leave the pool
            empty — the stale-record eviction matches by uid
        """

        # Arrange
        class EvictingBalancer:
            async def dispatch(self, task, *, context, timeout=None):
                [(current, _)] = list(context.workers.values())
                stale = WorkerMetadata(
                    uid=current.uid,
                    address="127.0.0.1:50109",
                    pid=9099,
                    version=current.version,
                )
                context.remove_worker(stale)
                raise NoWorkersAvailable()

        dummy_connection = mocker.MagicMock(spec=WorkerConnection)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            proxy, _ = await _make_proxy_with_workers(
                connections=[dummy_connection],
                loadbalancer=EvictingBalancer(),
                mocker=mocker,
            )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        assert len(proxy.workers) == 0

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_admit_worker_when_only_update_arrives(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a lone worker-updated event admits its worker.

        Given:
            A non-lazy WorkerProxy with quorum=1 whose discovery stream
            yields only a worker-updated event for a compatible,
            not-yet-admitted worker
        When:
            start() is awaited
        Then:
            It should admit the worker and satisfy the quorum — the
            sentinel reconciles an update like an add, so start()
            returns instead of timing out
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        events = [DiscoveryEvent("worker-updated", metadata=metadata)]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(
            discovery=discovery,
            lazy=False,
            quorum=1,
            quorum_timeout=5,
        )

        # Act
        await proxy.start()
        await _drain_until(lambda: metadata in proxy.workers)

        # Assert
        assert proxy.workers == [metadata]

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_version_incompatible_workers_from_discovery(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel admission rejects version-incompatible workers.

        Given:
            A non-lazy WorkerProxy with a user-supplied discovery stream
            yielding a version-compatible worker, a same-major-but-older
            worker, and different-major workers above and below the
            local major
        When:
            The sentinel processes all events
        Then:
            It should admit only the version-compatible worker
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.1.0")
        compatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.2.0",
        )
        older_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        next_major_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.3:50051",
            pid=1003,
            version="2.0.0",
        )
        prior_major_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.4:50051",
            pid=1004,
            version="0.9.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=compatible_worker),
            DiscoveryEvent("worker-added", metadata=older_worker),
            DiscoveryEvent("worker-added", metadata=next_major_worker),
            DiscoveryEvent("worker-added", metadata=prior_major_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert len(proxy.workers) == 1
        assert compatible_worker in proxy.workers
        assert older_worker not in proxy.workers
        assert next_major_worker not in proxy.workers
        assert prior_major_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_secure_workers_when_credentials_absent(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel admission rejects secure workers on an insecure proxy.

        Given:
            A non-lazy WorkerProxy with explicit credentials=None and a
            user-supplied discovery stream yielding a secure and an
            insecure worker
        When:
            The sentinel processes all events
        Then:
            It should admit only the insecure worker
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=False,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=secure_worker),
            DiscoveryEvent("worker-added", metadata=insecure_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, credentials=None, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert insecure_worker in proxy.workers
        assert secure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_admit_only_secure_workers_when_credentials_present(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test sentinel admission rejects insecure workers on a secure proxy.

        Given:
            A non-lazy WorkerProxy with credentials and a user-supplied
            discovery stream yielding a secure and an insecure worker
        When:
            The sentinel processes all events
        Then:
            It should admit only the secure worker
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=False,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=secure_worker),
            DiscoveryEvent("worker-added", metadata=insecure_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(
            discovery=discovery, credentials=worker_credentials, lazy=False
        )

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_workers_when_version_unparsable(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test sentinel admission rejects workers with unparsable versions.

        Given:
            A non-lazy WorkerProxy with a user-supplied discovery stream
            yielding a worker with an unparsable version alongside a
            compatible worker
        When:
            The sentinel processes all events
        Then:
            It should admit only the worker with a parsable,
            compatible version
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        unparsable_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="not-a-semver",
        )
        compatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=unparsable_worker),
            DiscoveryEvent("worker-added", metadata=compatible_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert compatible_worker in proxy.workers
        assert unparsable_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_not_count_incompatible_workers_against_lease(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test rejected workers do not consume lease capacity.

        Given:
            A non-lazy WorkerProxy with lease=1 and a discovery stream
            yielding an incompatible worker followed by a compatible one
        When:
            The sentinel processes all events
        Then:
            It should admit the compatible worker — the incompatible
            worker must not occupy the single lease slot
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
        )
        compatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=incompatible_worker),
            DiscoveryEvent("worker-added", metadata=compatible_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, lease=1, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Assert
        assert len(proxy.workers) == 1
        assert compatible_worker in proxy.workers
        assert incompatible_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_evict_worker_when_updated_metadata_incompatible(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test an incompatible update evicts an admitted worker.

        Given:
            A non-lazy WorkerProxy with explicit credentials=None and a
            discovery stream yielding a compatible worker-added event
            followed by a worker-updated event whose metadata flips the
            same worker to secure=True
        When:
            The sentinel processes both events
        Then:
            It should evict the worker whose posture flipped — the pool
            is left empty and no connection is created for the update
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        worker_uid = uuid.uuid4()
        initial_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=False,
        )
        updated_metadata = WorkerMetadata(
            uid=worker_uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        stream = _SteppedDiscovery()
        proxy = WorkerProxy(discovery=stream, credentials=None, lazy=False, quorum=0)
        await proxy.start()

        try:
            # Act & assert — the compatible add admits the worker...
            await stream.apply(DiscoveryEvent("worker-added", metadata=initial_metadata))
            assert proxy.workers == [initial_metadata]

            # ...and the incompatible update evicts it, minting no
            # connection of its own — the add produced the only one.
            await stream.apply(
                DiscoveryEvent("worker-updated", metadata=updated_metadata)
            )
            assert proxy.workers == []
            assert mock_conn_cls.call_count == 1
        finally:
            # Cleanup
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_tolerate_worker_dropped_when_worker_never_admitted(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a drop for a worker rejected at admission is a safe no-op.

        Given:
            A non-lazy WorkerProxy with quorum=None and a discovery
            stream yielding an incompatible worker-added event followed
            by a worker-dropped event for the same worker
        When:
            The sentinel processes both events
        Then:
            It should process the drop without error and admit no
            workers
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=incompatible_worker),
            DiscoveryEvent("worker-dropped", metadata=incompatible_worker),
        ]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, quorum=None, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert proxy.workers == []

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_incompatible_workers_when_pool_uri_supplied(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test the admission gate covers the pool-URI construction path.

        Given:
            A non-lazy WorkerProxy constructed with a pool URI whose
            (mocked) local discovery surfaces a tag-matching but
            version-incompatible worker alongside a tag-matching
            compatible worker
        When:
            The sentinel processes both events
        Then:
            It should admit only the compatible worker — compatibility
            is enforced at admission even though the subscription
            filter passed both workers through
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
            tags=frozenset(["pool-1"]),
        )
        compatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            tags=frozenset(["pool-1"]),
        )
        events = [
            DiscoveryEvent("worker-added", metadata=incompatible_worker),
            DiscoveryEvent("worker-added", metadata=compatible_worker),
        ]
        mocker.patch.object(
            wp.LocalDiscovery,
            "Subscriber",
            return_value=wp.ReducibleAsyncIterator(events),
        )
        proxy = WorkerProxy("pool-1", quorum=None, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Assert — the compatible worker proves the event path was live
        assert len(proxy.workers) == 1
        assert compatible_worker in proxy.workers
        assert incompatible_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.parametrize(
        "flipped",
        [
            {"secure": True, "version": "1.0.0"},
            {"secure": False, "version": "2.0.0"},
        ],
        ids=["security", "version"],
    )
    @pytest.mark.asyncio
    async def test_start_should_evict_via_afilter_when_pool_uri_flips_incompatible(
        self, mock_proxy_session, mocker: MockerFixture, flipped
    ):
        """Test the pool-URI path evicts a worker that flips incompatible.

        Given:
            A pool-URI proxy whose real afilter-wrapped subscription
            first surfaces a tag-matching compatible worker, then a
            worker-updated for the same uid flipped incompatible on one
            gate arm
        When:
            The sentinel admits the worker and then processes the flip
        Then:
            It should evict the worker — the afilter path tracks the
            posture flip end to end, unlike the bypassed-afilter tests
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        uid = uuid.uuid4()
        compatible = WorkerMetadata(
            uid=uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=False,
            tags=frozenset(["pool-1"]),
        )
        incompatible = WorkerMetadata(
            uid=uid,
            address="192.168.1.1:50051",
            pid=1001,
            tags=frozenset(["pool-1"]),
            **flipped,
        )
        release = asyncio.Event()

        class _Inner:
            def __aiter__(self):
                async def gen():
                    yield DiscoveryEvent("worker-added", metadata=compatible)
                    await release.wait()
                    yield DiscoveryEvent("worker-updated", metadata=incompatible)
                    await asyncio.Event().wait()

                return gen()

        mocker.patch.object(wp.LocalDiscovery, "Subscriber", return_value=_Inner())
        proxy = WorkerProxy("pool-1", credentials=None, quorum=None, lazy=False)

        try:
            # Act — admit the compatible worker, then release the flip
            await proxy.start()
            await _drain_until(lambda: [w.uid for w in proxy.workers] == [uid])
            release.set()

            # Assert
            await _drain_until(lambda: proxy.workers == [])
        finally:
            # Cleanup
            await proxy.stop()

    @pytest.mark.parametrize(
        "initial",
        [
            {"secure": True, "version": "1.0.0"},
            {"secure": False, "version": "2.0.0"},
        ],
        ids=["security", "version"],
    )
    @pytest.mark.asyncio
    async def test_start_should_admit_via_afilter_when_pool_uri_flips_compatible(
        self, mock_proxy_session, mocker: MockerFixture, initial
    ):
        """Test the pool-URI path admits a worker that becomes compatible.

        Given:
            A pool-URI proxy whose real afilter-wrapped subscription
            first surfaces a tag-matching but incompatible worker
            (rejected), then a worker-updated for the same uid carrying
            compatible metadata
        When:
            The sentinel rejects the first event and processes the update
        Then:
            It should admit the now-compatible worker on the update —
            the afilter path delivers the transition as worker-updated,
            which reconciliation admits
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        uid = uuid.uuid4()
        incompatible = WorkerMetadata(
            uid=uid,
            address="192.168.1.1:50051",
            pid=1001,
            tags=frozenset(["pool-1"]),
            **initial,
        )
        compatible = WorkerMetadata(
            uid=uid,
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=False,
            tags=frozenset(["pool-1"]),
        )
        events = [
            DiscoveryEvent("worker-added", metadata=incompatible),
            DiscoveryEvent("worker-updated", metadata=compatible),
        ]

        class _Inner:
            def __aiter__(self):
                async def gen():
                    for event in events:
                        yield event
                    await asyncio.Event().wait()

                return gen()

        mocker.patch.object(wp.LocalDiscovery, "Subscriber", return_value=_Inner())
        proxy = WorkerProxy("pool-1", credentials=None, quorum=None, lazy=False)

        try:
            # Act
            await proxy.start()
            await _drain_until(lambda: [w.uid for w in proxy.workers] == [uid])

            # Assert — admitted under the compatible record
            assert proxy.workers == [compatible]
        finally:
            # Cleanup
            await proxy.stop()

    @pytest.mark.asyncio
    async def test___aenter___should_raise_timeout_when_all_workers_incompatible(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test gate-rejected workers never satisfy the quorum wait.

        Given:
            A non-lazy WorkerProxy with quorum=1, a short quorum
            timeout, and a discovery stream yielding only incompatible
            workers — one next-major version and one secure-mismatched
        When:
            The proxy is entered as an async context manager
        Then:
            It should raise asyncio.TimeoutError out of __aenter__,
            leaving the proxy un-started with no admitted workers
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        next_major_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
        )
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=True,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=next_major_worker),
            DiscoveryEvent("worker-added", metadata=secure_worker),
        ]
        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(events),
            credentials=None,
            quorum=1,
            quorum_timeout=0.1,
            lazy=False,
        )

        # Act & assert
        with pytest.raises(asyncio.TimeoutError):
            async with proxy:
                pass
        assert not proxy.started
        assert proxy.workers == []

    @pytest.mark.asyncio
    async def test_dispatch_should_retry_start_when_incompatible_caused_timeout(
        self, mocker: MockerFixture
    ):
        """Test a gate-caused quorum failure leaves the proxy retryable.

        Given:
            A lazy WorkerProxy with quorum=1 and a short quorum timeout
            whose discovery yields an incompatible worker immediately
            and a compatible worker behind an event gate
        When:
            A first dispatch is awaited, then the gate is released and
            the dispatch retried
        Then:
            The first dispatch should raise asyncio.TimeoutError
            leaving the proxy un-started without invoking the
            balancer, and the retried dispatch should start the proxy
            and dispatch successfully
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        gate = asyncio.Event()
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
        )
        compatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )

        class RecoveringDiscovery:
            def __init__(self):
                self._index = 0

            def __aiter__(self):
                return self

            async def __anext__(self):
                if self._index == 0:
                    self._index += 1
                    return DiscoveryEvent("worker-added", metadata=incompatible_worker)
                await gate.wait()
                if self._index == 1:
                    self._index += 1
                    return DiscoveryEvent("worker-added", metadata=compatible_worker)
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=RecoveringDiscovery(),
            loadbalancer=stub_lb,
            credentials=None,
            quorum=1,
            quorum_timeout=0.1,
        )
        mock_task = mocker.MagicMock(spec=Task)

        # Act & assert — the rejected worker never satisfies quorum
        with pytest.raises(asyncio.TimeoutError):
            await proxy.dispatch(mock_task)
        assert not proxy.started
        assert not stub_lb.dispatched

        # Act — the compatible worker appears and a retry recovers
        gate.set()
        await asyncio.wait_for(proxy.dispatch(mock_task), timeout=2.0)

        # Assert
        assert proxy.started
        assert stub_lb.dispatched

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_gate_with_credentials_resolved_at_construction(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test implicit credential resolution feeds the admission gate.

        Given:
            A WorkerProxy constructed inside a credentials scope with
            credentials left to default resolution, the context exited
            before start, and a discovery stream yielding one secure
            and one insecure worker
        When:
            The proxy is started outside the credential context
        Then:
            It should admit only the secure worker — the gate binds
            the credentials resolved at construction time
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=False,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=secure_worker),
            DiscoveryEvent("worker-added", metadata=insecure_worker),
        ]
        with credentials_scope(worker_credentials):
            proxy = WorkerProxy(discovery=wp.ReducibleAsyncIterator(events), lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_all_workers_when_local_version_unparsable(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test the version gate fails closed on an unparsable local version.

        Given:
            The local protocol version patched to "unknown" — the real
            missing-distribution fallback — and a discovery stream
            yielding a valid-version worker and an "unknown"-version
            worker
        When:
            The proxy is started and the sentinel processes both events
        Then:
            It should warn that the local version is unresolvable and
            admit no workers — identical unparsable strings do not match
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "unknown")
        valid_version_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        unknown_version_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="unknown",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=valid_version_worker),
            DiscoveryEvent("worker-added", metadata=unknown_version_worker),
        ]
        with pytest.warns(UnparsableVersionWarning):
            proxy = WorkerProxy(
                discovery=wp.ReducibleAsyncIterator(events),
                credentials=None,
                quorum=None,
                lazy=False,
            )

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert proxy.workers == []

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test___aenter___should_await_live_worker_count_when_drop_races_quorum(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test the quorum wait tracks the live count across drops.

        Given:
            A non-lazy WorkerProxy with quorum=2 and a step-gated
            discovery stream releasing add A, drop A, add B, then add C
            one event at a time
        When:
            The proxy is entered while the events are released stepwise
        Then:
            It should remain blocked after add/drop/add — only one
            live worker — and complete only after the fourth event,
            with exactly B and C admitted
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        gate = asyncio.Event()
        worker_a, worker_b, worker_c = (
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(3)
        )
        events = [
            DiscoveryEvent("worker-added", metadata=worker_a),
            DiscoveryEvent("worker-dropped", metadata=worker_a),
            DiscoveryEvent("worker-added", metadata=worker_b),
            DiscoveryEvent("worker-added", metadata=worker_c),
        ]
        call_count = 0

        class GatedDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                nonlocal call_count
                await gate.wait()
                gate.clear()
                if call_count < len(events):
                    event = events[call_count]
                    call_count += 1
                    return event
                await asyncio.Event().wait()
                raise StopAsyncIteration

        proxy = WorkerProxy(discovery=GatedDiscovery(), quorum=2, lazy=False)
        entered = asyncio.Event()
        hold = asyncio.Event()

        async def enter():
            async with proxy:
                entered.set()
                await hold.wait()

        # Act — release add A, drop A, add B; quorum must stay unmet
        enter_task = asyncio.create_task(enter())
        await asyncio.sleep(0)
        try:
            for _ in range(3):
                gate.set()
                await asyncio.sleep(0.05)
                assert not entered.is_set()

            # Release add C — the live count reaches the quorum
            gate.set()
            await asyncio.wait_for(entered.wait(), timeout=2.0)

            # Assert
            assert len(proxy.workers) == 2
            assert worker_b in proxy.workers
            assert worker_c in proxy.workers
            assert worker_a not in proxy.workers
        finally:
            # Cleanup — release the held context and cancel the entry
            # task so it unwinds inside the context that entered it,
            # running ``__aexit__`` on the started proxy.
            hold.set()
            enter_task.cancel()
            try:
                await enter_task
            except asyncio.CancelledError:
                pass

    def test_workers_should_return_empty_list_when_proxy_unstarted(
        self, mock_discovery_service
    ):
        """Test the workers property is safe on an un-started proxy.

        Given:
            A lazy WorkerProxy that has never been entered or started
        When:
            The workers property is accessed
        Then:
            It should return an empty list without raising
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act & assert
        assert proxy.workers == []

    def test___init___should_succeed_when_quorum_matches_compatible_worker_count(
        self, mocker: MockerFixture
    ):
        """Test construction succeeds when quorum equals the compatible count.

        Given:
            A static list of three workers of which exactly two are
            version-compatible, and quorum=2
        When:
            The proxy is constructed
        Then:
            It should return a WorkerProxy instance rather than raising
            ValueError — the just-satisfiable quorum is accepted
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        compatible_workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(2)
        ]
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.9:50051",
            pid=1009,
            version="2.0.0",
        )

        # Act
        proxy = WorkerProxy(
            workers=[*compatible_workers, incompatible_worker],
            quorum=2,
            lazy=False,
        )

        # Assert
        assert isinstance(proxy, WorkerProxy)

    @pytest.mark.asyncio
    async def test_start_should_admit_only_compatible_workers_when_static_list_mixed(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test start admits exactly the compatible workers from a mixed list.

        Given:
            A non-lazy proxy over a static list of two version-compatible
            workers and one incompatible worker, with quorum=2
        When:
            The proxy is started
        Then:
            It should admit exactly the two compatible workers and never
            the incompatible one
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        compatible_workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(2)
        ]
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.9:50051",
            pid=1009,
            version="2.0.0",
        )
        proxy = WorkerProxy(
            workers=[*compatible_workers, incompatible_worker],
            quorum=2,
            lazy=False,
        )

        # Act
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 2)

        # Assert
        assert len(proxy.workers) == 2
        assert compatible_workers[0] in proxy.workers
        assert compatible_workers[1] in proxy.workers
        assert incompatible_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    def test___init___should_raise_when_quorum_exceeds_insecure_worker_count(
        self, mocker: MockerFixture
    ):
        """Test the security arm reduces the construction-time count.

        Given:
            An explicit credentials=None proxy over a static list of
            one insecure and one secure version-compatible worker, and
            quorum=2
        When:
            The proxy is constructed
        Then:
            It should raise ValueError reporting "1 of 2" — the secure
            worker fails the security arm of the compatibility count
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=False,
        )
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=True,
        )

        # Act & assert
        with pytest.raises(ValueError, match=r"compatible worker count \(1 of 2"):
            WorkerProxy(
                workers=[insecure_worker, secure_worker],
                credentials=None,
                quorum=2,
            )

    @pytest.mark.asyncio
    async def test_start_should_admit_no_workers_when_static_list_incompatible(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test an all-incompatible static list is legal without a quorum.

        Given:
            A static list whose workers are all version-incompatible
            and quorum=None
        When:
            The proxy is constructed and started
        Then:
            It should construct without error and start with an empty
            worker set — the fail-fast is quorum-gated
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="2.0.0",
            )
            for i in range(2)
        ]
        proxy = WorkerProxy(workers=workers, credentials=None, quorum=None, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert proxy.workers == []

        # Cleanup
        await proxy.stop()

    @given(
        workers=_gate_worker_lists(),
        quorum=st.one_of(st.none(), st.integers(min_value=0, max_value=8)),
    )
    @settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test___init___should_validate_quorum_against_compatible_static_workers(
        self, mocker: MockerFixture, workers, quorum
    ):
        """Test constructor-gate consistency over generated static lists.

        Given:
            A generated non-empty static worker list with mixed secure
            flags and compatible, older, other-major, and unparsable
            versions, and a generated quorum.
        When:
            WorkerProxy is instantiated with the workers and quorum.
        Then:
            It should raise ValueError naming the compatible worker
            count exactly when the quorum exceeds the number of
            workers passing the public admission predicate, and
            construct successfully otherwise.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.2.0")
        compatible = _gate_predicate("1.2.0")
        compatible_count = sum(1 for worker in workers if compatible(worker))

        # Act & assert
        if quorum is not None and quorum > compatible_count:
            with pytest.raises(ValueError, match="compatible worker count"):
                WorkerProxy(workers=workers, credentials=None, quorum=quorum)
        else:
            proxy = WorkerProxy(workers=workers, credentials=None, quorum=quorum)
            assert isinstance(proxy, WorkerProxy)

    @given(scenario=_gate_event_scenarios())
    @settings(
        max_examples=75,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    def test_start_should_admit_exactly_compatible_workers_when_stream_arbitrary(
        self, mocker: MockerFixture, scenario
    ):
        """Test the sentinel admits exactly the model-predicted set.

        Given:
            A generated stream of add, update, and drop events over a
            small worker universe with mixed versions and secure
            flags, a drawn local protocol version, and a drawn lease.
        When:
            A non-lazy insecure proxy consumes the full stream.
        Then:
            It should admit exactly the workers a reconcile model
            predicts — adds and updates alike admit a compatible worker
            under the lease, evict one that becomes incompatible, and
            refresh one already held; drops always remove.
        """
        # Arrange
        local_version, lease, events = scenario
        mocker.patch.object(protocol, "__version__", local_version)
        mocker.patch.object(wp, "WorkerConnection", return_value=mocker.MagicMock())
        compatible = _gate_predicate(local_version)
        model: dict[uuid.UUID, WorkerMetadata] = {}
        for event in events:
            metadata = event.metadata
            uid = metadata.uid
            if event.type == "worker-dropped":
                model.pop(uid, None)
            elif not compatible(metadata):
                model.pop(uid, None)
            elif uid in model or lease is None or len(model) < lease:
                model[uid] = metadata
        expected = set(model.values())

        async def _scenario():
            proxy = WorkerProxy(
                discovery=wp.ReducibleAsyncIterator(events),
                credentials=None,
                lease=lease,
                quorum=None,
                lazy=False,
            )
            await proxy.start()
            await _drain_until(lambda: len(proxy.workers) == len(model), timeout=1.0)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            admitted = set(proxy.workers)
            await proxy.stop()
            return admitted

        # Act
        admitted = asyncio.run(_scenario())

        # Assert
        assert admitted == expected
        assert not any(worker.secure for worker in admitted)
        assert all(compatible(worker) for worker in admitted)
        assert lease is None or len(admitted) <= lease

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_preserves_lease(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test pickle round-trip preserves lease cap behavior.

        Given:
            A non-lazy WorkerProxy with lease=2 and a discovery stream
            with 3 worker-added events
        When:
            The proxy is pickled, unpickled, started, and processes
            the discovery events
        Then:
            It should cap at 2 workers, proving the limit survived
            the round-trip
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(3)
        ]
        events = [DiscoveryEvent("worker-added", metadata=w) for w in workers]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=wp.RoundRobinLoadBalancer,
            lease=2,
            lazy=False,
        )

        # Act — pickle round-trip, then start the restored proxy
        pickled_data = wool.__serializer__.dumps(proxy)
        restored = cloudpickle.loads(pickled_data)
        await restored.start()
        await _drain_until(lambda: len(restored.workers) == 2)

        # Assert — restored proxy enforces the cap
        assert len(restored.workers) == 2
        await restored.stop()

    # ------------------------------------------------------------------
    # Quorum tests
    # ------------------------------------------------------------------

    def test___init___with_negative_quorum_raises(self, mock_discovery_service):
        """Test negative quorum is rejected.

        Given:
            A discovery service and quorum of -1
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match="Quorum must be a non-negative integer",
        ):
            WorkerProxy(discovery=mock_discovery_service, quorum=-1)

    def test___init___with_zero_quorum_accepted(self, mock_discovery_service):
        """Test zero quorum is accepted.

        Given:
            A discovery service and quorum of 0
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, quorum=0)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    def test___init___with_positive_quorum_accepted(self, mock_discovery_service):
        """Test positive quorum is accepted.

        Given:
            A discovery service and quorum of 3
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, quorum=3)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    def test___init___with_quorum_exceeding_lease_raises(self, mock_discovery_service):
        """Test quorum exceeding lease is rejected.

        Given:
            A discovery service with lease=2 and quorum=3
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match=r"Quorum.*cannot exceed lease",
        ):
            WorkerProxy(discovery=mock_discovery_service, lease=2, quorum=3)

    def test___init___with_quorum_equal_to_lease_accepted(self, mock_discovery_service):
        """Test quorum equal to lease is accepted.

        Given:
            A discovery service with lease=3 and quorum=3
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, lease=3, quorum=3)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    def test___init___with_quorum_and_no_lease_accepted(self, mock_discovery_service):
        """Test quorum without lease is accepted.

        Given:
            A discovery service and quorum of 5 with no lease
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, quorum=5)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    def test___init___with_non_positive_quorum_timeout_raises(
        self, mock_discovery_service
    ):
        """Test non-positive quorum_timeout is rejected.

        Given:
            A discovery service, quorum=1, and quorum_timeout=0
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(ValueError, match="Quorum timeout must be positive"):
            WorkerProxy(discovery=mock_discovery_service, quorum=1, quorum_timeout=0)

    def test___init___with_quorum_timeout_without_quorum_warns(
        self, mock_discovery_service
    ):
        """Test quorum_timeout supplied without a positive quorum emits a warning.

        Given:
            A discovery service, quorum=None, and quorum_timeout=30
        When:
            WorkerProxy is instantiated
        Then:
            It should emit an IneffectiveQuorumTimeoutWarning; users
            who want strict behaviour can elevate the category to error
            via warnings.filterwarnings
        """
        # Act & assert
        with pytest.warns(
            wp.IneffectiveQuorumTimeoutWarning,
            match="'quorum_timeout' has no effect when 'quorum' is None or 0",
        ):
            WorkerProxy(discovery=mock_discovery_service, quorum=None, quorum_timeout=30)

    def test_quorum_and_quorum_timeout_properties(self, mock_discovery_service):
        """Test the quorum and quorum_timeout properties expose configured values.

        Given:
            A WorkerProxy constructed with quorum=3 and quorum_timeout=15
        When:
            The quorum and quorum_timeout properties are read
        Then:
            They should return the configured values
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service, quorum=3, quorum_timeout=15
        )

        # Act & assert
        assert proxy.quorum == 3
        assert proxy.quorum_timeout == 15

    def test___init___with_static_workers_quorum_exceeds_raises(self):
        """Test quorum exceeding the static workers list is rejected.

        Given:
            A static workers list of length 2 and quorum of 5
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError, since the static list cannot
            grow to satisfy the quorum
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"10.0.0.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(2)
        ]

        # Act & assert
        with pytest.raises(
            ValueError, match=r"Quorum.*cannot exceed compatible worker count"
        ):
            WorkerProxy(workers=workers, quorum=5)

    def test___init___with_static_workers_unparsable_version_filtered(self):
        """Test workers with unparsable versions are filtered out of quorum count.

        Given:
            A static workers list of length 2 where one worker has an
            unparsable version, and quorum=2
        When:
            WorkerProxy is instantiated
        Then:
            It should raise ValueError reporting "1 of 2" — the
            unparsable-version worker is rejected by the version filter
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address="10.0.0.1:50051",
                pid=1000,
                version=protocol.__version__,
            ),
            WorkerMetadata(
                uid=uuid.uuid4(),
                address="10.0.0.2:50051",
                pid=1001,
                version="not-a-semver",
            ),
        ]

        # Act & assert
        with pytest.raises(
            ValueError,
            match=r"compatible worker count \(1 of 2",
        ):
            WorkerProxy(workers=workers, quorum=2)

    @given(
        lease=st.integers(min_value=1, max_value=100),
        quorum=st.integers(min_value=0, max_value=100),
    )
    @settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test___init___accepts_valid_quorum_within_lease_pbt(
        self, mock_discovery_service, lease, quorum
    ):
        """Test any quorum within the lease cap is accepted.

        Given:
            Any lease in [1, 100] and quorum in [0, lease]
        When:
            WorkerProxy is instantiated
        Then:
            It should create the proxy successfully
        """
        # Hypothesis explores the full grid; skip combinations that the
        # validator legitimately rejects (quorum > lease).
        if quorum > lease:
            return

        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, lease=lease, quorum=quorum)

        # Assert
        assert isinstance(proxy, WorkerProxy)

    @pytest.mark.asyncio
    async def test_dispatch_with_zero_quorum_skips_worker_wait(
        self,
        mocker: MockerFixture,
        mock_proxy_session,
    ):
        """Test dispatch does not wait for workers when quorum is 0.

        Given:
            A started WorkerProxy with quorum=0 and no workers
        When:
            dispatch is called
        Then:
            It should proceed without waiting for workers
        """

        # Arrange
        class EmptyDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                # Block forever — no workers will appear
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=EmptyDiscovery(),
            loadbalancer=stub_lb,
            quorum=0,
        )
        await proxy.start()

        mock_task = mocker.MagicMock(spec=Task)

        # Act — should not block waiting for workers
        await asyncio.wait_for(proxy.dispatch(mock_task), timeout=2.0)

        # Assert
        assert stub_lb.dispatched

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_waits_for_quorum_workers(
        self,
        mocker: MockerFixture,
        mock_proxy_session,
    ):
        """Test dispatch blocks until quorum workers are discovered.

        Given:
            A started WorkerProxy with quorum=2 and a gated
            discovery stream
        When:
            dispatch is called and workers are added one at a time
        Then:
            It should block until 2 workers are discovered
        """
        # Arrange
        gate = asyncio.Event()
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version=protocol.__version__,
            )
            for i in range(2)
        ]
        call_count = 0

        class GatedDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                nonlocal call_count
                await gate.wait()
                gate.clear()
                if call_count < len(workers):
                    event = DiscoveryEvent("worker-added", metadata=workers[call_count])
                    call_count += 1
                    return event
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=GatedDiscovery(),
            loadbalancer=stub_lb,
            quorum=2,
        )
        mock_task = mocker.MagicMock(spec=Task)

        # Act — launch dispatch; lazy start triggers quorum wait
        dispatch_task = asyncio.create_task(proxy.dispatch(mock_task))
        await asyncio.sleep(0)

        # Release first worker — still below quorum
        gate.set()
        await asyncio.sleep(0.05)
        assert not dispatch_task.done()

        # Release second worker — quorum met
        gate.set()
        await asyncio.wait_for(dispatch_task, timeout=2.0)

        # Assert
        assert stub_lb.dispatched

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test___aenter___blocks_until_quorum_for_non_lazy_proxy(
        self,
        mocker: MockerFixture,
        mock_proxy_session,
    ):
        """Test non-lazy entry blocks until quorum workers are discovered.

        Given:
            A non-lazy WorkerProxy with quorum=2 and a gated discovery
            stream that yields workers one at a time
        When:
            The proxy is entered as an async context manager
        Then:
            __aenter__ should block until 2 workers are discovered
        """
        # Arrange
        gate = asyncio.Event()
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version=protocol.__version__,
            )
            for i in range(2)
        ]
        call_count = 0

        class GatedDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                nonlocal call_count
                await gate.wait()
                gate.clear()
                if call_count < len(workers):
                    event = DiscoveryEvent("worker-added", metadata=workers[call_count])
                    call_count += 1
                    return event
                await asyncio.Event().wait()
                raise StopAsyncIteration

        proxy = WorkerProxy(discovery=GatedDiscovery(), quorum=2, lazy=False)

        # Act — launch __aenter__; it must block on quorum at start
        enter_task = asyncio.create_task(proxy.__aenter__())
        await asyncio.sleep(0)

        # Release first worker — still below quorum
        gate.set()
        await asyncio.sleep(0.05)
        assert not enter_task.done()

        # Release second worker — quorum met
        gate.set()
        await asyncio.wait_for(enter_task, timeout=2.0)

        # Assert
        assert proxy.started
        assert len(proxy.workers) == 2

        # Cleanup. ``__aenter__`` ran inside ``enter_task``'s context, so the
        # ``_armed`` token it minted cannot be reset from this (different)
        # context; tear the started proxy down directly instead.
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_enter_should_not_arm_chain_when_called_directly(
        self, mock_discovery_service
    ):
        """Test the direct enter() path does not arm the chain.

        Given:
            A fresh, unarmed context and a lazy proxy.
        When:
            `enter` is called directly (the path the worker pool factory
            uses) rather than via the async context manager.
        Then:
            `wool.__proxy__` should be bound to the proxy, but the chain
            should remain unarmed — only `__aenter__` arms, so the worker
            pool path stays unguarded by design.
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)
        assert wool.__chain__.get(None) is None

        # Act
        await proxy.enter()
        try:
            # Assert
            assert wool.__proxy__.get() is proxy
            assert wool.__chain__.get(None) is None
        finally:
            await proxy.exit()

    @pytest.mark.asyncio
    async def test___aenter___should_arm_chain_for_contention_guard(
        self, mock_discovery_service
    ):
        """Test entering a proxy via the context manager arms the chain.

        Given:
            A fresh, unarmed context.
        When:
            A proxy is entered as an async context manager.
        Then:
            The chain should be armed inside the block — this is what
            brings `wool.__proxy__`'s lifecycle under the contention
            guard.
        """
        # Arrange
        assert wool.__chain__.get(None) is None

        # Act & assert
        async with WorkerProxy(discovery=mock_discovery_service):
            assert wool.__chain__.get(None) is not None

    @pytest.mark.asyncio
    async def test___aenter___should_preserve_active_proxy_when_second_task_contends(
        self, mock_discovery_service
    ):
        """Test a contended second entry never clobbers the first proxy.

        Given:
            Two tasks share one context; the first enters `proxy_first`
            (binding `wool.__proxy__`) and holds it open.
        When:
            The second task, sharing that context it does not own, enters
            its own `proxy_second` and the entry is rejected.
        Then:
            It should raise `wool.ChainContention` (kind ``"task"``)
            before enter() runs, so the first task still observes
            `wool.__proxy__` as `proxy_first` — the active proxy is never
            silently clobbered.
        """
        # Arrange
        wool.install_task_factory()
        loop = asyncio.get_running_loop()
        shared = contextvars.copy_context()
        proxy_first = WorkerProxy(discovery=mock_discovery_service)
        proxy_second = WorkerProxy(discovery=mock_discovery_service)
        armed = asyncio.Event()
        first_can_finish = asyncio.Event()
        observed: dict[str, object] = {}

        async def first() -> None:
            async with proxy_first:
                observed["before"] = wool.__proxy__.get()
                armed.set()
                await first_can_finish.wait()
                observed["after"] = wool.__proxy__.get()

        async def second() -> BaseException | None:
            await armed.wait()
            try:
                async with proxy_second:
                    return None
            except wool.ChainContention as exc:
                return exc
            finally:
                first_can_finish.set()

        # Act
        first_task = loop.create_task(first(), context=shared)
        second_task = loop.create_task(second(), context=shared)
        contention, _ = await asyncio.gather(second_task, first_task)

        # Assert
        assert isinstance(contention, wool.ChainContention)
        assert contention.kind == "task"
        assert observed["before"] is proxy_first
        assert observed["after"] is proxy_first

    @pytest.mark.asyncio
    async def test___aenter___should_raise_when_foreign_task_enters_pre_armed_context(
        self, mock_discovery_service
    ):
        """Test entering a proxy on a pre-armed, foreign-owned context fails.

        Given:
            A `contextvars.Context` already armed and owned by a first
            task via a plain `wool.ContextVar` (not a proxy); the first
            task then enters its own proxy without raising and holds it.
        When:
            A second task, sharing that context it does not own, enters a
            proxy.
        Then:
            It should raise `wool.ChainContention` with kind ``"task"`` —
            the guard keys on chain ownership, not on the proxy having
            done the arming.
        """
        # Arrange
        wool.install_task_factory()
        loop = asyncio.get_running_loop()
        shared = contextvars.copy_context()
        marker = wool.ContextVar(_unique("prearmed"))
        armed = asyncio.Event()
        first_can_finish = asyncio.Event()

        async def first() -> None:
            marker.set("owned-by-first")
            async with WorkerProxy(discovery=mock_discovery_service):
                armed.set()
                await first_can_finish.wait()

        async def second() -> BaseException | None:
            await armed.wait()
            try:
                async with WorkerProxy(discovery=mock_discovery_service):
                    return None
            except wool.ChainContention as exc:
                return exc
            finally:
                first_can_finish.set()

        # Act
        first_task = loop.create_task(first(), context=shared)
        second_task = loop.create_task(second(), context=shared)
        observed, _ = await asyncio.gather(second_task, first_task)

        # Assert
        assert isinstance(observed, wool.ChainContention)
        assert observed.kind == "task"

    @pytest.mark.asyncio
    async def test___aenter___should_bind_inner_then_revert_to_outer_when_nested(
        self, mock_discovery_service
    ):
        """Test nesting two proxies in one task rebinds then reverts.

        Given:
            One task and two distinct lazy proxies.
        When:
            The task enters an outer proxy and, while it is open, enters
            an inner proxy.
        Then:
            Neither entry should raise — a single owner satisfies the
            guard — and `wool.__proxy__` should be the inner proxy inside
            the nested block and revert to the outer proxy after it.
        """
        # Arrange
        outer = WorkerProxy(discovery=mock_discovery_service)
        inner = WorkerProxy(discovery=mock_discovery_service)

        # Act & assert
        async with outer:
            assert wool.__proxy__.get() is outer
            async with inner:
                assert wool.__proxy__.get() is inner
            assert wool.__proxy__.get() is outer

    @pytest.mark.asyncio
    async def test___aenter___should_not_raise_in_forked_child_when_parent_armed(
        self, mock_discovery_service
    ):
        """Test a forked child entering a proxy under an armed parent is fine.

        Given:
            A parent task whose context is already armed (a bound
            `wool.ContextVar`), then a child task forked the ordinary way.
        When:
            The forked child enters its own proxy.
        Then:
            It should not raise — the task factory forks a fresh,
            child-owned chain, so the child owns the chain it arms (this
            discriminates from the concurrent-isolation negative, which
            starts from an unarmed parent).
        """
        # Arrange
        wool.install_task_factory()
        marker = wool.ContextVar(_unique("parent_armed"))
        marker.set("parent")

        async def child() -> None:
            async with WorkerProxy(discovery=mock_discovery_service):
                await asyncio.sleep(0)

        # Act & assert
        await asyncio.create_task(child())

    @pytest.mark.asyncio
    async def test___aenter___should_isolate_distinct_proxies_across_concurrent_tasks(
        self, mock_discovery_service
    ):
        """Test concurrent coroutines each entering their own proxy stay isolated.

        Given:
            Two coroutines, each entering a distinct proxy, run
            concurrently as ordinary separate tasks.
        When:
            They run via asyncio.gather.
        Then:
            Neither should raise and each should observe its own proxy as
            `wool.__proxy__` — each coroutine task runs in its own context
            with its own chain, so distinct proxies never collide or cross
            over (the common concurrent-dispatch case).
        """
        # Arrange
        proxy_a = WorkerProxy(discovery=mock_discovery_service)
        proxy_b = WorkerProxy(discovery=mock_discovery_service)
        seen: dict[str, object] = {}

        async def use(proxy: WorkerProxy, key: str) -> None:
            async with proxy:
                await asyncio.sleep(0)
                seen[key] = wool.__proxy__.get()

        # Act
        await asyncio.gather(use(proxy_a, "a"), use(proxy_b, "b"))

        # Assert
        assert seen["a"] is proxy_a
        assert seen["b"] is proxy_b

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_preserves_quorum(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test pickle round-trip preserves quorum behavior.

        Given:
            A non-lazy WorkerProxy with quorum=2 and a discovery
            stream with 3 worker-added events
        When:
            The proxy is pickled, unpickled, started, and processes
            the discovery events
        Then:
            It should require 2 workers before dispatch unblocks,
            proving the quorum survived the round-trip
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(3)
        ]
        events = [DiscoveryEvent("worker-added", metadata=w) for w in workers]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=wp.RoundRobinLoadBalancer,
            quorum=2,
            lazy=False,
        )

        # Act — pickle round-trip, then start the restored proxy
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))
        await restored.start()
        await _drain_until(lambda: len(restored.workers) == 3)

        # Assert — quorum survived the round-trip
        assert len(restored.workers) >= 2
        await restored.stop()

    def test__restore_proxy_with_5_arg_legacy_tuple_defaults_quorum(
        self, mock_discovery_service
    ):
        """Test legacy 5-arg reduce tuples restore with default quorum.

        Given:
            A 5-element reduce tuple (discovery, loadbalancer, proxy_id,
            lease, lazy) emitted by a peer that predates the quorum
            parameter
        When:
            wp._restore_proxy is invoked with only 5 positional arguments
        Then:
            The restored proxy applies the constructor default quorum=1,
            preserving cross-version unpickle compatibility within the
            same major protocol version
        """
        # Arrange
        proxy_id = uuid.uuid4()

        # Act — invoke the restore helper as an older peer's reduce tuple would
        restored = wp._restore_proxy(
            mock_discovery_service,
            wp.RoundRobinLoadBalancer,
            proxy_id,
            None,
            True,
        )

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy_id
        assert restored._quorum == 1

    def test_cloudpickle_serialization_with_lazy_false(self, mock_discovery_service):
        """Test pickle round-trip with explicit lazy=False.

        Given:
            A WorkerProxy with lazy=False.
        When:
            The proxy is pickled and unpickled.
        Then:
            It should preserve lazy as False on the restored proxy.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=wp.RoundRobinLoadBalancer,
            lazy=False,
        )

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert restored.lazy is False

    def test_cloudpickle_serialization_with_default_lazy(self, mock_discovery_service):
        """Test pickle round-trip with default lazy=True.

        Given:
            A WorkerProxy with default lazy=True.
        When:
            The proxy is pickled and unpickled.
        Then:
            It should preserve lazy as True on the restored proxy.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=wp.RoundRobinLoadBalancer,
        )

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert restored.lazy is True

    @given(lazy=st.booleans())
    @settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test___init___with_arbitrary_lazy_value(self, mock_discovery_service, lazy):
        """Test instantiation with an arbitrary lazy value.

        Given:
            An arbitrary boolean value for lazy.
        When:
            WorkerProxy is instantiated with that value.
        Then:
            It should set the lazy property to the given value.
        """
        # Act
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=lazy)

        # Assert
        assert proxy.lazy is lazy

    @pytest.mark.asyncio
    async def test_dispatch_delegates_to_loadbalancer(
        self,
        spy_loadbalancer_with_workers,
        spy_discovery_with_events,
        mock_worker_connection,
        mock_wool_task,
        mock_proxy_session,
        mocker,
        proxy_factory,
    ):
        """Test delegate the task to the load balancer and yield results.

        Given:
            A started WorkerProxy with available workers via discovery
        When:
            Dispatch is called with a task
        Then:
            It should delegate the task to the load balancer and yield results
        """
        # Arrange
        discovery, _ = spy_discovery_with_events
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_worker_connection)

        proxy = proxy_factory(
            discovery=discovery,
            loadbalancer=spy_loadbalancer_with_workers,
        )

        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Act
        result_iterator = await proxy.dispatch(mock_wool_task)
        results = [result async for result in result_iterator]

        # Assert
        assert results == ["test_result"]
        spy_loadbalancer_with_workers.delegate.assert_called_once()

    @pytest.mark.asyncio
    async def test_dispatch_not_started_raises_error(
        self, mock_discovery_service, mock_wool_task
    ):
        """Test raise RuntimeError.

        Given:
            A non-lazy WorkerProxy that is not started
        When:
            Dispatch is called
        Then:
            It should raise RuntimeError
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act & assert
        with pytest.raises(RuntimeError, match="Proxy not started"):
            async for _ in await proxy.dispatch(mock_wool_task):
                pass

    @pytest.mark.asyncio
    async def test_stop_raises_runtime_error_when_not_started(
        self, mock_discovery_service
    ):
        """Test stop() on a never-started proxy raises RuntimeError.

        Given:
            A WorkerProxy that has never been started
        When:
            stop() is awaited directly
        Then:
            It should raise RuntimeError matching "Proxy not started"
        """
        # Arrange
        proxy = WorkerProxy(discovery=mock_discovery_service)

        # Act & assert
        with pytest.raises(RuntimeError, match="Proxy not started"):
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_enter_resets_proxy_token_on_start_failure(
        self, mock_discovery_service
    ):
        """Test the contextvar is reset when start() raises in enter().

        Given:
            A non-lazy proxy with an unsatisfiable quorum and a tiny
            quorum_timeout
        When:
            The proxy is used as an async context manager, causing
            start() to raise asyncio.TimeoutError at context entry
        Then:
            The contextvar wool.__proxy__ should be None after the
            failed entry — the token set in enter() must be reset
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            lazy=False,
            quorum=2,
            quorum_timeout=0.01,
        )

        # Act & assert
        with pytest.raises(asyncio.TimeoutError):
            async with proxy:
                pass
        assert wool.__proxy__.get() is None

    @pytest.mark.asyncio
    async def test_dispatch_retries_start_after_failed_quorum(
        self, mocker: MockerFixture
    ):
        """Test a failed first dispatch leaves the proxy retryable.

        Given:
            A lazy proxy with quorum=1 whose first dispatch times out
            because no worker is available, then a worker appears
        When:
            A second dispatch is attempted after the worker is admitted
        Then:
            The first dispatch raises asyncio.TimeoutError and leaves
            the proxy un-started; the retried dispatch re-runs start()
            and dispatches successfully
        """
        # Arrange
        worker_available = asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version=protocol.__version__,
        )

        class RecoverableDiscovery:
            def __init__(self):
                self._emitted = False

            def __aiter__(self):
                return self

            async def __anext__(self):
                await worker_available.wait()
                if not self._emitted:
                    self._emitted = True
                    return DiscoveryEvent("worker-added", metadata=metadata)
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=RecoverableDiscovery(),
            loadbalancer=stub_lb,
            quorum=1,
            quorum_timeout=0.1,
        )
        mock_task = mocker.MagicMock(spec=Task)

        # Act — first dispatch times out because no worker is present
        with pytest.raises(asyncio.TimeoutError):
            await proxy.dispatch(mock_task)

        # Assert — the failed start left the proxy un-started and retryable
        assert not proxy.started
        assert not stub_lb.dispatched

        # Act — a worker appears and a retried dispatch re-runs start()
        worker_available.set()
        await asyncio.wait_for(proxy.dispatch(mock_task), timeout=2.0)

        # Assert — the retry started the proxy and dispatched the task
        assert proxy.started
        assert stub_lb.dispatched

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_recovers_concurrent_first_dispatch_after_failed_quorum(
        self, mocker: MockerFixture
    ):
        """Test concurrent first dispatches recover after a failed quorum.

        Given:
            A lazy proxy with quorum=1 whose first start() times out
            while several dispatches contend for the start lock, then a
            worker appears
        When:
            Several dispatches are attempted concurrently before the
            worker is admitted, then one more after it is admitted
        Then:
            Every concurrent dispatch raises asyncio.TimeoutError and
            leaves the proxy un-started, and the later dispatch recovers
            once the worker is present
        """
        # Arrange
        worker_available = asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50051",
            pid=1002,
            version=protocol.__version__,
        )

        class RecoverableDiscovery:
            def __init__(self):
                self._emitted = False

            def __aiter__(self):
                return self

            async def __anext__(self):
                await worker_available.wait()
                if not self._emitted:
                    self._emitted = True
                    return DiscoveryEvent("worker-added", metadata=metadata)
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=RecoverableDiscovery(),
            loadbalancer=stub_lb,
            quorum=1,
            quorum_timeout=0.1,
        )
        mock_task = mocker.MagicMock(spec=Task)

        # Act — three dispatches race the first start() while no worker exists
        results = await asyncio.gather(
            proxy.dispatch(mock_task),
            proxy.dispatch(mock_task),
            proxy.dispatch(mock_task),
            return_exceptions=True,
        )

        # Assert — every contender timed out and the proxy stayed un-started
        assert all(isinstance(result, asyncio.TimeoutError) for result in results)
        assert not proxy.started
        assert not stub_lb.dispatched

        # Act — a worker appears and a retried dispatch recovers
        worker_available.set()
        await asyncio.wait_for(proxy.dispatch(mock_task), timeout=2.0)

        # Assert — the retry started the proxy and dispatched the task
        assert proxy.started
        assert stub_lb.dispatched

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_propagates_quorum_timeout_out_of_context(
        self, mocker: MockerFixture, mock_proxy_session
    ):
        """Test a lazy first-dispatch failure propagates out of context.

        Given:
            A lazy proxy entered as an async context manager whose first
            dispatch times out because no worker is ever discovered
        When:
            The dispatch is awaited inside the async with block
        Then:
            The asyncio.TimeoutError propagates out of the block and the
            context exit is a safe no-op leaving the proxy un-started
        """

        # Arrange
        class EmptyDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                await asyncio.Event().wait()
                raise StopAsyncIteration

        class StubLoadBalancer:
            def __init__(self):
                self.dispatched = False

            async def dispatch(self, task, *, context, timeout=None):
                self.dispatched = True

        stub_lb = StubLoadBalancer()
        proxy = WorkerProxy(
            discovery=EmptyDiscovery(),
            loadbalancer=stub_lb,
            quorum=1,
            quorum_timeout=0.1,
        )
        mock_task = mocker.MagicMock(spec=Task)

        # Act & assert — the timeout propagates out of the async with block
        with pytest.raises(asyncio.TimeoutError):
            async with proxy:
                await proxy.dispatch(mock_task)

        # Assert — the exit was a safe no-op; the proxy is un-started
        assert not proxy.started
        assert not stub_lb.dispatched

    @pytest.mark.asyncio
    async def test_dispatch_with_lazy_auto_start(
        self,
        spy_loadbalancer_with_workers,
        spy_discovery_with_events,
        mock_worker_connection,
        mock_wool_task,
        mock_proxy_session,
        mocker,
        proxy_factory,
    ):
        """Test dispatch auto-starts a lazy proxy on first call.

        Given:
            A lazy WorkerProxy that has not been started.
        When:
            dispatch() is called.
        Then:
            It should auto-start the proxy and dispatch the task.
        """
        # Arrange
        discovery, _ = spy_discovery_with_events
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_worker_connection)

        proxy = proxy_factory(
            discovery=discovery,
            loadbalancer=spy_loadbalancer_with_workers,
        )

        assert not proxy.started

        # Act
        result_iterator = await proxy.dispatch(mock_wool_task)
        results = [result async for result in result_iterator]

        # Assert
        assert proxy.started
        assert results == ["test_result"]

    @pytest.mark.asyncio
    async def test_dispatch_with_lazy_concurrent_start(
        self,
        spy_loadbalancer_with_workers,
        spy_discovery_with_events,
        mock_worker_connection,
        mock_wool_task,
        mock_proxy_session,
        mocker,
    ):
        """Test concurrent dispatch calls start the proxy only once.

        Given:
            A lazy WorkerProxy that has not been started.
        When:
            Two dispatch() calls are made concurrently.
        Then:
            It should start the proxy and both dispatches should succeed.
        """
        # Arrange
        discovery, _ = spy_discovery_with_events
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_worker_connection)

        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=spy_loadbalancer_with_workers,
        )

        # Act
        await asyncio.gather(
            proxy.dispatch(mock_wool_task),
            proxy.dispatch(mock_wool_task),
        )

        # Assert
        assert proxy.started
        assert spy_loadbalancer_with_workers.delegate.call_count == 2
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_propagates_loadbalancer_errors(
        self,
        mocker: MockerFixture,
        spy_discovery_with_events,
        mock_worker_connection,
        mock_wool_task,
        mock_proxy_session,
        proxy_factory,
    ):
        """Test propagate the error from the load balancer.

        Given:
            A WorkerProxy where the delegate generator raises
        When:
            Dispatch is called
        Then:
            It should propagate the error from the load balancer
        """
        # Arrange
        discovery, _ = spy_discovery_with_events
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_worker_connection)

        # Create a delegating loadbalancer whose generator raises immediately
        class FailingLoadBalancer:
            async def delegate(self, task, *, context):
                raise Exception("Load balancer error")
                if False:
                    yield  # pragma: no cover

        failing_loadbalancer = FailingLoadBalancer()

        proxy = proxy_factory(discovery=discovery, loadbalancer=failing_loadbalancer)

        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Act & assert
        with pytest.raises(Exception, match="Load balancer error"):
            async for _ in await proxy.dispatch(mock_wool_task):
                pass

    @pytest.mark.asyncio
    async def test_dispatch_waits_for_workers_then_dispatches(
        self,
        mocker: MockerFixture,
        mock_worker_connection,
        mock_wool_task,
        mock_proxy_session,
        proxy_factory,
    ):
        """Test wait via _await_workers, then dispatch when workers appear.

        Given:
            A started WorkerProxy with no initial workers
        When:
            Dispatch is called and workers become available during wait
        Then:
            Should wait via _await_workers, then dispatch when workers appear
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50051",
            pid=1234,
            version=protocol.__version__,
        )

        # Create discovery service that will emit worker event
        events = [DiscoveryEvent("worker-added", metadata=metadata)]
        discovery = wp.ReducibleAsyncIterator(events)
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_worker_connection)

        # Delegating loadbalancer that yields straight from the context
        waiting_loadbalancer = make_delegating_balancer()

        proxy = proxy_factory(
            discovery=discovery,
            loadbalancer=waiting_loadbalancer,
        )

        await proxy.start()

        # Give time for discovery event to be processed
        await asyncio.sleep(0.1)

        # Act - workers should be available through discovery processing
        results = []
        async for result in await proxy.dispatch(mock_wool_task):
            results.append(result)

        # Assert
        assert results == ["test_result"]

    @pytest.mark.asyncio
    async def test_dispatch_blocks_on_quorum_until_worker_discovered(
        self,
        mocker: MockerFixture,
        mock_proxy_session,
    ):
        """Test dispatch blocks at start when quorum is unmet.

        Given:
            A WorkerProxy with quorum=1 whose discovery stream is gated
            behind an asyncio.Event, so no workers exist initially.
        When:
            dispatch() is called before any workers are available, then
            the gate is opened to emit a worker-added event.
        Then:
            dispatch() blocks inside the lazy start() quorum wait until
            the sentinel processes the event and admits the worker, then
            completes normally.
        """
        # Arrange — gated discovery that blocks until signaled
        gate = asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version=protocol.__version__,
        )

        class GatedDiscovery:
            def __aiter__(self):
                return self

            async def __anext__(self):
                await gate.wait()
                gate.clear()
                return DiscoveryEvent("worker-added", metadata=metadata)

        delegated: list[bool] = []
        stub_lb = make_delegating_balancer(
            on_yield=lambda metadata: delegated.append(True)
        )
        mock_connection = mocker.MagicMock(spec=WorkerConnection)

        async def fake_dispatch(task, *, timeout=None):
            async def _gen():
                yield "result"

            return _gen()

        mock_connection.dispatch = fake_dispatch
        mocker.patch.object(wp, "WorkerConnection", return_value=mock_connection)

        proxy = WorkerProxy(discovery=GatedDiscovery(), loadbalancer=stub_lb, quorum=1)
        mock_task = mocker.MagicMock(spec=Task)

        # Act — launch dispatch in background; it blocks in start() awaiting quorum
        dispatch_task = asyncio.create_task(proxy.dispatch(mock_task))
        await asyncio.sleep(0)  # yield so dispatch enters the quorum wait
        assert not dispatch_task.done()

        # Open the gate — sentinel receives the event and admits the worker
        gate.set()
        await dispatch_task

        # Assert
        assert metadata in proxy.workers
        assert delegated

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_proxy_with_static_workers_list(self):
        """Test it starts and stops correctly.

        Given:
            A WorkerProxy configured with a static list of workers
        When:
            The proxy is used as a context manager
        Then:
            It starts and stops correctly
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address="192.168.1.100:50051",
                pid=1001,
                version="1.0.0",
                tags=frozenset(["test"]),
                extra=MappingProxyType({}),
            ),
            WorkerMetadata(
                uid=uuid.uuid4(),
                address="192.168.1.101:50052",
                pid=1002,
                version="1.0.0",
                tags=frozenset(["test"]),
                extra=MappingProxyType({}),
            ),
        ]

        proxy = WorkerProxy(workers=workers, lazy=False, quorum=0)

        # Act & assert
        async with proxy as p:
            assert p is not None
            assert p.started

        # After exit, proxy should be stopped
        assert not proxy.started

    @pytest.mark.asyncio
    async def test_proxy_with_static_workers_list_satisfies_quorum(
        self, mocker: MockerFixture
    ):
        """Test static workers satisfy a positive quorum at entry.

        Given:
            A non-lazy WorkerProxy configured with three static workers
            and quorum=2
        When:
            The proxy is entered as an async context manager
        Then:
            __aenter__ should succeed without timing out, with at least
            two workers admitted
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
                tags=frozenset(["test"]),
                extra=MappingProxyType({}),
            )
            for i in range(3)
        ]

        # Act & assert
        async with WorkerProxy(workers=workers, quorum=2, lazy=False) as proxy:
            assert proxy.started
            assert len(proxy.workers) >= 2

    @pytest.mark.asyncio
    async def test___aenter___should_start_and_stop_when_pool_uri_supplied(self):
        """Test a pool-URI proxy starts and stops over a live registry.

        Given:
            A namespace held by a LocalDiscovery owner, and a non-lazy
            WorkerProxy configured with that namespace as its pool URI.
        When:
            The proxy is entered, yields once, and the context exits.
        Then:
            It should report started inside the block and stopped
            after.
        """
        # Arrange
        namespace = f"proxy-uri-{uuid.uuid4().hex[:12]}"

        with LocalDiscovery(namespace):
            proxy = WorkerProxy(namespace, lazy=False, quorum=0)

            # Act & assert
            async with proxy as p:
                # Start the sentinel task so exit cancels a running
                # coroutine, which Python otherwise warns was never
                # awaited.
                await asyncio.sleep(0)
                assert p is not None
                assert p.started

            assert not proxy.started

    @pytest.mark.asyncio
    async def test___aexit___should_raise_when_pool_uri_has_no_owner(self):
        """Test a pool-URI proxy surfaces a failed bind at exit.

        Given:
            A namespace no LocalDiscovery has entered, and a non-lazy
            WorkerProxy with no quorum configured with that namespace
            as its pool URI.
        When:
            The proxy is entered, its sentinel runs, and the context
            exits.
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace.
        """
        # Arrange
        namespace = f"proxy-uri-{uuid.uuid4().hex[:12]}"
        proxy = WorkerProxy(namespace, lazy=False, quorum=None)

        # Act & assert
        with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
            async with proxy:
                # Wait for the sentinel to end at its bind; exit
                # otherwise cancels it first.
                sentinel = proxy._sentinel_task
                assert sentinel is not None
                async with asyncio.timeout(5):
                    while not sentinel.done():
                        await asyncio.sleep(0.01)

        assert excinfo.value.namespace == namespace

    @pytest.mark.asyncio
    async def test___aenter___should_raise_the_bind_failure_without_awaiting_quorum(
        self,
    ):
        """Test a failed bind ends the quorum wait rather than timing out.

        Given:
            A namespace no LocalDiscovery has entered, and a non-lazy
            WorkerProxy on it whose quorum can never be met, configured
            with a quorum timeout far longer than the bind takes to fail
        When:
            The proxy is entered
        Then:
            It should raise DiscoveryNamespaceNotFound well inside that
            timeout — the sentinel's death is why the quorum will never
            arrive, so waiting the timeout out would report the symptom
            and discard the cause.
        """
        # Arrange
        namespace = f"proxy-quorum-{uuid.uuid4().hex[:12]}"
        timeout = 30.0
        proxy = WorkerProxy(namespace, lazy=False, quorum=1, quorum_timeout=timeout)
        loop = asyncio.get_running_loop()

        # Act
        started = loop.time()
        with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
            async with proxy:
                pass  # pragma: no cover — entry raises
        elapsed = loop.time() - started

        # Assert
        assert excinfo.value.namespace == namespace
        # The oracle for this test: passing by waiting out the timeout
        # is the behaviour it exists to rule out.
        assert elapsed < timeout / 2, elapsed

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_sentinel_failure_when_it_died(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test dispatch reports why the sentinel died, not its symptom.

        Given:
            A started proxy whose discovery subscription has since
            raised, leaving it with no membership it can trust
        When:
            A task is dispatched
        Then:
            It should raise that failure rather than
            NoWorkersAvailable, which would name the consequence and
            leave the caller to guess the cause.
        """

        # Arrange
        class _FailingDiscovery:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await asyncio.sleep(0)
                raise DiscoveryNamespaceNotFound("gone")
                yield  # pragma: no cover — makes this an async generator

        proxy = WorkerProxy(discovery=_FailingDiscovery(), lazy=False, quorum=0)
        await proxy.start()
        try:
            sentinel = proxy._sentinel_task
            assert sentinel is not None
            async with asyncio.timeout(5):
                while not sentinel.done():
                    await asyncio.sleep(0.01)

            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == "gone"
        finally:
            # Teardown does not report it again; see the dedicated test.
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_serve_a_live_worker_when_the_subscription_died(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a dead membership feed does not fail a usable dispatch.

        Given:
            A started proxy holding one admitted worker, whose discovery
            subscription then raises, so the membership feed is dead
            while the worker process it already announced is not.
        When:
            A task is dispatched.
        Then:
            It should dispatch to the worker it holds, since discovery
            is a membership feed rather than the data plane and a
            subscription that stopped reporting does not make the
            workers it already reported unusable.
        """
        # Arrange
        #
        # The failure is gated so the worker is admitted and the quorum
        # satisfied first; raising straight after the yield races the
        # start and reports the cause from there instead.
        release, died = asyncio.Event(), asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50200",
            pid=9100,
            version=protocol.__version__,
        )

        discovery = _failing_discovery(
            "dying-namespace",
            prime=[DiscoveryEvent("worker-added", metadata=metadata)],
            gate=release,
            died=died,
        )
        streams: list = []
        proxy, _ = await _make_proxy_with_workers(
            connections=[_make_success_connection(mocker, streams)],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[metadata],
        )
        release.set()
        await died.wait()

        # Act
        result_stream = await proxy.dispatch(mock_wool_task)
        results = [item async for item in result_stream]

        # Assert
        assert results == ["ok"]
        assert metadata in proxy.workers

        # Cleanup — the cause is still owed to someone, and with no
        # dispatch having reported it teardown is who reports it.
        with pytest.raises(DiscoveryNamespaceNotFound):
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_stop_should_not_report_a_failure_a_dispatch_already_did(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test teardown stays quiet once a caller has been told.

        Given:
            A started proxy whose subscription has raised, and a
            dispatch that has already reported that failure
        When:
            The proxy is stopped
        Then:
            It should return cleanly, the caller having already been
            given the cause once.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=_failing_discovery("reported-once"), lazy=False, quorum=0
        )
        await proxy.start()
        with pytest.raises(DiscoveryNamespaceNotFound):
            async with asyncio.timeout(5):
                await proxy.dispatch(mock_wool_task)

        # Act & assert — no exception
        await proxy.stop()

    @pytest.mark.asyncio
    async def test___aexit___should_preserve_a_body_failure_over_the_sentinels(
        self, mock_proxy_session
    ):
        """Test teardown does not displace the caller's own exception.

        Given:
            A started proxy whose subscription has raised without any
            caller having been told
        When:
            The proxy's context exits carrying an unrelated exception
            raised by the body
        Then:
            It should let the body's exception reach the caller, a
            teardown report being worth less than the failure the
            caller is already handling.
        """
        # Arrange
        died = asyncio.Event()

        # Act & assert
        with pytest.raises(ValueError, match="from the body"):
            async with WorkerProxy(
                discovery=_failing_discovery("unreported", died=died),
                lazy=False,
                quorum=0,
            ):
                await asyncio.wait_for(died.wait(), timeout=5)
                raise ValueError("from the body")

    @pytest.mark.asyncio
    async def test_dispatch_should_not_grow_the_failure_it_reports(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test repeated reports do not accumulate on the held failure.

        Given:
            A started proxy whose subscription has raised
        When:
            Many dispatches each report that failure
        Then:
            It should hand every caller a traceback of the same depth,
            rather than one that grows with each report and pins a
            frame from every dispatch that ever received it.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=_failing_discovery("bounded"), lazy=False, quorum=0
        )
        await proxy.start()
        with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
            async with asyncio.timeout(5):
                await proxy.dispatch(mock_wool_task)
        first = _traceback_depth(excinfo.value)

        try:
            # Act
            for _ in range(20):
                with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
                last = _traceback_depth(excinfo.value)

            # Assert
            assert last == first
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_not_blame_the_decline_it_replaced(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a reported failure is not chained to the balancer's decline.

        Given:
            A started proxy whose subscription has raised, dispatched
            against a balancer that declines with NoWorkersAvailable
            because the membership is what is missing
        When:
            The proxy substitutes the subscription's failure for that
            decline
        Then:
            It should not present the decline as the context of the
            failure raised in its place -- the proxy judged that decline
            the wrong answer, so naming it as the exception being
            handled tells the caller the opposite of what was decided.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=_failing_discovery("unchained"), lazy=False, quorum=0
        )
        await proxy.start()

        try:
            # Act
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            reported = excinfo.value

            # Assert
            assert not isinstance(reported.__context__, NoWorkersAvailable)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("quorum", [None, 0])
    @pytest.mark.parametrize("lazy", [True, False])
    async def test_dispatch_should_raise_the_bind_failure_from_the_first_dispatch(
        self, mock_proxy_session, mock_wool_task, quorum, lazy
    ):
        """Test the first dispatch reports a failed bind rather than its symptom.

        Given:
            A proxy with no quorum to wait in, subscribed through
            LocalDiscovery to a namespace no owner holds
        When:
            The first task is dispatched, before anything else has
            yielded to the event loop
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace rather than NoWorkersAvailable.
        """
        # Arrange
        namespace = _unique("first-dispatch")
        proxy = WorkerProxy(
            discovery=LocalDiscovery.Subscriber(namespace), lazy=lazy, quorum=quorum
        )
        if not lazy:
            await proxy.start()

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_bind_failure_when_pool_uri_has_no_owner(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a pool-URI proxy reports a failed bind from its first dispatch.

        Given:
            A lazy proxy with no quorum whose pool URI names a namespace
            no owner holds, so its subscriber is wrapped in a tag filter
        When:
            The first task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace rather than NoWorkersAvailable.
        """
        # Arrange
        namespace = _unique("first-dispatch-uri")
        proxy = WorkerProxy(namespace, quorum=None)

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_namespace_is_empty(
        self, mock_proxy_session, mock_wool_task, task_factory
    ):
        """Test a healthy empty namespace is reported as empty, not hung on.

        Given:
            A loop running tasks with the default or the eager task
            factory, and a lazy proxy with no quorum subscribed to a
            namespace an owner holds with no workers registered
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable rather than hang, since a
            bind that succeeded leaves nothing for the dispatch to wait
            for.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-empty")

            with LocalDiscovery(namespace):
                proxy = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace), quorum=None
                )
                try:
                    # Act & assert
                    with pytest.raises(NoWorkersAvailable):
                        async with asyncio.timeout(5):
                            await proxy.dispatch(mock_wool_task)
                finally:
                    await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_joining_a_parked_subscription(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a proxy joining a bound subscription does not wait for a bind.

        Given:
            A started proxy whose subscription to an owned, empty
            namespace has already bound and parked, and a second lazy
            proxy with no quorum sharing that subscription
        When:
            The second proxy dispatches its first task
        Then:
            It should raise NoWorkersAvailable rather than hang, the
            shared subscription having bound before it joined.
        """
        # Arrange
        namespace = _unique("first-dispatch-shared")

        with LocalDiscovery(namespace):
            first = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            second = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            try:
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await first.dispatch(mock_wool_task)

                # Act & assert
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await second.dispatch(mock_wool_task)
            finally:
                await second.stop()
                await first.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_failure_when_a_subscriber_fails_at_once(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a third-party subscriber failing synchronously is reported first.

        Given:
            A lazy proxy with no quorum over a discovery subscriber of
            its own whose stream raises before it first suspends
        When:
            The first task is dispatched
        Then:
            It should raise that failure rather than NoWorkersAvailable.
        """
        # Arrange
        proxy = WorkerProxy(discovery=_failing_discovery("immediate"), quorum=None)

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == "immediate"
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_a_subscriber_awaits_first(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a subscriber that suspends before failing degrades to the symptom.

        Given:
            A lazy proxy with no quorum over a discovery subscriber of
            its own that suspends until released before its stream
            raises
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable, the failure not yet
            having happened when the dispatch was decided.
        """
        # Arrange
        release = asyncio.Event()
        proxy = WorkerProxy(
            discovery=_failing_discovery("deferred", gate=release),
            quorum=None,
        )

        try:
            # Act & assert
            with pytest.raises(NoWorkersAvailable):
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_bind_failure_when_a_deferred_failure_lands(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a failure after the first dispatch reaches the next one.

        Given:
            A lazy proxy with no quorum over a discovery subscriber that
            suspended before failing, whose first dispatch raised
            NoWorkersAvailable, and whose stream has since raised
        When:
            Another task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound.
        """
        # Arrange
        release, died = asyncio.Event(), asyncio.Event()
        proxy = WorkerProxy(
            discovery=_failing_discovery("deferred", gate=release, died=died),
            quorum=None,
        )

        try:
            with pytest.raises(NoWorkersAvailable):
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            release.set()
            await asyncio.wait_for(died.wait(), timeout=5)

            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound):
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lazy", [True, False])
    async def test_dispatch_should_raise_the_bind_failure_when_subscriber_is_filtered(
        self, mock_proxy_session, mock_wool_task, lazy
    ):
        """Test a filtered subscriber's failed bind is reported first.

        Given:
            A proxy with no quorum over a subscriber from
            LocalDiscovery.subscribe with a filter, to a namespace no
            owner holds
        When:
            The first task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace rather than NoWorkersAvailable.
        """
        # Arrange
        namespace = _unique("first-dispatch-filter")
        subscriber = LocalDiscovery(namespace).subscribe(filter=lambda _: True)
        proxy = WorkerProxy(discovery=subscriber, lazy=lazy, quorum=None)
        if not lazy:
            await proxy.start()

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_filter_excludes_every_worker(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a healthy filtered subscription that admits nobody is not hung.

        Given:
            A lazy proxy with no quorum over a filtered LocalDiscovery
            subscriber whose filter rejects the one worker published to
            an owned namespace
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable within the bound, the bind
            having succeeded with nothing passing the filter.
        """
        # Arrange
        namespace = _unique("first-dispatch-filtered-out")
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50300",
            pid=9300,
            version=protocol.__version__,
        )

        with LocalDiscovery(namespace) as discovery:
            async with discovery.publisher as publisher:
                await publisher.publish("worker-added", metadata)
                proxy = WorkerProxy(
                    discovery=discovery.subscribe(filter=lambda _: False),
                    quorum=None,
                )
                try:
                    # Act & assert
                    with pytest.raises(NoWorkersAvailable):
                        async with asyncio.timeout(5):
                            await proxy.dispatch(mock_wool_task)
                finally:
                    await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lazy", [True, False])
    async def test_dispatch_should_raise_the_bind_failure_when_balancer_is_dispatching(
        self, mock_proxy_session, mock_wool_task, lazy
    ):
        """Test the legacy balancer path reports a failed bind first.

        Given:
            A proxy with no quorum and a legacy dispatching balancer
            that declines an empty pool, subscribed through
            LocalDiscovery to a namespace no owner holds
        When:
            The first task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace rather than the balancer's NoWorkersAvailable.
        """
        # Arrange
        namespace = _unique("first-dispatch-legacy")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace),
                loadbalancer=make_dispatching_balancer(on_dispatch=_decline),
                lazy=lazy,
                quorum=None,
            )
            if not lazy:
                await proxy.start()

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_dispatching_balancer_binds(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test the legacy balancer path still declines a healthy empty pool.

        Given:
            A lazy proxy with no quorum and a legacy dispatching balancer
            that declines an empty pool, subscribed to an owned namespace
            with no workers registered
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable within the bound, the bind
            having succeeded.
        """
        # Arrange
        namespace = _unique("first-dispatch-legacy-empty")

        with LocalDiscovery(namespace):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                proxy = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace),
                    loadbalancer=make_dispatching_balancer(on_dispatch=_decline),
                    quorum=None,
                )
            try:
                # Act & assert
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
            finally:
                await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_bind_failure_when_a_failed_run_preceded(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a new run over a still-unowned namespace reports afresh.

        Given:
            A proxy whose first dispatch reported a failed bind to a
            namespace no owner holds, and which has since stopped
        When:
            A new lazy proxy with no quorum over the same namespace
            dispatches its first task
        Then:
            It should raise DiscoveryNamespaceNotFound again rather than
            NoWorkersAvailable, the new run's readiness being its own.
        """
        # Arrange
        namespace = _unique("first-dispatch-rerun")
        first = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)
        try:
            with pytest.raises(DiscoveryNamespaceNotFound):
                async with asyncio.timeout(5):
                    await first.dispatch(mock_wool_task)
        finally:
            await first.stop()
        second = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await second.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await second.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_namespace_owned_after_failure(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a run after a failed one binds once the namespace is owned.

        Given:
            A proxy whose first dispatch reported a failed bind to a
            namespace no owner held, and which has since stopped, after
            which an owner takes the namespace with no workers
        When:
            A new lazy proxy with no quorum over that namespace
            dispatches its first task
        Then:
            It should raise NoWorkersAvailable within the bound, rather
            than the earlier run's bind failure.
        """
        # Arrange
        namespace = _unique("first-dispatch-recover")
        first = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)
        try:
            with pytest.raises(DiscoveryNamespaceNotFound):
                async with asyncio.timeout(5):
                    await first.dispatch(mock_wool_task)
        finally:
            await first.stop()

        with LocalDiscovery(namespace):
            second = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            try:
                # Act & assert
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await second.dispatch(mock_wool_task)
            finally:
                await second.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_same_failure_when_dispatched_again(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test later dispatches repeat the failure the first one reported.

        Given:
            A lazy proxy with no quorum over a namespace no owner holds,
            whose first dispatch has reported the failed bind
        When:
            Further tasks are dispatched
        Then:
            It should raise the very same DiscoveryNamespaceNotFound
            instance from each of them.
        """
        # Arrange
        namespace = _unique("first-dispatch-repeat")
        proxy = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)

        try:
            with pytest.raises(DiscoveryNamespaceNotFound) as first:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)

            # Act
            repeated = []
            for _ in range(3):
                with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
                repeated.append(excinfo.value)

            # Assert
            assert all(error is first.value for error in repeated)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_stop_should_return_cleanly_when_first_dispatch_reported_failure(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test teardown does not report again what the first dispatch did.

        Given:
            A lazy proxy with no quorum over a namespace no owner holds,
            whose first dispatch, which also started it, has reported
            the failed bind
        When:
            The proxy is stopped
        Then:
            It should return cleanly rather than raise the failure a
            second time.
        """
        # Arrange
        namespace = _unique("first-dispatch-stop-clean")
        proxy = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)
        with pytest.raises(DiscoveryNamespaceNotFound):
            async with asyncio.timeout(5):
                await proxy.dispatch(mock_wool_task)

        # Act & assert — no exception
        async with asyncio.timeout(5):
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_serve_a_published_worker_when_quorum_awaits_it(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a healthy bind with a registered worker serves the first dispatch.

        Given:
            A lazy proxy with a quorum of one over an owned
            LocalDiscovery namespace with one compatible worker
            published, its connection stubbed to succeed
        When:
            The first task is dispatched
        Then:
            It should return that worker's result stream.
        """
        # Arrange
        namespace = _unique("first-dispatch-served")
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50301",
            pid=9301,
            version=protocol.__version__,
        )
        streams: list = []
        mocker.patch.object(
            wp,
            "WorkerConnection",
            return_value=_make_success_connection(mocker, streams),
        )

        with LocalDiscovery(namespace) as discovery:
            async with discovery.publisher as publisher:
                await publisher.publish("worker-added", metadata)
                proxy = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace),
                    quorum=1,
                    quorum_timeout=5,
                )
                try:
                    # Act
                    async with asyncio.timeout(5):
                        stream = await proxy.dispatch(mock_wool_task)
                        results = [item async for item in stream]

                    # Assert
                    assert results == ["ok"]
                finally:
                    await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_held_workers_fail_after_death(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test exhausted held workers are reported over a dead subscription.

        Given:
            A started proxy holding one admitted worker whose connection
            fails every dispatch transiently, so the worker stays held,
            after which its discovery subscription raises
            DiscoveryNamespaceNotFound
        When:
            A task is dispatched
        Then:
            It should raise NoWorkersAvailable within the bound, the held
            worker having been exhausted in the data plane, rather than
            the subscription's failure.
        """
        # Arrange
        release, died = asyncio.Event(), asyncio.Event()
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50302",
            pid=9302,
            version=protocol.__version__,
        )
        connection = mocker.MagicMock(spec=WorkerConnection)
        connection.dispatch = mocker.AsyncMock(side_effect=TransientRpcError())
        mocker.patch.object(wp, "WorkerConnection", return_value=connection)

        discovery = _failing_discovery(
            "dying-namespace",
            prime=[DiscoveryEvent("worker-added", metadata=metadata)],
            gate=release,
            died=died,
        )
        proxy = WorkerProxy(discovery=discovery, lazy=False, quorum=1)
        await proxy.start()
        release.set()
        await asyncio.wait_for(died.wait(), timeout=5)

        try:
            # Act & assert
            with pytest.raises(NoWorkersAvailable):
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
        finally:
            # The subscription's failure is reported here, not under test.
            with suppress(DiscoveryNamespaceNotFound):
                await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lazy", [True, False])
    @pytest.mark.parametrize("yields", range(21))
    async def test_dispatch_should_raise_the_bind_failure_when_dispatched_after_yields(
        self, mock_proxy_session, mock_wool_task, yields, lazy, task_factory
    ):
        """Test the first dispatch reports a failed bind at any loop phase.

        Given:
            A loop running tasks with the default or the eager task
            factory, a lazy or started proxy with no quorum subscribed
            through LocalDiscovery to a namespace no owner holds, and
            between 0 and 20 event-loop yields elapsed since the proxy
            was built or started, which place a started proxy's bind at
            each phase, while a lazy proxy starts its bind with the
            dispatch
        When:
            The first task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound, whichever phase
            of the bind a started proxy's sentinel had reached.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-yields")
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), lazy=lazy, quorum=None
            )
            if not lazy:
                await proxy.start()
            for _ in range(yields):
                await asyncio.sleep(0)

            try:
                # Act & assert
                with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
                assert excinfo.value.namespace == namespace
            finally:
                await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_not_retain_the_task_when_declined_for_membership(
        self, mock_proxy_session
    ):
        """Test a dispatch declined for want of membership leaves its task free.

        Given:
            A lazy proxy with no quorum subscribed to an owned namespace
            with no workers, a weakly referenceable task, and cyclic
            garbage collection disabled
        When:
            The task is dispatched and the NoWorkersAvailable it raises
            is dropped
        Then:
            It should leave the task unreachable by reference counting
            alone, the decline holding no cycle through the dispatch
            frame.
        """

        # Arrange
        class _Task:
            pass

        namespace = _unique("first-dispatch-retention")
        with LocalDiscovery(namespace):
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            task = _Task()
            reference = weakref.ref(task)
            gc.disable()
            try:
                # Act
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await proxy.dispatch(task)  # type: ignore[arg-type]
                del task

                # Assert
                assert reference() is None
            finally:
                gc.enable()
                await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_another_teardown_holds_the_pool(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a first dispatch does not wait on another subscription's teardown.

        Given:
            A proxy stopping over a pooled subscriber whose shutdown is
            held open, and a second proxy with no quorum subscribed to an
            owned namespace with no workers
        When:
            The second proxy's first task is dispatched while that
            shutdown is still held
        Then:
            It should raise NoWorkersAvailable promptly rather than wait
            for the unrelated teardown to finish.
        """
        # Arrange
        shutting_down, release = asyncio.Event(), asyncio.Event()

        class _SlowShutdown(metaclass=SubscriberMeta, key=lambda cls, name: name):
            def __init__(self, name):
                self.name = name

            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await asyncio.Event().wait()
                yield  # pragma: no cover — makes this an async generator

            async def _shutdown(self):
                shutting_down.set()
                await release.wait()

        retiring = WorkerProxy(
            discovery=_SlowShutdown(_unique("retiring")), lazy=False, quorum=None
        )
        await retiring.start()
        stopping = asyncio.create_task(retiring.stop())
        namespace = _unique("first-dispatch-teardown")

        try:
            await asyncio.wait_for(shutting_down.wait(), timeout=5)
            with LocalDiscovery(namespace):
                proxy = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace), quorum=None
                )
                try:
                    # Act & assert
                    with pytest.raises(NoWorkersAvailable):
                        async with asyncio.timeout(2):
                            await proxy.dispatch(mock_wool_task)
                finally:
                    release.set()
                    await proxy.stop()
        finally:
            release.set()
            await stopping

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(11))
    async def test_dispatch_should_raise_the_bind_failure_when_trailing_a_lazy_start(
        self, mock_proxy_session, mock_wool_task, yields
    ):
        """Test a dispatch issued while a lazy start's bind runs reports it.

        Given:
            A lazy proxy with no quorum subscribed to a namespace no
            owner holds, whose first dispatch has started it and is in
            flight
        When:
            A second dispatch is issued between 0 and 10 event-loop
            yields later
        Then:
            It should raise DiscoveryNamespaceNotFound from both.
        """
        # Arrange
        namespace = _unique("first-dispatch-trailing")
        proxy = WorkerProxy(discovery=LocalDiscovery.Subscriber(namespace), quorum=None)
        leading = asyncio.create_task(proxy.dispatch(mock_wool_task))
        for _ in range(yields):
            await asyncio.sleep(0)

        try:
            # Act
            async with asyncio.timeout(5):
                trailing = await asyncio.gather(
                    proxy.dispatch(mock_wool_task), return_exceptions=True
                )
                done, _ = await asyncio.wait({leading})

            # Assert
            assert leading in done
            assert isinstance(leading.exception(), DiscoveryNamespaceNotFound)
            assert isinstance(trailing[0], DiscoveryNamespaceNotFound)
        finally:
            leading.cancel()
            await asyncio.wait({leading})
            await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lazy", [True, False])
    async def test_dispatch_should_raise_the_bind_failure_to_every_concurrent_dispatch(
        self, mock_proxy_session, mock_wool_task, lazy, task_factory
    ):
        """Test concurrent first dispatches each report a failed bind.

        Given:
            A loop running tasks with the default or the eager task
            factory, and a lazy or started proxy with no quorum
            subscribed to a namespace no owner holds
        When:
            Sixteen first dispatches are issued concurrently
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace from every one of them.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-gather")
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), lazy=lazy, quorum=None
            )
            if not lazy:
                await proxy.start()

            try:
                # Act
                async with asyncio.timeout(5):
                    outcomes = await asyncio.gather(
                        *(proxy.dispatch(mock_wool_task) for _ in range(16)),
                        return_exceptions=True,
                    )

                # Assert
                assert all(
                    isinstance(outcome, DiscoveryNamespaceNotFound)
                    and outcome.namespace == namespace
                    for outcome in outcomes
                ), outcomes
            finally:
                await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lazy", [True, False])
    async def test_dispatch_should_raise_no_workers_to_every_concurrent_dispatch(
        self, mock_proxy_session, mock_wool_task, lazy, task_factory
    ):
        """Test concurrent first dispatches to an empty namespace are all refused.

        Given:
            A loop running tasks with the default or the eager task
            factory, and a lazy or started proxy with no quorum
            subscribed to an owned namespace with no workers registered
        When:
            Sixteen first dispatches are issued concurrently
        Then:
            It should raise NoWorkersAvailable from every one of them
            within the bound.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-gather-empty")

            with LocalDiscovery(namespace):
                proxy = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace),
                    lazy=lazy,
                    quorum=None,
                )
                if not lazy:
                    await proxy.start()

                try:
                    # Act
                    async with asyncio.timeout(5):
                        outcomes = await asyncio.gather(
                            *(proxy.dispatch(mock_wool_task) for _ in range(16)),
                            return_exceptions=True,
                        )

                    # Assert
                    assert all(
                        isinstance(outcome, NoWorkersAvailable) for outcome in outcomes
                    ), outcomes
                finally:
                    await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(8))
    async def test_dispatch_should_leave_the_proxy_usable_when_cancelled_mid_bind(
        self, mock_proxy_session, mock_wool_task, yields
    ):
        """Test cancelling a first dispatch around the bind wait is harmless.

        Given:
            A started proxy with no quorum subscribed to a namespace no
            owner holds, and a first dispatch in flight for between 0
            and 7 event-loop yields
        When:
            That dispatch is cancelled, and another is then dispatched
        Then:
            It should end the first with CancelledError unless it had
            already reported the failure, raise DiscoveryNamespaceNotFound
            from the second, and stop without raising.
        """
        # Arrange
        namespace = _unique("first-dispatch-cancel")
        proxy = WorkerProxy(
            discovery=LocalDiscovery.Subscriber(namespace), lazy=False, quorum=None
        )
        await proxy.start()
        first = asyncio.create_task(proxy.dispatch(mock_wool_task))
        for _ in range(yields):
            await asyncio.sleep(0)

        try:
            # Act
            first.cancel()
            async with asyncio.timeout(5):
                await asyncio.wait({first})
                second = await asyncio.gather(
                    proxy.dispatch(mock_wool_task), return_exceptions=True
                )

            # Assert
            assert first.cancelled() or isinstance(
                first.exception(), DiscoveryNamespaceNotFound
            )
            assert isinstance(second[0], DiscoveryNamespaceNotFound)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    # Well inside the bind wait, so a turn more or less in the pipeline does
    # not move a case out of it; the whole window, where either outcome is
    # legitimate, is `..._leave_the_proxy_usable_when_cancelled_mid_bind`.
    @pytest.mark.parametrize("yields", range(1, 4))
    async def test_dispatch_should_raise_cancelled_error_when_cancelled_awaiting_bind(
        self, mock_proxy_session, mock_wool_task, yields
    ):
        """Test a dispatch cancelled during the bind wait propagates the cancel.

        Given:
            A started proxy with no quorum subscribed to a namespace no
            owner holds, and a first dispatch in flight for between 1
            and 3 event-loop yields, i.e., past its first step and still
            waiting on the bind
        When:
            That dispatch is cancelled
        Then:
            It should end the dispatch with CancelledError.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=LocalDiscovery.Subscriber(_unique("cancel-sweep")),
            lazy=False,
            quorum=None,
        )
        await proxy.start()
        dispatch = asyncio.create_task(proxy.dispatch(mock_wool_task))
        for _ in range(yields):
            await asyncio.sleep(0)

        try:
            # Act
            dispatch.cancel()
            async with asyncio.timeout(5):
                await asyncio.wait({dispatch})

            # Assert
            assert dispatch.cancelled()
        finally:
            with suppress(DiscoveryNamespaceNotFound):
                await proxy.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(8))
    async def test_dispatch_should_raise_the_bind_failure_when_proxies_share_it(
        self, mock_proxy_session, mock_wool_task, yields, task_factory
    ):
        """Test two proxies sharing one failing subscription both report it.

        Given:
            A loop running tasks with the default or the eager task
            factory, and two lazy proxies with no quorum subscribed through
            LocalDiscovery to one namespace no owner holds, in one
            context so they share a subscription, the first with a
            dispatch in flight
        When:
            The second dispatches between 0 and 7 event-loop yields
            later
        Then:
            It should raise DiscoveryNamespaceNotFound from both.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-shared-fail")
            first = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            second = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), quorum=None
            )
            leading = asyncio.create_task(first.dispatch(mock_wool_task))
            for _ in range(yields):
                await asyncio.sleep(0)

            try:
                # Act
                async with asyncio.timeout(5):
                    trailing = await asyncio.gather(
                        second.dispatch(mock_wool_task), return_exceptions=True
                    )
                    await asyncio.wait({leading})

                # Assert
                assert isinstance(leading.exception(), DiscoveryNamespaceNotFound)
                assert isinstance(trailing[0], DiscoveryNamespaceNotFound)
            finally:
                leading.cancel()
                await asyncio.wait({leading})
                await second.stop()
                await first.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(8))
    async def test_dispatch_should_raise_no_workers_when_proxies_share_a_bind(
        self, mock_proxy_session, mock_wool_task, yields, task_factory
    ):
        """Test a proxy joining a healthy bind in flight does not hang.

        Given:
            A loop running tasks with the default or the eager task
            factory, and two lazy proxies with no quorum subscribed through
            LocalDiscovery to one owned, empty namespace, in one context
            so they share a subscription, the first with a dispatch in
            flight
        When:
            The second dispatches between 0 and 7 event-loop yields
            later
        Then:
            It should raise NoWorkersAvailable from both within the
            bound.
        """
        # Arrange
        with task_factory():
            namespace = _unique("first-dispatch-shared-empty")

            with LocalDiscovery(namespace):
                first = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace), quorum=None
                )
                second = WorkerProxy(
                    discovery=LocalDiscovery.Subscriber(namespace), quorum=None
                )
                leading = asyncio.create_task(first.dispatch(mock_wool_task))
                for _ in range(yields):
                    await asyncio.sleep(0)

                try:
                    # Act
                    async with asyncio.timeout(5):
                        trailing = await asyncio.gather(
                            second.dispatch(mock_wool_task), return_exceptions=True
                        )
                        await asyncio.wait({leading})

                    # Assert
                    assert isinstance(leading.exception(), NoWorkersAvailable)
                    assert isinstance(trailing[0], NoWorkersAvailable)
                finally:
                    leading.cancel()
                    await asyncio.wait({leading})
                    await second.stop()
                    await first.stop()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(1, 8))
    async def test_dispatch_should_end_when_the_proxy_stops_during_a_failing_bind(
        self, mock_proxy_session, mock_wool_task, yields
    ):
        """Test stop racing a first dispatch on a failing bind ends both.

        Given:
            A started proxy with no quorum subscribed to a namespace no
            owner holds, whose first dispatch has been in flight for
            between 1 and 7 event-loop yields
        When:
            The proxy is stopped
        Then:
            It should end the dispatch with NoWorkersAvailable or the
            failure, stop without raising anything but the failure, and
            leave no task the loop reports destroyed while pending.
        """
        # Arrange
        with _loop_errors() as reported:
            namespace = _unique("first-dispatch-stop-fail")
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), lazy=False, quorum=None
            )
            await proxy.start()
            dispatch = asyncio.create_task(proxy.dispatch(mock_wool_task))
            for _ in range(yields):
                await asyncio.sleep(0)

            # Act
            stopped = await asyncio.gather(proxy.stop(), return_exceptions=True)
            done, _ = await asyncio.wait({dispatch}, timeout=5)

            # Assert
            assert dispatch in done
            outcome = dispatch.exception()
            assert isinstance(outcome, (NoWorkersAvailable, DiscoveryNamespaceNotFound))
            assert stopped[0] is None or isinstance(
                stopped[0], DiscoveryNamespaceNotFound
            )
            del dispatch, done, outcome, stopped
        assert reported == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("yields", range(1, 8))
    async def test_dispatch_should_end_when_the_proxy_stops_during_a_healthy_bind(
        self, mock_proxy_session, mock_wool_task, yields
    ):
        """Test stop racing a first dispatch on a healthy bind ends both.

        Given:
            A started proxy with no quorum subscribed to an owned, empty
            namespace, whose first dispatch has been in flight for
            between 1 and 7 event-loop yields
        When:
            The proxy is stopped
        Then:
            It should end the dispatch with NoWorkersAvailable, stop
            without raising, and leave no task the loop reports
            destroyed while pending.
        """
        # Arrange
        namespace = _unique("first-dispatch-stop-empty")
        with LocalDiscovery(namespace), _loop_errors() as reported:
            proxy = WorkerProxy(
                discovery=LocalDiscovery.Subscriber(namespace), lazy=False, quorum=None
            )
            await proxy.start()
            dispatch = asyncio.create_task(proxy.dispatch(mock_wool_task))
            for _ in range(yields):
                await asyncio.sleep(0)

            # Act
            await proxy.stop()
            done, _ = await asyncio.wait({dispatch}, timeout=5)

            # Assert
            assert dispatch in done
            assert isinstance(dispatch.exception(), NoWorkersAvailable)
            del dispatch, done
        assert reported == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "shape",
        [
            "parked-generator",
            "parked-iterator",
            "sync-wrapper-empty",
            "deferred-wrapper-empty",
        ],
    )
    async def test_dispatch_should_raise_no_workers_when_subscriber_shape_binds_nothing(
        self, mock_proxy_session, mock_wool_task, shape
    ):
        """Test subscriber shapes that report nothing never hang a dispatch.

        Given:
            A lazy proxy with no quorum over a subscriber that parks as
            an async generator or a plain async iterator, or that wraps
            a LocalDiscovery subscriber to an owned, empty namespace with
            or without suspending first
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable within the bound.
        """
        # Arrange
        namespace = _unique("first-dispatch-shape")
        discovery = {
            "parked-generator": lambda: _GatedDiscovery((), (), asyncio.Event()),
            "parked-iterator": lambda: _SteppedDiscovery(),
            "sync-wrapper-empty": lambda: _Wrapping(namespace, suspend_first=False),
            "deferred-wrapper-empty": lambda: _Wrapping(namespace, suspend_first=True),
        }[shape]()

        with LocalDiscovery(namespace):
            proxy = WorkerProxy(discovery=discovery, quorum=None)
            try:
                # Act & assert
                with pytest.raises(NoWorkersAvailable):
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
            finally:
                await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_bind_failure_when_a_sync_wrapper_fails(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a subscriber wrapping a failing bind synchronously reports it.

        Given:
            A lazy proxy with no quorum over a subscriber of its own that
            iterates a LocalDiscovery subscriber to a namespace no owner
            holds without suspending first
        When:
            The first task is dispatched
        Then:
            It should raise DiscoveryNamespaceNotFound naming the
            namespace.
        """
        # Arrange
        namespace = _unique("first-dispatch-sync-wrap")
        proxy = WorkerProxy(
            discovery=_Wrapping(namespace, suspend_first=False), quorum=None
        )

        try:
            # Act & assert
            with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
            assert excinfo.value.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_the_failure_later_when_a_wrapper_defers_bind(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a wrapper that suspends before a failing bind never hangs.

        Given:
            A lazy proxy with no quorum over a subscriber of its own that
            suspends once and then iterates a LocalDiscovery subscriber
            to a namespace no owner holds
        When:
            The first task is dispatched, and a second after the
            subscription has failed
        Then:
            It should end the first within the bound with
            NoWorkersAvailable or the failure, and raise
            DiscoveryNamespaceNotFound from the second.
        """
        # Arrange
        namespace = _unique("first-dispatch-deferred-wrap")
        died = asyncio.Event()
        proxy = WorkerProxy(
            discovery=_Wrapping(namespace, suspend_first=True, died=died),
            quorum=None,
        )

        try:
            # Act
            async with asyncio.timeout(5):
                first = await asyncio.gather(
                    proxy.dispatch(mock_wool_task), return_exceptions=True
                )
                await died.wait()
                with pytest.raises(DiscoveryNamespaceNotFound) as excinfo:
                    async with asyncio.timeout(5):
                        await proxy.dispatch(mock_wool_task)
                second = excinfo.value

            # Assert
            assert isinstance(first[0], (NoWorkersAvailable, DiscoveryNamespaceNotFound))
            assert second.namespace == namespace
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_when_a_subscriber_retries_its_bind(
        self, mock_proxy_session, mock_wool_task
    ):
        """Test a subscriber that swallows and retries a failed bind does not hang.

        Given:
            A lazy proxy with no quorum over a subscriber of its own that
            iterates a LocalDiscovery subscriber to a namespace no owner
            holds, catching DiscoveryNamespaceNotFound and retrying
        When:
            The first task is dispatched
        Then:
            It should raise NoWorkersAvailable within the bound, the
            subscription being alive and holding no workers.
        """

        # Arrange
        class _SwallowingRetry:
            def __init__(self, namespace: str):
                self._namespace = namespace

            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                while True:
                    try:
                        async for event in LocalDiscovery.Subscriber(self._namespace):
                            yield event
                    except DiscoveryNamespaceNotFound:
                        await asyncio.sleep(0.01)

        namespace = _unique("first-dispatch-retry")
        proxy = WorkerProxy(discovery=_SwallowingRetry(namespace), quorum=None)

        try:
            # Act & assert
            with pytest.raises(NoWorkersAvailable):
                async with asyncio.timeout(5):
                    await proxy.dispatch(mock_wool_task)
        finally:
            await proxy.stop()

    @pytest.mark.asyncio
    async def test_workers_property_returns_workers_list(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test return a list of WorkerMetadata objects.

        Given:
            A WorkerProxy with discovered workers
        When:
            The workers property is accessed
        Then:
            It should return a list of WorkerMetadata objects
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50051",
            pid=1234,
            version=protocol.__version__,
        )

        # Inject worker into discovery service before starting proxy
        await mock_discovery_service.start()
        mock_discovery_service.inject_worker_added(metadata)

        proxy = WorkerProxy(discovery=mock_discovery_service, lazy=False, quorum=0)

        # Act
        async with proxy:
            # Give discovery time to process
            await asyncio.sleep(0.1)
            workers = proxy.workers

            # Assert - verify observable behavior through public API
            assert isinstance(workers, list)
            assert metadata in workers
            assert len(workers) == 1

        await mock_discovery_service.stop()

    def test_proxy_id_uniqueness_across_instances(self):
        """Test all IDs should be unique UUIDs.

        Given:
            Multiple WorkerProxy instances
        When:
            Each proxy generates an ID
        Then:
            All IDs should be unique UUIDs
        """
        # Act
        proxy_ids = [WorkerProxy("test-pool").id for _ in range(5)]

        # Assert
        assert len(set(proxy_ids)) == len(proxy_ids)

    def test___hash__(self):
        """Test return hash of the proxy ID string.

        Given:
            A WorkerProxy instance
        When:
            __hash__ is called (implicitly via hash())
        Then:
            Should return hash of the proxy ID string
        """
        # Arrange
        proxy = WorkerProxy("test-pool")

        # Act
        proxy_hash = hash(proxy)

        # Assert
        assert proxy_hash == hash(str(proxy.id))
        assert isinstance(proxy_hash, int)

    def test___eq__(self):
        """Test return True if both are WorkerProxy instances with same hash.

        Given:
            Two WorkerProxy instances
        When:
            __eq__ is called (implicitly via ==)
        Then:
            Should return True if both are WorkerProxy instances with same hash
        """
        # Arrange
        proxy1 = WorkerProxy("test-pool")
        proxy2 = WorkerProxy("test-pool")
        non_proxy = "not a proxy"

        # Act & assert
        # Same proxy should equal itself
        assert proxy1 == proxy1

        # Different proxies should not be equal (different IDs)
        assert proxy1 != proxy2

        # Proxy should not equal non-WorkerProxy objects
        assert proxy1 != non_proxy

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_with_services(self):
        """Test serialize and deserialize successfully with deserialized proxy
        in an unstarted state.

        Given:
            A started WorkerProxy with real discovery and load balancer
            services
        When:
            Cloudpickle serialization and deserialization are performed
            within context
        Then:
            It should serialize and deserialize successfully with deserialized
            proxy in an unstarted state
        """
        # Arrange - Use real objects instead of mocks for cloudpickle test
        discovery_service = LocalDiscovery("test-pool").subscriber
        proxy = WorkerProxy(
            discovery=discovery_service,
            loadbalancer=wp.RoundRobinLoadBalancer,
            lazy=False,
            quorum=0,
        )

        # Act & assert
        async with proxy:
            # Verify proxy is started before pickling
            assert proxy.started is True

            # Pickle from within the started proxy context
            pickled_data = wool.__serializer__.dumps(proxy)
            unpickled_proxy = cloudpickle.loads(pickled_data)

            # Unpickled proxy should be unstarted regardless of source state
            assert isinstance(unpickled_proxy, WorkerProxy)
            assert unpickled_proxy.started is False

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_discovery_only(self):
        """Test serialize and deserialize successfully with deserialized proxy
        in an unstarted state.

        Given:
            A non-lazy started WorkerProxy with only discovery service
        When:
            Cloudpickle serialization and deserialization are performed within
            context
        Then:
            It should serialize and deserialize successfully with deserialized
            proxy in an unstarted state
        """
        # Arrange - Use real objects instead of mocks for cloudpickle test
        discovery_service = LocalDiscovery("test-pool").subscriber
        proxy = WorkerProxy(discovery=discovery_service, lazy=False, quorum=0)

        # Act & assert
        async with proxy:
            # Verify proxy is started before pickling
            assert proxy.started is True

            # Pickle from within the started proxy context
            pickled_data = wool.__serializer__.dumps(proxy)
            unpickled_proxy = cloudpickle.loads(pickled_data)

            # Unpickled proxy should be unstarted regardless of source state
            assert isinstance(unpickled_proxy, WorkerProxy)
            assert unpickled_proxy.started is False

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_uri_preserves_id(self):
        """Test serialize and deserialize successfully with deserialized proxy
        in an unstarted state and preserved ID.

        Given:
            A non-lazy started WorkerProxy created with only a URI
        When:
            Cloudpickle serialization and deserialization are performed within
            context
        Then:
            It should serialize and deserialize successfully with deserialized
            proxy in an unstarted state and preserved ID
        """
        # Arrange
        proxy = WorkerProxy("pool-1", lazy=False, quorum=0)

        # Act & assert
        async with proxy:
            # Verify proxy is started before pickling
            assert proxy.started is True

            # Pickle from within the started proxy context
            pickled_data = wool.__serializer__.dumps(proxy)
            unpickled_proxy = cloudpickle.loads(pickled_data)

            # Unpickled proxy should be unstarted regardless of source state
            assert isinstance(unpickled_proxy, WorkerProxy)
            assert unpickled_proxy.started is False
            assert unpickled_proxy.id == proxy.id

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_preserves_proxy_id(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test pickle roundtrip preserves proxy ID.

        Given:
            A started WorkerProxy with discovery and load balancer.
        When:
            Cloudpickle serialization and deserialization are performed.
        Then:
            It should preserve the proxy ID on the restored proxy.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        discovery_service = LocalDiscovery("test-pool").subscriber
        proxy = WorkerProxy(
            discovery=discovery_service,
            loadbalancer=wp.RoundRobinLoadBalancer,
        )

        # Act
        async with proxy:
            pickled_data = wool.__serializer__.dumps(proxy)
            unpickled_proxy = cloudpickle.loads(pickled_data)

        # Assert
        assert isinstance(unpickled_proxy, WorkerProxy)
        assert unpickled_proxy.id == proxy.id
        assert unpickled_proxy.started is False
        # Verify a second roundtrip still produces a valid proxy
        repickled = cloudpickle.loads(wool.__serializer__.dumps(unpickled_proxy))
        assert repickled.id == proxy.id

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_excludes_credentials(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test pickle roundtrip does not include credentials.

        Given:
            A WorkerProxy with WorkerCredentials and a discovery stream
            carrying one secure and one insecure worker.
        When:
            The proxy is serialized, deserialized outside any
            WorkerCredentials context, and the restored proxy is
            started.
        Then:
            It should admit only the insecure worker — the restored
            admission gate is rebuilt from the restoring context's
            absent credentials, not carried in the pickle.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            secure=False,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=secure_worker),
            DiscoveryEvent("worker-added", metadata=insecure_worker),
        ]
        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(events),
            credentials=worker_credentials,
        )
        pickled_data = wool.__serializer__.dumps(proxy)

        # Act — unpickle outside any WorkerCredentials context and start
        unpickled_proxy = cloudpickle.loads(pickled_data)
        await unpickled_proxy.start()
        await asyncio.sleep(0.1)

        # Assert — credentials not carried; the restored gate admits
        # only insecure workers
        assert isinstance(unpickled_proxy, WorkerProxy)
        assert unpickled_proxy.id == proxy.id
        assert insecure_worker in unpickled_proxy.workers
        assert secure_worker not in unpickled_proxy.workers

        # Cleanup
        await unpickled_proxy.stop()

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_resolves_credentials_from_context(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test unpickled proxy resolves credentials from ContextVar.

        Given:
            An insecure WorkerProxy serialized with a discovery stream
            carrying one secure and one insecure worker.
        When:
            The payload is deserialized inside a WorkerCredentials
            context and the restored proxy is started after the
            context exits.
        Then:
            It should admit only the secure worker — the restored gate
            resolves credentials from the ContextVar at load time, not
            at start time.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )
        events = [
            DiscoveryEvent("worker-added", metadata=secure_worker),
            DiscoveryEvent("worker-added", metadata=insecure_worker),
        ]
        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(events),
            credentials=None,
        )
        pickled_data = wool.__serializer__.dumps(proxy)

        # Act — unpickle inside a WorkerCredentials context, then start
        # after the context has exited
        with credentials_scope(worker_credentials):
            restored_proxy = cloudpickle.loads(pickled_data)
        await restored_proxy.start()
        await asyncio.sleep(0.1)

        # Assert — resolved credentials from ContextVar: only secure workers
        assert secure_worker in restored_proxy.workers
        assert insecure_worker not in restored_proxy.workers

        # Cleanup
        await restored_proxy.stop()

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_should_rebuild_version_gate_on_restore(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test the restored gate uses the restoring process's version.

        Given:
            An insecure WorkerProxy serialized under local protocol
            version 1.0.0 with a discovery stream carrying a 1.0.0
            worker and a 2.5.0 worker.
        When:
            The local protocol version is re-patched to 2.0.0 before
            deserialization and the restored proxy is started.
        Then:
            It should admit only the 2.5.0 worker — the origin-side
            admissible 1.0.0 worker is rejected under the restoring
            side's major version.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        origin_major_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
        )
        next_major_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="2.5.0",
        )
        events = [
            DiscoveryEvent("worker-added", metadata=origin_major_worker),
            DiscoveryEvent("worker-added", metadata=next_major_worker),
        ]
        proxy = WorkerProxy(
            discovery=wp.ReducibleAsyncIterator(events),
            credentials=None,
        )
        pickled_data = wool.__serializer__.dumps(proxy)

        # Act — restore under a different local protocol version
        mocker.patch.object(protocol, "__version__", "2.0.0")
        restored_proxy = cloudpickle.loads(pickled_data)
        await restored_proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert next_major_worker in restored_proxy.workers
        assert origin_major_worker not in restored_proxy.workers

        # Cleanup
        await restored_proxy.stop()

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_should_regate_static_workers_on_restore(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test origin-filtered static workers are re-gated on restore.

        Given:
            An insecure WorkerProxy built with two compatible insecure
            static workers and quorum=None, serialized after the
            construction-time filter passed both into the reduce
            payload.
        When:
            The payload is deserialized inside a WorkerCredentials
            context and the restored proxy is started.
        Then:
            It should admit no workers — the carried events travel the
            discovery restore path and every one is re-checked by the
            restored sentinel's credentialed gate.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
                secure=False,
            )
            for i in range(2)
        ]
        proxy = WorkerProxy(workers=workers, credentials=None, quorum=None)
        pickled_data = wool.__serializer__.dumps(proxy)

        # Act — restore inside a credentialed context
        with credentials_scope(worker_credentials):
            restored_proxy = cloudpickle.loads(pickled_data)
        await restored_proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert restored_proxy.workers == []

        # Cleanup
        await restored_proxy.stop()

    @pytest.mark.asyncio
    async def test_cloudpickle_serialization_should_replay_static_stream_on_restore(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a consumed static event stream replays after restore.

        Given:
            A started insecure WorkerProxy built from two compatible
            static workers whose carried event stream has been fully
            consumed, serialized while started.
        When:
            The payload is deserialized in the same insecure context
            and the restored proxy is started.
        Then:
            It should admit both workers again — the carried iterator
            resets on reduction, so the restored sentinel replays the
            full static event list.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{i}:50051",
                pid=1000 + i,
                version="1.0.0",
                secure=False,
            )
            for i in range(2)
        ]
        proxy = WorkerProxy(workers=workers, credentials=None, quorum=None, lazy=False)
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 2)
        pickled_data = wool.__serializer__.dumps(proxy)
        await proxy.stop()

        # Act
        restored_proxy = cloudpickle.loads(pickled_data)
        await restored_proxy.start()
        await _drain_until(lambda: len(restored_proxy.workers) == 2)

        # Assert — the positive control for restore-side re-gating:
        # the carried stream was non-empty and replayed in full
        assert workers[0] in restored_proxy.workers
        assert workers[1] in restored_proxy.workers

        # Cleanup
        await restored_proxy.stop()

    def test_cloudpickle_serialization_with_sync_cm_loadbalancer_raises(
        self, mock_discovery_service
    ):
        """Test TypeError when pickling proxy with sync CM loadbalancer.

        Given:
            A WorkerProxy with a sync context manager instance as
            loadbalancer.
        When:
            cloudpickle serialization is attempted.
        Then:
            It should raise TypeError mentioning 'loadbalancer'.
        """

        # Arrange
        class SyncCM:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

        with pytest.warns(UserWarning):
            proxy = WorkerProxy(
                discovery=mock_discovery_service,
                loadbalancer=SyncCM(),
            )

        # Act & assert
        with pytest.raises(TypeError, match="loadbalancer"):
            wool.__serializer__.dumps(proxy)

    def test_cloudpickle_serialization_with_async_cm_loadbalancer_raises(
        self, mock_discovery_service
    ):
        """Test TypeError when pickling proxy with async CM loadbalancer.

        Given:
            A WorkerProxy with an async context manager instance as
            loadbalancer.
        When:
            cloudpickle serialization is attempted.
        Then:
            It should raise TypeError mentioning 'loadbalancer'.
        """

        # Arrange
        class AsyncCM:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

        with pytest.warns(UserWarning):
            proxy = WorkerProxy(
                discovery=mock_discovery_service,
                loadbalancer=AsyncCM(),
            )

        # Act & assert
        with pytest.raises(TypeError, match="loadbalancer"):
            wool.__serializer__.dumps(proxy)

    def test_cloudpickle_serialization_with_sync_cm_discovery_raises(self):
        """Test TypeError when pickling proxy with sync CM discovery.

        Given:
            A WorkerProxy with a sync context manager instance as
            discovery.
        When:
            cloudpickle serialization is attempted.
        Then:
            It should raise TypeError mentioning 'discovery', since a
            context manager cannot ride the reduction into a worker.
        """

        # Arrange
        class SyncCM:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def __aiter__(self):
                return wp.ReducibleAsyncIterator([]).__aiter__()

        proxy = WorkerProxy(discovery=SyncCM())

        # Act & assert
        with pytest.raises(TypeError, match="discovery"):
            wool.__serializer__.dumps(proxy)

    def test_cloudpickle_serialization_with_async_cm_discovery_raises(self):
        """Test TypeError when pickling proxy with async CM discovery.

        Given:
            A WorkerProxy with an async context manager instance as
            discovery.
        When:
            cloudpickle serialization is attempted.
        Then:
            It should raise TypeError mentioning 'discovery', since a
            context manager cannot ride the reduction into a worker.
        """

        # Arrange
        class AsyncCM:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            def __aiter__(self):
                return wp.ReducibleAsyncIterator([]).__aiter__()

        proxy = WorkerProxy(discovery=AsyncCM())

        # Act & assert
        with pytest.raises(TypeError, match="discovery"):
            wool.__serializer__.dumps(proxy)

    def test___wool_reduce___should_round_trip_a_pool_uri_proxy(self):
        """Test a pool-URI proxy survives reduction through its subscriber.

        Given:
            A proxy built from a pool URI, whose discovery is a filtered
            borrower of that namespace.
        When:
            It is serialized with wool's pickler and restored.
        Then:
            It should restore as an unstarted proxy keeping its id.
        """
        # Arrange
        proxy = WorkerProxy(_unique("pool"))

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy.id
        assert restored.started is False

    def test___wool_reduce___should_round_trip_a_borrowed_subscriber_proxy(self):
        """Test a proxy holding a bare borrower survives reduction.

        Given:
            A proxy whose discovery is a LocalDiscovery borrower handed
            out without the instance being entered.
        When:
            It is serialized with wool's pickler and restored.
        Then:
            It should restore as an unstarted proxy keeping its id.
        """
        # Arrange
        proxy = WorkerProxy(discovery=LocalDiscovery(_unique("pool")).subscriber)

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy.id
        assert restored.started is False

    def test___wool_reduce___should_round_trip_a_static_workers_proxy(self):
        """Test a static-workers proxy survives reduction.

        Given:
            A proxy built from a static worker list, whose discovery is
            the reducible iterator that replays it.
        When:
            It is serialized with wool's pickler and restored.
        Then:
            It should restore as an unstarted proxy keeping its id.
        """
        # Arrange
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        proxy = WorkerProxy(workers=[metadata], quorum=0)

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy.id
        assert restored.started is False

    @given(
        quorum=st.integers(min_value=1, max_value=3),
        quorum_timeout=st.one_of(
            st.none(), st.floats(min_value=0.1, max_value=60, allow_nan=False)
        ),
        lease=st.one_of(st.none(), st.integers(min_value=3, max_value=10)),
        lazy=st.booleans(),
    )
    @settings(max_examples=25)
    def test___wool_reduce___should_preserve_its_settings_across_the_domain(
        self, quorum, quorum_timeout, lease, lazy
    ):
        """Test reduction carries the proxy's settings, not just its identity.

        Given:
            A static-workers proxy over three compatible workers, built
            with any quorum its worker count and lease can satisfy, any
            quorum timeout, and either laziness.
        When:
            It is serialized with wool's pickler and restored.
        Then:
            It should restore unstarted, keeping its id, quorum, quorum
            timeout and laziness.
        """
        # Arrange — the lease has no public accessor, so it is varied
        # and left unasserted. The quorum domain excludes falsy values,
        # whose restored settings differ by design (see
        # `_restore_proxy`).
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"127.0.0.1:{50100 + offset}",
                pid=9000 + offset,
                version=protocol.__version__,
            )
            for offset in range(3)
        ]
        proxy = WorkerProxy(
            workers=workers,
            quorum=quorum,
            quorum_timeout=quorum_timeout,
            lease=lease,
            lazy=lazy,
        )

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy.id
        assert restored.started is False
        assert restored.quorum == proxy.quorum
        assert restored.quorum_timeout == proxy.quorum_timeout
        assert restored.lazy == proxy.lazy

    def test___wool_reduce___should_succeed_when_admission_hook_unpicklable(self):
        """Test a proxy whose admission hook cannot be pickled still serializes.

        Given:
            A static-workers WorkerProxy whose on_admission hook closes
            over an unpicklable lock
        When:
            It is serialized with wool's pickler and restored
        Then:
            It should restore as an unstarted proxy keeping its id
        """
        # Arrange
        lock = threading.Lock()

        def hook(admitted):
            with lock:
                pass

        proxy = WorkerProxy(workers=[_admission_worker(0)], quorum=0, on_admission=hook)

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))

        # Assert
        assert isinstance(restored, WorkerProxy)
        assert restored.id == proxy.id
        assert restored.started is False

    @pytest.mark.asyncio
    async def test___wool_reduce___should_drop_the_admission_hook(
        self, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test a proxy's admission hook is not carried across serialization.

        Given:
            A static-workers WorkerProxy built with an on_admission hook
            that pickles by reference, so a carried copy would record
            its calls where the test observes them
        When:
            It is serialized with wool's pickler, restored, started, and
            dispatched to
        Then:
            It should serialize without raising and the restored proxy
            should dispatch to its worker without ever calling the hook
        """
        # Arrange
        worker = _admission_worker(0)
        sent: list[str] = []
        _ADMISSION_HOOK_CALLS.clear()
        _patch_connections(
            mocker, {worker.address: _recording_connection(mocker, "A", sent)}
        )
        proxy = WorkerProxy(
            workers=[worker],
            loadbalancer=_PinnedBalancer(worker.uid),
            lazy=False,
            on_admission=_recording_admission_hook,
        )

        # Act
        restored = cloudpickle.loads(wool.__serializer__.dumps(proxy))
        async with asyncio.timeout(5):
            await restored.start()
            stream = await restored.dispatch(mock_wool_task)
            results = [result async for result in stream]
        await restored.stop()

        # Assert
        assert results == ["A"]
        assert sent == ["A"]
        assert _ADMISSION_HOOK_CALLS == []

    def test___wool_reduce___should_raise_when_the_subscriber_is_unpicklable(self):
        """Test an unpicklable subscriber fails the proxy's reduction.

        Given:
            A proxy whose discovery is a subscriber carrying unpicklable
            state and defining no __reduce__ of its own.
        When:
            Serialization with wool's pickler is attempted.
        Then:
            It should raise TypeError.
        """

        # Arrange
        class UnpicklableSubscriber:
            def __init__(self):
                self._lock = threading.Lock()

            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

        proxy = WorkerProxy(discovery=UnpicklableSubscriber())

        # Act & assert
        with pytest.raises(TypeError):
            wool.__serializer__.dumps(proxy)

    def test___wool_reduce___should_raise_when_the_subscriber_is_a_context_manager(
        self,
    ):
        """Test a context-manager subscriber fails the proxy's reduction.

        Given:
            A proxy whose discovery is a picklable subscriber that is
            also an async context manager.
        When:
            Serialization with wool's pickler is attempted.
        Then:
            It should raise TypeError whose message names ``'discovery'``
            and mentions no callable form.
        """

        # Arrange
        class ContextManagerSubscriber:
            def __aiter__(self):
                return wp.ReducibleAsyncIterator([])

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return None

        proxy = WorkerProxy(discovery=ContextManagerSubscriber())

        # Act
        with pytest.raises(TypeError) as excinfo:
            wool.__serializer__.dumps(proxy)

        # Assert
        message = str(excinfo.value)
        assert "'discovery'" in message
        assert "callable" not in message

    def test___reduce_ex___with_vanilla_pickle_and_copy(self, mock_discovery_service):
        """Test the guard fires for vanilla pickle, cloudpickle, and copy paths.

        Given:
            A WorkerProxy instance.
        When:
            pickle.dumps, cloudpickle.dumps, copy.copy, and copy.deepcopy
            are called on it directly.
        Then:
            Each should raise TypeError pointing at Wool's runtime as the
            supported serialization path.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=wp.RoundRobinLoadBalancer,
        )
        match = "WorkerProxy cannot be pickled"

        # Act & assert
        with pytest.raises(TypeError, match=match):
            pickle.dumps(proxy)
        with pytest.raises(TypeError, match=match):
            cloudpickle.dumps(proxy)
        with pytest.raises(TypeError, match=match):
            copy.copy(proxy)
        with pytest.raises(TypeError, match=match):
            copy.deepcopy(proxy)

    @pytest.mark.asyncio
    async def test_explicit_credentials_parameter_overrides_contextvar(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test explicit credentials parameter overrides ContextVar.

        Given:
            A WorkerCredentials context is active with mTLS credentials
            and a non-lazy WorkerProxy with a mix of secure and insecure
            static workers.
        When:
            WorkerProxy is created with explicit None credentials.
        Then:
            The proxy should use the explicitly passed None,
            discovering only insecure workers instead of secure ones.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        # Act — ContextVar has mTLS creds, but we pass None explicitly
        with credentials_scope(worker_credentials):
            proxy = WorkerProxy(
                workers=[secure_worker, insecure_worker],
                credentials=None,
                lazy=False,
            )

        await proxy.start()
        await asyncio.sleep(0.05)

        # Assert — explicit None wins: only insecure workers discovered
        assert insecure_worker in proxy.workers
        assert secure_worker not in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_credentials_default_resolves_from_contextvar(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test default credentials resolves from ContextVar.

        Given:
            A WorkerCredentials context is active and a non-lazy
            WorkerProxy with a mix of secure and insecure static
            workers.
        When:
            WorkerProxy is created without explicit credentials.
        Then:
            The proxy should resolve credentials from the ContextVar,
            discovering only secure workers.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        # Act
        with credentials_scope(worker_credentials):
            proxy = WorkerProxy(
                workers=[secure_worker, insecure_worker],
                lazy=False,
            )

        await proxy.start()
        await asyncio.sleep(0.05)

        # Assert — resolved from ContextVar: only secure workers
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_admit_only_secure_workers_when_provider_supplied(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test a credential provider engages the secure discovery filter.

        Given:
            A non-lazy WorkerProxy constructed with a credential provider
            and a mix of secure and insecure static workers.
        When:
            The proxy starts.
        Then:
            Only the secure worker should be admitted, exactly as for a
            bare WorkerCredentials.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        # No ``peers``: this test's subject is the security arm, and a
        # configured policy would additionally gate these workers on the
        # identity they do not advertise.
        provider = WorkerCredentialsProvider(lambda: worker_credentials)
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        # Act
        proxy = WorkerProxy(
            workers=[secure_worker, insecure_worker],
            credentials=provider,
            lazy=False,
        )
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Assert
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_admit_only_secure_workers_when_provider_from_context(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test a provider bound in the credential context is resolved.

        Given:
            A credential provider is active in the credential context and a
            non-lazy WorkerProxy with secure and insecure static workers is
            created without explicit credentials.
        When:
            The proxy starts.
        Then:
            It should admit only the secure worker — the gate was built
            from the provider the constructor read out of the context.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(lambda: worker_credentials)
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        # Act
        with credentials_scope(provider):
            proxy = WorkerProxy(
                workers=[secure_worker, insecure_worker],
                lazy=False,
            )
        await proxy.start()
        await _drain_until(lambda: len(proxy.workers) == 1)

        # Assert
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_pass_provider_to_connection_when_worker_added(
        self, worker_credentials, mocker: MockerFixture
    ):
        """Test start forwards the proxy's provider to new connections.

        Given:
            A non-lazy WorkerProxy constructed with a credential provider
            and a discovery stream yielding a worker-added event.
        When:
            The proxy is started and processes the event.
        Then:
            It should create the WorkerConnection with that same provider,
            so the connection resolves rotated material per dispatch.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(lambda: worker_credentials)
        channel_opts = ChannelOptions(keepalive_time_ms=60000)
        metadata = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
            options=channel_opts,
        )
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        events = [DiscoveryEvent("worker-added", metadata=metadata)]
        discovery = wp.ReducibleAsyncIterator(events)
        proxy = WorkerProxy(discovery=discovery, credentials=provider, lazy=False)

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        mock_conn_cls.assert_called_once_with(
            metadata.address,
            credentials=provider,
            options=channel_opts,
            peer=None,
        )

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_credentials_none_without_contextvar(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test credentials resolve to None when no context is set.

        Given:
            No WorkerCredentials context is active and a non-lazy
            WorkerProxy with a mix of secure and insecure static
            workers.
        When:
            WorkerProxy is created without explicit credentials.
        Then:
            The proxy should have None credentials, discovering only
            insecure workers.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        # Act
        proxy = WorkerProxy(
            workers=[secure_worker, insecure_worker],
            lazy=False,
        )

        await proxy.start()
        await asyncio.sleep(0.05)

        # Assert — no credentials: only insecure workers
        assert insecure_worker in proxy.workers
        assert secure_worker not in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_invalid_loadbalancer_type_raises_error(
        self, mocker: MockerFixture
    ):
        """Test raise TypeError.

        Given:
            A non-lazy WorkerProxy with a loadbalancer that doesn't
            implement LoadBalancerLike
        When:
            Start() is called
        Then:
            It should raise TypeError
        """

        # Arrange
        class NotALoadBalancer:
            pass

        invalid_loadbalancer = NotALoadBalancer()

        proxy = WorkerProxy(
            pool_uri="test-pool",
            loadbalancer=lambda: invalid_loadbalancer,
            lazy=False,
        )

        # Act & assert
        with pytest.raises(TypeError):
            await proxy.start()

    @pytest.mark.asyncio
    async def test_security_filter_with_credentials(
        self, mock_proxy_session, worker_credentials, mocker: MockerFixture
    ):
        """Test only secure workers are discovered with credentials.

        Given:
            A non-lazy WorkerProxy instantiated with credentials and a
            mix of secure and insecure static workers.
        When:
            The proxy is started and discovery events are processed.
        Then:
            Only secure workers appear in the workers list.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        secure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.100:50051",
            pid=1001,
            version="1.0.0",
            secure=True,
        )
        insecure_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.101:50052",
            pid=1002,
            version="1.0.0",
            secure=False,
        )

        proxy = WorkerProxy(
            workers=[secure_worker, insecure_worker],
            credentials=worker_credentials,
            lazy=False,
        )

        # Act
        await proxy.start()
        await asyncio.sleep(0.1)

        # Assert
        assert secure_worker in proxy.workers
        assert insecure_worker not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_admit_only_tag_matching_workers_when_pool_uri(
        self, mock_proxy_session, mocker: MockerFixture
    ):
        """Test a pool-URI proxy admits workers by tag intersection alone.

        Given:
            A proxy built from a pool URI plus an extra tag, whose real
            afilter-wrapped subscription surfaces three compatible
            workers in order — one tagged with neither of its tags, one
            tagged with the pool URI, and one tagged with the extra tag.
        When:
            The proxy is started and the events are drained.
        Then:
            It should admit exactly the two whose tags intersect its own.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")

        def _worker(port, tag):
            return WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"127.0.0.1:{port}",
                pid=port,
                version="1.0.0",
                secure=False,
                tags=frozenset([tag]),
            )

        # Ordered so the two admissible workers come last: the
        # subscription yields in order, so admitting the last one proves
        # the filter already dropped the unrelated worker.
        unrelated = _worker(50051, "other")
        by_pool_uri = _worker(50052, "pool-1")
        by_extra_tag = _worker(50053, "extra-tag")

        class _Inner:
            def __aiter__(self):
                async def gen():
                    for worker in (unrelated, by_pool_uri, by_extra_tag):
                        yield DiscoveryEvent("worker-added", metadata=worker)
                    await asyncio.Event().wait()

                return gen()

        mocker.patch.object(wp.LocalDiscovery, "Subscriber", return_value=_Inner())
        proxy = WorkerProxy(
            "pool-1", "extra-tag", credentials=None, quorum=None, lazy=False
        )

        try:
            # Act
            await proxy.start()
            await _drain_until(
                lambda: by_extra_tag.uid in {w.uid for w in proxy.workers}
            )

            # Assert
            assert {w.uid for w in proxy.workers} == {
                by_pool_uri.uid,
                by_extra_tag.uid,
            }
        finally:
            # Cleanup
            await proxy.stop()

    @given(num_proxies=st.integers(min_value=2, max_value=20))
    @settings(
        max_examples=100, suppress_health_check=[HealthCheck.function_scoped_fixture]
    )
    def test_property_proxy_id_uniqueness(self, num_proxies):
        """Test each proxy ID should be unique.

        Given:
            Multiple WorkerProxy instances
        When:
            They are created
        Then:
            Each proxy ID should be unique
        """
        # Arrange & Act
        proxies = [WorkerProxy("test-pool") for _ in range(num_proxies)]
        proxy_ids = [proxy.id for proxy in proxies]

        # Assert
        assert len(set(proxy_ids)) == len(proxy_ids), "All proxy IDs must be unique"

    @given(num_proxies=st.integers(min_value=1, max_value=10))
    @settings(
        max_examples=100, suppress_health_check=[HealthCheck.function_scoped_fixture]
    )
    def test_property_proxy_hash_consistency(self, num_proxies):
        """Test hash should equal hash of string representation of ID.

        Given:
            WorkerProxy instances
        When:
            Hash is computed
        Then:
            Hash should equal hash of string representation of ID
        """
        # Arrange & Act
        proxies = [WorkerProxy("test-pool") for _ in range(num_proxies)]

        # Assert
        for proxy in proxies:
            assert hash(proxy) == hash(str(proxy.id))

    @given(num_proxies=st.integers(min_value=1, max_value=10))
    @settings(
        max_examples=100, suppress_health_check=[HealthCheck.function_scoped_fixture]
    )
    def test_property_proxy_equality_reflexive(self, num_proxies):
        """Test always be equal.

        Given:
            WorkerProxy instances
        When:
            Comparing a proxy to itself
        Then:
            It should always be equal
        """
        # Arrange & Act
        proxies = [WorkerProxy("test-pool") for _ in range(num_proxies)]

        # Assert
        for proxy in proxies:
            assert proxy == proxy, "Proxy should equal itself (reflexive property)"

    @given(
        pool_uri=st.text(
            min_size=1, max_size=50, alphabet=st.characters(blacklist_characters="\x00")
        )
    )
    @settings(
        max_examples=100, suppress_health_check=[HealthCheck.function_scoped_fixture]
    )
    def test_property_proxy_accepts_any_valid_pool_uri(self, pool_uri):
        """Test succeed without error.

        Given:
            A non-empty string
        When:
            Creating a WorkerProxy with it
        Then:
            It should succeed without error
        """
        # Arrange, act, & assert
        proxy = WorkerProxy(pool_uri)
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started

    @given(worker_count=st.integers(min_value=1, max_value=10))
    @settings(
        max_examples=100, suppress_health_check=[HealthCheck.function_scoped_fixture]
    )
    def test_property_static_workers_list_creates_proxy(self, worker_count):
        """Test succeed and create a valid proxy.

        Given:
            A list of WorkerMetadata objects
        When:
            Creating a WorkerProxy with workers parameter
        Then:
            It should succeed and create a valid proxy
        """
        # Arrange
        workers = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"192.168.1.{100 + i}:{50051 + i}",
                pid=1000 + i,
                version="1.0.0",
            )
            for i in range(worker_count)
        ]

        # Act
        proxy = WorkerProxy(workers=workers, quorum=None)

        # Assert
        assert isinstance(proxy, WorkerProxy)
        assert not proxy.started


# ============================================================================
# ReducibleAsyncIterator Tests
# ============================================================================


class TestReducibleAsyncIterator:
    """Tests for ReducibleAsyncIterator pickling support."""

    @pytest.mark.asyncio
    async def test_pickle_round_trip(self):
        """Test pickle round-trip preserves items.

        Given:
            A ReducibleAsyncIterator with items.
        When:
            It is pickled and unpickled.
        Then:
            The unpickled iterator yields the same items in order.
        """
        # Arrange
        items = [1, 2, 3, "hello", None]
        iterator = wp.ReducibleAsyncIterator(items)

        # Act
        pickled = cloudpickle.dumps(iterator)
        unpickled = cloudpickle.loads(pickled)
        results = [item async for item in unpickled]

        # Assert
        assert results == items


_DISPATCH_OUTCOMES = ("success", "transient", "non_transient")


async def _make_proxy_with_workers(
    *,
    connections: list,
    loadbalancer,
    mocker: MockerFixture,
    discovery=None,
    metadata_list=None,
    factory=WorkerProxy,
) -> tuple[WorkerProxy, list[WorkerMetadata]]:
    """Build and start a WorkerProxy seeded via the public discovery flow.

    Patches `WorkerConnection` so the sentinel creates the given mock
    connections, constructs a proxy with a `ReducibleAsyncIterator`
    discovery stream through ``factory`` (pass the ``proxy_factory``
    fixture to leave the stop to teardown), starts it, and waits until
    all workers are visible on ``proxy.workers``.

    A custom ``discovery`` stream (e.g., `_GatedDiscovery`) and matching
    ``metadata_list`` may be supplied; the drain then waits only for the
    ``metadata_list`` workers, and ``connections`` must cover every
    event the stream will ever emit.

    :returns:
        ``(proxy, metadata_list)`` where the metadata matches the
        connections in order.
    """
    if metadata_list is None:
        metadata_list = [
            WorkerMetadata(
                uid=uuid.uuid4(),
                address=f"127.0.0.1:{50100 + i}",
                pid=9000 + i,
                version=protocol.__version__,
            )
            for i in range(len(connections))
        ]
    mocker.patch.object(wp, "WorkerConnection", side_effect=connections)
    if discovery is None:
        discovery = wp.ReducibleAsyncIterator(
            [DiscoveryEvent("worker-added", metadata=m) for m in metadata_list]
        )
    proxy = factory(
        discovery=discovery,
        loadbalancer=loadbalancer,
        lazy=False,
    )
    await proxy.start()
    await _drain_until(lambda: len(proxy.workers) == len(metadata_list))
    return proxy, metadata_list


def _make_success_connection(mocker: MockerFixture, spy_stream: list):
    """Build a mock connection whose dispatch yields a tracked stream."""
    connection = mocker.MagicMock(spec=WorkerConnection)

    async def _fake_dispatch(task, *, timeout=None):
        async def _gen():
            yield "ok"

        gen = _gen()
        spy_stream.append(gen)
        return gen

    connection.dispatch = _fake_dispatch
    return connection


def _make_outcome_connection(outcome, marker, mocker: MockerFixture):
    """Build a mock connection whose dispatch resolves to a drawn outcome.

    A ``"success"`` connection returns a stream yielding ``marker``; a
    ``"transient"`` connection raises `TransientRpcError`; any other
    outcome raises a non-transient `RpcError`.
    """
    connection = mocker.MagicMock(spec=WorkerConnection)
    if outcome == "success":

        async def _dispatch(task, *, timeout=None, _marker=marker):
            async def _stream():
                yield _marker

            return _stream()

        connection.dispatch = _dispatch
    elif outcome == "transient":
        connection.dispatch = mocker.AsyncMock(side_effect=TransientRpcError())
    else:
        connection.dispatch = mocker.AsyncMock(side_effect=RpcError())
    return connection


def _handshake_warnings(caplog, uid):
    """Return the captured handshake-warning records mentioning ``uid``."""
    return [
        record
        for record in caplog.records
        if "handshake" in record.getMessage().lower() and str(uid) in record.getMessage()
    ]


class _GatedDiscovery:
    """Discovery stream yielding initial events, then gated deferred events.

    Yields ``initial`` immediately, waits for ``gate`` to be set, then
    yields ``deferred`` — landing a discovery event deterministically in
    the middle of an in-flight dispatch.
    """

    def __init__(self, initial, deferred, gate):
        self._initial = list(initial)
        self._deferred = list(deferred)
        self._gate = gate

    def __aiter__(self):
        return self._events()

    async def _events(self):
        for event in self._initial:
            yield event
        await self._gate.wait()
        for event in self._deferred:
            yield event


#: Admission outcomes for the identity arm, as ``(peers, advertised)``.
#: A configured policy admits only an advertised name it accepts, whatever
#: the policy's shape; an unconfigured one ignores advertisements entirely.
_IDENTITY_ADMITTED = [
    pytest.param(None, None, id="unconfigured-admits-unnamed"),
    pytest.param(None, "alpha.svc", id="unconfigured-admits-named"),
    pytest.param("alpha.svc", "alpha.svc", id="single-admits-match"),
    pytest.param(["alpha.svc", "beta.svc"], "beta.svc", id="several-admits-match"),
    pytest.param(
        lambda name: name.endswith(".wool.test"),
        "alpha.wool.test",
        id="predicate-admits-match",
    ),
]

_IDENTITY_REJECTED = [
    pytest.param("alpha.svc", "beta.svc", id="single-rejects-mismatch"),
    pytest.param("alpha.svc", None, id="single-rejects-unnamed"),
    pytest.param(["alpha.svc", "beta.svc"], "gamma.svc", id="several-rejects-mismatch"),
    pytest.param(["alpha.svc", "beta.svc"], None, id="several-rejects-unnamed"),
    pytest.param(
        lambda name: name.endswith(".wool.test"),
        None,
        id="predicate-rejects-unnamed",
    ),
]


def _identified(identity, *, secure=True):
    """Build worker metadata advertising ``identity``."""
    return WorkerMetadata(
        uid=uuid.uuid4(),
        address="192.168.1.100:50051",
        pid=1001,
        version="1.0.0",
        secure=secure,
        identity=identity,
    )


class TestWorkerProxyIdentityAdmission:
    """Tests for the identity arm of the sentinel admission gate.

    Driven entirely through the public surface: a proxy over a static
    worker list gates eagerly at construction, so an admitted worker
    appears in ``proxy.workers`` and a rejected one leaves the quorum
    unsatisfiable, which `WorkerProxy` reports as a ValueError.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("peers", "advertised"), _IDENTITY_ADMITTED)
    async def test_start_should_admit_worker_when_advertised_identity_accepted(
        self, mock_proxy_session, worker_credentials, mocker, peers, advertised
    ):
        """Test a worker whose advertised identity is accepted is admitted.

        Given:
            A provider whose peers policy is unconfigured, names one
            peer, names several, or is a predicate, and a worker
            advertising a name that policy accepts.
        When:
            The proxy starts.
        Then:
            It should admit the worker.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(lambda: worker_credentials, peers=peers)
        worker = _identified(advertised)

        # Act
        proxy = WorkerProxy(workers=[worker], credentials=provider, lazy=False)
        await proxy.start()
        await _drain_until(lambda: worker in proxy.workers)

        # Assert
        assert worker in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.parametrize(("peers", "advertised"), _IDENTITY_REJECTED)
    def test___init___should_raise_when_no_worker_survives_identity_filtering(
        self, worker_credentials, mocker, peers, advertised
    ):
        """Test a worker the peers policy rejects is gated out at construction.

        Given:
            A provider naming one peer, several, or a predicate, and a
            single worker advertising a name that policy does not
            accept — or advertising nothing at all.
        When:
            A proxy is constructed over that worker alone.
        Then:
            It should raise ValueError, since the quorum can never be
            satisfied by a worker the gate refuses.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(lambda: worker_credentials, peers=peers)
        worker = _identified(advertised)

        # Act & assert — the same metadata is admitted under an
        # unconfigured policy above, which is what isolates this to the
        # identity arm rather than the security or version one.
        with pytest.raises(
            ValueError,
            match=r"0 of 1 after security, version, and identity filtering",
        ):
            WorkerProxy(workers=[worker], credentials=provider, lazy=False)

    @pytest.mark.asyncio
    async def test_start_should_admit_named_worker_when_provider_omits_peer_gate(
        self, mock_proxy_session, mocker, worker_credentials
    ):
        """Test a provider with no peers policy ignores advertisements.

        Given:
            A provider configuring no peers policy, which leaves
            advertisements ungated.
        When:
            The proxy starts over a worker advertising an identity.
        Then:
            It should admit the worker, since no policy is available to
            judge the advertisement against.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = worker_credentials.as_provider()
        worker = _identified("alpha.svc")

        # Act
        proxy = WorkerProxy(workers=[worker], credentials=provider, lazy=False)
        await proxy.start()
        await _drain_until(lambda: worker in proxy.workers)

        # Assert
        assert worker in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_pin_the_advertised_identity_when_gated(
        self, worker_credentials, mocker: MockerFixture
    ):
        """Test the name the gate accepted is the name the connection proves.

        Given:
            A proxy whose peers policy accepts several names, over a
            discovery stream announcing a worker advertising one of
            them.
        When:
            The proxy starts and builds that worker's connection.
        Then:
            It should pin the advertised name, which is the only one
            the handshake can verify for this worker.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(
            lambda: worker_credentials, peers=["alpha.svc", "beta.svc"]
        )
        metadata = _identified("beta.svc")
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        discovery = wp.ReducibleAsyncIterator(
            [DiscoveryEvent("worker-added", metadata=metadata)]
        )
        proxy = WorkerProxy(discovery=discovery, credentials=provider, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: mock_conn_cls.call_args is not None)

        # Assert
        assert mock_conn_cls.call_args.kwargs["peer"] == "beta.svc"

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_pin_no_peer_when_the_policy_is_unconfigured(
        self, worker_credentials, mocker: MockerFixture
    ):
        """Test an advertisement cannot redirect an ungated client.

        Given:
            A proxy whose credentials configure no peers policy, over a
            worker advertising a name.
        When:
            The proxy starts and builds that worker's connection.
        Then:
            It should pin no peer at all, leaving verification to the
            dialed address. With no policy nothing vetted the
            advertisement, so a worker's self-declared identity can
            never become the name it is checked against.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(lambda: worker_credentials)
        metadata = _identified("beta.svc")
        mock_conn_cls = mocker.patch.object(
            wp, "WorkerConnection", return_value=mocker.MagicMock()
        )
        discovery = wp.ReducibleAsyncIterator(
            [DiscoveryEvent("worker-added", metadata=metadata)]
        )
        proxy = WorkerProxy(discovery=discovery, credentials=provider, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: mock_conn_cls.call_args is not None)

        # Assert
        assert mock_conn_cls.call_args.kwargs["peer"] is None

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_reject_an_unaccepted_worker_from_the_stream(
        self, worker_credentials, mocker: MockerFixture, caplog
    ):
        """Test the gate refuses on the discovery path, naming the policy.

        Given:
            A running proxy whose peers policy names two peers, and a
            discovery stream announcing a worker advertising a third.
        When:
            The proxy processes the event with debug logging captured.
        Then:
            It should hold no workers and log a rejection enumerating
            the accepted peers, so an operator reading an empty pool
            learns which names were expected rather than only that
            identity was the arm that refused.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(
            lambda: worker_credentials, peers=["alpha.svc", "beta.svc"]
        )
        metadata = _identified("gamma.svc")
        discovery = wp.ReducibleAsyncIterator(
            [DiscoveryEvent("worker-added", metadata=metadata)]
        )
        # A falsy quorum: this proxy is expected to admit nobody, so
        # waiting for one would block on a quorum that never arrives.
        proxy = WorkerProxy(
            discovery=discovery, credentials=provider, lazy=False, quorum=0
        )

        # Act
        with caplog.at_level(logging.DEBUG, logger="wool.runtime.worker.proxy"):
            await proxy.start()
            await _drain_until(lambda: "gamma.svc" in caplog.text)

        # Assert
        assert metadata not in proxy.workers
        assert "alpha.svc, beta.svc" in caplog.text
        assert "gamma.svc" in caplog.text

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_should_evict_a_worker_that_readvertises_an_unaccepted_name(
        self, worker_credentials, mocker: MockerFixture
    ):
        """Test the identity arm reconciles membership in both directions.

        Given:
            A running proxy holding a worker admitted under its peers
            policy.
        When:
            That worker re-announces itself advertising a name the
            policy does not accept.
        Then:
            It should be evicted, since admission and eviction are one
            authority and a worker crossing the boundary either way is
            reconciled to current eligibility.
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        provider = WorkerCredentialsProvider(
            lambda: worker_credentials, peers=["alpha.svc", "beta.svc"]
        )
        mocker.patch.object(wp, "WorkerConnection", return_value=mocker.MagicMock())
        uid = uuid.uuid4()
        admitted = replace(_identified("alpha.svc"), uid=uid)
        readvertised = replace(admitted, identity="gamma.svc")
        events = asyncio.Queue()
        events.put_nowait(DiscoveryEvent("worker-added", metadata=admitted))

        class Subscriber:
            async def __aiter__(self):
                while (event := await events.get()) is not None:
                    yield event

        proxy = WorkerProxy(discovery=Subscriber(), credentials=provider, lazy=False)

        # Act
        await proxy.start()
        await _drain_until(lambda: admitted in proxy.workers)
        events.put_nowait(DiscoveryEvent("worker-updated", metadata=readvertised))
        await _drain_until(lambda: admitted not in proxy.workers)

        # Assert
        assert admitted not in proxy.workers

        # Cleanup
        events.put_nowait(None)
        await proxy.stop()


class TestWorkerProxyDispatchRetryEviction:
    """Tests for the proxy-owned dispatch-retry-evict loop.

    Each test drives the public `dispatch()` API against a delegating
    balancer, seeding the worker pool through the public discovery flow.
    The proxy owns the dispatch loop — it calls `WorkerConnection.dispatch`
    on each candidate, evicts workers on non-transient errors, reports
    outcomes back to the balancer, and surfaces `NoWorkersAvailable` when
    candidates are exhausted. The tests verify each branch of that loop.
    """

    @pytest.mark.asyncio
    async def test_dispatch_forwards_task_to_delegate(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the proxy forwards the routed task to the balancer.

        Given:
            A delegating balancer with one worker that records the task
            its ``delegate`` receives
        When:
            dispatch() is called with a task
        Then:
            The balancer's ``delegate`` should receive the same task
            object the caller passed to dispatch()
        """
        # Arrange
        routed_tasks: list = []
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        proxy, _ = await _make_proxy_with_workers(
            connections=[success_connection],
            loadbalancer=make_delegating_balancer(
                on_task=lambda task: routed_tasks.append(task)
            ),
            mocker=mocker,
        )

        # Act
        result_stream = await proxy.dispatch(mock_wool_task)
        results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        assert routed_tasks == [mock_wool_task]
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_transient_error(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test transient errors skip to the next candidate without eviction.

        Given:
            A delegating balancer with two workers; the first worker's
            connection raises ``TransientRpcError``, the second succeeds
        When:
            dispatch() is called
        Then:
            The proxy yields the first candidate, observes the transient
            error, calls athrow to get the next candidate, dispatches
            successfully, and the first worker is NOT evicted from the
            context.
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(side_effect=TransientRpcError())
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        result_stream = await proxy.dispatch(mock_wool_task)
        results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        # Transient errors do NOT evict workers.
        assert metadata_list[0] in proxy.workers
        assert metadata_list[1] in proxy.workers
        # The success stream was handed off (exactly one created).
        assert len(success_streams) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_non_transient_error(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test non-transient errors evict the worker before retry.

        Given:
            A delegating balancer with two workers; the first worker's
            connection raises a non-transient ``RpcError``, the second
            succeeds
        When:
            dispatch() is called
        Then:
            The first worker is removed from ``proxy.workers`` before
            the balancer is notified via athrow, and the proxy
            eventually dispatches to the second worker.
        """
        # Arrange
        observed_workers_during_athrow: list[list[WorkerMetadata]] = []
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(side_effect=RpcError())
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(
                on_throw=lambda exception, context: (
                    observed_workers_during_athrow.append(
                        [m for m, _ in context.workers.values()]
                    )
                )
            ),
            mocker=mocker,
        )

        # Act
        result_stream = await proxy.dispatch(mock_wool_task)
        results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        # Non-transient error evicted the failing worker.
        assert metadata_list[0] not in proxy.workers
        assert metadata_list[1] in proxy.workers
        # The balancer observed the post-eviction context when reacting
        # to athrow — only the healthy worker remained visible.
        assert len(observed_workers_during_athrow) == 1
        assert observed_workers_during_athrow[0] == [metadata_list[1]]
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_skip_worker_without_eviction_when_handshake_fails(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test handshake failures skip to the next candidate without eviction.

        Given:
            A delegating balancer with two workers; the first worker's
            connection raises ``HandshakeError``, the second succeeds
        When:
            dispatch() is called
        Then:
            The proxy skips the first worker without evicting it,
            dispatches to the second, and logs a warning carrying the
            rejected worker's uid and address.
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(
            side_effect=HandshakeError(details="certificate verify failed")
        )
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            result_stream = await proxy.dispatch(mock_wool_task)
            results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        # Handshake failures do NOT evict workers — the worker may adopt
        # rotated credentials out of band.
        assert metadata_list[0] in proxy.workers
        assert metadata_list[1] in proxy.workers
        assert any(
            "handshake" in record.getMessage().lower()
            and str(metadata_list[0].uid) in record.getMessage()
            and metadata_list[0].address in record.getMessage()
            for record in caplog.records
        )
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_spare_worker_via_contract_when_handshake_fails(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the isinstance contract alone spares a handshake-rejected worker.

        Given:
            A delegating balancer with two workers; the first worker's
            connection raises ``HandshakeError``, the second succeeds
        When:
            dispatch() is called and the failure is thrown into the balancer
        Then:
            The exception the balancer observes should satisfy
            ``isinstance(exc, TransientRpcError)`` — the documented
            worker-health contract — and that classification alone should
            spare the worker from eviction, so any contract-honoring
            consumer gets skip-without-evict with no handshake special case.
        """
        # Arrange
        observed_exceptions: list = []
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(
            side_effect=HandshakeError(details="certificate verify failed")
        )
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(
                on_throw=lambda exception, context: observed_exceptions.append(exception)
            ),
            mocker=mocker,
        )

        # Act
        result_stream = await proxy.dispatch(mock_wool_task)
        results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        # The balancer observed the failure as a TransientRpcError — the
        # published three-way contract, not a handshake carve-out.
        assert len(observed_exceptions) == 1
        assert isinstance(observed_exceptions[0], HandshakeError)
        assert isinstance(observed_exceptions[0], TransientRpcError)
        # The transient classification spared the worker from eviction.
        assert metadata_list[0] in proxy.workers
        assert metadata_list[1] in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_no_workers_and_keep_pool_when_all_reject(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a fully-rejected pool drains without evicting its workers.

        Given:
            A delegating balancer whose every worker's connection raises
            ``HandshakeError``
        When:
            dispatch() is called
        Then:
            It should raise NoWorkersAvailable while every worker remains
            in the pool — handshake failures skip without eviction, so
            the pool survives to recover once credentials resolve.
        """
        # Arrange
        connections = []
        for _ in range(2):
            connection = mocker.MagicMock(spec=WorkerConnection)
            connection.dispatch = mocker.AsyncMock(
                side_effect=HandshakeError(details="certificate verify failed")
            )
            connections.append(connection)

        proxy, metadata_list = await _make_proxy_with_workers(
            connections=connections,
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        assert metadata_list[0] in proxy.workers
        assert metadata_list[1] in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_suppress_handshake_warning_when_repeat_in_window(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test an identical repeated handshake failure is suppressed.

        Given:
            A delegating balancer with two workers; the first worker's
            connection always raises ``HandshakeError`` with unchanged
            details, the second succeeds
        When:
            dispatch() is called twice within the throttle window
        Then:
            It should log exactly one handshake warning for the failing
            worker — the identical repeat is suppressed
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(
            side_effect=HandshakeError(details="certificate verify failed")
        )
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)
        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            for _ in range(2):
                stream = await proxy.dispatch(mock_wool_task)
                async for _ in stream:
                    pass

        # Assert
        assert len(_handshake_warnings(caplog, metadata_list[0].uid)) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_log_handshake_warning_when_detail_changes(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test a handshake failure with new details bypasses suppression.

        Given:
            A delegating balancer with two workers; the first worker's
            connection raises ``HandshakeError`` with different details
            on each attempt, the second succeeds
        When:
            dispatch() is called twice within the throttle window
        Then:
            It should log both handshake warnings — a changed detail is
            new signal and emits immediately
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(
            side_effect=[
                HandshakeError(details="certificate verify failed"),
                HandshakeError(details="certificate expired"),
            ]
        )
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)
        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            for _ in range(2):
                stream = await proxy.dispatch(mock_wool_task)
                async for _ in stream:
                    pass

        # Assert
        records = _handshake_warnings(caplog, metadata_list[0].uid)
        assert len(records) == 2
        assert "certificate verify failed" in records[0].getMessage()
        assert "certificate expired" in records[1].getMessage()
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_flush_suppressed_count_when_interval_elapses(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test a post-interval repeat re-emits carrying the suppressed count.

        Given:
            A delegating balancer with two workers; the first worker's
            connection always raises an identical ``HandshakeError``,
            the second succeeds, and the proxy module's monotonic clock
            is controlled by the test
        When:
            dispatch() is called three times within the throttle window
            and once more after the window elapses
        Then:
            It should log two handshake warnings for the failing
            worker, the second carrying a count of the two suppressed
            occurrences
        """
        # Arrange
        clock = {"now": 100.0}
        # The cadence clock lives in the shared throttle the proxy delegates to.
        mocker.patch.object(wt, "time", mocker.Mock(monotonic=lambda: clock["now"]))
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(
            side_effect=HandshakeError(details="certificate verify failed")
        )
        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)
        proxy, metadata_list = await _make_proxy_with_workers(
            connections=[failing_connection, success_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            for _ in range(3):
                stream = await proxy.dispatch(mock_wool_task)
                async for _ in stream:
                    pass
            clock["now"] = 161.0
            stream = await proxy.dispatch(mock_wool_task)
            async for _ in stream:
                pass

        # Assert
        records = _handshake_warnings(caplog, metadata_list[0].uid)
        assert len(records) == 2
        assert "(2 similar warnings suppressed)" in records[1].getMessage()
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_log_handshake_warning_when_worker_readded(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test worker removal resets suppression so a re-add logs fresh.

        Given:
            A delegating balancer with one worker whose connection
            always raises an identical ``HandshakeError``, and a gated
            discovery stream holding a ``worker-dropped`` event and a
            same-uid re-add for that worker
        When:
            dispatch() fails twice within the throttle window, the
            worker is then dropped and re-added, and dispatch() fails
            again with the same details
        Then:
            It should log two handshake warnings — one for the first
            incident and one for the re-added worker — neither carrying
            a suppressed count
        """
        # Arrange
        gate = asyncio.Event()
        worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="127.0.0.1:50100",
            pid=9000,
            version=protocol.__version__,
        )
        readded = WorkerMetadata(
            uid=worker.uid,
            address="127.0.0.1:50109",
            pid=9009,
            version=protocol.__version__,
        )
        connections = []
        for _ in range(2):
            connection = mocker.MagicMock(spec=WorkerConnection)
            connection.dispatch = mocker.AsyncMock(
                side_effect=HandshakeError(details="certificate verify failed")
            )
            connections.append(connection)
        discovery = _GatedDiscovery(
            initial=[DiscoveryEvent("worker-added", metadata=worker)],
            deferred=[
                DiscoveryEvent("worker-dropped", metadata=worker),
                DiscoveryEvent("worker-added", metadata=readded),
            ],
            gate=gate,
        )
        proxy, _ = await _make_proxy_with_workers(
            connections=connections,
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
            discovery=discovery,
            metadata_list=[worker],
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            for _ in range(2):
                with pytest.raises(NoWorkersAvailable):
                    await proxy.dispatch(mock_wool_task)
            gate.set()
            await _drain_until(lambda: readded in proxy.workers)
            with pytest.raises(NoWorkersAvailable):
                await proxy.dispatch(mock_wool_task)

        # Assert
        records = _handshake_warnings(caplog, worker.uid)
        assert len(records) == 2
        assert all("suppressed" not in r.getMessage() for r in records)
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_log_handshake_warning_when_worker_recovered(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test a successful dispatch resets suppression for that worker.

        Given:
            A delegating balancer with one worker whose connection
            raises ``HandshakeError``, then succeeds, then raises the
            identical ``HandshakeError`` again
        When:
            dispatch() is called three times within the throttle window
        Then:
            It should log both handshake warnings — the success between
            them starts a new incident, so the second failure is not
            suppressed
        """

        # Arrange
        async def _stream():
            yield "ok"

        connection = mocker.MagicMock(spec=WorkerConnection)
        connection.dispatch = mocker.AsyncMock(
            side_effect=[
                HandshakeError(details="certificate verify failed"),
                _stream(),
                HandshakeError(details="certificate verify failed"),
            ]
        )
        proxy, [metadata] = await _make_proxy_with_workers(
            connections=[connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            with pytest.raises(NoWorkersAvailable):
                await proxy.dispatch(mock_wool_task)
            stream = await proxy.dispatch(mock_wool_task)
            async for _ in stream:
                pass
            with pytest.raises(NoWorkersAvailable):
                await proxy.dispatch(mock_wool_task)

        # Assert
        records = _handshake_warnings(caplog, metadata.uid)
        assert len(records) == 2
        assert all("suppressed" not in r.getMessage() for r in records)
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_should_key_handshake_warnings_per_worker(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
        caplog: pytest.LogCaptureFixture,
    ):
        """Test handshake-warning suppression state is keyed per worker.

        Given:
            A delegating balancer with two workers whose connections
            both always raise an identical ``HandshakeError``
        When:
            dispatch() is called twice within the throttle window
        Then:
            It should log one handshake warning per worker on the first
            call — neither worker's first failure is masked by the
            other's — and suppress both repeats on the second
        """
        # Arrange
        connections = []
        for _ in range(2):
            connection = mocker.MagicMock(spec=WorkerConnection)
            connection.dispatch = mocker.AsyncMock(
                side_effect=HandshakeError(details="certificate verify failed")
            )
            connections.append(connection)
        proxy, metadata_list = await _make_proxy_with_workers(
            connections=connections,
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act
        with caplog.at_level(logging.WARNING, logger="wool.runtime.worker.proxy"):
            for _ in range(2):
                with pytest.raises(NoWorkersAvailable):
                    await proxy.dispatch(mock_wool_task)

        # Assert
        assert len(_handshake_warnings(caplog, metadata_list[0].uid)) == 1
        assert len(_handshake_warnings(caplog, metadata_list[1].uid)) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_non_rpc_error(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test non-RpcError faults propagate without evicting the worker.

        Given:
            A delegating balancer with one worker whose connection
            raises a non-``RpcError`` exception — a fault unrelated to
            worker health, such as a caller-side ``ValueError``
        When:
            dispatch() is called
        Then:
            The exception propagates to the caller unwrapped and the
            worker is left in ``proxy.workers``; only ``RpcError`` is
            treated as a worker-health signal warranting eviction.
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(side_effect=ValueError("boom"))

        proxy, [metadata] = await _make_proxy_with_workers(
            connections=[failing_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(ValueError, match="boom"):
            await proxy.dispatch(mock_wool_task)
        # Not a worker-health signal: the worker was NOT evicted.
        assert metadata in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_empty_delegate(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the initial anext exhaustion path.

        Given:
            A delegating balancer whose generator produces zero
            candidates (empty ``delegate``)
        When:
            dispatch() is called with a seeded context
        Then:
            NoWorkersAvailable is raised via the initial-anext path.
        """

        # Arrange
        class EmptyBalancer:
            async def delegate(self, task, *, context):
                if False:
                    yield  # pragma: no cover

        dummy_connection = mocker.MagicMock(spec=WorkerConnection)
        proxy, _ = await _make_proxy_with_workers(
            connections=[dummy_connection],
            loadbalancer=EmptyBalancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_non_transient_exhaustion(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the non-transient exhaustion path.

        Given:
            A delegating balancer with one worker whose connection
            raises a non-transient error; after athrow the generator
            has no further candidates
        When:
            dispatch() is called
        Then:
            NoWorkersAvailable is raised from the non-transient
            branch, and the failing worker was evicted before the
            athrow (covering the eviction-then-exhaustion path).
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(side_effect=RpcError())

        proxy, [metadata] = await _make_proxy_with_workers(
            connections=[failing_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        # Non-transient error: worker was evicted from the context.
        assert metadata not in proxy.workers
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_exhausted_candidates(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test exhaustion maps to NoWorkersAvailable.

        Given:
            A delegating balancer whose generator ends immediately
            after all candidates fail
        When:
            dispatch() is called
        Then:
            NoWorkersAvailable is raised.
        """
        # Arrange
        failing_connection = mocker.MagicMock(spec=WorkerConnection)
        failing_connection.dispatch = mocker.AsyncMock(side_effect=TransientRpcError())

        proxy, _ = await _make_proxy_with_workers(
            connections=[failing_connection],
            loadbalancer=make_delegating_balancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await proxy.dispatch(mock_wool_task)
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_evicted_checkpoint_and_transient_survivors(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test dispatch ends when the checkpoint worker is evicted.

        Given:
            A real RoundRobinLoadBalancer over three workers where the
            first-tried (checkpoint) worker fails non-transiently and is
            evicted, while both survivors fail transiently on every
            attempt
        When:
            dispatch() is awaited under a short timeout
        Then:
            It should raise NoWorkersAvailable rather than spin forever,
            because the balancer reseeds its cycle boundary when the
            checkpoint worker leaves the pool.
        """

        # Arrange
        def _slow_transient_connection():
            connection = mocker.MagicMock(spec=WorkerConnection)

            async def _dispatch(task, *, timeout=None):
                # Yield to the loop so wait_for can fire — a regression
                # surfaces as TimeoutError, never a suite hang.
                await asyncio.sleep(0)
                raise TransientRpcError()

            connection.dispatch = _dispatch
            return connection

        checkpoint_connection = mocker.MagicMock(spec=WorkerConnection)
        checkpoint_connection.dispatch = mocker.AsyncMock(side_effect=RpcError())
        proxy, [checkpoint, _, _] = await _make_proxy_with_workers(
            connections=[
                checkpoint_connection,
                _slow_transient_connection(),
                _slow_transient_connection(),
            ],
            loadbalancer=wp.RoundRobinLoadBalancer,
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(NoWorkersAvailable):
            await asyncio.wait_for(proxy.dispatch(mock_wool_task), timeout=2)
        assert checkpoint not in proxy.workers

        # Cleanup
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_success(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the proxy reports success to the balancer via asend.

        Given:
            A delegating balancer that records sent values
        When:
            dispatch() succeeds
        Then:
            The balancer observed a sent value equal to the uid of the
            successful worker — the candidate it yielded, echoed back —
            and the generator terminated.
        """
        # Arrange
        sent_values: list = []
        success_streams: list = []
        conn = _make_success_connection(mocker, success_streams)

        proxy, [metadata] = await _make_proxy_with_workers(
            connections=[conn],
            loadbalancer=make_delegating_balancer(
                on_success=lambda sent: sent_values.append(sent)
            ),
            mocker=mocker,
        )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        await stream.aclose()

        # Assert
        assert sent_values == [metadata.uid]
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_post_success_yield(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test post-asend yield is a loud protocol violation.

        Given:
            A malformed delegating balancer whose generator yields
            another candidate after receiving a success signal via
            asend
        When:
            dispatch() is called
        Then:
            RuntimeError is raised naming the trailing value, and the
            orphaned gRPC stream is closed (its aclose was called).
        """
        # Arrange
        sentinel_uid = uuid.uuid4()

        class MalformedBalancer:
            async def delegate(self, task, *, context):
                uids = list(context.workers)
                if not uids:
                    return
                _ = yield uids[0]
                # Contract violation: yield again after asend.
                yield sentinel_uid

        stream_close_calls: list[bool] = []
        spy_stream = SpyStream(["ok"], on_close=lambda: stream_close_calls.append(True))
        conn = mocker.MagicMock(spec=WorkerConnection)

        async def _dispatch(task, *, timeout=None):
            return spy_stream

        conn.dispatch = _dispatch

        proxy, _ = await _make_proxy_with_workers(
            connections=[conn],
            loadbalancer=MalformedBalancer(),
            mocker=mocker,
        )

        # Act & assert
        with pytest.raises(RuntimeError, match="after receiving a success signal"):
            await proxy.dispatch(mock_wool_task)
        assert stream_close_calls == [True]
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_cancellation_during_connection_dispatch(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test cancellation during connection.dispatch propagates cleanly.

        Given:
            A delegating balancer with one worker whose
            ``connection.dispatch`` awaits indefinitely
        When:
            The outer dispatch task is cancelled mid-dispatch
        Then:
            CancelledError propagates to the caller, the worker is
            NOT evicted, and the balancer yielded only one candidate
            (no retry against another candidate).
        """
        # Arrange
        yielded_candidates: list = []
        conn = mocker.MagicMock(spec=WorkerConnection)

        async def _hang(task, *, timeout=None):
            await asyncio.sleep(10)

        conn.dispatch = _hang

        proxy, [metadata] = await _make_proxy_with_workers(
            connections=[conn],
            loadbalancer=make_delegating_balancer(
                on_yield=lambda metadata: yielded_candidates.append(metadata)
            ),
            mocker=mocker,
        )

        # Act
        dispatch_task = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await asyncio.sleep(0.01)  # let the dispatch enter connection.dispatch
        dispatch_task.cancel()

        # Assert
        with pytest.raises(asyncio.CancelledError):
            await dispatch_task
        # Worker was not evicted.
        assert metadata in proxy.workers
        # Exactly one candidate was yielded — no retry on cancellation.
        assert len(yielded_candidates) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_cancellation_during_asend(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test cancellation mid-asend closes the orphaned stream.

        Given:
            A delegating balancer whose ``asend`` branch hangs (via an
            awaitable inside the generator body) and one worker whose
            connection returns a spy stream
        When:
            The outer dispatch is cancelled while the balancer is
            processing the success signal
        Then:
            The spy stream's aclose was invoked so the underlying gRPC
            call is released, and CancelledError propagates.
        """
        # Arrange — the success hook blocks, simulating slow bookkeeping.
        hang = asyncio.Event()
        stream_close_calls: list[bool] = []
        spy_stream = SpyStream(on_close=lambda: stream_close_calls.append(True))
        conn = mocker.MagicMock(spec=WorkerConnection)

        async def _dispatch(task, *, timeout=None):
            return spy_stream

        conn.dispatch = _dispatch

        proxy, _ = await _make_proxy_with_workers(
            connections=[conn],
            loadbalancer=make_delegating_balancer(on_success=lambda sent: hang.wait()),
            mocker=mocker,
        )

        # Act
        dispatch_task = asyncio.create_task(proxy.dispatch(mock_wool_task))
        await asyncio.sleep(0.01)  # let dispatch reach the asend hang
        dispatch_task.cancel()

        # Assert
        with pytest.raises(asyncio.CancelledError):
            await dispatch_task
        assert stream_close_calls == [True]
        await proxy.stop()

    @settings(
        max_examples=30,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @given(
        outcomes=st.lists(st.sampled_from(_DISPATCH_OUTCOMES), min_size=1, max_size=5)
    )
    def test_dispatch_with_arbitrary_outcome_sequence(
        self, outcomes, mock_proxy_session, mock_wool_task, mocker: MockerFixture
    ):
        """Test the retry/evict loop over an arbitrary per-worker outcome run.

        Given:
            A delegating balancer over N workers whose connections each
            resolve to a drawn outcome — a success, a transient
            ``TransientRpcError``, or a non-transient ``RpcError``.
        When:
            dispatch() drives the candidates in order.
        Then:
            It should return the first success (else raise
            NoWorkersAvailable), evict exactly the non-transient failures
            it attempted, and leave every transient-failing worker in
            place.
        """

        async def _scenario() -> None:
            # Arrange
            connections = [
                _make_outcome_connection(outcome, index, mocker)
                for index, outcome in enumerate(outcomes)
            ]
            proxy, metadata_list = await _make_proxy_with_workers(
                connections=connections,
                loadbalancer=make_delegating_balancer(),
                mocker=mocker,
            )
            first_success = next(
                (i for i, o in enumerate(outcomes) if o == "success"), None
            )
            attempted = (
                range(len(outcomes))
                if first_success is None
                else range(first_success + 1)
            )
            evicted = {
                metadata_list[i] for i in attempted if outcomes[i] == "non_transient"
            }
            surviving = set(metadata_list) - evicted

            # Act & assert
            try:
                if first_success is None:
                    with pytest.raises(NoWorkersAvailable):
                        await proxy.dispatch(mock_wool_task)
                else:
                    stream = await proxy.dispatch(mock_wool_task)
                    results = [item async for item in stream]
                    assert results == [first_success]
                assert set(proxy.workers) == surviving
                for index, outcome in enumerate(outcomes):
                    if outcome == "transient":
                        assert metadata_list[index] in proxy.workers
            finally:
                await proxy.stop()

        asyncio.run(_scenario())

    @pytest.mark.asyncio
    async def test_start_with_delegating_balancer(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test starting a delegating balancer emits no deprecation warning.

        Given:
            A proxy configured with a delegating balancer that implements
            the ``delegate`` protocol.
        When:
            The proxy is started.
        Then:
            It should emit no DeprecationWarning — the delegating protocol
            is the supported, non-deprecated path.
        """
        # Arrange
        proxy = WorkerProxy(
            discovery=mock_discovery_service,
            loadbalancer=make_delegating_balancer(),
            lazy=False,
            quorum=0,
        )

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await proxy.start()

        # Assert
        deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert deprecations == []
        await proxy.stop()


class TestWorkerProxyDispatchingBalancerBackcompat:
    """Tests for the deprecated `DispatchingLoadBalancerLike` dispatch path.

    A balancer that implements only the legacy ``dispatch`` method keeps
    working: the proxy delegates dispatch to it and warns once that the
    protocol is deprecated.
    """

    @pytest.mark.asyncio
    async def test_init_with_dispatching_balancer_instance(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test constructing with a legacy balancer instance warns once.

        Given:
            A load balancer instance implementing only the legacy
            ``dispatch`` method (a `DispatchingLoadBalancerLike`)
        When:
            The proxy is constructed and then started
        Then:
            It should emit exactly one deprecation warning, at
            construction, and starting should not warn a second time
        """
        # Arrange
        loadbalancer = make_dispatching_balancer()

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            proxy = WorkerProxy(
                discovery=mock_discovery_service,
                loadbalancer=loadbalancer,
                lazy=False,
                quorum=0,
            )
            warned_at_construction = _dispatch_deprecations(caught)
            await proxy.start()

        # Assert
        assert len(warned_at_construction) == 1
        assert len(_dispatch_deprecations(caught)) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_start_with_dispatching_balancer_factory(
        self, mock_discovery_service, mock_proxy_session
    ):
        """Test a legacy balancer factory warns at start().

        Given:
            A factory returning a load balancer that implements only the
            legacy ``dispatch`` method (a `DispatchingLoadBalancerLike`)
        When:
            The proxy is constructed and then started
        Then:
            It should not warn at construction — the factory is opaque —
            and emit exactly one deprecation warning when start() resolves
            it to the legacy instance
        """

        # Arrange
        def factory():
            return make_dispatching_balancer()

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            proxy = WorkerProxy(
                discovery=mock_discovery_service,
                loadbalancer=factory,
                lazy=False,
                quorum=0,
            )
            warned_at_construction = _dispatch_deprecations(caught)
            await proxy.start()

        # Assert
        assert warned_at_construction == []
        assert len(_dispatch_deprecations(caught)) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_dispatching_balancer(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test the legacy dispatch path is still functional.

        Given:
            A started proxy with a legacy `DispatchingLoadBalancerLike`
        When:
            dispatch() is called
        Then:
            The legacy ``dispatch`` method is invoked and its stream
            is returned to the caller.
        """
        # Arrange
        dispatched_tasks: list = []
        loadbalancer = make_dispatching_balancer(
            marker="legacy-ok",
            on_dispatch=lambda task: dispatched_tasks.append(task),
        )

        dummy_connection = mocker.MagicMock(spec=WorkerConnection)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            proxy, _ = await _make_proxy_with_workers(
                connections=[dummy_connection],
                loadbalancer=loadbalancer,
                mocker=mocker,
            )

        # Act
        stream = await proxy.dispatch(mock_wool_task)
        results = [r async for r in stream]

        # Assert
        assert results == ["legacy-ok"]
        assert len(dispatched_tasks) == 1
        await proxy.stop()

    @pytest.mark.asyncio
    async def test_dispatch_with_dual_protocol_balancer(
        self,
        mock_proxy_session,
        mock_wool_task,
        mocker: MockerFixture,
    ):
        """Test a balancer implementing both protocols uses delegate.

        Given:
            A balancer implementing both the ``delegate`` and the legacy
            ``dispatch`` methods, seeded with one worker
        When:
            The proxy is constructed, started, and dispatch() is called
        Then:
            It should route through ``delegate`` — surfacing the delegate
            path's result, not the ``dispatch`` result — and emit no
            deprecation warning, because the non-deprecated path is used
        """

        # Arrange
        class DualBalancer:
            async def delegate(self, task, *, context):
                for uid in list(context.workers):
                    sent = yield uid
                    if sent is not None:
                        return

            async def dispatch(self, task, *, context, timeout=None):
                async def _stream():
                    yield "legacy-ok"

                return _stream()

        success_streams: list = []
        success_connection = _make_success_connection(mocker, success_streams)

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            proxy, _ = await _make_proxy_with_workers(
                connections=[success_connection],
                loadbalancer=DualBalancer(),
                mocker=mocker,
            )
            result_stream = await proxy.dispatch(mock_wool_task)
            results = [r async for r in result_stream]

        # Assert
        assert results == ["ok"]
        assert _dispatch_deprecations(caught) == []
        await proxy.stop()
