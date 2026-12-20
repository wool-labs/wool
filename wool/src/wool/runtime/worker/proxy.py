"""The client-side dispatch proxy.

Provides `WorkerProxy`: the admission gate, the pooled connections it
admits workers into, and the load-balanced routing between a
`wool.routine` call and a worker fleet.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import uuid
import warnings
from contextlib import AsyncExitStack
from enum import Enum
from types import TracebackType
from typing import TYPE_CHECKING
from typing import Any
from typing import AsyncContextManager
from typing import AsyncGenerator
from typing import AsyncIterator
from typing import Callable
from typing import ClassVar
from typing import ContextManager
from typing import Final
from typing import Generic
from typing import NoReturn
from typing import Sequence
from typing import SupportsIndex
from typing import TypeAlias
from typing import TypeVar
from typing import cast
from typing import overload

from packaging.version import InvalidVersion
from packaging.version import Version

import wool
from wool.exceptions import WoolWarning
from wool.runtime.context.var import ContextVar
from wool.runtime.discovery.base import DiscoveryEvent
from wool.runtime.discovery.base import DiscoverySubscriberLike
from wool.runtime.discovery.local import LocalDiscovery
from wool.runtime.discovery.pool import _bind_readiness
from wool.runtime.discovery.pool import _BindReadiness
from wool.runtime.loadbalancer.base import DISPATCHING_LOADBALANCER_DEPRECATION_MESSAGE
from wool.runtime.loadbalancer.base import DispatchingLoadBalancerLike
from wool.runtime.loadbalancer.base import LoadBalancerContext
from wool.runtime.loadbalancer.base import LoadBalancerLike
from wool.runtime.loadbalancer.base import NoWorkersAvailable
from wool.runtime.loadbalancer.roundrobin import RoundRobinLoadBalancer
from wool.runtime.typing import Factory
from wool.runtime.typing import Undefined
from wool.runtime.typing import UndefinedType
from wool.runtime.typing import resolved
from wool.runtime.worker.admission import AdmissionHook
from wool.runtime.worker.admission import _Admission
from wool.runtime.worker.auth import WorkerCredentials
from wool.runtime.worker.auth import WorkerCredentialsProvider
from wool.runtime.worker.auth import current_credentials
from wool.runtime.worker.connection import HandshakeError
from wool.runtime.worker.connection import RpcError
from wool.runtime.worker.connection import TransientRpcError
from wool.runtime.worker.connection import WorkerConnection
from wool.runtime.worker.connection import channel_pool_hold
from wool.runtime.worker.exceptions import UnparsableVersionWarning
from wool.runtime.worker.metadata import WorkerMetadata
from wool.utilities.afilter import afilter
from wool.utilities.failure import FailureReport
from wool.utilities.noreentry import noreentry
from wool.utilities.throttle import Throttle

if TYPE_CHECKING:
    from contextvars import Token

    from wool.runtime.routine.task import Task

_logger = logging.getLogger(__name__)

T = TypeVar("T")


def parse_version(version: str) -> Version | None:
    """Parse a PEP 440 version string.

    :param version:
        A version string (e.g., ``"1.2.3"``).
    :returns:
        A `~packaging.version.Version` instance, or
        ``None`` if unparsable.
    """
    try:
        return Version(version)
    except InvalidVersion:
        return None


def is_version_compatible(client: Version, server: Version) -> bool:
    """Check whether a client version is compatible with a server.

    A server accepts requests from any client whose protocol
    version is less than or equal to its own within the same major
    version.  There is no forward-compatibility guarantee.

    :param client:
        The client's protocol version.
    :param server:
        The server's protocol version.
    :returns:
        ``True`` if compatible, ``False`` otherwise.
    """
    return client.major == server.major and client <= server


class ReducibleAsyncIterator(Generic[T]):
    """An async iterator that can be pickled via __reduce__.

    Converts a sequence into an async iterator while maintaining
    picklability for distributed task execution contexts.

    :param items:
        Sequence of items to convert to async iterator.
    """

    def __init__(self, items: Sequence[T]):
        self._items = items

    def __aiter__(self) -> AsyncIterator[T]:
        return self._stream()

    def __reduce__(self) -> tuple:
        """Return constructor args for unpickling."""
        return (self.__class__, (self._items,))

    async def _stream(self) -> AsyncIterator[T]:
        """Yield each item, starting from the first on every iteration.

        A fresh stream per call rather than ``self`` over a consumed
        index: `~wool.DiscoverySubscriberLike` requires iterations to be
        independent, and a proxy reset to ``NEW`` re-iterates whatever
        it was given, which a one-shot iterator would answer with
        nothing while the quorum wait ran out.
        """
        for item in self._items:
            yield item


WorkerUri: TypeAlias = str


DEFAULT_QUORUM: Final[int] = 1
"""Default minimum worker count required before dispatch."""

DEFAULT_QUORUM_TIMEOUT: Final[float] = 60.0
"""Default seconds to wait for ``quorum`` workers before raising
`asyncio.TimeoutError`."""

DEFAULT_LAZY: Final[bool] = True
"""Default lazy-start behavior: defer discovery setup and the quorum wait to
first dispatch."""

# Minimum wall-clock interval between identical handshake-failure warnings
# for one worker. A rejected worker is retried at dispatch rate, so this is
# what keeps a persistent rejection from flooding the log.
_HANDSHAKE_WARNING_INTERVAL_S: Final[float] = 60.0


# public
class IneffectiveQuorumTimeoutWarning(WoolWarning):
    """Emitted when ``quorum_timeout`` is supplied alongside ``quorum=None`` or ``0``.

    The timeout value is recorded on the proxy but never consulted —
    no quorum wait runs when the gate is disabled.  Filter this category
    to ``"error"`` (via `warnings.filterwarnings`) to enforce the
    previous strict behaviour and turn the warning back into a
    `ValueError`.
    """


def _restore_proxy(
    discovery: DiscoverySubscriberLike,
    loadbalancer: Factory[LoadBalancerLike] | LoadBalancerLike,
    proxy_id: uuid.UUID,
    lease: int | None,
    lazy: bool,
    quorum: int | None = DEFAULT_QUORUM,
    quorum_timeout: float | None = DEFAULT_QUORUM_TIMEOUT,
) -> WorkerProxy:
    """Reconstruct a `WorkerProxy` from its reduce tuple.

    Module-level so the reduce tuple references a stable callable rather
    than a freshly created closure on every reduction.  New parameters
    are appended with defaults so that older clients whose reduce
    tuples predate them still unpickle on newer peers within the same
    major protocol version.

    :param discovery:
        Discovery subscriber carried through the reduce tuple.
    :param loadbalancer:
        Load balancer instance or factory carried through the reduce tuple.
    :param proxy_id:
        Original proxy id, restored after construction so the receiving
        side observes the same identity.
    :param lease:
        Lease size, ``None`` for no cap.
    :param lazy:
        Whether to defer worker resolution until first dispatch.
    :param quorum:
        Minimum number of workers required before the proxy is ready.
        Defaults to ``1`` rather than the constructor's ``None`` default,
        so reduce tuples emitted by clients that predate this parameter
        preserve their pre-quorum "wait for any worker" semantics.
    :param quorum_timeout:
        Seconds to wait for ``quorum`` workers before raising
        `asyncio.TimeoutError`.  Recorded but never consulted
        when ``quorum`` is ``None`` or ``0``.  Defaults to ``60`` for
        back-compat with reduce tuples emitted by clients that
        predate this parameter.
    :returns:
        A reconstructed `WorkerProxy` with the original id.
    """
    if quorum:
        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=loadbalancer,
            lease=lease,
            quorum=quorum,
            quorum_timeout=quorum_timeout,
            lazy=lazy,
        )
    else:
        proxy = WorkerProxy(
            discovery=discovery,
            loadbalancer=loadbalancer,
            lease=lease,
            quorum=None,
            lazy=lazy,
        )
    proxy._id = proxy_id
    return proxy


class _HandshakeWarningThrottle:
    """Per-worker suppression for repeated handshake-failure warnings.

    Bounds the log volume of a handshake-rejected worker that is retried
    forever, keying `Throttle` on the worker's uid and comparing on
    ``str(exc)``: the first rejection per worker logs immediately,
    identical rejections then log at most once per
    ``_HANDSHAKE_WARNING_INTERVAL_S`` carrying a count of what they
    suppressed, and a rejection whose detail differs logs immediately.
    Callers discard a worker's entry when it leaves the pool or
    dispatches successfully, so a recovered or re-added worker logs fresh
    and state stays bounded by pool size. Event-loop-confined, which is
    what `Throttle` requires.
    """

    def __init__(self) -> None:
        self._throttle = Throttle(_HANDSHAKE_WARNING_INTERVAL_S)

    def warn(self, metadata: WorkerMetadata, exc: HandshakeError) -> None:
        """Log the rejection, unless suppressed by the cadence contract."""
        emit, suppressed = self._throttle.due(metadata.uid, str(exc))
        if not emit:
            return
        _logger.warning(
            "Skipping worker %s at %s after handshake failure: %s%s",
            metadata.uid,
            metadata.address,
            exc,
            f" ({suppressed} similar warnings suppressed)" if suppressed else "",
        )

    def discard(self, uid: uuid.UUID) -> None:
        """Forget a worker so its next failure logs fresh."""
        self._throttle.discard(uid)


class _Lifecycle(Enum):
    """The single-use lifecycle of a `WorkerProxy`.

    A proxy moves ``NEW`` → ``STARTING`` → ``STARTED`` → ``STOPPING`` →
    ``STOPPED`` and never back; a start that fails returns it to ``NEW``.
    Each member's value is the `RuntimeError` text a call the state
    rejects carries.
    """

    NEW = "Proxy not started - call start() first"
    STARTING = "Proxy is starting"
    STARTED = "Proxy already started"
    STOPPING = "Proxy is stopping"
    STOPPED = "Proxy is stopped and cannot be restarted"


def _task_failure(task: asyncio.Task | None) -> BaseException | None:
    """Return what *task* died of, without raising it to find out.

    The one way a failure is read off a task, because the two ways are
    not the same value: ``await task`` on an already-failed task
    re-raises the stored exception from the awaiting frame and appends
    that frame to its ``__traceback__``, so a report built afterwards
    pins the locals of whatever asked. `FailureReport` exists to bound
    exactly that accumulation and says where to construct one — "where
    the failure is first caught rather than after re-raising it" — which
    a caller cannot honour while re-raising is how it learns there was a
    failure at all.

    A task that was cancelled has no failure. Cancellation is intent
    rather than fault, and a task still running has no answer yet.

    :param task:
        The task to read, or ``None``.
    :returns:
        The task's exception, or ``None`` when it is absent, unfinished
        or cancelled.
    """
    if task is None or not task.done() or task.cancelled():
        return None
    return task.exception()


# public
class WorkerProxy:
    """Client-side proxy for dispatching tasks to distributed workers.

    Manages worker discovery, connection pooling, and load-balanced task
    routing. The bridge between `wool.routine`-decorated functions and
    the worker pool.

    Connects to workers through a discovery subscriber, a pool URI, or a
    static worker list. Handles connection lifecycle and fault tolerance
    automatically. A proxy is single-use: it is started once and stopped
    once, and a start that fails leaves it un-started and free to retry.

    Every worker on every construction path — discovery subscriber, pool
    URI, or static list — passes an admission gate before joining the
    pool. Each arm compares one advertised property against this
    proxy's own posture: the worker's ``secure`` flag against the
    proxy's credentials, its protocol version against the local one,
    and its advertised identity against the configured ``peers``
    policy, reported in order of how fundamental the mismatch is:
    security, then version, then identity. Workers surfaced by a user-supplied
    ``discovery`` subscriber are subject to the same gate — they are
    not trusted verbatim. The gate is a non-overridable invariant
    rather than tunable policy. It fails closed — a worker whose
    advertised version does not parse is rejected, and if the local
    protocol version is unresolvable no worker is admitted at all
    (observable as the quorum `asyncio.TimeoutError`).

    **Advertised identity.** With no ``peers`` policy on the proxy's
    credentials, advertisements are ignored entirely, nothing is pinned,
    and a connection verifies against the dialed address. With a
    ``peers`` policy configured, a worker is admitted only if it
    advertises a name the policy accepts, and that name is what the
    connection pins; a worker advertising nothing is rejected, whatever
    the policy's shape. The advertisement is the only source of a pinned
    name; the policy's sole job is admission. An advertisement selects
    which name is verified and never widens what is accepted, so a
    worker claiming a name it holds no certificate for is admitted and
    then fails the handshake. See `WorkerCredentialsProvider`'s
    ``peers`` parameter for the accepted shapes.

    The gate is re-derived from the credentials and protocol version of
    whichever process holds the proxy, so a static-worker proxy re-gated
    after serialization may admit fewer workers than at construction,
    and its construction-time quorum check (see ``:raises ValueError:``)
    does not carry across a pickle.

    **Channel lifetime.** A started proxy holds the loop's channel pool
    for its lifetime (see `channel_pool_hold`), so channels stay cached
    between dispatches and the last proxy to stop on a loop retires that
    loop's channels without waiting for the idle TTL. A worker that
    departs the pool, by a discovery drop, an admission-gate eviction,
    or a non-transient dispatch failure, has its connection closed
    rather than left to the TTL; a close that fails is logged and does
    not disturb the proxy. A refresh of a worker still in the pool
    closes nothing: the handle is kept when the advertised inputs to the
    channel key are unchanged, and a changed input gets a fresh handle
    while any channel the displaced handle was the last user of is left
    to the pool's idle TTL. The pool partitions by loop, so a proxy
    dispatches over the channels of the loop it was started on.

    :param pool_uri:
        Pool identifier. The proxy borrows the `~wool.LocalDiscovery`
        namespace of that name and admits workers tagged with the URI or
        any of ``tags``. Proxies naming one pool URI in one context share
        a subscription; see `~wool.LocalDiscovery.Subscriber`.
    :param tags:
        Additional tags for filtering discovered workers.
    :param discovery:
        A `~wool.DiscoverySubscriberLike`, consumed as given; see that
        protocol for entry and picklability. Workers it surfaces pass the
        admission gate described above.
    :param workers:
        Static worker list for direct connection.
    :param loadbalancer:
        Load balancer instance, factory, or context manager.
    :param credentials:
        Optional credentials for TLS/mTLS connections to workers — either a
        `WorkerCredentials` or a `WorkerCredentialsProvider` (from
        `WorkerCredentials.as_provider`, or built with a factory callable for
        credential rotation). A bare
        `WorkerCredentials` is wrapped in a non-reloadable provider. When
        omitted, a proxy created inside a worker defaults to that worker's
        own credentials; otherwise connections are insecure.
    :param lease:
        Maximum number of workers this proxy will admit from discovery.
        Defaults to ``None`` (unbounded).  The cap counts distinct
        worker uids, so a worker re-announcing itself refreshes its
        entry without consuming a slot; only a worker the proxy has
        not admitted can be turned away.
    :param quorum:
        Minimum number of workers that must be discovered before the proxy
        considers itself ready. Defaults to ``1`` — block until at least
        one worker is admitted. Pass a larger integer to require more
        workers, or ``None``/``0`` to disable the gate entirely
        (``dispatch`` may then raise if no workers have been discovered
        yet, after a bounded wait for the subscription to bind; see the
        `~wool.DiscoveryNamespaceNotFound` entry below). When ``lazy=True``
        (default), the quorum wait is deferred to the first dispatch;
        with ``lazy=False`` it blocks at context entry.
    :param quorum_timeout:
        Seconds to wait for ``quorum`` workers to be discovered before
        raising `asyncio.TimeoutError`. Only meaningful when
        ``quorum`` is a positive integer; supplying it with
        ``quorum=None`` or ``quorum=0`` records the value but never
        consults it, accompanied by an
        `IneffectiveQuorumTimeoutWarning`. Defaults to ``60``;
        pass ``None`` to wait indefinitely.
    :param lazy:
        Whether to defer discovery setup and the quorum wait to the
        first dispatch. When ``True`` (the default), construction
        returns immediately and both happen on first use, so a quorum
        that is never met surfaces as `asyncio.TimeoutError` from that
        dispatch. When ``False``, both happen in `start`, and the
        timeout surfaces there instead.
    :param on_admission:
        An optional `~wool.AdmissionHook`, a plain or coroutine function
        the proxy calls once for every worker it admits, with an
        `~wool.AdmittedWorker` handle on that worker. Defaults to
        ``None``: no hook, and no change in behaviour.

        The hook starts as soon as the admission gate and the lease
        accept the worker, for workers present at start and workers
        admitted later alike. It runs as a task of its own, so a slow
        hook delays neither discovery nor other admissions, and hooks
        for different workers run concurrently. A ``worker-updated``
        refresh of a worker already held does not run it again; a
        worker evicted and later admitted again does.

        The worker is a pool member from the moment it is admitted: it
        appears in `workers` and counts toward ``quorum`` while its hook
        runs. What the hook controls is ordering on that one worker. A
        `dispatch` the load balancer routes to it waits until the hook
        has finished, then proceeds; dispatches routed to other workers
        are unaffected. The guarantee holds for `LoadBalancerLike`
        balancers; a deprecated `DispatchingLoadBalancerLike` sends
        dispatches itself and is not held. Work the hook does itself
        goes through its handle, which is never held: a `wool.routine`
        the hook calls directly is routed by the balancer, and if it is
        routed to the hook's own worker it waits for the hook to finish.

        There is no built-in timeout. A hook that never returns holds
        the dispatches routed to its worker indefinitely, so bound it
        yourself, e.g., with `asyncio.timeout`. A hook that raises,
        timeout included, emits an `~wool.AdmissionHookWarning` naming
        the worker and releases the dispatches waiting on it; the worker
        stays in the pool. A worker evicted or dropped while its hook
        runs has the hook cancelled, and dispatches waiting on it move
        on to the balancer's next candidate. Stopping the proxy cancels
        running hooks without a warning.

        The hook belongs to this process: it is not serialized with the
        proxy, so a proxy restored inside a worker has none.

    :raises ValueError:
        If ``quorum`` is negative, ``lease`` is non-positive, ``quorum``
        exceeds ``lease``, ``quorum`` exceeds the compatible worker
        count when constructed with a static ``workers`` list, or
        ``quorum_timeout`` is non-positive or supplied without a
        positive ``quorum``.
    :raises TypeError:
        If ``discovery`` is an async generator, a callable, or
        anything else with no ``__aiter__``. The async generator is the
        surprising one: ``__aiter__`` is
        `~wool.DiscoverySubscriberLike`'s only member and a generator
        has one, so such an object satisfies `isinstance` and a type
        checker and is rejected anyway — it is its own iterator, so
        nothing can iterate it a second time, and it is unpicklable.
        Pass the subscriber itself, not the iterator it returns and not
        a factory for one.
    :raises asyncio.TimeoutError:
        Raised at context entry (``lazy=False``) or first
        `dispatch` (``lazy=True``) if ``quorum`` workers are not
        admitted within ``quorum_timeout`` seconds from a discovery
        subscriber that iterates without error.
    :raises ~wool.DiscoveryNamespaceNotFound:
        If the discovery subscriber binds a `~wool.LocalDiscovery`
        namespace with no live owner, or its owner goes away while the
        subscription is running. The subscription is consumed by a
        detached task, so the error is held on that task and raised by
        the next caller the lost membership actually denies: from the
        quorum wait in place of `asyncio.TimeoutError`, from a
        `dispatch` the balancer declines with no worker left to try,
        and from `stop` when neither has. A dispatch that the workers
        already reported can still serve is served rather than failed;
        see `dispatch`. Every one of them receives the same instance,
        so a caller must not attach state to it or read its traceback
        as the record of one report.

        A failed bind is reported from the first dispatch it denies,
        whatever the ``quorum``: a dispatch the balancer declines for
        want of membership first waits for the subscription to have
        either bound or failed. That wait is bounded by the subscriber's
        first step, so it is exact for a subscriber that binds before it
        first suspends, as the subscribers wool ships do. A subscriber
        that suspends before its bind can fail has not failed yet when
        the first dispatch is decided, which then reports
        `NoWorkersAvailable`, as does a subscriber still being torn down
        by another proxy that shared it; the cause reaches a later
        dispatch, or `stop` when no dispatch reports it after the
        subscription has failed.
    :raises BaseException:
        Whatever else killed the subscription, by the same route. The
        held failure is whatever the subscriber raised, and this proxy
        accepts any `~wool.DiscoverySubscriberLike`, so a backend that
        fails with something of its own — an `OSError` out of a socket,
        say — surfaces that rather than a discovery error.

    .. caution::

       A pre-called context manager instance passed as ``loadbalancer``
       is not picklable and will cause nested routine dispatch to fail.
       Pass a callable returning the context manager instead.  See
       `Factory`.

    **Connect via pool URI:**

    .. code-block:: python

        async with WorkerProxy("pool-abc123") as proxy:
            result = await task()

    **Connect via discovery:**

    .. code-block:: python

        from wool.runtime.discovery.lan import LanDiscovery

        discovery = LanDiscovery("my-namespace").subscribe()
        async with WorkerProxy(discovery=discovery) as proxy:
            result = await task()

    **Connect to static workers:**

    .. code-block:: python

        workers = [
            WorkerMetadata(address="10.0.0.1:50051", ...),
            WorkerMetadata(address="10.0.0.2:50051", ...),
        ]
        async with WorkerProxy(workers=workers) as proxy:
            result = await task()

    **Custom load balancer:**

    .. code-block:: python

        class StickyBalancer:
            async def delegate(self, task, *, context):
                # Yield a preferred worker first, then fall back.
                for uid in context.workers:
                    try:
                        sent = yield uid
                    except Exception:
                        continue
                    if sent is not None:
                        return


        async with WorkerProxy(
            discovery=discovery,
            loadbalancer=StickyBalancer(),
        ) as proxy:
            result = await task()

    **Quorum gate:**

    .. code-block:: python

        # Block first dispatch until at least 3 workers are admitted,
        # giving up after 30 seconds if the quorum is not reached.
        async with WorkerProxy(
            discovery=discovery,
            quorum=3,
            quorum_timeout=30,
        ) as proxy:
            result = await task()

    .. rubric:: Implementation notes

    The gate is non-overridable because the version floor is a
    wire-protocol guarantee the worker interceptor also enforces
    server-side, and an uncredentialed proxy cannot complete a TLS
    handshake with a ``secure`` worker.

    A pool-URI proxy builds its subscriber without a ``poll_interval``,
    which is part of the subscription key, so it rescans only when a
    publisher writes.
    """

    _discovery: DiscoverySubscriberLike
    _loadbalancer: LoadBalancerLike | Factory[LoadBalancerLike]
    _loadbalancer_service: LoadBalancerLike | DispatchingLoadBalancerLike | None
    _provider: WorkerCredentialsProvider | None
    _security_filter: Callable[[WorkerMetadata], bool]
    _version_filter: Callable[[WorkerMetadata], bool]
    _identity_filter: Callable[[WorkerMetadata], bool]

    # ``wool.__proxy__`` is a plain ``contextvars.ContextVar``, invisible to
    # the chain-contention guard; this ``wool.ContextVar`` is the guarded
    # marker whose arming brings proxy entry under the guard. The value is an
    # inert arming sentinel — only ``set`` is consulted (it arms the chain),
    # so the ``bool`` payload and ``default`` are never read. ``__aenter__``
    # owns the contention contract.
    _armed: ClassVar[ContextVar[bool]] = ContextVar(
        "_armed", namespace="wool", default=False
    )

    @overload
    def __init__(
        self,
        *,
        discovery: DiscoverySubscriberLike,
        loadbalancer: (
            LoadBalancerLike | Factory[LoadBalancerLike]
        ) = RoundRobinLoadBalancer,
        credentials: (
            WorkerCredentials | WorkerCredentialsProvider | None | UndefinedType
        ) = Undefined,
        lease: int | None = None,
        quorum: int | None = DEFAULT_QUORUM,
        quorum_timeout: float | None = DEFAULT_QUORUM_TIMEOUT,
        lazy: bool = DEFAULT_LAZY,
        on_admission: AdmissionHook | None = None,
    ): ...

    @overload
    def __init__(
        self,
        *,
        workers: Sequence[WorkerMetadata],
        loadbalancer: (
            LoadBalancerLike | Factory[LoadBalancerLike]
        ) = RoundRobinLoadBalancer,
        credentials: (
            WorkerCredentials | WorkerCredentialsProvider | None | UndefinedType
        ) = Undefined,
        lease: int | None = None,
        quorum: int | None = DEFAULT_QUORUM,
        quorum_timeout: float | None = DEFAULT_QUORUM_TIMEOUT,
        lazy: bool = DEFAULT_LAZY,
        on_admission: AdmissionHook | None = None,
    ): ...

    @overload
    def __init__(
        self,
        pool_uri: str,
        *tags: str,
        loadbalancer: (
            LoadBalancerLike | Factory[LoadBalancerLike]
        ) = RoundRobinLoadBalancer,
        credentials: (
            WorkerCredentials | WorkerCredentialsProvider | None | UndefinedType
        ) = Undefined,
        lease: int | None = None,
        quorum: int | None = DEFAULT_QUORUM,
        quorum_timeout: float | None = DEFAULT_QUORUM_TIMEOUT,
        lazy: bool = DEFAULT_LAZY,
        on_admission: AdmissionHook | None = None,
    ): ...

    def __init__(
        self,
        pool_uri: str | None = None,
        *tags: str,
        discovery: DiscoverySubscriberLike | None = None,
        workers: Sequence[WorkerMetadata] | None = None,
        loadbalancer: (
            LoadBalancerLike | Factory[LoadBalancerLike]
        ) = RoundRobinLoadBalancer,
        credentials: (
            WorkerCredentials | WorkerCredentialsProvider | None | UndefinedType
        ) = Undefined,
        lease: int | None = None,
        quorum: int | None = DEFAULT_QUORUM,
        quorum_timeout: float | None | UndefinedType = Undefined,
        lazy: bool = DEFAULT_LAZY,
        on_admission: AdmissionHook | None = None,
    ):
        if not (pool_uri or discovery or workers):
            raise ValueError(
                "Must specify either a workerpool URI, discovery event stream, or a "
                "sequence of workers"
            )

        if quorum is not None and quorum < 0:
            raise ValueError("Quorum must be a non-negative integer")

        if lease is not None and lease < 1:
            raise ValueError("Lease must be a positive, non-zero integer")

        if quorum is not None and lease is not None and quorum > lease:
            raise ValueError(
                f"Quorum ({quorum}) cannot exceed lease ({lease}) — "
                "the quorum would never be satisfied"
            )

        if quorum_timeout is Undefined:
            quorum_timeout = DEFAULT_QUORUM_TIMEOUT
        elif not quorum:
            warnings.warn(
                "'quorum_timeout' has no effect when 'quorum' is None or 0; "
                "the value is recorded but never consulted",
                IneffectiveQuorumTimeoutWarning,
                stacklevel=2,
            )

        if quorum_timeout is not None and quorum_timeout <= 0:
            raise ValueError("Quorum timeout must be positive")

        self._id: uuid.UUID = uuid.uuid4()
        self._state = _Lifecycle.NEW
        self._start_loop: asyncio.AbstractEventLoop | None = None
        self._dispatching_deprecation_warned = False
        self._delegating = False
        self._lazy = lazy
        self._start_lock = asyncio.Lock() if lazy else None
        self._loadbalancer = loadbalancer
        self._lease = lease
        self._quorum = quorum
        self._quorum_timeout = quorum_timeout
        # Deliberately not serialized; see the ``on_admission`` parameter.
        self._on_admission = on_admission
        self._proxy_token: Token[WorkerProxy | None] | None = None
        # Cannot ride the start stack: a lazy proxy's enter outlives its
        # start.
        self._enter_stack: AsyncExitStack | None = None
        self._start_stack: AsyncExitStack | None = None

        if isinstance(loadbalancer, (ContextManager, AsyncContextManager)):
            warnings.warn(
                "Passing a context manager instance as 'loadbalancer' is "
                "not picklable and will fail during nested routine "
                "dispatch. Wrap it in a callable instead "
                "(e.g., loadbalancer=my_cm instead of "
                "loadbalancer=my_cm()).",
                UserWarning,
                stacklevel=2,
            )

        # Warn here, where the caller's construction frame is reachable, when a
        # balancer that implements *only* the deprecated dispatch protocol is
        # passed as an instance. A dual-protocol instance takes the delegate
        # path and is not warned; a factory only resolves to an instance in
        # start(), which warns as a fallback.
        if isinstance(loadbalancer, DispatchingLoadBalancerLike) and not isinstance(
            loadbalancer, LoadBalancerLike
        ):
            warnings.warn(
                DISPATCHING_LOADBALANCER_DEPRECATION_MESSAGE,
                DeprecationWarning,
                stacklevel=2,
            )
            self._dispatching_deprecation_warned = True

        if credentials is Undefined:
            material = current_credentials()
        else:
            material = credentials
        # Normalize an explicitly passed value into a provider the sentinel
        # resolves per connection; an ambient read already yields a coerced
        # provider (see credentials_scope), for which this is a no-op.
        self._provider = WorkerCredentialsProvider.coerce(material)

        # Deliberately not serialized: __wool_reduce__ restores the proxy
        # through __init__, so a restored proxy rebuilds the gate from its
        # own credential context and protocol version.
        self._security_filter = self._create_security_filter(self._provider)
        self._version_filter = self._create_version_filter()
        self._identity_filter = self._create_identity_filter(self._provider)

        match (pool_uri, discovery, workers):
            case (pool_uri, None, None) if pool_uri is not None:
                # Tag semantics only — compatibility is enforced at
                # sentinel admission.
                match_tags = frozenset({pool_uri, *tags})

                def tag_filter(w):
                    return bool(match_tags & w.tags)

                # Borrows, never owns; see the ``pool_uri`` parameter.
                self._discovery = afilter(
                    tag_filter, LocalDiscovery.Subscriber(pool_uri)
                )
            case (None, discovery, None) if discovery is not None:
                # Tested ahead of the protocol check rather than inside
                # it: `DiscoverySubscriberLike` has `__aiter__` as its
                # only member, and an async generator has one too, so
                # the structural check admits the very object this
                # rejects and can never reach a test nested under it.
                if inspect.isasyncgen(discovery):
                    raise TypeError(
                        "'discovery' takes a subscriber, not the async "
                        "generator one returns; a generator is neither "
                        "picklable nor independently iterable, got: "
                        f"{type(discovery)}"
                    )
                if not isinstance(discovery, DiscoverySubscriberLike):
                    if callable(discovery):
                        raise TypeError(
                            "'discovery' takes no callable form; pass the "
                            "subscriber itself, got: "
                            f"{type(discovery)}"
                        )
                    raise TypeError(
                        f"Expected an object with __aiter__ per "
                        f"{DiscoverySubscriberLike.__name__}, got: "
                        f"{type(discovery)}"
                    )
                self._discovery = discovery
            case (None, None, workers) if workers is not None:
                compatible_workers = [
                    w for w in workers if self._incompatibility_reason(w) is None
                ]
                if quorum is not None and quorum > len(compatible_workers):
                    raise ValueError(
                        f"Quorum ({quorum}) cannot exceed compatible worker "
                        f"count ({len(compatible_workers)} of {len(workers)} "
                        "after security, version, and identity filtering) — "
                        "the quorum would never be satisfied"
                    )
                self._discovery = ReducibleAsyncIterator(
                    [
                        DiscoveryEvent("worker-added", metadata=w)
                        for w in compatible_workers
                    ]
                )
            case _:
                raise ValueError(
                    "Must specify exactly one of: "
                    "pool_uri, discovery_event_stream, or workers"
                )
        self._sentinel_task: asyncio.Task[None] | None = None
        #: This run's bind readiness, published to its sentinel; see
        #: `_BindReadiness`.
        self._bind_ready: _BindReadiness | None = None
        #: What this proxy has already reported about its sentinel's
        #: death, and the chaining state a re-raise must not accumulate.
        #: Holding the instance is also what marks it reported, so
        #: teardown can tell a failure that reached a caller from one
        #: that did not; see `FailureReport` and `stop`.
        self._sentinel_report: FailureReport | None = None
        self._loadbalancer_context: LoadBalancerContext | None = None
        self._handshake_throttle: _HandshakeWarningThrottle | None = None
        self._workers_changed: asyncio.Event | None = None
        #: The current admission of each worker admitted while a hook is
        #: configured, keyed by uid.
        self._admissions: dict[uuid.UUID, _Admission] | None = None
        #: Every hook task not yet finished, evicted workers' included,
        #: so a stop can wait them out.
        self._admission_tasks: set[asyncio.Task[None]] | None = None

    async def __aenter__(self):
        """Enter the proxy context and set it as the active proxy.

        Arm `_armed` *before* binding the proxy, so a second task
        entering a proxy in a `contextvars.Context` it does not own
        raises `wool.ChainContention` at this point rather than silently
        clobbering `wool.__proxy__`. The arming and its reset are
        registered on an `~contextlib.AsyncExitStack` (the same idiom
        `start` uses) so the marker is unwound if `enter` raises and
        reset on `__aexit__` — never leaked.
        """
        async with AsyncExitStack() as stack:
            token = self._armed.set(True)
            stack.callback(self._armed.reset, token)
            await self.enter()
            self._enter_stack = stack.pop_all()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ):
        """Exit the proxy context and reset the active proxy."""
        try:
            await self.exit(exc_type, exc_val, exc_tb)
        finally:
            if self._enter_stack is not None:
                await self._enter_stack.aclose()
                self._enter_stack = None

    def __hash__(self) -> int:
        return hash(str(self.id))

    def __eq__(self, value: object) -> bool:
        return isinstance(value, WorkerProxy) and hash(self) == hash(value)

    def __wool_reduce__(self) -> tuple[Callable[..., WorkerProxy], tuple[Any, ...]]:
        """Return constructor args for unpickling via Wool's pickler.

        The reduce tuple carries ``discovery``, ``loadbalancer``, the
        proxy id, ``lease``, ``lazy``, ``quorum``, and
        ``quorum_timeout``.  Credentials are NOT serialized — the
        restored proxy resolves them from the active credential
        context.

        WorkerProxy is guarded against vanilla pickling (see
        `__reduce_ex__`); this method is invoked only by Wool's own
        pickler.

        :returns:
            Tuple of (callable, args) for unpickling.
        :raises TypeError:
            If ``loadbalancer`` is a context manager instance, which
            cannot be pickled, or ``discovery`` is a context manager; see
            `~wool.DiscoverySubscriberLike`.
        """
        if isinstance(self._loadbalancer, (ContextManager, AsyncContextManager)):
            raise TypeError(
                "Cannot pickle WorkerProxy: the 'loadbalancer' parameter is a "
                "context manager instance "
                f"({type(self._loadbalancer).__name__}), which is not "
                "picklable. Wrap it in a callable instead (e.g., "
                "loadbalancer=my_cm instead of loadbalancer=my_cm())."
            )
        if isinstance(self._discovery, (ContextManager, AsyncContextManager)):
            raise TypeError(
                "Cannot pickle WorkerProxy: the 'discovery' subscriber is a "
                f"context manager ({type(self._discovery).__name__}), which "
                "cannot travel with the proxy. Its owner, a WorkerPool or the "
                "application, must enter it and pass on a picklable "
                "subscriber; see DiscoverySubscriberLike."
            )

        return (
            _restore_proxy,
            (
                self._discovery,
                self._loadbalancer,
                self._id,
                self._lease,
                self._lazy,
                self._quorum,
                self._quorum_timeout,
            ),
        )

    def __reduce_ex__(self, _protocol: SupportsIndex) -> NoReturn:
        """Reject vanilla pickling.

        WorkerProxy carries credentials that are resolved from the active
        credential context at construction and intentionally not
        transported across process boundaries.  Allowing vanilla
        `pickle.dumps` or `cloudpickle.dumps` would silently
        produce payloads that deserialize into nonsense outside the
        dispatch path.  Wool's own pickler consults ``reducer_override``
        (and therefore ``__wool_reduce__``) before ``__reduce_ex__``, so
        this guard is invisible to Wool's own serialization.

        `copy.copy` and `copy.deepcopy` also route through
        ``__reduce_ex__`` and are rejected for the same reason — a
        runtime-bound proxy has no meaningful copy semantics.

        :raises TypeError:
            Always.
        """
        raise TypeError(
            "WorkerProxy cannot be pickled via vanilla pickle/cloudpickle; "
            "it is serialized automatically when dispatched through Wool's "
            "runtime."
        )

    @property
    def id(self) -> uuid.UUID:
        return self._id

    @property
    def started(self) -> bool:
        """Return whether the proxy is currently started.

        ``False`` both before a start and after a stop; see `WorkerProxy`
        for the lifecycle.
        """
        return self._state is _Lifecycle.STARTED

    @property
    def lazy(self) -> bool:
        return self._lazy

    @property
    def quorum(self) -> int | None:
        """Configured minimum worker count, or ``None``/``0`` for no gate."""
        return self._quorum

    @property
    def quorum_timeout(self) -> float | None:
        """Seconds to wait for ``quorum`` workers; ``None`` waits indefinitely."""
        return self._quorum_timeout

    @property
    def workers(self) -> list[WorkerMetadata]:
        """Return the current metadata record of every discovered worker.

        A worker's record is replaced in place when discovery
        republishes it, so correlate entries across calls by
        `WorkerMetadata.uid` rather than by holding a record.
        """
        if self._loadbalancer_context:
            return [
                metadata for metadata, _ in self._loadbalancer_context.workers.values()
            ]
        else:
            return []

    @noreentry
    async def enter(self) -> None:
        """Enter the proxy context.

        Sets this proxy as the active context variable.  When
        ``lazy=True``, defers resource acquisition until
        `dispatch` is first called.  When ``lazy=False``,
        calls `start` eagerly.

        :raises RuntimeError:
            If the proxy has already been entered.  ``WorkerProxy``
            contexts are single-use — create a new instance instead
            of re-entering.
        :raises RuntimeError:
            If the proxy has already been started and ``lazy`` is
            ``False``.
        """
        self._proxy_token = wool.__proxy__.set(self)
        if self._lazy:
            return
        try:
            await self.start()
        except BaseException:
            wool.__proxy__.reset(self._proxy_token)
            self._proxy_token = None
            raise

    async def start(self) -> None:
        """Start the proxy by initiating discovery and load balancing.

        Takes a hold on the loop's channel pool (see `channel_pool_hold`),
        enters the load balancer, adopts the discovery subscriber, and
        launches the worker sentinel, handing all of it to `stop` to
        unwind in reverse. A start that fails at any step, the quorum
        wait included, releases what it had acquired in reverse order
        and leaves the proxy un-started, so a later `start` may retry. A
        load balancer configured as a context manager is exited with the
        failure and its suppression verdict ignored — see
        `wool.runtime.typing.resolved` — so a failed start is never
        reported as a started proxy. The proxy is starting for the whole
        of a failed start's unwind and new only once it returns, so a
        concurrent start, or a lazy dispatch, raises rather than racing
        it.

        :raises RuntimeError:
            If the proxy is starting, started, stopping, or stopped.
        :raises TypeError:
            If the resolved load balancer does not implement its
            protocol.
        :raises asyncio.TimeoutError:
            If the quorum wait does not complete within
            ``quorum_timeout``.
        :raises BaseException:
            Whatever killed the discovery subscription, if the quorum
            wait is what discovers it; see `WorkerProxy`.
        :raises ~wool.DiscoveryNamespaceNotFound:
            In place of the quorum wait's `asyncio.TimeoutError`, and
            without waiting it out — the sentinel's death is why the
            quorum can never arrive. See `WorkerProxy`.

        .. rubric:: Implementation notes

        Every context is entered on one `~contextlib.AsyncExitStack`,
        retained by `start` and unwound by `stop`, so the teardown order
        is written once. A failed start unwinds that same stack with the
        exception in hand rather than through a rollback path of its
        own, which is what forwards the failure to each entered context.
        """
        if self._state is not _Lifecycle.NEW:
            raise RuntimeError(self._state.value)

        self._state = _Lifecycle.STARTING
        self._start_loop = asyncio.get_running_loop()
        stack = AsyncExitStack()
        try:
            # Pushed first so it unwinds last, after every context has
            # exited.
            stack.callback(self._reset_state)
            await stack.enter_async_context(channel_pool_hold())
            self._loadbalancer_service = await stack.enter_async_context(
                resolved(
                    self._loadbalancer,
                    expect=(LoadBalancerLike, DispatchingLoadBalancerLike),
                )
            )
            # Classify the balancer once, here, so dispatch() need not
            # re-run a @runtime_checkable isinstance on the hot path.
            self._delegating = isinstance(self._loadbalancer_service, LoadBalancerLike)
            if (
                not self._delegating
                and isinstance(self._loadbalancer_service, DispatchingLoadBalancerLike)
                and not self._dispatching_deprecation_warned
            ):
                warnings.warn(
                    DISPATCHING_LOADBALANCER_DEPRECATION_MESSAGE,
                    DeprecationWarning,
                    stacklevel=2,
                )
                self._dispatching_deprecation_warned = True

            self._loadbalancer_context = LoadBalancerContext()
            # Built here, not in __init__, so its keys cannot outlive the
            # pool membership they mirror: a uid stranded by teardown could
            # never be discarded again, since a respawned worker gets a
            # fresh one.
            self._handshake_throttle = _HandshakeWarningThrottle()
            self._workers_changed = asyncio.Event()
            admissions = self._admissions = {}
            admission_tasks = self._admission_tasks = set()
            # Pushed before the sentinel's exit so it unwinds after it:
            # with the reconcile loop stopped, no hook starts behind it.
            stack.push_async_callback(self._end_admissions, admissions, admission_tasks)
            readiness = self._bind_ready = _BindReadiness()
            self._sentinel_task = asyncio.create_task(self._worker_sentinel(readiness))
            # So one future answers a waiting dispatch either way; see
            # `_await_bind`.
            self._sentinel_task.add_done_callback(lambda _: readiness.end())
            # Scheduled behind the sentinel's first step; see
            # `_BindReadiness`.
            asyncio.get_running_loop().call_soon(readiness.arm)
            # Pushed as an exit rather than a callback, so teardown can
            # see whether an exception is already being reported and
            # decline to displace it; see `_cancel_sentinel`.
            stack.push_async_exit(self._cancel_sentinel)

            if self._quorum:
                await asyncio.wait_for(self._await_workers(), self._quorum_timeout)
        except BaseException as exc:
            try:
                # Verdict discarded — see this method's docstring.
                await stack.__aexit__(type(exc), exc, exc.__traceback__)
            finally:
                # Starting until the unwind returns — see the docstring.
                self._state = _Lifecycle.NEW
            raise

        self._start_stack = stack
        self._state = _Lifecycle.STARTED

    async def exit(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> None:
        """Exit the proxy context.

        Resets the context variable when this context minted its token;
        a token from another context is discarded.  If the proxy was
        started, delegates to `stop`'s unwind with the exception info,
        which every context `start` entered receives.  Calling
        ``exit()`` on an un-started lazy proxy is a safe no-op.

        :param exc_type:
            Exception type if the context is exiting on an error, else
            ``None``.
        :param exc_val:
            The exception, else ``None``.
        :param exc_tb:
            Its traceback, else ``None``.
        :raises RuntimeError:
            If the proxy is not started, or was stopped, and ``lazy``
            is ``False``; or if a started proxy is exited on a loop
            other than the one that started it, which `stop` refuses.
            The proxy context token is reset before the refusal, so the
            proxy is left started but no longer installed, and the
            owning loop's `stop` is what completes the teardown.
        """
        if self._proxy_token is not None:
            try:
                wool.__proxy__.reset(self._proxy_token)
            except ValueError:
                # Minted in another context — the pool-finalizer path,
                # where a different task exits the proxy its routine
                # entered. That context died with its task, so there is
                # nothing to restore.
                pass
            self._proxy_token = None
        if not self.started:
            if not self._lazy:
                raise RuntimeError(self._state.value)
            return
        await self._unwind(exc_type, exc_val, exc_tb)

    async def stop(self) -> None:
        """Stop the proxy, terminating discovery and clearing connections.

        Unwinds what `start` acquired in reverse order: sentinel first
        (so it stops reading from the discovery subscriber), then the load
        balancer, and last the proxy's hold on the channel pool (see
        `channel_pool_hold`).  Every step runs even if an
        earlier one raises, and the proxy is stopping from the moment the unwind
        begins and stopped once it returns, so a second ``stop``, or a
        ``start``, raises rather than racing the unwind.

        :raises RuntimeError:
            If the proxy is not started, is already stopping or stopped,
            or is stopped on a loop other than the one that started it,
            in which case nothing is unwound and the proxy stays
            started.
        :raises ~wool.DiscoveryNamespaceNotFound:
            If the sentinel's discovery subscriber raised it and nothing
            else is reporting it: no quorum wait, no dispatch, and no
            exception already unwinding this context. One that reached a
            caller is not raised again, and one that would displace an
            exception in flight is logged instead. See `WorkerProxy`.
        :raises BaseException:
            An uncontained failure from retiring the loop's channels when
            this was the last hold — see
            `wool.runtime.resourcepool.ResourcePool.expire_all`.
        """
        await self._unwind(None, None, None)

    async def dispatch(
        self, task: Task, *, timeout: float | None = None
    ) -> AsyncGenerator:
        """Dispatch a task to an available worker.

        Selects a worker through the configured load balancer and
        returns its result stream. For `LoadBalancerLike`
        balancers, the proxy owns the dispatch-retry-evict loop: it
        calls `WorkerConnection.dispatch` on each candidate,
        evicts workers on non-transient errors, and reports outcomes
        back to the balancer via ``asend``/``athrow``.  For the
        deprecated `DispatchingLoadBalancerLike`, dispatch is
        delegated to the balancer's legacy ``dispatch`` method.

        A candidate whose ``on_admission`` hook is still running is
        held until the hook finishes, and one that leaves meanwhile is
        treated as departed; see the ``on_admission`` parameter.

        When ``lazy=True``, the proxy is started on first dispatch —
        which runs the quorum wait.  Subsequent dispatches do not
        re-check quorum; the load balancer surfaces "no workers
        available" directly if the worker set later drains.

        A first dispatch that fails inside its own start — a quorum
        timeout, or the subscription failing under the quorum wait —
        leaves the proxy un-started: the next dispatch re-runs
        ``start()`` and retries, re-paying the quorum wait. This lets a
        pool recover once a worker is admitted, without constructing a
        new proxy.

        A subscription that fails *after* the proxy is started does not
        unwind it. The proxy stays started, still holding the balancer
        and its channels, and every later dispatch the membership cannot
        serve reports the same failure, so retrying is what does not
        work: recover by stopping the proxy and starting another, or by
        leaving and re-entering the pool context.

        :param task:
            The `Task` to dispatch.
        :param timeout:
            Timeout in seconds for the per-worker dispatch attempt.
        :returns:
            An async generator streaming task results from the worker.
        :raises RuntimeError:
            If the proxy is stopping or stopped, or if it is not started
            and ``lazy`` is ``False``; a lazy dispatch concurrent with an
            explicit `start` raises, while one concurrent with another
            lazy dispatch's start waits for it.
        :raises NoWorkersAvailable:
            If every candidate the balancer yields fails to dispatch, or
            if the balancer declines while the subscription is still
            live; see `WorkerProxy`.
        :raises BaseException:
            Whatever killed the discovery subscription, if it was not a
            discovery error; see `WorkerProxy`.
        :raises ~wool.DiscoveryNamespaceNotFound:
            If the discovery subscription this proxy's membership comes
            from has failed, or fails while a dispatch the balancer
            declined waits on its bind, **and** the balancer finds no
            candidate.
            Reporting no workers would name the consequence of a lost
            namespace and leave its cause to be guessed. A dispatch the
            membership can still serve is served: discovery is a
            membership feed rather than the data plane, so a subscription
            that stopped reporting does not make the workers it already
            reported unusable. Where the balancer declines with workers
            still held, they were exhausted in the data plane and the
            `NoWorkersAvailable` carrying that chain is the answer. See
            `WorkerProxy`.
        :raises asyncio.TimeoutError:
            If the quorum wait fires during a lazy first dispatch. An
            exceeded per-attempt ``timeout`` does not surface here; the
            worker connection reports it as an `RpcError` that the
            dispatch loop handles.
        """
        if self._state is not _Lifecycle.STARTED:
            if not self._lazy or self._state in (
                _Lifecycle.STOPPING,
                _Lifecycle.STOPPED,
            ):
                raise RuntimeError(self._state.value)
            assert self._start_lock is not None
            async with self._start_lock:
                if self._state is _Lifecycle.NEW:
                    await self.start()
                elif self._state is not _Lifecycle.STARTED:
                    raise RuntimeError(self._state.value)

        # Bound once: a dispatch in flight across a `stop` outlives the
        # attributes, which `_reset_state` nulls.
        context = self._loadbalancer_context
        assert context is not None
        sentinel, readiness = self._sentinel_task, self._bind_ready
        try:
            # Balancer kind was resolved in start(); branch on the cached flag
            # rather than a per-dispatch structural isinstance.
            try:
                if self._delegating:
                    delegating = cast(LoadBalancerLike, self._loadbalancer_service)
                    return await self._delegate_dispatch(delegating, task, timeout)
                dispatching = cast(
                    DispatchingLoadBalancerLike, self._loadbalancer_service
                )
                return await dispatching.dispatch(task, context=context, timeout=timeout)
            except NoWorkersAvailable as error:
                # Consulted after the balancer declines rather than before
                # it runs. Discovery is a membership feed and not the data
                # plane, so a subscription that died leaves the workers it
                # already reported alive and dispatchable, and pre-empting
                # here made a dispatch fatal that had a worker to use.
                #
                # Substituted only when the membership is what is missing.
                # A balancer that declined while this proxy still holds
                # workers exhausted them in the data plane, and the
                # `NoWorkersAvailable` it raised carries the chain
                # explaining why — which the subscription's failure, raised
                # in its place, would discard.
                #
                # Both balancer kinds pass through here: the delegating kind
                # raises this itself when its candidates run out, and the
                # dispatching kind is handed the context whole and raises it
                # out of this proxy's sight.
                if context.workers:
                    raise
                # Held past the handler so the wait below runs clear of it.
                declined = error
            try:
                failure = await self._await_bind(sentinel, readiness)
                if failure is None:
                    raise declined
            finally:
                # The decline's traceback holds this frame, which would hold
                # the decline: a cycle pinning the task and the balancer's
                # frames until a collection, on every exit from the wait.
                del declined
        finally:
            # Every exit's traceback holds this frame: cleared so a caller
            # keeping the exception does not keep the run's sentinel, and
            # what it may die of, past `stop`.
            del sentinel, readiness
        # Reported clear of the handler above, which is what
        # `FailureReport` asks of a report whose chaining carries the
        # answer. Under the `except`, the held context would be replaced
        # by the very `NoWorkersAvailable` this proxy just judged the
        # wrong answer, naming it the cause of what replaced it.
        self._report_sentinel_failure(failure)

    @property
    def _sentinel_failure(self) -> BaseException | None:
        """What killed the sentinel, or ``None`` while it can still run.

        Read from the task rather than cached from a done callback. A
        callback runs a `asyncio.loop.call_soon` after the task settles,
        which is a window in which the task holds the answer and a cache
        does not, and a reader landing in it would report
        `NoWorkersAvailable` for a proxy that already knew better.

        A sentinel that ended by cancellation has no failure.
        Cancellation is intent rather than fault — the same rule
        `~wool.utilities.fanout.Fanout` applies to a consumer whose pull
        is cancelled — and teardown is where the sentinel's cancellation
        comes from.

        :returns:
            The sentinel's exception, or ``None``.
        """
        return _task_failure(self._sentinel_task)

    @staticmethod
    async def _await_bind(
        sentinel: asyncio.Task[None] | None, readiness: _BindReadiness | None
    ) -> BaseException | None:
        """Wait for the subscription to bind or fail, and return its failure.

        Returns at once when the readiness has resolved or the sentinel
        has ended, and otherwise once the readiness resolves; see
        `_BindReadiness`.

        :param sentinel:
            The sentinel task of the run the dispatch belongs to.
        :param readiness:
            The readiness that run published to its sentinel.
        :returns:
            What killed the sentinel, or ``None`` if nothing has; see
            `_task_failure`.

        .. rubric:: Implementation notes

        `start` ends the readiness with the sentinel, so the one future
        answers either way: a successful bind resolves it, and a failed
        one ends the sentinel. The sentinel's route is a backstop, so
        the wait stays bounded even if the sentinel ends before an
        iteration it started has released its claim. Waiting on the one
        future also keeps each waiter's callback off the sentinel, whose
        list would otherwise grow with every dispatch waiting at once.
        """
        if (
            sentinel is not None
            and readiness is not None
            and not sentinel.done()
            and not readiness.future.done()
        ):
            # `wait` rather than awaiting it: it does not cancel the
            # future, so a dispatch cancelled here leaves the run as it
            # found it.
            await asyncio.wait({readiness.future})
        return _task_failure(sentinel)

    async def _delegate_dispatch(
        self,
        loadbalancer: LoadBalancerLike,
        task: Task,
        timeout: float | None,
    ) -> AsyncGenerator:
        """Drive a delegating load balancer through one dispatch.

        Implements the driver side of the `LoadBalancerLike` handshake.

        Only `RpcError` is treated as a worker-health signal:
        a non-transient `RpcError` triggers eviction from the
        context before the balancer is notified, so it observes the
        capacity change when choosing the next candidate; a
        `TransientRpcError` skips the worker without eviction. A
        `HandshakeError` is skipped without eviction by the same rule
        (see `HandshakeError` for the recoverability and logging
        contract and `_HandshakeWarningThrottle` for the warning
        cadence).

        Exceptions that are not worker-health signals — e.g., a
        strict-mode `wool.ChainSerializationError` or a
        `ValueError` — propagate to the caller unwrapped,
        without eviction or retry. Cancellation (``CancelledError``)
        and other ``BaseException`` subclasses propagate the same way —
        they are caller intent, not worker failures.

        :param loadbalancer:
            The load balancer to drive.
        :param task:
            The task to dispatch.
        :param timeout:
            Per-attempt timeout forwarded to
            `WorkerConnection.dispatch`.
        :returns:
            The result stream from the first successful dispatch.
        :raises NoWorkersAvailable:
            If the balancer's generator ends without producing a
            successful candidate.
        :raises RuntimeError:
            If the balancer's generator yields another candidate
            after receiving a success signal via ``asend``.
        """
        assert self._loadbalancer_context is not None
        assert self._handshake_throttle is not None
        assert self._workers_changed is not None
        assert self._admissions is not None
        # Snapshot before the awaits — see _evict.
        ctx = self._loadbalancer_context
        throttle = self._handshake_throttle
        changed = self._workers_changed
        admissions = self._admissions
        generator = loadbalancer.delegate(task, context=ctx)
        try:
            try:
                uid = await anext(generator)
            except StopAsyncIteration:
                raise NoWorkersAvailable()

            while True:
                current = ctx.workers.get(uid)
                if current is None:
                    # Departed worker: not a dispatch failure — see
                    # LoadBalancerLike.
                    try:
                        uid = await anext(generator)
                    except StopAsyncIteration:
                        raise NoWorkersAvailable()
                    continue

                admission = admissions.get(uid)
                if admission is not None and not admission.ready.is_set():
                    # Held until the worker's admission hook finishes —
                    # see the ``on_admission`` parameter. The worker may
                    # have left or been admitted anew meanwhile, so the
                    # same uid is looked up again.
                    await admission.ready.wait()
                    continue

                metadata, connection = current
                try:
                    stream = await connection.dispatch(task, timeout=timeout)
                except RpcError as exc:
                    # Catch only RpcError: any other exception falls to the
                    # outer finally, which aclose()s the generator without
                    # eviction.
                    if not isinstance(exc, TransientRpcError):
                        await self._evict(
                            ctx, throttle, changed, admissions, metadata, connection
                        )
                    elif isinstance(exc, HandshakeError):
                        # Transient by the worker-health contract, so the
                        # split above already skips without eviction; this
                        # branch only selects the diagnostic warning — see
                        # HandshakeError and _HandshakeWarningThrottle.
                        throttle.warn(metadata, exc)
                    try:
                        uid = await generator.athrow(exc)
                    except StopAsyncIteration:
                        raise NoWorkersAvailable() from exc
                    continue

                # Successful dispatch: a later failure from this worker
                # is a new incident — see _HandshakeWarningThrottle.
                throttle.discard(uid)

                # Success path: connection.dispatch() returned a live
                # stream. The proxy owns it until handed off via
                # `return`. A cancel or a contract-violation RuntimeError
                # between here and the return would orphan the gRPC
                # call, so we guard with try/finally and transfer
                # ownership explicitly by nulling out `stream` on
                # handoff.
                try:
                    try:
                        trailing = await generator.asend(uid)
                    except StopAsyncIteration:
                        result, stream = stream, None
                        return result
                    raise RuntimeError(
                        f"LoadBalancerLike.delegate yielded "
                        f"{trailing!r} after receiving a success signal "
                        f"via asend(); the generator MUST terminate "
                        f"after acknowledging success."
                    )
                finally:
                    if stream is not None:
                        # Did not successfully hand off the stream —
                        # close it so the underlying gRPC call is
                        # released. Covers both cancellation during
                        # asend and the contract-violation RuntimeError
                        # path.
                        await stream.aclose()
        finally:
            # Release any generator-scope resources the balancer holds.
            # Runs on every exit path: success, NoWorkersAvailable,
            # cancellation, and contract violations.
            await generator.aclose()

    def _create_security_filter(
        self, provider: WorkerCredentialsProvider | None
    ) -> Callable[[WorkerMetadata], bool]:
        """Create the security arm of the sentinel admission gate.

        Workers and proxies must have compatible security settings:
        - Proxy with credentials only admits workers with secure=True
        - Proxy without credentials only admits workers with secure=False

        :param provider:
            Credential provider for this proxy, or ``None``.
        :returns:
            Predicate function for filtering workers by security
            compatibility.
        """
        if provider is not None:
            # Proxy has credentials: only accept secure workers
            return lambda metadata: metadata.secure
        else:
            # Proxy has no credentials: only accept insecure workers
            return lambda metadata: not metadata.secure

    @staticmethod
    def _create_identity_filter(
        provider: WorkerCredentialsProvider | None,
    ) -> Callable[[WorkerMetadata], bool]:
        """Create the identity arm of the sentinel admission gate.

        Applies the ``peers`` policy on ``provider`` to a worker's
        advertised identity. `WorkerProxy` documents the two states and
        what each admits.

        :param provider:
            Credential provider for this proxy, or ``None``.
        :returns:
            Predicate function for filtering workers by advertised
            identity.

        .. rubric:: Implementation notes

        This arm decides admission only; it never takes the
        advertisement as authority, since whether the discovery backend
        is trustworthy is a property of the deployment rather than of
        this predicate. A worker claiming a name it holds no
        certificate for therefore passes this gate and fails to
        connect, which is the intended outcome.

        Rejecting an unnamed worker outright, rather than abstaining
        and letting the handshake decide, is what keeps that true: an
        unnamed worker whose certificate happens to carry a SAN for its
        own address would otherwise verify successfully against that
        address, admitting a worker whose logical name was never
        checked at all.
        """
        if provider is None:
            return lambda metadata: True
        return lambda metadata: provider.accepts_peer(metadata.identity)

    @staticmethod
    def _create_version_filter() -> Callable[[WorkerMetadata], bool]:
        """Create the version arm of the sentinel admission gate.

        A worker is accepted when its version is greater than or
        equal to the local proxy version within the same major
        version.  Workers with unparsable versions are rejected.

        :returns:
            Predicate function for filtering workers by version
            compatibility.
        """
        from wool import protocol

        local_version = parse_version(protocol.__version__)
        if local_version is None:
            warnings.warn(
                f"Local protocol version {protocol.__version__!r} is not "
                "a parsable version; the admission gate rejects every "
                "worker until the proxy's own version metadata is available.",
                UnparsableVersionWarning,
                stacklevel=3,
            )

        def version_filter(metadata: WorkerMetadata) -> bool:
            worker_version = parse_version(metadata.version)
            if local_version is None or worker_version is None:
                return False
            return is_version_compatible(local_version, worker_version)

        return version_filter

    def _incompatibility_reason(self, metadata: WorkerMetadata) -> str | None:
        """Describe why the gate rejects ``metadata``, or None if it passes.

        Reported in order of how fundamental the mismatch is: security,
        then version, then identity.
        """
        if not self._security_filter(metadata):
            return "security"
        if not self._version_filter(metadata):
            return "version"
        if not self._identity_filter(metadata):
            # Name the policy: an operator seeing an empty pool needs to
            # know which names were expected, not merely that identity
            # was the arm that refused.
            accepted = (
                self._provider.describe_peers() if self._provider is not None else ""
            )
            return (
                f"identity {metadata.identity!r} (accepted peers: {accepted})"
                if accepted
                else f"identity {metadata.identity!r}"
            )
        return None

    def _sentinel_reported(self, failure: BaseException) -> FailureReport | None:
        """Return the report covering *failure*, if one already exists.

        The one place the held report is compared against a failure, so
        that reporting and teardown cannot drift into opposite answers
        about whether a caller has already been told. Returns the report
        rather than a bool because its one caller that needs the answer
        also needs the object.

        :param failure:
            What the sentinel died of.
        :returns:
            The held report when it covers ``failure``, else ``None`` —
            including when nothing has been reported.
        """
        report = self._sentinel_report
        if report is not None and report.failure is failure:
            return report
        return None

    def _report_sentinel_failure(self, failure: BaseException) -> NoReturn:
        """Raise the sentinel's failure, recording that it was reported.

        The one door every report goes through, so that what a raise
        accumulates is put back exactly once per report and teardown can
        tell a failure that reached a caller from one that did not; see
        `FailureReport`.

        :param failure:
            What the sentinel died of; see `_task_failure`.
        :raises BaseException:
            ``failure``, always.
        """
        report = self._sentinel_reported(failure)
        if report is None:
            # One start owns one sentinel and so one failure; rebuilding
            # on a mismatch keeps that local rather than assumed.
            report = self._sentinel_report = FailureReport(failure)
        report.raise_failure()

    async def _await_workers(self):
        """Block until at least ``quorum`` workers are admitted.

        Waits on the workers-changed event set by
        `_worker_sentinel` after each add or drop, re-checking
        the worker count after each wakeup.  The caller is expected
        to gate this call on ``self._quorum`` being a positive
        integer; calling with ``quorum`` of ``None`` or ``0`` will
        loop forever.

        A sentinel that died is what the quorum will never arrive
        because of, so its failure is raised here rather than waited
        out: the wait is bounded by ``quorum_timeout``, and reporting
        that timeout would name the symptom and discard the cause.

        :raises BaseException:
            Whatever killed the sentinel, if anything did.
        """
        assert self._quorum is not None and self._quorum > 0
        assert self._workers_changed is not None
        while True:
            failure = self._sentinel_failure
            if failure is not None:
                self._report_sentinel_failure(failure)
            if (
                self._loadbalancer_context
                and len(self._loadbalancer_context.workers) >= self._quorum
            ):
                return
            await self._workers_changed.wait()
            self._workers_changed.clear()

    async def _cancel_sentinel(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool:
        """Retire the sentinel, reporting a death nothing else reported.

        The task reference is dropped first and on every path, including
        the one that raises. A proxy that kept it would keep the dead
        task, its traceback, and through that the subscription's frame,
        its observer and its cached membership, for the rest of the run.
        What survives this is cleared by `_reset_state`, which only a
        `stop` reaches — so on the path `dispatch` documents, where a
        subscription fails after the start and the proxy stays started,
        the bound is the proxy's life rather than one start. What a
        report of that failure goes on retaining is `FailureReport`'s
        to state.

        A failure that already reached a caller is not raised again. The
        quorum wait and `dispatch` report the cause where the caller
        asked for the membership; teardown reports it when no caller
        has; see `WorkerProxy`. Raising it twice would replace whatever the
        caller's own block was failing with — that exception surviving
        only as a ``__context__`` — for nothing they had not been told.

        For the same reason it never displaces an exception the unwind
        already carries. An unreported failure arriving while something
        else is being reported is logged rather than raised, so the
        caller keeps the exception that reached them first and the cause
        is still recorded.

        A sentinel that ended by cancellation reports nothing; see
        `_sentinel_failure`.

        :param exc_type:
            Type of the exception unwinding the start stack, if any.
        :param exc:
            The exception unwinding the start stack, if any.
        :param exc_tb:
            Traceback of the exception unwinding the start stack.
        :returns:
            ``False`` — the caller's own exception is never suppressed.
        :raises BaseException:
            The sentinel's failure, when nothing else is reporting one.
        """
        task, self._sentinel_task = self._sentinel_task, None
        if task is None:
            return False
        task.cancel()
        try:
            # Settled rather than awaited for its outcome, so the
            # failure is read off the task by the one accessor that
            # reads it. `await task` would re-raise from this frame and
            # append it to the traceback a report then holds, which is
            # the accumulation `FailureReport` exists to bound — and it
            # gave teardown a different answer from `dispatch` for the
            # same failure.
            await asyncio.wait({task})
        except asyncio.CancelledError:
            # This teardown was itself cancelled; the sentinel's own
            # cancellation arrives as a cancelled task, not as a raise.
            return False
        failure = _task_failure(task)
        if failure is None:
            return False
        if self._sentinel_reported(failure) is not None:
            return False
        if exc is not None:
            _logger.warning(
                "Discovery sentinel of proxy %s died; reporting %s, "
                "which reached the caller first",
                self._id,
                type(exc).__name__,
                exc_info=failure,
            )
            return False
        self._report_sentinel_failure(failure)
        return False

    @staticmethod
    async def _end_admissions(
        admissions: dict[uuid.UUID, _Admission],
        tasks: set[asyncio.Task[None]],
    ) -> None:
        """End every admission and wait out the admission hooks still running.

        Each running hook is cancelled, without a warning, and each
        dispatch waiting on one is released; see the ``on_admission``
        parameter of `WorkerProxy`.
        """
        for admission in admissions.values():
            admission.depart()
        admissions.clear()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)

    async def _unwind(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Unwind what `start` acquired with the given exception info.

        Each context `start` entered receives it — see `stop` for the
        order and the state contract.

        A refusal here keeps the run alive, and with it whatever the run
        holds: the sentinel's task and any report of its failure are
        cleared by `_reset_state`, which this unwind is what reaches. A
        proxy refused on either ground below therefore retains them
        until it is stopped from the loop that owns it.

        .. rubric:: Implementation notes

        The loop is checked before the stack is touched. Everything
        `start` entered belongs to the loop that entered it, and an exit
        stack unwound from another loop runs each of those exits on the
        wrong loop and keeps going past the first that fails, so the
        innermost context's refusal survives only as a ``__context__``
        while the outer ones have already torn foreign state down.
        Refusing up front leaves the proxy started and every resource
        intact, to be stopped from the loop that owns it.
        """
        if self._state is not _Lifecycle.STARTED:
            raise RuntimeError(self._state.value)
        if self._start_loop is not asyncio.get_running_loop():
            raise RuntimeError(
                "Proxy cannot be stopped on a loop other than the one that started it"
            )
        self._state = _Lifecycle.STOPPING
        stack, self._start_stack = self._start_stack, None
        assert stack is not None, "a started proxy holds its start stack"
        try:
            await stack.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            self._state = _Lifecycle.STOPPED

    def _reset_state(self) -> None:
        """Null the per-start collaborator references."""
        self._start_loop = None
        self._loadbalancer_context = None
        self._handshake_throttle = None
        self._loadbalancer_service = None
        self._workers_changed = None
        self._admissions = None
        self._admission_tasks = None
        # Cleared last, after `_cancel_sentinel` has had its chance to
        # report: this unwinds after it does, a proxy reset to NEW can be
        # started again, and what was reported belongs to the run that is
        # ending. The task goes with it, since holding a finished one
        # pins its traceback and everything that traceback reaches.
        self._sentinel_task = None
        self._sentinel_report = None
        self._bind_ready = None

    async def _evict(
        self,
        context: LoadBalancerContext,
        throttle: _HandshakeWarningThrottle,
        changed: asyncio.Event,
        admissions: dict[uuid.UUID, _Admission],
        metadata: WorkerMetadata,
        connection: WorkerConnection | None = None,
    ) -> None:
        """Remove a worker from the pool and retire its channel.

        Closes the worker's connection now rather than leaving its
        channel to the pool's idle TTL — see `WorkerConnection.close`. A
        close that fails is logged and contained, so a departure cannot
        propagate into the path that observed it. Ends the worker's
        admission, cancelling a running admission hook; see the
        ``on_admission`` parameter of `WorkerProxy`.

        The context, throttle, event, and admissions are supplied by the
        caller rather than read from the proxy, so a caller holding a
        snapshot across an await is not exposed to a concurrent stop's
        reset.

        :param context:
            The load-balancer context to remove the worker from.
        :param throttle:
            The handshake-warning throttle to forget the worker in.
        :param changed:
            The event that wakes a quorum wait on a membership change.
        :param admissions:
            The current admissions, keyed by uid.
        :param metadata:
            The departing worker's record.
        :param connection:
            The handle to close; defaults to the one the context
            currently holds for the worker, which a refresh may have
            replaced.
        """
        if connection is None:
            held = context.workers.get(metadata.uid)
            connection = held[1] if held is not None else None
        context.remove_worker(metadata)
        # Departed the pool — see _HandshakeWarningThrottle.
        throttle.discard(metadata.uid)
        if (admission := admissions.pop(metadata.uid, None)) is not None:
            admission.depart()
        changed.set()
        if connection is None:
            return
        try:
            await connection.close()
        except Exception:
            _logger.warning(
                "Closing the connection of departed worker %s failed",
                metadata.uid,
                exc_info=True,
            )

    async def _worker_sentinel(self, readiness: _BindReadiness):
        """Run the reconcile loop, waking the quorum wait when it ends.

        Publishes ``readiness`` before anything else, in this task's own
        context, so each subscription the reconcile loop starts claims
        it; see `_BindReadiness`.

        The wake is the load-bearing half of the sentinel's ending.
        Every other setter of that event is on a path this task owns, so
        a caller parked in `_await_workers` would otherwise wait out the
        whole quorum timeout for an event nothing could set, and report
        that timeout instead of what happened.

        Set here rather than from a done callback on the task: a
        callback is a `asyncio.loop.call_soon` later, which is a window
        in which the task holds the failure and the proxy does not, and
        it would make the task hold the proxy that holds the task. The
        event says only that something ended; the task carries what.
        """
        _bind_readiness.set(readiness)
        try:
            await self._reconcile_workers()
        finally:
            if self._workers_changed is not None:
                self._workers_changed.set()

    async def _reconcile_workers(self):
        """Reconcile discovery events against the load-balancer context.

        The single admission gate for every discovery subscriber.
        ``worker-added`` and ``worker-updated`` are handled
        identically — each reconciles the worker's membership to its
        current eligibility, regardless of how the proxy was
        constructed (a subscription filter screens on tags or any
        user-chosen metadata field, never on the gate's own criteria).
        An event whose metadata `_incompatibility_reason` rejects
        evicts the worker if it was admitted and is otherwise ignored;
        an eligible worker not yet held is
        admitted subject to the lease; an eligible worker already held
        is refreshed in place. Because either event type can admit or
        evict, a worker that crosses the compatibility boundary in
        either direction is tracked correctly on every path.
        ``worker-dropped`` events remove unconditionally: removing an
        unknown worker is a no-op.
        """
        assert self._loadbalancer_context is not None
        assert self._handshake_throttle is not None
        assert self._workers_changed is not None
        assert self._admissions is not None
        assert self._admission_tasks is not None
        context = self._loadbalancer_context
        throttle = self._handshake_throttle
        changed = self._workers_changed
        admissions = self._admissions
        admission_tasks = self._admission_tasks
        hook = self._on_admission

        # Pinning is gated on the policy being configured — see
        # `WorkerProxy` for the two states. The local reason: a policy is
        # what vets an advertisement, so with none, pinning here would
        # let a worker choose the name it is checked against and pass by
        # asserting itself. Gated, every pinned name is one the caller
        # listed.
        gated = self._provider is not None and self._provider.peers is not None

        def connect(metadata: WorkerMetadata) -> WorkerConnection:
            # The provider is passed through unresolved so each dispatch
            # resolves current material — see WorkerConnection.
            if self._provider is None:
                return WorkerConnection(metadata.address, options=metadata.options)
            return WorkerConnection(
                metadata.address,
                credentials=self._provider,
                options=metadata.options,
                peer=metadata.identity if gated else None,
            )

        def same_channel_key(a: WorkerMetadata, b: WorkerMetadata) -> bool:
            # The advertised inputs to the channel key — the identity only
            # when the peers policy gates it. See WorkerConnection.
            return (a.address, a.options, a.identity) == (
                b.address,
                b.options,
                b.identity,
            )

        async for event in self._discovery:
            match event.type:
                case "worker-added" | "worker-updated":
                    uid = event.metadata.uid
                    # Bind once: the ``workers`` property builds a fresh
                    # MappingProxyType per access, and this branch runs per
                    # still-registered worker every rescan.
                    workers = context.workers
                    present = uid in workers
                    reason = self._incompatibility_reason(event.metadata)
                    if reason is not None:
                        # Incompatible now — evict an admitted worker
                        # whose posture flipped; ignore one never held.
                        # Admission and eviction are one authority here,
                        # independent of the event type.
                        if present:
                            _logger.debug(
                                "Admission gate evicted worker %s: incompatible %s",
                                uid,
                                reason,
                            )
                            await self._evict(
                                context, throttle, changed, admissions, event.metadata
                            )
                        else:
                            # Fires per rescan for standing chaff, so
                            # debug keeps it out of the default log.
                            _logger.debug(
                                "Admission gate rejected worker %s: incompatible %s",
                                uid,
                                reason,
                            )
                        continue
                    if present:
                        # Refresh in place; membership is unchanged — see
                        # the class docstring for the handle.
                        held_metadata, held_connection = workers[uid]
                        context.update_worker(
                            event.metadata,
                            held_connection
                            if same_channel_key(held_metadata, event.metadata)
                            else connect(event.metadata),
                        )
                    elif self._lease is not None and len(workers) >= self._lease:
                        # Admission is per uid — see the ``lease``
                        # parameter on this class.
                        continue
                    else:
                        _logger.debug("Admission gate admitted worker %s", uid)
                        context.add_worker(event.metadata, connect(event.metadata))
                        if hook is not None:
                            admission = _Admission(self, context, event.metadata)
                            admissions[uid] = admission
                            admission.task = asyncio.create_task(admission.run(hook))
                            admission_tasks.add(admission.task)
                            admission.task.add_done_callback(admission_tasks.discard)
                        changed.set()
                case "worker-dropped":
                    await self._evict(
                        context, throttle, changed, admissions, event.metadata
                    )
