"""The admission hook.

Provides `AdmittedWorker`, the handle an ``on_admission`` hook receives
for a worker its `WorkerProxy` has just admitted, along with the hook's
type and the signals it raises and emits.
"""

from __future__ import annotations

import asyncio
import inspect
import uuid
import warnings
from typing import TYPE_CHECKING
from typing import AsyncGenerator
from typing import Awaitable
from typing import Callable
from typing import TypeAlias
from typing import TypeVar
from typing import cast

from wool.exceptions import WoolError
from wool.exceptions import WoolWarning
from wool.runtime.loadbalancer.base import LoadBalancerContext
from wool.runtime.routine.wrapper import dispatch_through
from wool.runtime.worker.metadata import WorkerMetadata

if TYPE_CHECKING:
    from wool.runtime.routine.task import Task
    from wool.runtime.worker.proxy import WorkerProxy

R = TypeVar("R")

# public
AdmissionHook: TypeAlias = Callable[["AdmittedWorker"], Awaitable[None] | None]
"""A callable a `WorkerProxy` invokes once for every worker it admits.

It may be a plain function or a coroutine function; a returned awaitable
is awaited. See the ``on_admission`` parameter of `WorkerProxy`.
"""


# public
class WorkerDeparted(WoolError):
    """Raised when a targeted dispatch names a worker that has left the pool.

    An `AdmittedWorker` stays usable for as long as the admission it was
    issued for, which ends when the worker is evicted, dropped by
    discovery, or the proxy stops. A worker evicted and then admitted
    again is a new admission with a new handle; the old handle keeps
    raising this.
    """

    def __init__(self, uid: uuid.UUID):
        super().__init__(f"Worker {uid} has left the pool")
        self.uid = uid


# public
class AdmissionHookWarning(WoolWarning):
    """Emitted when an ``on_admission`` hook raises.

    The message names the worker's uid and the hook's exception. The
    worker stays in the pool and the dispatches waiting on it proceed,
    so a consumer that requires the hook's work to have happened
    enforces that on the worker side. Filter this category to
    ``"error"`` to surface the failure in the task that ran the hook
    rather than in the warning log; it still does not reach the
    dispatches the hook was holding.
    """


# public
class AdmittedWorker:
    """A handle on one worker a `WorkerProxy` has admitted.

    An ``on_admission`` hook receives one per admission. Through it the
    hook dispatches routines to that worker alone, before any routine
    the load balancer routes there is sent, and the handle stays usable
    after the hook returns, for as long as the worker remains admitted.

    Handles are created by the proxy; there is no public constructor.
    """

    __slots__ = ("_admission",)

    def __init__(self, admission: _Admission):
        self._admission = admission

    def __repr__(self) -> str:
        return f"AdmittedWorker(uid={self.uid})"

    @property
    def metadata(self) -> WorkerMetadata:
        """The admitted worker's metadata, as advertised when it was admitted."""
        return self._admission.metadata

    @property
    def uid(self) -> uuid.UUID:
        """The admitted worker's uid."""
        return self._admission.metadata.uid

    def dispatch(self, routine: Callable[..., R], /, *args, **kwargs) -> R:
        """Dispatch ``routine`` to this worker, bypassing the load balancer.

        The return value has the routine's own shape, as with
        `WorkerPool.dispatch`: a coroutine to await for a coroutine
        routine, or an async generator supporting ``asend``, ``athrow``
        and ``aclose`` for an async generator routine. As with a routine
        call, nothing is sent until the coroutine is awaited or the
        generator first iterated.

        A dispatch through the handle is never held by the worker's
        admission hook, since it is how the hook does its work. Streams
        it opens outlive the hook and end when the caller closes them or
        the worker goes away. The routine's own nested routine calls
        route through the pool as usual.

        Because the caller chose the target, a failure is raised rather
        than retried on another worker: a backpressure rejection
        (``RESOURCE_EXHAUSTED``) surfaces as a `TransientRpcError`, and
        no failure through the handle evicts the worker.

        :param routine:
            The `wool.routine`-decorated function to dispatch.
        :param args:
            Positional arguments for ``routine``.
        :param kwargs:
            Keyword arguments for ``routine``.
        :returns:
            Whatever calling ``routine`` returns — a coroutine or an
            async generator — sent to this worker.
        :raises TypeError:
            If ``routine`` is not `wool.routine`-decorated.
        :raises WorkerDeparted:
            When the dispatch is sent, if the worker has left the pool.
        :raises RpcError:
            When the dispatch is sent, if the worker rejects or fails
            it; see `WorkerConnection.dispatch`.
        """
        # `dispatch_through` uses its proxy only as a `WorkerProxyLike`,
        # which the admission is; see `_Admission`.
        return dispatch_through(
            cast("WorkerProxy", self._admission), routine, *args, **kwargs
        )


class _Admission:
    """One admission of one worker by one started `WorkerProxy`.

    Holds the hook's task, the event balancer-routed dispatches to the
    worker wait on, and whether the admission has ended. It is also the
    `~wool.runtime.routine.task.WorkerProxyLike` an `AdmittedWorker`
    dispatches through.

    .. rubric:: Implementation notes

    A dispatched task names this record as its proxy only until it is
    sent: `dispatch` rebinds it to the owning proxy, so the task
    serializes as any other does and the worker routes the routine's
    nested calls through the pool rather than back to this worker.
    """

    __slots__ = ("proxy", "context", "metadata", "ready", "task", "departed")

    def __init__(
        self,
        proxy: WorkerProxy,
        context: LoadBalancerContext,
        metadata: WorkerMetadata,
    ):
        self.proxy = proxy
        self.context = context
        self.metadata = metadata
        self.ready = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        self.departed = False

    @property
    def id(self) -> uuid.UUID:
        return self.proxy.id

    async def dispatch(
        self, task: Task, *, timeout: float | None = None
    ) -> AsyncGenerator:
        """Send ``task`` to this admission's worker over its current connection.

        :raises WorkerDeparted:
            If the admission has ended.
        """
        held = None if self.departed else self.context.workers.get(self.metadata.uid)
        if held is None:
            raise WorkerDeparted(self.metadata.uid)
        task.proxy = self.proxy
        return await held[1].dispatch(task, timeout=timeout)

    async def run(self, hook: AdmissionHook) -> None:
        """Run ``hook`` for this admission, then release the waiting dispatches.

        A hook that raises is reported as an `AdmissionHookWarning`; one
        cancelled because the admission ended or the proxy stopped is
        not reported.
        """
        try:
            result = hook(AdmittedWorker(self))
            if inspect.isawaitable(result):
                await result
        except Exception as exc:
            warnings.warn(
                f"on_admission hook for worker {self.metadata.uid} raised {exc!r}",
                AdmissionHookWarning,
                stacklevel=1,
            )
        finally:
            self.ready.set()

    def depart(self) -> None:
        """End the admission: cancel a running hook and release its waiters."""
        self.departed = True
        if self.task is not None:
            self.task.cancel()
        self.ready.set()
