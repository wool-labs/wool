from __future__ import annotations

import asyncio
import contextvars
import logging
import warnings
from collections.abc import Callable
from contextlib import asynccontextmanager
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import field
from inspect import isasyncgen
from inspect import isasyncgenfunction
from inspect import iscoroutinefunction
from types import TracebackType
from typing import AsyncGenerator
from typing import ContextManager
from typing import Coroutine
from typing import Dict
from typing import Generic
from typing import Protocol
from typing import SupportsInt
from typing import Tuple
from typing import TypeAlias
from typing import TypeVar
from typing import overload
from typing import runtime_checkable
from uuid import UUID

import cloudpickle
from typing_extensions import deprecated

import wool
from wool import protocol
from wool.runtime.context.runtime import RuntimeContext

Args = Tuple
Kwargs = Dict
# Types only the deprecated Task.timeout field; remove it, and the
# SupportsInt import, together with that field in 0.18.
Timeout = SupportsInt
Routine: TypeAlias = Coroutine | AsyncGenerator
W = TypeVar("W", bound=Routine)


_do_dispatch: ContextVar[bool] = ContextVar("_do_dispatch", default=True)


@contextmanager
def _do_dispatch_context_manager(flag: bool, /):
    token = _do_dispatch.set(flag)
    try:
        yield
    finally:
        _do_dispatch.reset(token)


@overload
def do_dispatch() -> bool: ...


@overload
def do_dispatch(flag: bool, /) -> ContextManager[None]: ...


def do_dispatch(flag: bool | None = None, /) -> bool | ContextManager[None]:
    """Read or scope the dispatch-routing flag.

    Called with no argument, returns the current flag value. Called
    with a *flag* argument, returns a context manager that sets the
    flag for the duration of its ``with`` block and restores the
    prior value on exit. The flag governs whether the surrounding
    ``@routine`` invocation routes through the worker pool (``True``,
    the default) or runs locally (``False``); ``with do_dispatch(False):``
    is the standard way to opt a nested call out of dispatch.
    """
    if flag is None:
        return _do_dispatch.get()
    else:
        return _do_dispatch_context_manager(flag)


@runtime_checkable
class WorkerProxyLike(Protocol):
    """Protocol defining the interface required by Task for proxy objects.

    This allows both the actual WorkerProxy and test doubles to be used
    with Task without requiring inheritance.
    """

    @property
    def id(self) -> UUID: ...

    async def dispatch(
        self, task: Task, *, timeout: float | None = None
    ) -> AsyncGenerator: ...


# public
@dataclass
class Task(Generic[W]):
    """Represents a distributed task to be executed in the worker pool.

    Each task encapsulates a function call along with its arguments and
    execution context. Tasks are created when decorated functions are
    invoked and contain all necessary information for remote execution
    including serialization, routing, and result handling.

    :param id:
        Unique identifier for this task instance.
    :param callable:
        The asynchronous function to execute.
    :param args:
        Positional arguments for the function.
    :param kwargs:
        Keyword arguments for the function.
    :param proxy:
        Proxy object for task dispatch and routing (satisfies
        `WorkerProxyLike`).
    :param timeout:
        Inert. Nothing enforces it and it is not sent to the worker;
        the runtime has no per-task execution timeout. To bound a
        routine's run time, wrap the call in `asyncio.timeout`; see
        `wool.routine` for how cancellation reaches the worker.
        Passing a truthy value emits a `DeprecationWarning`; reading
        or assigning the field does not.

        .. deprecated:: 0.17.1
           Will be removed in 0.18.
    :param caller:
        UUID of the calling task if this is a nested task.
    :param exception:
        Inert. The runtime never populates it on either side; a
        routine's failure reaches the caller as the original
        exception, re-raised. Passing a value other than ``None``
        emits a `DeprecationWarning`; reading or assigning the field
        does not.

        .. deprecated:: 0.17.1
           Will be removed in 0.18.
    :param tag:
        Descriptive label identifying the routine's definition site,
        formatted as ``module.qualname:lineno`` by the ``@routine``
        wrapper. Every call of one routine carries the same tag.
    :param runtime_context:
        The active `RuntimeContext` captured at construction
        time by `__post_init__` if not supplied. Ships
        with the dispatch frame so the worker side can restore wire
        defaults (notably ``dispatch_timeout``) for the routine's
        execution.
    """

    id: UUID
    callable: Callable[..., W]
    args: Args
    kwargs: Kwargs
    proxy: WorkerProxyLike
    timeout: Timeout = 0
    caller: UUID | None = None
    exception: TaskException | None = None
    tag: str | None = None
    runtime_context: RuntimeContext | None = None
    # Declare the single-entry guard slot at class scope, matching
    # :class:`RuntimeContext._dispatch_timeout_token`'s precedent.
    # ``init=False`` keeps the constructor surface unchanged; ``repr=False``
    # / ``compare=False`` keep the field out of repr() and equality so
    # internal lifecycle state doesn't leak into either.
    _task_token: contextvars.Token[Task | None] | None = field(
        default=None, init=False, repr=False, compare=False
    )

    def __post_init__(self):
        """Validate the proxy, capture the calling task's id, and seed
        a `RuntimeContext` if one was not supplied.

        The runtime-context seed lets a Task built outside an active
        `RuntimeContext` scope still ship the wire defaults when it
        dispatches. It also emits the deprecation warnings described
        for the ``timeout`` and ``exception`` parameters.
        """
        if not isinstance(self.proxy, WorkerProxyLike):
            raise TypeError(
                f"proxy must conform to WorkerProxyLike, got {type(self.proxy).__name__}"
            )
        # stacklevel=3 attributes the warnings to the caller of the
        # dataclass __init__; construction through a subscripted alias
        # or dataclasses.replace adds a frame, and dataclasses.replace
        # re-warns for a deprecated value carried over from the source
        # Task. Such misattributed warnings are hidden under the default
        # filters. Accepted for warnings that live one minor release.
        if self.timeout:
            warnings.warn(
                "Task.timeout is deprecated and will be removed in 0.18; it is "
                "neither sent to the worker nor enforced, and the runtime has "
                "no per-task execution timeout. Wrap the routine call in "
                "asyncio.timeout(...) to cancel it on expiry; the routine "
                "receives CancelledError at its next await.",
                DeprecationWarning,
                stacklevel=3,
            )
        if self.exception is not None:
            warnings.warn(
                "Task.exception is deprecated and will be removed in 0.18; the "
                "runtime never populates it. A routine's failure reaches the "
                "caller as the original exception, re-raised.",
                DeprecationWarning,
                stacklevel=3,
            )
        # Auto-capture the calling task's id only when ``caller`` was
        # not supplied explicitly — match the ``runtime_context`` seed
        # pattern below. Unconditionally overwriting an explicit
        # constructor argument violates the principle of least
        # surprise for a public dataclass field.
        if self.caller is None and (caller := _current_task.get()):
            self.caller = caller.id
        if self.runtime_context is None:
            self.runtime_context = RuntimeContext.get_current()

    def __enter__(self) -> Task:
        """Enter the task context.

        Bind this task to the current context. On exit, re-binds
        the calling task.

        :raises RuntimeError:
            If the instance is already inside a ``with`` block
            (``self._task_token is not None``). ``Task`` is
            block-scoped and single-use as a context manager;
            re-entering would leak the outer token.
        """
        logging.debug(f"Entering {self.__class__.__name__} with ID {self.id}")
        if self._task_token is not None:
            raise RuntimeError(
                f"{self.__class__.__name__} is already active in a `with` "
                "block; instances are block-scoped and single-use as context "
                "managers"
            )
        self._task_token = _current_task.set(self)
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception_value: BaseException | None,
        exception_traceback: TracebackType | None,
    ):
        """Exit the task context.

        Re-binds the calling task, if any, to the current context.
        A propagating exception is not recorded on ``exception``.

        :param exception_type:
            Type of exception that occurred, if any.
        :param exception_value:
            Exception instance that occurred, if any.
        :param exception_traceback:
            Traceback of the exception, if any.
        :returns:
            False to allow exceptions to propagate.
        """
        logging.debug(f"Exiting {self.__class__.__name__} with ID {self.id}")
        # Guard against __exit__ invoked without a preceding
        # successful __enter__. ``_task_token`` is ``None`` until
        # __enter__ runs; without this guard, ``_current_task.reset(None)``
        # raises ``TypeError: instance of Token expected`` at runtime
        # and pyright (rightly) flags the type as
        # ``Token | None`` → ``Token``. Mirrors __enter__'s
        # re-entry guard symmetrically: __enter__ raises on double-
        # enter, __exit__ no-ops on double-exit.
        token = self._task_token
        if token is None:
            return False
        _current_task.reset(token)
        self._task_token = None
        return False

    @classmethod
    def from_protobuf(cls, task: protocol.Task) -> Task:
        """Deserialize a Task from a protobuf message.

        The payload fields are deserialized with `cloudpickle.loads`
        — payloads produced by
        `~wool.runtime.serializer.CloudpickleSerializer` are
        standard reduce tuples that stock unpickling executes natively.

        :param task:
            A `protocol.Task` message.
        :returns:
            A `Task` instance with every field restored except
            the deprecated ``timeout`` and ``exception``, which take
            their defaults; a ``timeout`` sent by an older peer is
            ignored.
        """
        loads = cloudpickle.loads
        runtime_context = (
            RuntimeContext.from_protobuf(task.runtime_context)
            if task.HasField("runtime_context")
            else None
        )
        return cls(
            id=UUID(task.id),
            callable=loads(task.callable),
            args=loads(task.args),
            kwargs=loads(task.kwargs),
            caller=UUID(task.caller) if task.caller else None,
            proxy=loads(task.proxy),
            tag=task.tag if task.tag else None,
            runtime_context=runtime_context,
        )

    def to_protobuf(self) -> protocol.Task:
        """Serialize this Task to a protobuf message.

        The callable, arguments, and proxy are serialized with
        `wool.__serializer__`. The deprecated ``timeout`` and
        ``exception`` fields are not written.

        :returns:
            A `protocol.Task` message.
        """
        dumps = wool.__serializer__.dumps
        return protocol.Task(
            version=protocol.__version__,
            id=str(self.id),
            callable=dumps(self.callable),
            args=dumps(self.args),
            kwargs=dumps(self.kwargs),
            caller=str(self.caller) if self.caller else "",
            proxy=dumps(self.proxy),
            proxy_id=str(self.proxy.id),
            tag=self.tag if self.tag else "",
            runtime_context=(
                self.runtime_context.to_protobuf() if self.runtime_context else None
            ),
        )


# public
@deprecated(
    "TaskException is deprecated and will be removed in 0.18; a routine's "
    "failure reaches the caller as the original exception, re-raised."
)
@dataclass
class TaskException:
    """Describe an exception by class name and formatted traceback.

    The runtime neither produces nor transports this record: a
    routine's failure reaches the caller as the original exception,
    re-raised with its type and traceback. Constructing or
    subclassing it emits a `DeprecationWarning`, as do copying it and
    unpickling it with pickle protocol 2 or later.

    .. deprecated:: 0.17.1
       Will be removed in 0.18.

    :param type:
        Qualified name of the exception class.
    :param traceback:
        List of formatted traceback lines from the exception.
    """

    type: str
    traceback: list[str]


_current_task: ContextVar[Task | None] = ContextVar("_current_task", default=None)


# public
def current_task() -> Task | None:
    """
    Get the current task from the context variable if we are inside a task
    context, otherwise return None.

    :returns:
        The current task or None if no task is active.
    """
    return _current_task.get()


@asynccontextmanager
async def routine_scope(task: Task) -> AsyncGenerator[Coroutine | AsyncGenerator]:
    """Establish the execution scope around *task*'s Wool routine.

    Validates that ``task.callable`` is either a coroutine
    function or an async generator function, acquires a proxy
    from :data:`wool.__proxy_pool__`, binds :data:`wool.__proxy__`
    for nested dispatch, and yields the routine ready for iteration.
    On exit, close the callable as needed.

    .. warning::

       The :data:`wool.__proxy_pool__` context variable must be
       initialized before entering this scope; entering without a
       configured pool raises :class:`RuntimeError`.

    :param task:
        The :class:`Task` whose routine is to be executed. Its
        ``callable`` must be an async function or async generator
        function; its ``runtime_context`` must be populated (the
        caller-side constructor seeds it via
        :meth:`Task.__post_init__`).
    :yields:
        The constructed routine — a :class:`Coroutine` for async
        functions or an :class:`AsyncGenerator` for async generator
        functions. The caller drives it via ``await routine`` or
        ``routine.asend``/``athrow``/``aclose``; the scope handles
        teardown on exit.
    :raises ValueError:
        If ``task.callable`` is neither a coroutine function nor
        an async generator function.
    :raises RuntimeError:
        If :data:`wool.__proxy_pool__` is not initialized at scope
        entry.
    """
    if not (iscoroutinefunction(task.callable) or isasyncgenfunction(task.callable)):
        raise ValueError("Expected coroutine function or async generator function")
    proxy_pool = wool.__proxy_pool__.get()
    if proxy_pool is None:
        raise RuntimeError("wool.__proxy_pool__ is not initialized")
    assert task.runtime_context is not None
    async with proxy_pool.get(task.proxy) as proxy:
        token = wool.__proxy__.set(proxy)
        try:
            with task.runtime_context, task, do_dispatch(False):
                routine = task.callable(*task.args, **task.kwargs)
                try:
                    await asyncio.sleep(0)
                    yield routine
                finally:
                    if isasyncgen(routine):
                        await routine.aclose()
                    else:
                        routine.close()
        finally:
            wool.__proxy__.reset(token)
