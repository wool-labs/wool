import asyncio
import pickle
import threading
import warnings
from inspect import getsourcelines
from inspect import isasyncgen
from inspect import isasyncgenfunction
from inspect import iscoroutinefunction

import pytest
from hypothesis import HealthCheck
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st
from pytest_mock import MockerFixture

import wool
from wool.runtime.routine.task import do_dispatch
from wool.runtime.routine.wrapper import routine


@routine
async def foo(x, y):
    """Test function for dispatch tests."""
    return x + y


@routine
async def bar():
    """Test function with no arguments."""
    return "async_result"


@routine
async def foo_gen(x):
    """Async generator test function."""
    for i in range(x):
        yield i


@routine
async def echo_send(n):
    """Async generator that echoes sent values back."""
    value = yield "ready"
    for _ in range(n):
        value = yield f"echo:{value}"


@routine
async def accumulator():
    """Async generator that accumulates sent integers."""
    total = 0
    total = yield total
    while True:
        total = yield total


@routine
async def stop_on_signal():
    """Async generator that stops when sent 'stop'."""
    hint = yield "waiting"
    while hint != "stop":
        hint = yield f"got:{hint}"


class Resettable(Exception):
    """Custom exception for athrow tests."""


@routine
async def resilient_counter(start):
    """Async generator that resets its counter on Resettable."""
    count = start
    while True:
        try:
            _ = yield count
        except Resettable:
            count = 0
            continue
        count += 1


@routine
async def fragile_gen():
    """Async generator that does not handle thrown exceptions."""
    yield "one"
    yield "two"


@routine
async def catch_and_return():
    """Async generator that catches a throw and then returns."""
    try:
        yield "before"
    except Resettable:
        return


class Foo:
    """Test class for instance and class method tests."""

    @routine
    async def foo(self, x):
        """Instance method."""
        return x * 2

    @classmethod
    @routine
    async def bar(cls, x):
        """Class method."""
        return x * 3

    @staticmethod
    @routine
    async def baz(x):
        """Static method."""
        return x * 4

    @routine
    async def foo_gen(self, x):
        """Async generator instance method."""
        for i in range(x):
            yield i * 2

    @classmethod
    @routine
    async def bar_gen(cls, x):
        """Async generator class method."""
        for i in range(x):
            yield i * 3

    @staticmethod
    @routine
    async def baz_gen(x):
        """Async generator static method."""
        for i in range(x):
            yield i * 4


class TestNoActiveWorkerPool:
    def test_no_active_worker_pool_should_subclass_wool_error_only(self):
        """Test NoActiveWorkerPool sits under the Wool error root alone.

        Given:
            The wool.NoActiveWorkerPool exception class
        When:
            Its position in the exception hierarchy is checked
        Then:
            It should have wool.WoolError as its only base and subclass
            neither RuntimeError nor AssertionError, so handlers written
            for either stdlib error do not catch the outside-pool error
        """
        # Arrange, act, & assert
        assert wool.NoActiveWorkerPool.__bases__ == (wool.WoolError,)
        assert not issubclass(wool.NoActiveWorkerPool, RuntimeError)
        assert not issubclass(wool.NoActiveWorkerPool, AssertionError)

    def test___init___should_describe_the_remedy_by_default(self):
        """Test NoActiveWorkerPool's default message names the remedy.

        Given:
            The wool.NoActiveWorkerPool exception class
        When:
            An instance is constructed with no arguments
        Then:
            It should render a message stating no worker pool is active
            and naming wool.WorkerPool and wool.WorkerProxy as the ways to
            enter one
        """
        # Act
        exc = wool.NoActiveWorkerPool()

        # Assert
        assert "No worker pool is active" in str(exc)
        assert "wool.WorkerPool" in str(exc)
        assert "wool.WorkerProxy" in str(exc)

    @settings(max_examples=50, deadline=None)
    @given(message=st.text())
    def test___init___should_survive_a_pickle_roundtrip(self, message):
        """Test NoActiveWorkerPool survives a pickle roundtrip.

        Given:
            A wool.NoActiveWorkerPool carrying any message
        When:
            It is pickled and unpickled
        Then:
            It should be a NoActiveWorkerPool with the same message
        """
        # Arrange
        exc = wool.NoActiveWorkerPool(message)

        # Act
        restored = pickle.loads(pickle.dumps(exc))

        # Assert
        assert isinstance(restored, wool.NoActiveWorkerPool)
        assert str(restored) == message


@pytest.mark.parametrize(
    "obj, expected_qualname",
    [
        (foo, "foo"),
        (bar, "bar"),
        (foo_gen, "foo_gen"),
        (Foo.foo, "Foo.foo"),
        (Foo.bar, "Foo.bar"),
        (Foo.baz, "Foo.baz"),
        (Foo.foo_gen, "Foo.foo_gen"),
        (Foo.bar_gen, "Foo.bar_gen"),
        (Foo.baz_gen, "Foo.baz_gen"),
    ],
)
def test_routine_preserves_qualname_and_module(obj, expected_qualname):
    """Test the @routine decorator preserves __qualname__ and __module__.

    Given:
        A function or method decorated with @routine — module-level,
        instance, class, or static.
    When:
        The routine's __qualname__ and __module__ attributes are read.
    Then:
        They should reflect the original undecorated definition's
        scope and module path, so logging, tracebacks, and pickling
        by qualified name resolve to the wrapped routine.
    """
    # Act & assert
    assert obj.__qualname__ == expected_qualname
    assert obj.__module__ == "runtime.routine.test_wrapper"


def test_routine_with_unavailable_source(
    mocker: MockerFixture,
):
    """Test @routine when ``inspect.getsourcelines`` raises ``OSError``.

    Given:
        A coroutine function whose source is unavailable to
        :func:`inspect.getsourcelines` — modeled by patching the
        wrapper module's reference to raise ``OSError``.
    When:
        The :func:`routine` decorator wraps the function.
    Then:
        It should return a callable wrapper without re-raising the
        ``OSError``.
    """
    # Arrange
    from wool.runtime.routine import wrapper as wrapper_module

    mocker.patch.object(
        wrapper_module,
        "getsourcelines",
        side_effect=OSError("source not available"),
    )

    async def no_source():
        return "ok"

    # Act
    wrapped = routine(no_source)

    # Assert
    assert callable(wrapped)


def _sync_function(x):
    """A plain synchronous function — not a valid routine target."""
    return x * 2


def _sync_generator(x):
    """A synchronous generator function — not a valid routine target."""
    yield x * 3


class _NonRoutineClass:
    """A class — not a valid routine target."""


@settings(max_examples=20, deadline=None)
@given(
    invalid=st.sampled_from(
        [_sync_function, lambda x: x * 2, _sync_generator, _NonRoutineClass]
    )
)
def test_routine_with_invalid_types(invalid):
    """Test @routine rejects non-async callables.

    Given:
        The @routine decorator applied to callables that are neither
        coroutine nor async generator functions — a plain function, a
        lambda (always synchronous), a synchronous generator function,
        and a class.
    When:
        The decorator is applied to the callable.
    Then:
        It should raise ``ValueError``.
    """
    # Arrange, act, & assert
    with pytest.raises(
        ValueError, match="Expected a coroutine function or async generator function"
    ):
        routine(invalid)  # type: ignore[arg-type]


@settings(
    max_examples=20,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    descriptor_type=st.sampled_from(["classmethod", "staticmethod"]),
)
def test_routine_with_descriptor_types(descriptor_type):
    """Test @routine rejects classmethod and staticmethod descriptors.

    Given:
        The @routine decorator applied to a classmethod or
        staticmethod descriptor (wrong decorator order).
    When:
        The decorator is applied.
    Then:
        It should raise ``ValueError`` indicating the correct
        decorator order.
    """
    # Arrange, act, & assert
    with pytest.raises(ValueError, match="@wool.routine must be applied before"):
        match descriptor_type:
            case "classmethod":

                @routine  # type: ignore[arg-type]
                @classmethod
                async def invalid_cls(cls):
                    return cls

            case "staticmethod":

                @routine  # type: ignore[arg-type]
                @staticmethod
                async def invalid_static():
                    return True


@settings(
    max_examples=20,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    test_case=st.sampled_from(
        [
            ("function", lambda: foo(5, 3), 8, False),
            ("method", lambda: Foo().foo(5), 10, False),
            ("classmethod", lambda: Foo.bar(5), 15, False),
            ("staticmethod", lambda: Foo.baz(5), 20, False),
            ("async-gen-function", lambda: foo_gen(3), [0, 1, 2], True),
            ("async-gen-method", lambda: Foo().foo_gen(3), [0, 2, 4], True),
            ("async-gen-classmethod", lambda: Foo.bar_gen(3), [0, 3, 6], True),
            ("async-gen-staticmethod", lambda: Foo.baz_gen(3), [0, 4, 8], True),
        ]
    ),
    use_dispatch=st.booleans(),
)
@pytest.mark.asyncio
async def test_routine_with_various_function_types(
    test_case,
    use_dispatch,
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test @routine dispatch and local execution across function types.

    Given:
        The @routine decorator applied to different function types (module
        function, instance method, classmethod, staticmethod, async generators)
        with do_dispatch set to either True or False.
    When:
        The decorated function is called with appropriate arguments.
    Then:
        The task is either dispatched (when do_dispatch=True) or
        executed locally (when do_dispatch=False) and the result
        is returned correctly for all function types.
    """
    # Arrange
    _, call_factory, expected, is_async_gen = test_case

    if use_dispatch:
        # Test dispatch path
        if is_async_gen:

            async def mock_dispatch_stream():
                for value in expected:
                    yield value

            # proxy.dispatch() is async and returns an async generator
            mock_proxy_context.dispatch = mocker.AsyncMock(
                return_value=mock_dispatch_stream()
            )

            # Act - await to get the async generator, then collect all yielded values
            result = []
            gen = call_factory()
            async for value in gen:
                result.append(value)

            # Assert
            assert result == expected
            mock_proxy_context.dispatch.assert_called_once()
        else:

            async def mock_dispatch_stream():
                yield expected

            # proxy.dispatch() is async and returns an async generator
            mock_proxy_context.dispatch = mocker.AsyncMock(
                return_value=mock_dispatch_stream()
            )

            # Act
            result = await call_factory()

            # Assert
            assert result == expected
            mock_proxy_context.dispatch.assert_called_once()
    else:
        # Test execution path
        from wool.runtime.routine.task import do_dispatch

        with do_dispatch(False):
            # Act
            if is_async_gen:
                result = []
                gen_or_coro = call_factory()
                # Check if it's already an async generator or needs awaiting
                if isasyncgen(gen_or_coro):
                    gen = gen_or_coro
                else:
                    gen = await gen_or_coro
                async for value in gen:
                    result.append(value)
            else:
                result = await call_factory()

            # Assert
            assert result == expected


@pytest.mark.parametrize(
    "call_factory",
    [
        lambda: foo(5, 3),
        lambda: Foo().foo(5),
        lambda: Foo.bar(5),
        lambda: Foo.baz(5),
    ],
    ids=["function", "method", "classmethod", "staticmethod"],
)
@pytest.mark.asyncio
async def test_routine_should_raise_when_coroutine_called_outside_a_worker_pool(
    call_factory,
):
    """Test a coroutine routine raises a descriptive error outside a pool.

    Given:
        A @routine-decorated coroutine and no worker pool bound in the
        calling context
    When:
        The routine is awaited under the default dispatch flag
    Then:
        It should raise wool.NoActiveWorkerPool stating that no worker
        pool is active
    """
    # Arrange
    assert wool.__proxy__.get() is None
    coroutine = call_factory()

    # Act & assert
    with pytest.raises(wool.NoActiveWorkerPool, match="No worker pool is active"):
        await coroutine


@pytest.mark.parametrize(
    "call_factory",
    [
        lambda: foo_gen(3),
        lambda: Foo().foo_gen(3),
        lambda: Foo.bar_gen(3),
        lambda: Foo.baz_gen(3),
    ],
    ids=["function", "method", "classmethod", "staticmethod"],
)
@pytest.mark.asyncio
async def test_routine_should_raise_on_first_anext_when_generator_outside_a_worker_pool(
    call_factory,
):
    """Test an async generator routine raises a descriptive error outside a pool.

    Given:
        A @routine-decorated async generator, called with no worker pool
        bound in the calling context
    When:
        The resulting async generator is advanced for the first time
    Then:
        It should raise wool.NoActiveWorkerPool stating that no worker
        pool is active
    """
    # Arrange
    assert wool.__proxy__.get() is None
    generator = call_factory()

    # Act & assert
    with pytest.raises(wool.NoActiveWorkerPool, match="No worker pool is active"):
        await anext(generator)


@pytest.mark.asyncio
async def test_routine_should_run_coroutine_locally_when_dispatch_off_outside_pool():
    """Test a coroutine routine runs locally without a pool when dispatch is off.

    Given:
        A @routine-decorated coroutine, no worker pool bound in the calling
        context, and the dispatch flag disabled
    When:
        The routine is awaited
    Then:
        It should return the body's result rather than raise
        wool.NoActiveWorkerPool
    """
    # Arrange
    assert wool.__proxy__.get() is None

    # Act
    with do_dispatch(False):
        result = await foo(5, 3)

    # Assert
    assert result == 8


@settings(max_examples=50, deadline=None)
@given(
    args=st.lists(
        st.one_of(
            st.integers(),
            st.text(max_size=20),
            st.none(),
            st.lists(st.integers(), max_size=5),
            st.just(lambda: None),
            st.builds(threading.Lock),
        ),
        min_size=2,
        max_size=2,
    )
)
@pytest.mark.asyncio
async def test_routine_should_raise_when_outside_pool_for_any_arguments(args):
    """Test argument contents never preempt the missing-pool error.

    Given:
        Any pair of arguments, including ones cloudpickle cannot
        serialize such as thread locks, and no worker pool bound in the
        calling context
    When:
        A @routine-decorated coroutine is awaited with those arguments
    Then:
        It should raise wool.NoActiveWorkerPool
    """
    # Arrange
    assert wool.__proxy__.get() is None
    coroutine = foo(*args)

    # Act & assert
    with pytest.raises(wool.NoActiveWorkerPool):
        await coroutine


@pytest.mark.asyncio
async def test_routine_should_close_dispatch_stream_when_coroutine_result_taken(
    mocker: MockerFixture, mock_proxy_context
):
    """Test a coroutine routine closes its dispatch stream once the result is taken.

    Given:
        A proxy in context whose dispatch returns a result stream that
        records when it is closed.
    When:
        A coroutine routine is awaited under dispatch.
    Then:
        It should have closed the stream before returning the result.
    """
    # Arrange
    closed = False

    async def mock_dispatch_stream():
        nonlocal closed
        try:
            yield 42
            yield 43  # pragma: no cover — never reached
        finally:
            closed = True

    # Construct the stream eagerly so the mock holds a reference to it.
    # Built lazily, it could be finalized by the event loop's
    # async-generator hook, masking a missing aclose().
    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_dispatch_stream())

    # Act
    result = await foo(5, 3)

    # Assert
    assert result == 42
    assert closed is True


@pytest.mark.asyncio
async def test_routine_should_dispatch_task_without_deprecated_fields(
    mocker: MockerFixture, mock_proxy_context
):
    """Test a routine call builds its Task without deprecated fields.

    Given:
        A ``@routine``-decorated coroutine and a proxy in context.
    When:
        The routine is called under dispatch.
    Then:
        It should dispatch a Task whose ``timeout`` is ``0`` and
        ``exception`` is ``None`` without emitting a DeprecationWarning.
    """

    # Arrange
    async def mock_dispatch_stream():
        yield 8

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_dispatch_stream())

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)

        # Act
        result = await foo(5, 3)

    # Assert
    assert result == 8
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.timeout == 0
    assert task.exception is None


@settings(
    max_examples=20,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    args=st.lists(
        st.one_of(
            st.integers(),
            st.text(min_size=0, max_size=20),
            st.lists(st.integers(), max_size=5),
        ),
        min_size=0,
        max_size=2,  # Reduced for function signature
    ),
)
@pytest.mark.asyncio
async def test_routine_with_various_arguments(
    args,
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test @routine preserves arguments through dispatch.

    Given:
        The @routine decorator with any valid combination of positional
        arguments.
    When:
        The decorated function is called with these arguments.
    Then:
        All values are preserved through execution.
    """
    # Arrange
    expected_result = (
        sum(args) if len(args) == 2 and all(isinstance(x, int) for x in args) else 0
    )

    async def mock_dispatch_stream():
        yield expected_result

    async def mock_dispatch(*fargs, **fkwargs):
        return mock_dispatch_stream()

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act & assert
    if len(args) == 2 and all(isinstance(x, int) for x in args):
        result = await foo(*args)
        assert result == expected_result
        mock_proxy_context.dispatch.assert_called_once()


@pytest.mark.asyncio
async def test_routine_with_empty_stream(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test empty result handling.

    Given:
        A decorated async function with no return value.
    When:
        Wrapped function is called and awaited.
    Then:
        The result is ``None``.
    """

    # Arrange
    async def mock_dispatch_stream():
        # Empty stream - no yields
        return
        yield  # Never reached

    async def mock_dispatch(*args, **kwargs):
        return mock_dispatch_stream()

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act
    result = await bar()

    # Assert
    assert result is None


@pytest.mark.asyncio
async def test_routine_with_stream_error(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test stream error handling.

    Given:
        A decorated function whose execution stream raises an
        exception.
    When:
        The decorated function is called and awaited.
    Then:
        The exception propagates to the caller.
    """

    # Arrange
    async def mock_dispatch_stream():
        raise ValueError("Stream error")
        yield  # Never reached

    async def mock_dispatch(*args, **kwargs):
        return mock_dispatch_stream()

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act & assert
    with pytest.raises(ValueError, match="Stream error"):
        await bar()


@pytest.mark.asyncio
async def test_routine_with_aclose_during_iteration(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test async generator cleanup on aclose.

    Given:
        An async generator decorated with @routine.
    When:
        The generator is closed via aclose() before exhaustion.
    Then:
        The underlying stream's aclose() is called for cleanup.
    """

    # Arrange
    class MockStream:
        def __init__(self):
            self.aclose_called = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            # Yield a few values then wait
            if not hasattr(self, "_count"):
                self._count = 0
            if self._count < 3:
                self._count += 1
                return self._count
            # Block forever on subsequent calls
            await asyncio.Event().wait()

        async def aclose(self):
            self.aclose_called = True

    mock_stream = MockStream()

    async def mock_dispatch(*args, **kwargs):
        return mock_stream

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act
    gen = foo_gen(10)
    result = []
    async for value in gen:
        result.append(value)
        if len(result) == 2:
            # Close early
            await gen.aclose()
            break

    # Assert
    assert result == [1, 2]
    assert mock_stream.aclose_called


@pytest.mark.asyncio
async def test_routine_with_exception_during_iteration(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test async generator cleanup on exception.

    Given:
        An async generator that raises an exception during iteration.
    When:
        The exception is raised.
    Then:
        The underlying stream's aclose() is called for cleanup.
    """

    # Arrange
    class MockStream:
        def __init__(self):
            self.aclose_called = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            if not hasattr(self, "_count"):
                self._count = 0
            self._count += 1
            if self._count <= 2:
                return self._count
            raise ValueError("Stream error during iteration")

        async def aclose(self):
            self.aclose_called = True

    mock_stream = MockStream()

    async def mock_dispatch(*args, **kwargs):
        return mock_stream

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act & assert
    gen = foo_gen(10)
    result = []
    with pytest.raises(ValueError, match="Stream error during iteration"):
        async for value in gen:
            result.append(value)

    # Assert cleanup happened
    assert result == [1, 2]
    assert mock_stream.aclose_called


@pytest.mark.asyncio
async def test_routine_with_task_cancellation(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test async generator cleanup on task cancellation.

    Given:
        An async generator being consumed in a task.
    When:
        The task is cancelled.
    Then:
        The underlying stream's aclose() is called for cleanup.
    """

    # Arrange
    class MockStream:
        def __init__(self):
            self.aclose_called = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            if not hasattr(self, "_count"):
                self._count = 0
            self._count += 1
            if self._count <= 2:
                return self._count
            # Block forever
            await asyncio.Event().wait()

        async def aclose(self):
            self.aclose_called = True

    mock_stream = MockStream()

    async def mock_dispatch(*args, **kwargs):
        return mock_stream

    mock_proxy_context.dispatch = mocker.MagicMock(side_effect=mock_dispatch)

    # Act
    async def consume_generator():
        result = []
        async for value in foo_gen(10):
            result.append(value)
        return result

    task = asyncio.create_task(consume_generator())
    # Wait a bit to let it consume some values
    await asyncio.sleep(0.01)
    # Cancel the task
    task.cancel()

    # Assert
    with pytest.raises(asyncio.CancelledError):
        await task

    # Assert cleanup happened
    assert mock_stream.aclose_called


# ── Bilateral streaming tests (BS-xxx) ───────────────────────


@pytest.mark.asyncio
async def test_routine_with_asend_single_value():
    """Test asend forwards a single value to the generator.

    Given:
        A @routine-decorated async generator that echoes sent
        values.
    When:
        asend() is called with a non-None value after the first
        __anext__().
    Then:
        It should yield back the sent value.
    """
    with do_dispatch(False):
        # Arrange
        gen = echo_send(1)

        # Act
        first = await gen.__anext__()
        echoed = await gen.asend("hello")

        # Assert
        assert first == "ready"
        assert echoed == "echo:hello"
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_asend_multiple_values():
    """Test asend forwards multiple values in sequence.

    Given:
        A @routine-decorated async generator that accumulates
        sent integers.
    When:
        asend() is called multiple times in sequence.
    Then:
        It should forward each sent value and yield updated
        state.
    """
    with do_dispatch(False):
        # Arrange
        gen = accumulator()

        # Act
        initial = await gen.__anext__()
        r1 = await gen.asend(10)
        r2 = await gen.asend(20)
        r3 = await gen.asend(30)

        # Assert
        assert initial == 0
        assert r1 == 10
        assert r2 == 20
        assert r3 == 30
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_asend_causing_exhaustion():
    """Test asend causing generator exhaustion.

    Given:
        A @routine-decorated async generator that stops when
        sent "stop".
    When:
        asend() is called with "stop".
    Then:
        It should raise StopAsyncIteration after the generator
        returns.
    """
    with do_dispatch(False):
        # Arrange
        gen = stop_on_signal()
        await gen.__anext__()  # "waiting"

        # Act
        got = await gen.asend("continue")
        assert got == "got:continue"

        # Act & assert
        with pytest.raises(StopAsyncIteration):
            await gen.asend("stop")


@pytest.mark.asyncio
async def test_routine_with_anext_implicit_none():
    """Test __anext__() works as implicit None send.

    Given:
        A @routine-decorated async generator yielding its first
        value.
    When:
        __anext__() is called (no prior send).
    Then:
        It should yield the first value with None as the implicit
        send.
    """
    with do_dispatch(False):
        # Arrange
        gen = echo_send(2)

        # Act
        first = await gen.__anext__()
        second = await gen.__anext__()

        # Assert
        assert first == "ready"
        assert second == "echo:None"
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_athrow_handled_exception():
    """Test athrow with an exception the generator catches.

    Given:
        A @routine-decorated async generator that catches
        Resettable and yields a recovery value.
    When:
        athrow() is called with Resettable.
    Then:
        It should yield the recovery value instead of propagating
        the exception.
    """
    with do_dispatch(False):
        # Arrange
        gen = resilient_counter(5)
        v1 = await gen.__anext__()
        assert v1 == 5

        # Act
        recovered = await gen.athrow(Resettable)

        # Assert
        assert recovered == 0
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_athrow_unhandled_exception():
    """Test athrow with an exception the generator does not catch.

    Given:
        A @routine-decorated async generator that does not catch
        the thrown exception.
    When:
        athrow() is called with an unhandled exception.
    Then:
        It should propagate the exception to the caller.
    """
    with do_dispatch(False):
        # Arrange
        gen = fragile_gen()
        await gen.__anext__()  # "one"

        # Act & assert
        with pytest.raises(Resettable):
            await gen.athrow(Resettable)


@pytest.mark.asyncio
async def test_routine_with_athrow_causing_return():
    """Test athrow causing the generator to return.

    Given:
        A @routine-decorated async generator that catches a
        thrown exception and then returns.
    When:
        athrow() is called causing the generator to return after
        handling.
    Then:
        It should raise StopAsyncIteration.
    """
    with do_dispatch(False):
        # Arrange
        gen = catch_and_return()
        v = await gen.__anext__()
        assert v == "before"

        # Act & assert
        with pytest.raises(StopAsyncIteration):
            await gen.athrow(Resettable)


@pytest.mark.asyncio
async def test_routine_with_athrow_no_deprecation_warning():
    """Test athrow does not emit a DeprecationWarning.

    Given:
        A @routine-decorated async generator that catches a thrown
        exception and yields a recovery value.
    When:
        athrow() is called with the exception.
    Then:
        It should not emit a DeprecationWarning.
    """
    with do_dispatch(False):
        # Arrange
        gen = resilient_counter(5)
        await gen.__anext__()

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await gen.athrow(Resettable)

        # Assert
        deprecations = [w for w in caught if issubclass(w.category, DeprecationWarning)]
        assert deprecations == [], f"Unexpected DeprecationWarning(s): {deprecations}"
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_aclose_partial_consumption():
    """Test aclose on a partially consumed generator.

    Given:
        A @routine-decorated async generator that is partially
        consumed.
    When:
        aclose() is called before exhaustion.
    Then:
        It should close cleanly and subsequent __anext__() should
        raise StopAsyncIteration.
    """
    with do_dispatch(False):
        # Arrange
        gen = echo_send(5)
        await gen.__anext__()  # "ready"

        # Act
        await gen.aclose()

        # Assert
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()


@pytest.mark.asyncio
async def test_routine_with_interleaved_send_and_throw():
    """Test interleaving asend and athrow calls.

    Given:
        A @routine-decorated async generator with bilateral
        protocol.
    When:
        asend() is called, then athrow(), then asend() again.
    Then:
        It should correctly alternate between send and throw
        forwarding.
    """
    with do_dispatch(False):
        # Arrange
        gen = resilient_counter(0)
        v = await gen.__anext__()
        assert v == 0

        # Act — send to advance
        v = await gen.asend(None)
        assert v == 1
        v = await gen.asend(None)
        assert v == 2

        # Act — throw to reset
        v = await gen.athrow(Resettable)
        assert v == 0

        # Act — send again after reset
        v = await gen.asend(None)
        assert v == 1

        # Assert final state
        await gen.aclose()


@pytest.mark.asyncio
async def test_routine_with_async_for_iteration():
    """Test async for iteration still works after refactor.

    Given:
        A @routine-decorated async generator using async for
        iteration.
    When:
        The generator is consumed via async for (not asend or
        athrow).
    Then:
        It should yield all values identically to the pre-change
        behavior.
    """
    with do_dispatch(False):
        # Act
        result = []
        async for value in foo_gen(5):
            result.append(value)

        # Assert
        assert result == [0, 1, 2, 3, 4]


# ── Source metadata tag tests (SM-xxx) ────────────────────────


@pytest.mark.asyncio
async def test_routine_with_coroutine_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test coroutine dispatch tag uses source metadata format.

    Given:
        A @routine-decorated coroutine function.
    When:
        The function is called and dispatched.
    Then:
        The task tag should match
        ``"{module}.{qualname}:{lineno}"``.
    """
    # Arrange
    _, expected_lineno = getsourcelines(foo.__wrapped__)

    async def mock_stream():
        yield 42

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await foo(1, 2)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    expected = f"{foo.__module__}.{foo.__qualname__}:{expected_lineno}"
    assert task.tag == expected


@pytest.mark.asyncio
async def test_routine_should_tag_every_call_alike_when_called_from_different_lines(
    mocker: MockerFixture, mock_proxy_context
):
    """Test a routine's tag names its definition site, not the call site.

    Given:
        A ``@routine``-decorated coroutine and a proxy in context.
    When:
        The routine is called from two different source lines.
    Then:
        It should dispatch both Tasks tagged with the routine's
        ``"{module}.{qualname}:{lineno}"`` definition site.
    """

    # Arrange
    _, expected_lineno = getsourcelines(foo.__wrapped__)
    expected = f"{foo.__module__}.{foo.__qualname__}:{expected_lineno}"

    async def mock_dispatch_stream():
        yield 8

    mock_proxy_context.dispatch = mocker.AsyncMock(
        side_effect=lambda *a, **k: mock_dispatch_stream()
    )

    # Act
    await foo(5, 3)
    await foo(1, 2)

    # Assert
    tags = [c[0][0].tag for c in mock_proxy_context.dispatch.call_args_list]
    assert tags == [expected, expected]


@pytest.mark.asyncio
async def test_routine_with_async_generator_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test async generator dispatch tag uses source metadata format.

    Given:
        A @routine-decorated async generator function.
    When:
        The function is called and dispatched.
    Then:
        The task tag should match
        ``"{module}.{qualname}:{lineno}"``.
    """
    # Arrange
    _, expected_lineno = getsourcelines(foo_gen.__wrapped__)

    async def mock_stream():
        yield 0
        yield 1

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    result = []
    async for value in foo_gen(2):
        result.append(value)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    expected = f"{foo_gen.__module__}.{foo_gen.__qualname__}:{expected_lineno}"
    assert task.tag == expected


@pytest.mark.asyncio
async def test_routine_with_large_arguments(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test tag stays small regardless of argument size.

    Given:
        A @routine-decorated coroutine called with a large
        argument.
    When:
        The function is dispatched.
    Then:
        The task tag length should remain under 200 characters.
    """

    # Arrange
    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await foo(b"\x00" * 1_000_000, 0)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert len(task.tag) < 200


@pytest.mark.asyncio
async def test_routine_with_source_line_in_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test tag contains the correct source line number.

    Given:
        A @routine-decorated function.
    When:
        The function is dispatched.
    Then:
        The task tag should end with the source line number
        from ``inspect.getsourcelines``.
    """
    # Arrange
    _, expected_lineno = getsourcelines(foo.__wrapped__)

    async def mock_stream():
        yield 42

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await foo(1, 2)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.tag.endswith(f":{expected_lineno}")


@pytest.mark.asyncio
async def test_routine_with_instance_method_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test instance method tag includes class in qualname.

    Given:
        A @routine-decorated instance method.
    When:
        The method is called and dispatched.
    Then:
        The task tag should include the class-qualified name.
    """

    # Arrange
    async def mock_stream():
        yield 10

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await Foo().foo(5)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert "Foo.foo:" in task.tag


@pytest.mark.asyncio
async def test_routine_with_classmethod_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test classmethod tag includes class in qualname.

    Given:
        A @routine-decorated classmethod.
    When:
        The method is called and dispatched.
    Then:
        The task tag should include the class-qualified name.
    """

    # Arrange
    async def mock_stream():
        yield 15

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await Foo.bar(5)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert "Foo.bar:" in task.tag


@pytest.mark.asyncio
async def test_routine_with_staticmethod_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test staticmethod tag includes class in qualname.

    Given:
        A @routine-decorated staticmethod.
    When:
        The method is called and dispatched.
    Then:
        The task tag should include the class-qualified name.
    """

    # Arrange
    async def mock_stream():
        yield 20

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await Foo.baz(5)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert "Foo.baz:" in task.tag


@pytest.mark.asyncio
async def test_routine_with_async_generator_method_tag(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test async generator method tag includes class in qualname.

    Given:
        A @routine-decorated async generator instance method.
    When:
        The method is called and dispatched.
    Then:
        The task tag should include the class-qualified name.
    """

    # Arrange
    async def mock_stream():
        yield 0
        yield 2

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    async for _ in Foo().foo_gen(2):
        pass

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert "Foo.foo_gen:" in task.tag


def test_routine_with_distinct_definitions():
    """Test different functions produce distinct tag line numbers.

    Given:
        Multiple @routine-decorated functions defined on
        different lines.
    When:
        Their source line numbers are inspected via
        ``inspect.getsourcelines``.
    Then:
        Each should have a distinct value.
    """
    # Arrange
    _, foo_lineno = getsourcelines(foo.__wrapped__)
    _, bar_lineno = getsourcelines(bar.__wrapped__)
    _, gen_lineno = getsourcelines(foo_gen.__wrapped__)

    # Act & assert
    assert foo_lineno != bar_lineno
    assert bar_lineno != gen_lineno
    assert foo_lineno != gen_lineno


@pytest.mark.asyncio
async def test_routine_with_keyword_arguments(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test keyword arguments are not included in the tag.

    Given:
        A @routine-decorated coroutine called with keyword
        arguments.
    When:
        The function is dispatched.
    Then:
        The task tag should not contain ``=``.
    """

    # Arrange
    async def mock_stream():
        yield 42

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await foo(x=1, y=2)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert "=" not in task.tag


@pytest.mark.asyncio
async def test_routine_with_no_arguments(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test no-argument call produces identical tag format.

    Given:
        A @routine-decorated coroutine with no parameters.
    When:
        The function is called with no arguments.
    Then:
        The task tag should match
        ``"{module}.{qualname}:{lineno}"``.
    """
    # Arrange
    _, expected_lineno = getsourcelines(bar.__wrapped__)

    async def mock_stream():
        yield "async_result"

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await bar()

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    expected = f"{bar.__module__}.{bar.__qualname__}:{expected_lineno}"
    assert task.tag == expected


@routine
async def nested_inner(x):
    """Inner routine awaited by the nested outer routines."""
    return x + 1


@routine
async def nested_outer(x):
    """Outer coroutine routine that awaits a nested routine."""
    return f"outer:{await nested_inner(x)}"


@routine
async def nested_outer_gen(x):
    """Outer async generator routine that awaits a nested routine."""
    value = await nested_inner(x)
    yield f"outer:{value}"


@pytest.mark.asyncio
async def test_routine_with_dispatched_coroutine_callable(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a dispatched coroutine task carries the decorated wrapper.

    Given:
        A @routine-decorated module-level coroutine function and a
        mock proxy bound in context.
    When:
        The routine is awaited and dispatched.
    Then:
        The task callable should be the decorated wrapper itself,
        not the raw undecorated function, so the worker-side
        invocation re-enters the wrapper and nested routines
        re-dispatch to the pool.
    """

    # Arrange
    async def mock_stream():
        yield 3

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await foo(1, 2)

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.callable is foo


@pytest.mark.asyncio
async def test_routine_with_dispatched_async_generator_callable(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a dispatched async generator task carries the decorated wrapper.

    Given:
        A @routine-decorated module-level async generator function
        and a mock proxy bound in context.
    When:
        The routine is iterated and dispatched.
    Then:
        The task callable should be the decorated wrapper itself —
        still an async generator function — not the raw undecorated
        function.
    """

    # Arrange
    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    async for _ in foo_gen(1):
        pass

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.callable is foo_gen
    assert isasyncgenfunction(task.callable)


@pytest.mark.parametrize(
    "call_factory",
    [
        lambda: Foo().foo(5),
        lambda: Foo.bar(5),
        lambda: Foo.baz(5),
    ],
    ids=["instance-method", "classmethod", "staticmethod"],
)
@pytest.mark.asyncio
async def test_routine_with_dispatched_method_callable(
    call_factory,
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test dispatched method tasks carry the decorated wrapper.

    Given:
        @routine-decorated instance, class, and static methods and a
        mock proxy bound in context.
    When:
        The method is awaited and dispatched.
    Then:
        The task callable should be the decorated wrapper object —
        carrying a ``__wrapped__`` reference — rather than the raw
        undecorated function.
    """

    # Arrange
    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    await call_factory()

    # Assert
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert hasattr(task.callable, "__wrapped__")
    assert task.callable is not task.callable.__wrapped__


@pytest.mark.parametrize(
    "target, is_async_gen",
    [(foo, False), (foo_gen, True)],
    ids=["coroutine", "async-generator"],
)
@pytest.mark.asyncio
async def test_routine_with_by_reference_serialization(
    target,
    is_async_gen,
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a dispatched module-level wrapper serializes by reference.

    Given:
        A dispatched @routine-decorated module-level coroutine or
        async generator whose task callable was captured from the
        mock proxy.
    When:
        The captured callable is roundtripped through
        wool.__serializer__.
    Then:
        The loaded wrapper should be the routine itself — identity
        preserved.
    """

    # Arrange
    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())
    if is_async_gen:
        async for _ in target(1):
            pass
    else:
        await target(1, 2)
    task = mock_proxy_context.dispatch.call_args[0][0]

    # Act
    loaded = wool.__serializer__.loads(wool.__serializer__.dumps(task.callable))

    # Assert
    assert loaded is target


@pytest.mark.parametrize(
    "target",
    [foo, foo_gen],
    ids=["coroutine", "async-generator"],
)
def test_routine_with_raw_function_by_value_serialization(target):
    """Test a routine's raw undecorated function degrades to a by-value copy.

    Given:
        The raw undecorated function beneath a @routine-decorated
        module-level coroutine or async generator, reached through
        ``__wrapped__``.
    When:
        The raw function is roundtripped through wool.__serializer__.
    Then:
        It should not survive by reference — its qualname resolves to
        the wrapper, so it degrades to an unwrapped by-value copy
        carrying no ``__wrapped__``, which is precisely why dispatching
        the raw function was the #278 bug.
    """
    # Arrange
    raw = target.__wrapped__

    # Act
    raw_loaded = wool.__serializer__.loads(wool.__serializer__.dumps(raw))

    # Assert
    assert raw_loaded is not raw
    assert not hasattr(raw_loaded, "__wrapped__")


def _closure_coroutine_routine():
    """Build a @routine coroutine that closes over a captured value.

    Its wrapper is not importable, so it serializes by value — the closed-over
    cell must survive the roundtrip.
    """
    captured = 7

    @routine
    async def closure_coroutine(x):
        return x + captured

    return closure_coroutine


def _closure_async_generator_routine():
    """Build a @routine async generator that closes over a captured value."""
    captured = 3

    @routine
    async def closure_async_generator(x):
        for i in range(x):
            yield i + captured

    return closure_async_generator


# The callable shapes a routine takes in the wild, each paired with whether its
# wrapper serializes by reference. A module-level function and an instance or
# static method resolve to the wrapper by qualname and roundtrip by reference; a
# classmethod resolves through a fresh bound method and a closure is not
# importable, so both roundtrip by value. Lambdas are absent by construction —
# a lambda is synchronous, so @routine rejects it before it can reach here.
_ROUTINE_KINDS = [
    (foo, True),
    (foo_gen, True),
    (nested_outer, True),
    (Foo.foo, True),
    (Foo.foo_gen, True),
    (Foo.bar.__func__, False),
    (Foo.bar_gen.__func__, False),
    (Foo.baz, True),
    (Foo.baz_gen, True),
    (_closure_coroutine_routine(), False),
    (_closure_async_generator_routine(), False),
]


@settings(max_examples=50, deadline=None)
@given(kind=st.sampled_from(_ROUTINE_KINDS))
def test_routine_should_roundtrip_to_a_wrapped_routine(kind):
    """Test a routine of any callable shape roundtrips back wrapped.

    Given:
        A @wool.routine covering the callable shapes seen in the wild —
        module-level coroutines and async generators, instance, class,
        and static methods, and closures capturing a value — each the
        wrapper object that dispatch ships as the task callable.
    When:
        The wrapper is serialized through wool.__serializer__ and loaded
        back.
    Then:
        The loaded object should still be a decorated routine wrapper of
        the same async flavor, carrying ``__wrapped__`` and never
        degrading to the raw undecorated function — and, for the
        importable shapes, the same wrapper by reference.
    """
    # Arrange
    wrapper, by_reference = kind
    is_async_gen = isasyncgenfunction(wrapper)

    # Act
    loaded = wool.__serializer__.loads(wool.__serializer__.dumps(wrapper))

    # Assert
    assert hasattr(loaded, "__wrapped__")
    assert loaded.__wrapped__ is not loaded
    assert isasyncgenfunction(loaded) is is_async_gen
    assert iscoroutinefunction(loaded) is (not is_async_gen)
    if by_reference:
        assert loaded is wrapper


@pytest.mark.asyncio
async def test_routine_with_nested_coroutine_dispatch(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a nested coroutine routine re-dispatches from a local outer body.

    Given:
        An outer @routine coroutine awaiting an inner @routine, with
        dispatch disabled via do_dispatch(False) and a mock proxy
        bound in context.
    When:
        The outer routine is awaited.
    Then:
        The outer body should run locally while the inner routine
        dispatches exactly once with the inner decorated wrapper as
        the task callable.
    """

    # Arrange
    async def mock_stream():
        yield "inner-result"

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    with do_dispatch(False):
        result = await nested_outer(1)

    # Assert
    assert result == "outer:inner-result"
    mock_proxy_context.dispatch.assert_called_once()
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.callable is nested_inner


@pytest.mark.asyncio
async def test_routine_with_nested_async_generator_dispatch(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a nested routine re-dispatches from a local async generator.

    Given:
        An outer @routine async generator awaiting an inner @routine
        before yielding, with dispatch disabled via do_dispatch(False)
        and a mock proxy bound in context.
    When:
        The outer generator is iterated.
    Then:
        The outer body should run locally while the inner routine
        dispatches exactly once with the inner decorated wrapper as
        the task callable.
    """

    # Arrange
    async def mock_stream():
        yield "inner-result"

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())

    # Act
    with do_dispatch(False):
        result = []
        async for value in nested_outer_gen(1):
            result.append(value)

    # Assert
    assert result == ["outer:inner-result"]
    mock_proxy_context.dispatch.assert_called_once()
    task = mock_proxy_context.dispatch.call_args[0][0]
    assert task.callable is nested_inner


@pytest.mark.asyncio
async def test_routine_with_closure_serialization(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a non-importable closure routine survives by-value serialization.

    Given:
        A @routine-decorated coroutine defined inside the test body,
        closing over a local variable, whose dispatched task callable
        was captured from the mock proxy.
    When:
        The captured callable is roundtripped through
        wool.__serializer__ and the loaded wrapper is awaited with
        dispatch disabled.
    Then:
        The loaded wrapper should execute the original body and
        return the closure-derived value.
    """
    # Arrange
    offset = 10

    @routine
    async def closure_routine(x):
        return x + offset

    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(return_value=mock_stream())
    await closure_routine(1)
    task = mock_proxy_context.dispatch.call_args[0][0]

    # Act
    loaded = wool.__serializer__.loads(wool.__serializer__.dumps(task.callable))
    with do_dispatch(False):
        result = await loaded(5)

    # Assert
    assert result == 15


@pytest.mark.asyncio
async def test_routine_with_loaded_closure_dispatch(
    mocker: MockerFixture,
    mock_proxy_context,
):
    """Test a deserialized closure wrapper dispatches itself as the callable.

    Given:
        A closure @routine's dispatched task callable, roundtripped
        through wool.__serializer__ into a loaded wrapper.
    When:
        The loaded wrapper is awaited under the default dispatch flag
        with the mock proxy bound in context.
    Then:
        It should dispatch exactly once, and the dispatched task
        callable should be the loaded wrapper itself.
    """
    # Arrange
    offset = 10

    @routine
    async def closure_routine(x):
        return x + offset

    async def mock_stream():
        yield 0

    mock_proxy_context.dispatch = mocker.AsyncMock(
        side_effect=lambda *args, **kwargs: mock_stream()
    )
    await closure_routine(1)
    task = mock_proxy_context.dispatch.call_args[0][0]
    loaded = wool.__serializer__.loads(wool.__serializer__.dumps(task.callable))
    mock_proxy_context.dispatch.reset_mock()

    # Act
    await loaded(5)

    # Assert
    mock_proxy_context.dispatch.assert_called_once()
    dispatched = mock_proxy_context.dispatch.call_args[0][0]
    assert dispatched.callable is loaded
