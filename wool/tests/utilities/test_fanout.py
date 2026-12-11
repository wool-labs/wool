from __future__ import annotations

import asyncio
from typing import Iterable

import pytest

from wool.utilities.fanout import Fanout
from wool.utilities.fanout import FanoutConsumer


class _Source:
    """Async-iterable source that yields given items on each
    ``__aiter__`` call."""

    def __init__(self, *items):
        self._items = items

    def __aiter__(self):
        return self._gen()

    async def _gen(self):
        for item in self._items:
            yield item


async def _parked_source(started: asyncio.Event | None = None):
    """Set ``started``, if given, then park without yielding."""
    if started is not None:
        started.set()
    await asyncio.Event().wait()
    yield  # pragma: no cover — makes this an async generator


async def _failing_source(message: str, *, prime: Iterable[str] = ()):
    """Yield ``prime``, then raise `RuntimeError` with ``message``.

    With no ``prime`` it raises before it first suspends.
    """
    for item in prime:
        yield item
    raise RuntimeError(message)


def _first_step(fanout: Fanout) -> asyncio.Future[None]:
    """Return a future the fanout's first-step callback resolves."""
    future = asyncio.get_running_loop().create_future()
    fanout.add_first_step_callback(lambda: future.set_result(None))
    return future


class TestFanout:
    """Tests for the Fanout class.

    Fully qualified name: wool.utilities.fanout.Fanout
    """

    def test_consumer_with_new_instance(self):
        """Test consumer creates a FanoutConsumer.

        Given:
            A Fanout wrapping a source.
        When:
            consumer is called.
        Then:
            It should return a FanoutConsumer instance.
        """
        # Arrange
        fanout = Fanout(_Source("a"))

        # Act
        c = fanout.consumer()

        # Assert
        assert isinstance(c, FanoutConsumer)

    def test_consumer_with_independent_instances(self):
        """Test consumer returns distinct instances per call.

        Given:
            A Fanout wrapping a source.
        When:
            consumer is called twice.
        Then:
            It should return two distinct FanoutConsumer instances.
        """
        # Arrange
        fanout = Fanout(_Source("a"))

        # Act
        a = fanout.consumer()
        b = fanout.consumer()

        # Assert
        assert a is not b

    @pytest.mark.asyncio
    async def test_cleanup_with_active_consumer(self):
        """Test cleanup terminates active consumers.

        Given:
            A Fanout with one registered consumer.
        When:
            cleanup is called.
        Then:
            It should cause the consumer to raise
            StopAsyncIteration on next pull.
        """
        # Arrange
        fanout = Fanout(_Source("a", "b"))
        consumer = fanout.consumer()

        # Act
        await fanout.cleanup()

        # Assert
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)

    @pytest.mark.asyncio
    async def test_cleanup_with_open_iterator(self):
        """Test cleanup closes the shared source iterator.

        Given:
            A Fanout whose shared iterator has been initialised by
            a pull.
        When:
            cleanup is called.
        Then:
            It should close the shared iterator.
        """
        # Arrange
        closed = False

        async def tracked_source():
            nonlocal closed
            try:
                while True:
                    yield "item"
            finally:
                closed = True

        fanout = Fanout(tracked_source())
        consumer = fanout.consumer()
        await anext(consumer)  # initialise the iterator

        # Act
        await fanout.cleanup()

        # Assert
        assert closed

    @pytest.mark.asyncio
    async def test_cleanup_with_failing_aclose(self):
        """Test cleanup reports a failure to close the shared iterator.

        Given:
            A Fanout whose source raises while closing.
        When:
            cleanup is called.
        Then:
            It should raise that failure, having still signalled every
            consumer, so the pool retiring the resource can name what
            failed to close rather than losing it.
        """

        # Arrange
        class _FailingSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                try:
                    while True:
                        yield "item"
                finally:
                    raise RuntimeError("aclose failed")

        fanout = Fanout(_FailingSource())
        consumer = fanout.consumer()
        await anext(consumer)  # initialise the iterator

        # Act & assert
        with pytest.raises(RuntimeError, match="aclose failed"):
            await fanout.cleanup()

        # Assert — the consumer is signalled despite the failure
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)

    @pytest.mark.asyncio
    async def test_cleanup_with_aiter_only_source(self):
        """Test cleanup closes the stream behind an __aiter__-only source.

        Given:
            A Fanout over an object that has __aiter__ and no aclose,
            which is the shape a pooled discovery subscriber has
        When:
            cleanup is called after the iterator has been initialised
        Then:
            It should run the underlying stream's finally, rather than
            leaving its resources to be released whenever the generator
            is collected.
        """
        # Arrange
        closed = []

        class _SubscriberLike:
            def __aiter__(self):
                return self._stream()

            async def _stream(self):
                try:
                    while True:
                        yield "item"
                finally:
                    closed.append(True)

        fanout = Fanout(_SubscriberLike())
        consumer = fanout.consumer()
        await anext(consumer)  # initialise the iterator

        # Act
        await fanout.cleanup()

        # Assert
        assert closed == [True]

    @pytest.mark.asyncio
    async def test_cleanup_should_close_a_conforming_non_generator_source(self):
        """Test cleanup closes a source that is not an async generator.

        Given:
            A Fanout over a class-based async iterator that implements
            aclose as a coroutine function but not the rest of the
            async generator protocol, which is a shape the subscriber
            contract admits
        When:
            cleanup is called after the iterator has been initialised
        Then:
            It should await that aclose, rather than leaving the source
            open on the grounds that it is not a generator.
        """
        # Arrange
        closed = []

        class _Iterator:
            def __aiter__(self):
                return self

            async def __anext__(self):
                return "item"

            async def aclose(self):
                closed.append(True)

        fanout = Fanout(_Iterator())
        consumer = fanout.consumer()
        await anext(consumer)  # initialise the iterator

        # Act
        await fanout.cleanup()

        # Assert
        assert closed == [True]

    @pytest.mark.asyncio
    async def test_cleanup_should_not_await_a_synchronous_aclose(self):
        """Test cleanup leaves a source's synchronous aclose alone.

        Given:
            A Fanout over a class-based async iterator whose aclose is
            an ordinary function, which AsyncIterable's guarantee of
            __aiter__ and nothing else leaves possible
        When:
            cleanup is called after the iterator has been initialised
        Then:
            It should neither call it nor raise, since awaiting a
            non-awaitable would reach the pool's finalizer as a close
            failure against the resource being retired.
        """
        # Arrange
        called = []

        class _Iterator:
            def __aiter__(self):
                return self

            async def __anext__(self):
                return "item"

            def aclose(self):
                called.append(True)

        fanout = Fanout(_Iterator())
        consumer = fanout.consumer()
        await anext(consumer)  # initialise the iterator

        # Act
        await fanout.cleanup()

        # Assert
        assert called == []

    def test_closed_should_report_false_when_the_source_is_unpulled(self):
        """Test a fresh fanout does not report itself closed.

        Given:
            A Fanout whose source has not been pulled.
        When:
            The closed property is read.
        Then:
            It should be False.
        """
        # Arrange
        fanout = Fanout(_Source("a"))

        # Act & assert
        assert fanout.closed is False

    @pytest.mark.asyncio
    async def test_closed_should_report_true_when_the_source_is_exhausted(self):
        """Test an exhausted source leaves the fanout closed.

        Given:
            A Fanout over an empty source.
        When:
            A consumer pulls past the source's end.
        Then:
            It should report closed.
        """
        # Arrange
        fanout = Fanout(_Source())
        consumer = fanout.consumer()

        # Act
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)

        # Assert
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_closed_should_report_true_when_cleaned_up(self):
        """Test cleanup leaves the fanout closed.

        Given:
            A Fanout whose source has not been pulled.
        When:
            Cleanup is called.
        Then:
            It should report closed.
        """
        # Arrange
        fanout = Fanout(_Source("a"))

        # Act
        await fanout.cleanup()

        # Assert
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_closed_should_report_true_when_the_source_fails(self):
        """Test a failing source leaves the fanout closed.

        Given:
            A Fanout over a source that raises in its first step.
        When:
            A consumer pulls and receives the failure.
        Then:
            It should report closed.
        """
        # Arrange
        fanout = Fanout(_failing_source("source failed"))
        consumer = fanout.consumer()

        # Act
        with pytest.raises(RuntimeError, match="source failed"):
            await anext(consumer)

        # Assert
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_not_run_when_nothing_has_pulled(self):
        """Test the first-step callback does not run before the source is pulled.

        Given:
            A Fanout with a consumer that has not pulled.
        When:
            The event loop runs for several turns.
        Then:
            It should not run the callback, nothing having stepped the source.
        """
        # Arrange
        fanout = Fanout(_Source("a"))
        stepped = _first_step(fanout)
        fanout.consumer()

        # Act
        for _ in range(5):
            await asyncio.sleep(0)

        # Assert
        assert not stepped.done()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_the_source_parks(
        self, task_factory
    ):
        """Test the first-step callback runs once a source has first suspended.

        Given:
            A loop running tasks with the default or the eager task
            factory, and a Fanout over a source that does setup and then
            parks without yielding.
        When:
            A consumer starts pulling.
        Then:
            It should run the callback with the setup already done and no
            item delivered.
        """
        # Arrange
        with task_factory():
            started = asyncio.Event()
            fanout = Fanout(_parked_source(started))
            stepped = _first_step(fanout)
            pulling = asyncio.ensure_future(anext(fanout.consumer()))

            try:
                # Act
                await asyncio.wait_for(stepped, timeout=5)

                # Assert
                assert started.is_set()
                assert not pulling.done()
            finally:
                pulling.cancel()
                await asyncio.gather(pulling, return_exceptions=True)
                await fanout.cleanup()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_the_source_yields_first(self):
        """Test the first-step callback runs when the first step yields an item.

        Given:
            A Fanout over a source with items.
        When:
            A consumer pulls its first item.
        Then:
            It should run the callback.
        """
        # Arrange
        fanout = Fanout(_Source("a", "b"))
        stepped = _first_step(fanout)
        consumer = fanout.consumer()

        # Act
        item = await anext(consumer)
        await asyncio.wait_for(stepped, timeout=5)

        # Assert
        assert item == "a"
        assert stepped.result() is None

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_not_run_when_the_first_step_fails(
        self, task_factory
    ):
        """Test a source failing in its first step never runs the callback.

        Given:
            A loop running tasks with the default or the eager task
            factory, and a Fanout over a source that raises before it
            first suspends.
        When:
            A consumer pulls, receives the failure, and the event loop
            runs for several turns.
        Then:
            It should not run the callback, the failure being the answer
            rather than a successful step.
        """
        # Arrange
        with task_factory():
            fanout = Fanout(_failing_source("bind failed"))
            stepped = _first_step(fanout)
            consumer = fanout.consumer()

            try:
                # Act
                with pytest.raises(RuntimeError, match="bind failed"):
                    await anext(consumer)
                for _ in range(5):
                    await asyncio.sleep(0)

                # Assert
                assert not stepped.done()
            finally:
                await fanout.cleanup()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_added_after_the_step(
        self,
    ):
        """Test a callback added after the first step still runs.

        Given:
            A Fanout whose source has already been stepped by one
            consumer.
        When:
            A second consumer joins and a callback is added.
        Then:
            It should run the callback on a later loop turn.
        """
        # Arrange
        fanout = Fanout(_Source("a", "b"))
        assert await anext(fanout.consumer()) == "a"
        await asyncio.sleep(0)

        # Act
        fanout.consumer()
        stepped = _first_step(fanout)
        ran_synchronously = stepped.done()

        # Assert
        assert not ran_synchronously
        await asyncio.wait_for(stepped, timeout=5)
        assert stepped.result() is None

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_not_run_when_cleaned_up_before_a_pull(
        self,
    ):
        """Test cleanup before any pull never runs the first-step callback.

        Given:
            A Fanout whose source has never been pulled.
        When:
            Cleanup is called and the event loop runs for several
            turns.
        Then:
            It should not run the callback, the source never having run.
        """
        # Arrange
        fanout = Fanout(_Source("a"))
        stepped = _first_step(fanout)

        # Act
        await fanout.cleanup()
        for _ in range(5):
            await asyncio.sleep(0)

        # Assert
        assert not stepped.done()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_the_source_ends_without_items(
        self,
    ):
        """Test a source that ends in its first step runs the callback.

        Given:
            A Fanout over a source with no items.
        When:
            A consumer pulls past the source's end.
        Then:
            It should run the callback, ending cleanly being a step that did
            not fail.
        """
        # Arrange
        fanout = Fanout(_Source())
        stepped = _first_step(fanout)
        consumer = fanout.consumer()

        # Act
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)
        await asyncio.wait_for(stepped, timeout=5)

        # Assert
        assert stepped.result() is None
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_not_run_when_source_raises_cancelled(
        self,
    ):
        """Test a source raising CancelledError itself never runs the callback.

        Given:
            A Fanout over a source that raises CancelledError in its
            first step without anything having cancelled it.
        When:
            A consumer pulls, receives the failure, and the event loop
            runs for several turns.
        Then:
            It should not run the callback, the source's own cancellation
            being a failure rather than a clean step.
        """

        # Arrange
        async def cancelling_source():
            raise asyncio.CancelledError()
            yield  # pragma: no cover — makes this an async generator

        fanout = Fanout(cancelling_source())
        stepped = _first_step(fanout)
        consumer = fanout.consumer()

        # Act
        with pytest.raises(asyncio.CancelledError):
            await anext(consumer)
        for _ in range(5):
            await asyncio.sleep(0)

        # Assert
        assert not stepped.done()
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_the_source_later_fails(
        self,
    ):
        """Test a failure after a clean first step does not undo the callback.

        Given:
            A Fanout over a source that yields one item and then raises.
        When:
            A consumer pulls the item and then receives the failure.
        Then:
            It should have run the callback, the first step having succeeded
            before the failure.
        """

        # Arrange
        fanout = Fanout(_failing_source("source failed", prime=["a"]))
        stepped = _first_step(fanout)
        consumer = fanout.consumer()

        assert await anext(consumer) == "a"

        # Act
        with pytest.raises(RuntimeError, match="source failed"):
            await anext(consumer)

        # Assert
        assert stepped.done()
        assert stepped.result() is None

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_the_first_puller_is_cancelled(
        self,
    ):
        """Test cancelling the consumer that started the first pull.

        Given:
            A Fanout over a source that does setup and then parks, and
            a consumer whose first pull has started.
        When:
            That consumer is cancelled while it waits on the pull.
        Then:
            It should still run the callback, the pull belonging to the
            container rather than to the consumer that started it.
        """
        # Arrange
        started = asyncio.Event()
        fanout = Fanout(_parked_source(started))
        stepped = _first_step(fanout)
        pulling = asyncio.ensure_future(anext(fanout.consumer()))
        await asyncio.sleep(0)

        try:
            # Act
            pulling.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pulling
            await asyncio.wait_for(stepped, timeout=5)

            # Assert
            assert started.is_set()
            assert stepped.result() is None
        finally:
            await fanout.cleanup()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_when_cleanup_cancels_the_pull(
        self,
    ):
        """Test cleanup cancelling a parked first pull does not undo its step.

        Given:
            A Fanout over a source that parks, whose first pull has
            stepped it and run the first-step callback.
        When:
            Cleanup cancels that still-parked pull, and a callback is
            added afterwards.
        Then:
            It should run that callback and close the fanout, the
            teardown not undoing a step that succeeded.
        """
        # Arrange
        fanout = Fanout(_parked_source())
        pulling = asyncio.ensure_future(anext(fanout.consumer()))
        await asyncio.wait_for(_first_step(fanout), timeout=5)

        # Act
        await fanout.cleanup()
        stepped = _first_step(fanout)

        # Assert
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pulling, timeout=5)
        await asyncio.wait_for(stepped, timeout=5)
        assert fanout.closed is True

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_not_run_when_cleanup_precedes_the_step(
        self,
    ):
        """Test cleanup cancelling the first pull before it ran.

        Given:
            A Fanout whose first pull has been started by a consumer
            but has not yet stepped the source.
        When:
            Cleanup is called before that pull runs, and the event loop
            runs for several turns.
        Then:
            It should not run the callback and leave the source unstarted, a
            pull cancelled before it ran having stepped nothing.
        """
        # Arrange
        set_up = False

        async def tracked_source():
            nonlocal set_up
            set_up = True
            yield "a"

        fanout = Fanout(tracked_source())
        stepped = _first_step(fanout)
        pulling = asyncio.ensure_future(anext(fanout.consumer()))
        # One turn lets the consumer start the pull, whose own first
        # step is then queued behind this task.
        await asyncio.sleep(0)

        # Act
        await fanout.cleanup()
        for _ in range(5):
            await asyncio.sleep(0)

        # Assert
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pulling, timeout=5)
        assert not set_up
        assert not stepped.done()

    @pytest.mark.asyncio
    async def test_add_first_step_callback_should_run_once_for_concurrent_consumers(
        self,
    ):
        """Test concurrent pulls run the first-step callback once.

        Given:
            A Fanout over a source with several items and a first-step
            callback added before any pull.
        When:
            Three consumers each pull every item concurrently.
        Then:
            It should run the callback exactly once, no later pull running
            it again.
        """
        # Arrange
        fanout = Fanout(_Source("a", "b", "c"))
        calls = []
        fanout.add_first_step_callback(lambda: calls.append(None))
        consumers = [fanout.consumer() for _ in range(3)]

        async def drain(consumer):
            return [item async for item in consumer]

        # Act
        results = await asyncio.gather(*(drain(c) for c in consumers))

        # Assert
        assert results == [["a", "b", "c"]] * 3
        assert calls == [None]


class TestFanoutConsumer:
    """Tests for the FanoutConsumer class.

    Fully qualified name: wool.utilities.fanout.FanoutConsumer
    """

    @pytest.mark.asyncio
    async def test___aiter___with_self_return(self):
        """Test async iteration protocol returns self.

        Given:
            A FanoutConsumer instance.
        When:
            aiter is called on it.
        Then:
            It should return the same instance.
        """
        # Arrange
        consumer = Fanout(_Source("a")).consumer()

        # Act
        result = aiter(consumer)

        # Assert
        assert result is consumer

    @pytest.mark.asyncio
    async def test___anext___with_single_item(self):
        """Test pulling a single item from the source.

        Given:
            A Fanout wrapping a source that yields one item.
        When:
            anext is called on a consumer.
        Then:
            It should return the item from the source.
        """
        # Arrange
        fanout = Fanout(_Source("hello"))
        consumer = fanout.consumer()

        # Act
        result = await anext(consumer)

        # Assert
        assert result == "hello"

    @pytest.mark.asyncio
    async def test___anext___with_fan_out_to_multiple_consumers(self):
        """Test items are fanned out to all registered consumers.

        Given:
            Two consumers sharing the same Fanout source.
        When:
            One consumer triggers a pull via anext.
        Then:
            Both consumers should receive the item.
        """
        # Arrange
        fanout = Fanout(_Source("event-1", "event-2"))
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()

        # Act — consumer_a pulls, fan-out to consumer_b
        result_a = await anext(consumer_a)
        result_b = await anext(consumer_b)

        # Assert
        assert result_a == "event-1"
        assert result_b == "event-1"

    @pytest.mark.asyncio
    async def test___anext___with_exhausted_source(self):
        """Test source exhaustion propagates to all consumers.

        Given:
            Two consumers sharing a source that yields two items.
        When:
            Both consumers iterate to exhaustion via async for.
        Then:
            Both consumers should receive both items and iteration
            should terminate.
        """
        # Arrange
        fanout = Fanout(_Source("a", "b"))
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()

        # Act
        collected_a = [item async for item in consumer_a]
        collected_b = [item async for item in consumer_b]

        # Assert
        assert collected_a == ["a", "b"]
        assert collected_b == ["a", "b"]

    @pytest.mark.asyncio
    async def test___anext___after_cleanup(self):
        """Test anext raises StopAsyncIteration after cleanup.

        Given:
            A consumer registered against a Fanout that has been
            cleaned up.
        When:
            anext is called on the consumer.
        Then:
            It should raise StopAsyncIteration.
        """
        # Arrange
        fanout = Fanout(_Source("a"))
        consumer = fanout.consumer()
        await fanout.cleanup()

        # Act & assert
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)

    @pytest.mark.asyncio
    async def test_consumer_should_yield_primed_items_when_primed(self):
        """Test a primed consumer yields what it was primed with.

        Given:
            A fanout over a source that yields nothing.
        When:
            A consumer is created with primed items and pulled.
        Then:
            It should yield them in order, since priming is how a
            caller hands a joining consumer state the shared source
            will not replay.
        """
        # Arrange
        fanout = Fanout(_Source())

        # Act
        consumer = fanout.consumer(["first", "second"])

        # Assert
        assert await anext(consumer) == "first"
        assert await anext(consumer) == "second"

    @pytest.mark.asyncio
    async def test_consumer_should_yield_primed_items_before_source_items(self):
        """Test priming puts items ahead of everything the source sends.

        Given:
            A fanout over a source that yields an item of its own.
        When:
            A consumer is created with a primed item and pulled twice.
        Then:
            It should yield the primed item first — the invariant its
            caller depends on, since a replayed state that arrived
            behind a source delta could contradict it.
        """
        # Arrange
        fanout = Fanout(_Source("from-source"))

        # Act
        consumer = fanout.consumer(["injected"])
        first = await anext(consumer)
        second = await anext(consumer)

        # Assert
        assert first == "injected"
        assert second == "from-source"

    @pytest.mark.asyncio
    async def test_consumer_should_yield_primed_items_before_the_source_end(self):
        """Test priming outranks how the source ended.

        Given:
            A fanout whose source has already been exhausted and
            cleaned up, so every consumer is owed its end.
        When:
            A consumer is created with primed items and pulled.
        Then:
            It should yield them before reporting the end, since a
            consumer joining a finished subscription is still owed the
            state its caller replayed to it.
        """
        # Arrange
        fanout = Fanout(_Source())
        exhausted = fanout.consumer()
        with pytest.raises(StopAsyncIteration):
            await anext(exhausted)
        await fanout.cleanup()

        # Act
        consumer = fanout.consumer(["late"])

        # Assert
        assert await anext(consumer) == "late"
        with pytest.raises(StopAsyncIteration):
            await anext(consumer)

    @pytest.mark.asyncio
    async def test___init___should_raise_when_the_source_is_not_iterable(self):
        """Test a source that cannot be iterated is refused at construction.

        Given:
            An object that is not an async iterable.
        When:
            A Fanout is constructed over it.
        Then:
            It should raise TypeError from that construction, rather
            than from inside the first consumer's pull several frames
            away.
        """
        # Act & assert
        with pytest.raises(TypeError, match="Expected an async iterable"):
            Fanout(object())  # pyright: ignore[reportArgumentType]

    @pytest.mark.asyncio
    async def test___anext___with_late_registered_consumer(self):
        """Test a late-registered consumer does not receive past items.

        Given:
            A Fanout where consumer_a has already pulled an item.
        When:
            A new consumer_b is created and pulls.
        Then:
            It should receive only subsequent items, not past ones.
        """
        # Arrange
        fanout = Fanout(_Source("first", "second"))
        consumer_a = fanout.consumer()
        await anext(consumer_a)  # pull "first"

        # Act
        consumer_b = fanout.consumer()
        result_b = await anext(consumer_b)

        # Assert — consumer_b missed "first", gets "second"
        # consumer_a also triggered fan-out of "second" during its pull
        # but consumer_b wasn't registered yet. consumer_b's pull
        # triggers the next source item.
        assert result_b == "second"

    @pytest.mark.asyncio
    async def test___anext___with_concurrent_queue_fill(self):
        """Test the lock double-check returns a queued item.

        Given:
            Two consumers sharing a Fanout whose source suspends
            during iteration.
        When:
            Both consumers pull concurrently via asyncio.gather.
        Then:
            The consumer that waited for the lock should receive
            the item from its queue via the double-check path.
        """

        # Arrange — source suspends so the event loop can
        # schedule both consumers before the first completes.
        class _SuspendingSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await asyncio.sleep(0)
                yield "item"

        fanout = Fanout(_SuspendingSource())
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()

        # Act — concurrent pulls force the double-check path
        results = await asyncio.gather(anext(consumer_a), anext(consumer_b))

        # Assert — both receive the same item
        assert results == ["item", "item"]

    @pytest.mark.asyncio
    async def test___anext___with_sentinel_in_double_check(self):
        """Test the double-check path handles SENTINEL on exhaustion.

        Given:
            Two consumers sharing a Fanout whose source suspends
            then exhausts without yielding any items.
        When:
            Both consumers pull concurrently via asyncio.gather.
        Then:
            Both should receive StopAsyncIteration — one directly
            from the source, the other via the SENTINEL placed in
            its queue during the lock double-check.
        """

        # Arrange — source suspends then exhausts, allowing the
        # event loop to interleave both consumers before either
        # completes.
        class _SuspendExhaustSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await asyncio.sleep(0)
                return
                yield  # noqa: F841 — makes this an async gen

        fanout = Fanout(_SuspendExhaustSource())
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()

        # Act — return_exceptions=True so gather doesn't cancel
        # the second task when the first raises.
        results = await asyncio.gather(
            anext(consumer_a),
            anext(consumer_b),
            return_exceptions=True,
        )

        # Assert — both received StopAsyncIteration
        assert all(isinstance(r, StopAsyncIteration) for r in results)

    @pytest.mark.asyncio
    async def test___anext___with_failing_source(self):
        """Test a source's failure reaches every consumer.

        Given:
            Two consumers sharing a source that raises part way
            through, with the first consumer having already pulled the
            item before it
        When:
            Each consumer pulls again
        Then:
            Both should raise that failure, rather than the consumer
            that was not pulling ending as though the source had simply
            run out.
        """

        # Arrange
        fanout = Fanout(_failing_source("source failed", prime=["a"]))
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()
        assert await anext(consumer_a) == "a"
        # Drain the item the pull above fanned out, so the next pull
        # below reaches the source rather than this consumer's queue.
        assert await anext(consumer_b) == "a"

        # Act
        with pytest.raises(RuntimeError, match="source failed") as first:
            await anext(consumer_a)

        # Assert — the consumer that never pulled the source gets the
        # same failure, not a clean end.
        with pytest.raises(RuntimeError, match="source failed") as second:
            await anext(consumer_b)
        assert second.value is first.value

    @pytest.mark.asyncio
    async def test___anext___with_consumer_joining_after_failure(self):
        """Test a consumer that joins a failed fanout raises its failure.

        Given:
            A Fanout whose source has already raised
        When:
            A consumer created after that failure pulls
        Then:
            It should raise the recorded failure, rather than binding a
            fresh iterator over a source that is already finished.
        """

        # Arrange
        fanout = Fanout(_failing_source("source failed"))
        with pytest.raises(RuntimeError, match="source failed"):
            await anext(fanout.consumer())

        # Act & assert
        with pytest.raises(RuntimeError, match="source failed"):
            await anext(fanout.consumer())

    @pytest.mark.asyncio
    async def test___anext___with_cancelled_consumer(self):
        """Test one consumer's cancellation does not end the others.

        Given:
            Two consumers sharing a source that suspends before its
            first item, and a pull by the first that is cancelled while
            it waits
        When:
            The source releases its item and the second consumer pulls
        Then:
            It should receive that item and the fanout should hold no
            failure, the cancellation having reached only the consumer
            that was cancelled rather than the source they share.
        """

        # Arrange
        release = asyncio.Event()

        class _SuspendingSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await release.wait()
                yield "a"

        fanout = Fanout(_SuspendingSource())
        consumer_a = fanout.consumer()
        consumer_b = fanout.consumer()
        pulling = asyncio.ensure_future(anext(consumer_a))
        await asyncio.sleep(0)

        # Act
        pulling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pulling
        release.set()

        # Assert — the shared source survived, so the survivor gets the
        # item it was waiting for rather than the end of the stream.
        assert await anext(consumer_b) == "a"
        assert fanout._failure is None

    @pytest.mark.asyncio
    async def test___anext___with_cancelled_consumer_still_delivers_to_it(self):
        """Test a cancelled consumer keeps its place in the stream.

        Given:
            Two consumers sharing a source that suspends, and a pull by
            the first that is cancelled while it waits
        When:
            The source releases its item and the cancelled consumer
            pulls again
        Then:
            It should receive the item its cancelled pull was fetching,
            the pull having been the container's rather than its own.
        """
        # Arrange
        release = asyncio.Event()

        class _SuspendingSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                await release.wait()
                yield "a"
                yield "b"

        fanout = Fanout(_SuspendingSource())
        consumer_a = fanout.consumer()
        pulling = asyncio.ensure_future(anext(consumer_a))
        await asyncio.sleep(0)

        # Act
        pulling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pulling
        release.set()

        # Assert
        assert await anext(consumer_a) == "a"

    @pytest.mark.asyncio
    async def test___anext___with_concurrent_consumers_pulls_once(self):
        """Test concurrent consumers share a single pull of the source.

        Given:
            A source counting how many times it is advanced, and three
            consumers of one fanout
        When:
            All three pull concurrently
        Then:
            It should advance the source once and hand that one item to
            every consumer.
        """
        # Arrange
        advances = []

        class _CountingSource:
            def __aiter__(self):
                return self._gen()

            async def _gen(self):
                while True:
                    advances.append(True)
                    await asyncio.sleep(0)
                    yield len(advances)

        fanout = Fanout(_CountingSource())
        consumers = [fanout.consumer() for _ in range(3)]

        # Act
        items = await asyncio.gather(*(anext(c) for c in consumers))

        # Assert
        assert items == [1, 1, 1]
        assert len(advances) == 1
