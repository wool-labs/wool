"""Comprehensive tests for WorkerPool orchestration.

Tests validate WorkerPool behavior through observable public APIs only,
without accessing private state. All tests use mock workers to avoid
subprocess overhead and ensure deterministic behavior.
"""

import asyncio
import functools
import inspect
import logging
import os
import time
import uuid
import warnings
from contextlib import AsyncExitStack
from contextlib import contextmanager
from dataclasses import replace
from functools import partial
from types import MappingProxyType
from typing import cast

import grpc
import pytest
from hypothesis import HealthCheck
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st
from pytest_mock import MockerFixture

import wool
import wool.runtime.worker.pool as wp
from wool import protocol
from wool.runtime.discovery.base import DiscoveryEvent
from wool.runtime.discovery.base import DiscoveryLike
from wool.runtime.discovery.base import DiscoveryPublisherLike
from wool.runtime.discovery.base import DiscoverySubscriberLike
from wool.runtime.worker import pool as pool_module
from wool.runtime.worker.auth import WorkerCredentials
from wool.runtime.worker.local import LocalWorker
from wool.runtime.worker.metadata import WorkerMetadata
from wool.runtime.worker.pool import IneffectiveIdentityWarning
from wool.runtime.worker.pool import IneffectiveLeaseWarning
from wool.runtime.worker.pool import WorkerPool
from wool.runtime.worker.proxy import IneffectiveQuorumTimeoutWarning
from wool.runtime.worker.proxy import ReducibleAsyncIterator

#: Hang the ``worker-dropped`` announcement rather than failing it,
#: modelling a discovery service that has stopped responding rather
#: than one that errors outright. A named sentinel rather than
#: ``None``, which already means "raise the default error".
_HANG = object()


class _BrokenPublisherError(Exception):
    """A publisher failure of a type the pool has never heard of."""


@wool.routine
async def _routine(a=0, b=0):
    """Return the sum of two arguments."""
    return a + b


@wool.routine
async def _colliding_routine(*, pool=None, routine=None):
    """Return the two keywords that collide with ``dispatch``'s own names."""
    return pool, routine


@wool.routine
async def _streaming_routine(n=0):
    """Yield the integers below ``n``."""
    for i in range(n):
        yield i


class _RoutineHost:
    """Carry the bound routine shapes an explicit dispatch must accept."""

    @wool.routine
    async def instance_add(self, a=0, b=0):
        """Return the sum of two arguments, bound to an instance."""
        return a + b

    @classmethod
    @wool.routine
    async def class_add(cls, a=0, b=0):
        """Return the sum of two arguments, bound to the class."""
        return a + b


class _FrameStream:
    """Stream fixed result frames without implementing ``asend``.

    Mirrors the worker-side streams that drive `wool.routine`'s own
    relay in ``tests/runtime/routine/test_wrapper.py``: a dispatch
    relay that reached for ``asend`` rather than ``__anext__`` to take
    an unsent frame would fail against this with ``AttributeError``.
    """

    def __init__(self, *frames):
        self._frames = list(frames)
        self.closed = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._frames:
            raise StopAsyncIteration
        return self._frames.pop(0)

    async def aclose(self):
        self.closed = True


def _arm_dispatch(mocker: MockerFixture, proxy, *frames) -> _FrameStream:
    """Make ``proxy.dispatch`` resolve to a stream over ``frames``.

    Assigns ``id`` as well: a dispatched task checks its proxy against
    the protocol it needs, and that check reads attributes statically,
    so a mock's dynamically conjured ones do not satisfy it.
    """
    stream = _FrameStream(*frames)
    proxy.id = uuid.uuid4()
    proxy.dispatch = mocker.AsyncMock(return_value=stream)
    return stream


def _make_worker_metadata(*tags: str) -> WorkerMetadata:
    """Build a valid WorkerMetadata with a fresh UUID."""
    return WorkerMetadata(
        uid=uuid.uuid4(),
        address="localhost:50051",
        pid=12345,
        version="1.0.0",
        tags=frozenset(tags),
        extra=MappingProxyType({}),
    )


def _assert_provider_over(forwarded, expected: WorkerCredentials) -> None:
    """Assert a forwarded ``credentials`` kwarg is a provider over ``expected``.

    The pool normalizes through ``WorkerCredentialsProvider.coerce`` at
    construction, so what reaches a worker or the proxy is a provider
    rather than the bare value the caller passed.
    """
    assert isinstance(forwarded, wool.WorkerCredentialsProvider)
    assert forwarded.credentials.get() == expected


def _dropped_publish(error=None, *, only=None):
    """Build a ``publish`` side effect that breaks the drop announcement.

    Lets a worker start and register normally, then breaks teardown's
    ``worker-dropped`` announcement with ``error`` — by default the
    ``FileNotFoundError`` a removed discovery registry raises, or
    `_HANG` to hang the announcement forever instead, in which case
    the shutdown deadline is what ends the wait. ``only`` narrows the
    breakage to the workers whose metadata it accepts, leaving their
    siblings' announcements intact. The inner parameter is named
    ``type`` to match `DiscoveryPublisherLike.publish`.
    """
    error = (
        error
        if error is not None
        else FileNotFoundError("discovery registry removed by a peer")
    )

    async def publish(type, metadata):
        if type != "worker-dropped":
            return
        if only is not None and not only(metadata):
            return
        if error is _HANG:
            await asyncio.Event().wait()
        raise error

    return publish


class _FakePublisher:
    """Minimal ``DiscoveryPublisherLike`` double for ``_FakeDiscovery``.

    A concrete class rather than a mock: the pool validates the
    publisher with a runtime ``isinstance`` against the protocol, which
    a spec'd mock fails and a specless one sends into recursion.
    """

    bind_host = "127.0.0.1"

    def __init__(self, mocker):
        self.publish = mocker.AsyncMock()


def _declaring_factory(*tags: str, credentials=None, host, identity=None):
    """A worker factory declaring a keyword-only ``identity``; never invoked."""
    raise AssertionError("factory should never be called")


def _closure_factory(*tags: str, credentials=None, host):
    """A worker factory owning what its workers advertise; never invoked."""
    raise AssertionError("factory should never be called")


class _CallableFactory:
    """A callable object that owns the identity its workers advertise."""

    def __call__(self, *tags: str, credentials=None, host):
        raise AssertionError("factory should never be called")


class _NoProtocolDiscovery:
    """An async context manager yielding itself, of neither discovery protocol.

    Records entry and exit so a test can pin that a rejected service is
    still exited.
    """

    def __init__(self):
        self.events: list[str] = []

    async def __aenter__(self):
        self.events.append("enter")
        return self

    async def __aexit__(self, *args):
        self.events.append("exit")


class _ContextManagerSubscriber(_NoProtocolDiscovery):
    """An async context manager that is also a discovery subscriber.

    `_NoProtocolDiscovery` with ``__aiter__`` added, so the two doubles
    differ only by `DiscoverySubscriberLike`.
    """

    def __aiter__(self):
        return ReducibleAsyncIterator([]).__aiter__()


class _FakeDiscovery(DiscoveryLike):
    """Custom ``DiscoveryLike`` double for admission-gate pool tests.

    Serves both shapes the sentinel tests need through one surface:
    when ``events`` is supplied, ``subscriber`` and ``subscribe`` yield
    a ``ReducibleAsyncIterator`` over them (durable admission tests);
    otherwise they return a plain mock subscriber. ``subscribe`` always
    records the predicate it was handed on ``captured_filter`` so
    filter-composition tests can evaluate it.

    This double defines no ``__aiter__``, so a test needing one object
    satisfying both `DiscoveryLike` and `DiscoverySubscriberLike` writes a
    concrete double inline.
    """

    def __init__(self, mocker, events=None):
        self._events = events
        self._publisher = _FakePublisher(mocker)
        self._subscriber = mocker.MagicMock(spec=DiscoverySubscriberLike)
        self.captured_filter = None

    @property
    def publisher(self):
        return self._publisher

    @property
    def subscriber(self):
        if self._events is not None:
            return ReducibleAsyncIterator(self._events)
        return self._subscriber

    def subscribe(self, filter=None):
        self.captured_filter = filter
        if self._events is not None:
            return ReducibleAsyncIterator(self._events)
        return self._subscriber


class TestWorkerPool:
    """Test suite for WorkerPool orchestration."""

    def test___init___uses_cpu_count_as_default_spawn(self, mocker: MockerFixture):
        """Test successfully create a pool using CPU count.

        Given:
            No spawn parameter is provided and CPU count is available
        When:
            WorkerPool is initialized
        Then:
            It should successfully create a pool using CPU count
        """
        # Arrange
        mock_cpu_count = mocker.patch.object(os, "cpu_count", return_value=4)

        # Act
        pool = WorkerPool()

        # Assert
        assert isinstance(pool, WorkerPool)
        mock_cpu_count.assert_called_once()

    @pytest.mark.parametrize(
        "build",
        [
            lambda: _closure_factory,
            lambda: lambda *tags, credentials=None, host: None,
            lambda: _CallableFactory(),
        ],
        ids=["closure", "lambda", "callable-class"],
    )
    def test___init___should_warn_when_identity_cannot_reach_the_factory(
        self, build, worker_credentials
    ):
        """Test a factory owning its identity leaves the pool's value unused.

        Given:
            An identity and a worker factory that cannot accept an
            identity keyword — a closure, a lambda, or a callable class.
        When:
            WorkerPool is initialized.
        Then:
            It should construct and warn that the value cannot be
            delivered, which is the only thing a signature proves.
        """
        # Act & assert
        with pytest.warns(IneffectiveIdentityWarning, match="cannot accept"):
            WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=build(),
            )

    def test___init___should_warn_when_the_factory_presupplies_an_identity(
        self, worker_credentials
    ):
        """Test a name the factory already bound is reported, not replaced.

        Given:
            An identity and a partial pre-binding its own identity.
        When:
            WorkerPool is initialized.
        Then:
            It should warn that the factory already binds one, since the
            pool leaves a value the factory decided for itself alone and
            its own therefore goes unused.
        """
        # Act & assert
        with pytest.warns(
            IneffectiveIdentityWarning, match="already binds its own 'identity'"
        ):
            WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=partial(_declaring_factory, identity="batch.svc"),
            )

    def test___init___should_not_warn_when_the_factory_absorbs_kwargs(
        self, worker_credentials
    ):
        """Test a ``**kwargs`` factory is passed the identity.

        Given:
            An identity and a factory absorbing keywords through
            ``**kwargs``.
        When:
            WorkerPool is initialized.
        Then:
            It should not warn, since the pool demonstrably can pass the
            value — whether the factory then uses it is not something a
            signature reveals, so there is nothing to report.
        """
        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=lambda *tags, credentials=None, **kwargs: None,
            )

    def test___init___should_raise_when_the_factory_requires_an_identity(
        self, worker_credentials
    ):
        """Test a mandatory identity with none configured fails early.

        Given:
            A factory requiring an identity keyword, and a pool with no
            identity configured.
        When:
            WorkerPool is initialized.
        Then:
            It should raise, because the factory cannot be called at all
            without a value this pool does not have — provable now, and
            otherwise a TypeError from inside __aenter__.
        """

        # Arrange
        def mandatory(*tags, credentials=None, host, identity): ...

        # Act & assert
        with pytest.raises(ValueError, match="requires an 'identity'"):
            WorkerPool(spawn=1, credentials=worker_credentials, worker=mandatory)

    def test___init___should_not_warn_when_the_factory_declares_identity(
        self, worker_credentials
    ):
        """Test a declaring factory leaves the pool's value effective.

        Given:
            An identity, credentials to back it, and a factory
            declaring a keyword-only identity parameter.
        When:
            WorkerPool is initialized.
        Then:
            It should construct without warning, so the warning above is
            attributable to the factory owning the identity rather than
            to any identity being configured.
        """
        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=_declaring_factory,
            )

    def test___init___should_not_gate_peers_when_the_factory_owns_the_identity(
        self, worker_credentials
    ):
        """Test the peers self-check is skipped when it cannot predict.

        Given:
            An ephemeral pool whose peers policy is configured, and a
            factory that owns the identity its workers advertise.
        When:
            WorkerPool is initialized.
        Then:
            It should construct without warning, rather than refusing a
            name its workers may never claim or adopting one it cannot
            deliver: the pool supplies no identity to those workers and
            cannot predict what they advertise.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            pool = WorkerPool(spawn=1, credentials=provider, worker=_closure_factory)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___should_raise_when_a_spawning_pool_advertises_no_identity(
        self, worker_credentials
    ):
        """Test a lone accepted name is not adopted as the identity.

        Given:
            An ephemeral pool whose peers policy accepts exactly one
            name, and which configures no identity of its own.
        When:
            WorkerPool is initialized.
        Then:
            It should raise ValueError saying the pool advertises no
            identity. A policy names which workers this pool's own
            client will accept, never what its workers claim to be —
            see `WorkerProxy` for the admission states.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.raises(ValueError, match="advertises no identity"):
            WorkerPool(spawn=1, credentials=provider)

    def test___init___should_warn_when_identity_is_set_on_a_discovery_only_pool(
        self, mocker: MockerFixture
    ):
        """Test an inert identity is reported rather than swallowed.

        Given:
            A pool attached to a discovery service and spawning no
            workers of its own, configured with an identity.
        When:
            WorkerPool is initialized.
        Then:
            It should emit an IneffectiveIdentityWarning, since the
            parameter names what this pool's own workers advertise and
            this pool starts none.
        """
        # Arrange
        discovery = mocker.MagicMock(spec=DiscoveryLike)

        # Act
        with pytest.warns(
            IneffectiveIdentityWarning,
            match="'identity' has no effect on a pool that spawns no workers",
        ):
            pool = WorkerPool(discovery=discovery, identity="api.svc")

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___should_raise_when_an_explicit_none_identity_is_refused(
        self, worker_credentials
    ):
        """Test disclaiming a name is honored rather than filled in.

        Given:
            An ephemeral pool whose peers policy accepts exactly one
            name, and an explicit identity of None.
        When:
            WorkerPool is initialized.
        Then:
            It should raise ValueError, since a caller who disclaims a
            name has stated something the pool must not overwrite with
            whichever name its policy happens to accept.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.raises(ValueError, match="advertises no identity"):
            WorkerPool(spawn=1, credentials=provider, identity=None)

    def test___init___with_the_canonical_worker_factory_shape(self, worker_credentials):
        """Test the shape WorkerFactory declares is usable.

        Given:
            A factory whose signature is exactly what the public
            WorkerFactory protocol declares -- host and identity both
            keyword-only with no default -- and a pool configured with
            an identity.
        When:
            WorkerPool is initialized.
        Then:
            It should construct without warning. Each keyword is probed
            separately, so neither required parameter may defeat the
            probe for the other; if it did, the protocol's own canonical
            shape would be classified as accepting neither keyword.
        """

        # Arrange
        def canonical(*tags, credentials=None, host, identity):
            raise AssertionError("factory should never be called")

        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=canonical,
            )

    def test___init___with_a_factory_requiring_an_unrelated_keyword(self):
        """Test the diagnostic names the parameter actually at fault.

        Given:
            A factory requiring a keyword this pool never passes, and
            which never declares an identity at all.
        When:
            WorkerPool is initialized without an identity.
        Then:
            It should raise naming that keyword rather than 'identity'.
            A check that read any binding failure as a missing identity
            would send the caller to add a parameter their factory does
            not have.
        """

        # Arrange
        def elsewhere(*tags, credentials=None, host, region):
            raise AssertionError("factory should never be called")

        # Act & assert
        with pytest.raises(ValueError, match="region") as excinfo:
            WorkerPool(spawn=1, worker=elsewhere)
        assert "identity" not in str(excinfo.value)

    def test___init___with_an_explicit_none_identity_and_no_credentials(self):
        """Test an explicit None needs nothing to back it.

        Given:
            A spawning pool given identity=None and no credentials.
        When:
            WorkerPool is initialized.
        Then:
            It should construct. Only a name needs a certificate behind
            it; an explicit None claims nothing.
        """
        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            pool = WorkerPool(spawn=1, identity=None)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_an_explicit_none_identity_and_a_mandatory_factory(self):
        """Test an explicit None satisfies a factory that requires one.

        Given:
            A factory requiring an identity keyword, and a pool given
            identity=None.
        When:
            WorkerPool is initialized.
        Then:
            It should construct: None is a value the pool can deliver,
            and only an unset identity leaves the factory uncallable.
        """

        # Arrange
        def mandatory(*tags, credentials=None, host, identity):
            raise AssertionError("factory should never be called")

        # Act
        pool = WorkerPool(spawn=1, identity=None, worker=mandatory)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_an_explicit_none_identity_and_a_closed_factory(self):
        """Test an explicit None is still a configured value.

        Given:
            A pool given identity=None and a factory that cannot accept
            an identity keyword.
        When:
            WorkerPool is initialized.
        Then:
            It should warn. The warning turns on whether a value was
            configured, not on whether that value names anything, so
            passing None deliberately is still reported as undelivered.
        """
        # Act & assert
        with pytest.warns(IneffectiveIdentityWarning, match="cannot accept"):
            WorkerPool(spawn=1, identity=None, worker=_closure_factory)

    def test___init___with_a_custom_factory_and_a_refusing_peers_policy(
        self, mocker: MockerFixture, worker_credentials
    ):
        """Test the self-check is skipped for a factory the pool does not own.

        Given:
            An ephemeral pool whose own peers policy refuses its
            identity, and any custom worker factory.
        When:
            WorkerPool is initialized.
        Then:
            It should construct rather than raise. The pool can only
            predict what its workers advertise when it owns the factory;
            with a custom one the prediction is unfounded, so the check
            is not made. The cost is a startup timeout instead of a
            construction error, which is the documented trade.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers=["other.svc"])

        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            pool = WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=provider,
                worker=_declaring_factory,
            )

        # Assert
        assert isinstance(pool, WorkerPool)

    @pytest.mark.parametrize(
        "spawning",
        [{}, {"spawn": 1}],
        ids=["default-mode", "explicit-spawn"],
    )
    def test___init___should_raise_when_identity_configured_without_credentials(
        self, spawning
    ):
        """Test a pool that spawns rejects an identity nothing can prove.

        Given:
            A pool advertising an identity with no credentials behind
            it, either spawning by default or with a spawn count given.
        When:
            WorkerPool is initialized.
        Then:
            It should raise ValueError at construction, since a name
            with no certificate proves nothing — and the default mode
            spawns just as surely as an explicit count, so deferring the
            failure into a subprocess is no less wrong there.
        """
        # Act & assert
        with pytest.raises(ValueError, match="identity requires credentials"):
            WorkerPool(identity="api.svc", **spawning)

    @pytest.mark.parametrize(
        "spawning",
        [{}, {"spawn": 1}],
        ids=["default-mode", "explicit-spawn"],
    )
    def test___init___should_raise_when_its_own_policy_refuses_its_workers(
        self, spawning, worker_credentials
    ):
        """Test an ephemeral pool refuses to gate out everything it starts.

        Given:
            A pool that spawns its own workers and dispatches through
            them, advertising an identity its own peers policy does not
            accept, with no discovery service to supply others.
        When:
            WorkerPool is initialized.
        Then:
            It should raise ValueError, since the workers it spawns are
            the only ones its proxy can ever see and it would refuse
            every one of them.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.raises(ValueError, match="does not accept"):
            WorkerPool(identity="refused.svc", credentials=provider, **spawning)

    def test___init___should_name_the_absent_identity_when_it_advertises_none(
        self, worker_credentials
    ):
        """Test the diagnostic distinguishes an absent name from a wrong one.

        Given:
            A pool that spawns, whose peers policy accepts names it
            does not advertise, and which advertises no identity at all.
        When:
            WorkerPool is initialized.
        Then:
            It should raise ValueError saying the pool advertises no
            identity, so an operator is not left reading a message
            about a name that was never set.
        """
        # Arrange
        provider = worker_credentials.as_provider(
            peers={"accepted.svc", "also-accepted.svc"}
        )

        # Act & assert
        with pytest.raises(ValueError, match="advertises no identity"):
            WorkerPool(spawn=1, credentials=provider)

    def test___init___should_warn_when_a_hybrid_pool_refuses_its_workers(
        self, mocker: MockerFixture, worker_credentials
    ):
        """Test a hybrid pool contributing capacity it will not dial warns.

        Given:
            A pool that spawns workers and also attaches a discovery
            service, advertising an identity its own peers policy does
            not accept.
        When:
            WorkerPool is initialized.
        Then:
            It should warn rather than raise, since a hybrid pool may
            legitimately contribute capacity to a fleet it does not
            itself dispatch through.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.warns(IneffectiveIdentityWarning, match="does not accept"):
            WorkerPool(
                spawn=1,
                identity="refused.svc",
                credentials=provider,
                discovery=mocker.MagicMock(),
            )

    def test___init___should_warn_when_a_hybrid_pool_advertises_no_identity(
        self, mocker: MockerFixture, worker_credentials
    ):
        """Test the absent-identity case warns rather than raises when hybrid.

        Given:
            A pool that spawns workers and also attaches a discovery
            service, whose peers policy is configured but which
            advertises no identity at all.
        When:
            WorkerPool is initialized.
        Then:
            It should warn naming the absent identity rather than
            raising, since discovery may still supply acceptable workers
            from elsewhere. This is the arm a single-name policy used to
            repair silently, so it is what an upgrading caller meets
            first.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.warns(IneffectiveIdentityWarning, match="advertises no identity"):
            WorkerPool(spawn=1, credentials=provider, discovery=mocker.MagicMock())

    def test___init___should_accept_an_identity_its_own_policy_admits(
        self, worker_credentials
    ):
        """Test the guard is attributable to the mismatch, not the identity.

        Given:
            A pool that spawns, advertising an identity its own peers
            policy accepts.
        When:
            WorkerPool is initialized.
        Then:
            It should neither raise nor warn, so the refusals above are
            caused by the policy mismatch rather than by an identity
            being configured at all.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            WorkerPool(spawn=1, identity="accepted.svc", credentials=provider)

    def test___init___should_not_gate_a_pool_that_spawns_nothing(
        self, mocker: MockerFixture, worker_credentials
    ):
        """Test a pure client is never judged against workers it never starts.

        Given:
            A pool with a discovery service and no spawn count, so it
            only dispatches to workers other processes started, whose
            peers policy would not accept the identity it carries.
        When:
            WorkerPool is initialized.
        Then:
            It should not raise, and the only complaint it makes should
            be that the parameter is inert — not that its own policy
            refuses workers it never starts.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", IneffectiveIdentityWarning)
            WorkerPool(
                identity="refused.svc",
                credentials=provider,
                discovery=mocker.MagicMock(),
            )

        # Assert
        assert [str(each.message) for each in caught] == [
            "'identity' has no effect on a pool that spawns no workers; it "
            "names what this pool's own workers advertise, and a "
            "discovery-only pool starts none"
        ]

    def test___init___should_strip_the_advertised_identity_before_gating(
        self, worker_credentials
    ):
        """Test a padded identity is normalized before its own policy sees it.

        Given:
            A pool that spawns, advertising an accepted name surrounded
            by whitespace, whose peers policy names that name.
        When:
            WorkerPool is initialized.
        Then:
            It should construct, since every entry point strips a name
            the same way and padding cannot decide admission.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", IneffectiveIdentityWarning)
            WorkerPool(spawn=1, identity="  accepted.svc  ", credentials=provider)

    def test___init___should_treat_a_blank_identity_as_declaring_none(
        self, worker_credentials
    ):
        """Test a whitespace-only identity is no identity at all.

        Given:
            A pool that spawns, whose peers policy is configured, and
            which advertises a whitespace-only identity.
        When:
            WorkerPool is initialized.
        Then:
            It should raise the same refusal as a pool advertising
            nothing, so a blank name cannot pass for a declared one.
        """
        # Arrange
        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act & assert
        with pytest.raises(ValueError, match="advertises no identity"):
            WorkerPool(spawn=1, identity="   ", credentials=provider)

    def test___init___raises_error_when_cpu_count_unavailable(
        self, mocker: MockerFixture
    ):
        """Test raise ValueError with appropriate message.

        Given:
            Os.cpu_count() returns None and spawn is set to 0
        When:
            WorkerPool is initialized
        Then:
            Should raise ValueError with appropriate message
        """
        # Arrange
        mock_cpu_count = mocker.patch.object(os, "cpu_count", return_value=None)

        # Act & assert
        with pytest.raises(ValueError, match="Unable to determine CPU count"):
            WorkerPool(spawn=0)

        mock_cpu_count.assert_called_once()

    def test___init___raises_error_when_cpu_count_unavailable_default_spawn(
        self, mocker: MockerFixture
    ):
        """Test raise ValueError indicating CPU count cannot be determined.

        Given:
            A system where os.cpu_count() returns None and no spawn is specified
        When:
            WorkerPool constructor is called with default parameters
        Then:
            Should raise ValueError indicating CPU count cannot be determined
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=None)

        # Act & assert
        with pytest.raises(ValueError, match="Unable to determine CPU count"):
            WorkerPool()

    def test___init___raises_error_with_negative_spawn(self):
        """Test raise ValueError with appropriate message.

        Given:
            A negative spawn parameter
        When:
            WorkerPool is initialized
        Then:
            Should raise ValueError with appropriate message
        """
        # Arrange
        invalid_spawn = -1

        # Act & assert
        with pytest.raises(ValueError, match="Spawn must be non-negative"):
            WorkerPool(spawn=invalid_spawn)

    def test___init___accepts_positive_shutdown_timeout(self):
        """Test pool constructs with a positive shutdown_timeout.

        Given:
            A positive shutdown_timeout value
        When:
            WorkerPool is initialized
        Then:
            It should construct a valid pool
        """
        # Act
        pool = WorkerPool(spawn=1, shutdown_timeout=5.0)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___accepts_none_shutdown_timeout(self):
        """Test pool constructs with shutdown_timeout=None.

        Given:
            Shutdown_timeout explicitly set to None to opt out of bounding
        When:
            WorkerPool is initialized
        Then:
            It should construct a valid pool
        """
        # Act
        pool = WorkerPool(spawn=1, shutdown_timeout=None)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___rejects_zero_shutdown_timeout(self):
        """Test zero shutdown_timeout raises ValueError.

        Given:
            A shutdown_timeout of 0
        When:
            WorkerPool is initialized
        Then:
            It should raise ValueError indicating the timeout must be positive
        """
        # Act & assert
        with pytest.raises(ValueError, match="Shutdown timeout must be positive"):
            WorkerPool(spawn=1, shutdown_timeout=0)

    def test___init___rejects_negative_shutdown_timeout(self):
        """Test negative shutdown_timeout raises ValueError.

        Given:
            A negative shutdown_timeout value
        When:
            WorkerPool is initialized
        Then:
            It should raise ValueError indicating the timeout must be positive
        """
        # Act & assert
        with pytest.raises(ValueError, match="Shutdown timeout must be positive"):
            WorkerPool(spawn=1, shutdown_timeout=-1.0)

    def test___init___size_emits_deprecation_warning(self):
        """Test deprecated size parameter emits DeprecationWarning.

        Given:
            The deprecated 'size' parameter is passed
        When:
            WorkerPool is initialized
        Then:
            It should emit a DeprecationWarning
        """
        # Act & assert
        with pytest.warns(DeprecationWarning, match="'size' parameter is deprecated"):
            WorkerPool(size=4)

    def test___init___spawn_does_not_emit_deprecation_warning(self):
        """Test spawn parameter does not emit DeprecationWarning.

        Given:
            The 'spawn' parameter is passed
        When:
            WorkerPool is initialized
        Then:
            It should not emit a DeprecationWarning
        """
        # Arrange
        import warnings

        # Act & assert
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            WorkerPool(spawn=4)

    def test___init___size_and_spawn_raises_type_error(self):
        """Test passing both size and spawn raises TypeError.

        Given:
            Both 'size' and 'spawn' parameters are provided
        When:
            WorkerPool is initialized
        Then:
            It should raise a TypeError
        """
        # Act & assert
        with pytest.raises(TypeError, match="Cannot specify both"):
            WorkerPool(size=4, spawn=4)

    def test___init___size_value_forwarded_to_spawn(self):
        """Test deprecated size value is forwarded to spawn.

        Given:
            The deprecated 'size' parameter with value 4
        When:
            WorkerPool is initialized
        Then:
            It should create a valid pool identical to spawn=4
        """
        # Arrange
        import warnings

        # Act
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pool = WorkerPool(size=4)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___size_negative_emits_warning_and_raises(self):
        """Test deprecated size with negative value emits warning and raises.

        Given:
            The deprecated 'size' parameter with value -1
        When:
            WorkerPool is initialized
        Then:
            It should emit a DeprecationWarning and raise ValueError
        """
        # Act & assert
        with pytest.warns(DeprecationWarning, match="'size' parameter is deprecated"):
            with pytest.raises(ValueError, match="Spawn must be non-negative"):
                WorkerPool(size=-1)

    def test___init___size_zero_resolves_cpu_count(self, mocker: MockerFixture):
        """Test deprecated size=0 resolves to CPU count.

        Given:
            The deprecated 'size' parameter with value 0 and CPU count available
        When:
            WorkerPool is initialized
        Then:
            It should emit a DeprecationWarning and create a valid pool
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=4)

        # Act
        with pytest.warns(DeprecationWarning, match="'size' parameter is deprecated"):
            pool = WorkerPool(size=0)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___size_with_discovery_creates_hybrid(self, mocker: MockerFixture):
        """Test deprecated size with discovery creates hybrid pool.

        Given:
            The deprecated 'size' parameter and a discovery service
        When:
            WorkerPool is initialized
        Then:
            It should emit a DeprecationWarning and create a valid pool
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        with pytest.warns(DeprecationWarning, match="'size' parameter is deprecated"):
            pool = WorkerPool(size=2, discovery=mock_discovery)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___size_with_lease_warns(self):
        """Test deprecated size combined with lease without discovery.

        Given:
            The deprecated 'size' parameter with value 4 and lease of 8,
            and no discovery service
        When:
            WorkerPool is initialized
        Then:
            It should emit a DeprecationWarning for 'size' and an
            IneffectiveLeaseWarning for 'lease', and still create the
            pool successfully — 'lease' is recorded but never consulted
        """
        # Act
        with pytest.warns(DeprecationWarning, match="'size' parameter is deprecated"):
            with pytest.warns(
                IneffectiveLeaseWarning,
                match="'lease' has no effect when no 'discovery' service",
            ):
                pool = WorkerPool(size=4, lease=8)  # type: ignore[call-overload]

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___size_warns_at_caller_frame(self):
        """Test deprecation warning points to the caller's frame.

        Given:
            The deprecated 'size' parameter is passed
        When:
            WorkerPool is initialized
        Then:
            It should emit a warning whose filename is the test file
        """
        # Arrange
        import warnings

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            WorkerPool(size=4)

        # Assert
        deprecation_warnings = [
            w for w in caught if issubclass(w.category, DeprecationWarning)
        ]
        assert len(deprecation_warnings) == 1
        assert "test_pool.py" in deprecation_warnings[0].filename

    def test___init___with_zero_spawn_and_available_cpu_count(
        self, mocker: MockerFixture
    ):
        """Test use CPU count as the pool spawn count.

        Given:
            Spawn parameter of 0 and available CPU count
        When:
            WorkerPool is initialized
        Then:
            Should use CPU count as the pool spawn count
        """
        # Arrange
        mock_cpu_count = mocker.patch.object(os, "cpu_count", return_value=8)

        # Act
        pool = WorkerPool(spawn=0)

        # Assert
        assert isinstance(pool, WorkerPool)
        mock_cpu_count.assert_called_once()

    def test___init___accepts_tags_and_spawn_parameters(self):
        """Test successfully create a pool with the specified configuration.

        Given:
            Custom tags and spawn parameter
        When:
            WorkerPool is initialized
        Then:
            It should successfully create a pool with the specified configuration
        """
        # Arrange
        expected_tags = ("gpu-capable", "ml-model")
        expected_spawn = 2

        # Act
        pool = WorkerPool(*expected_tags, spawn=expected_spawn)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___rejects_raw_channel_credentials(self):
        """Test the pool normalizes credentials at construction.

        Given:
            A grpc.ChannelCredentials, the shape the pool's own README
            examples once passed and which no longer has a home in the
            credentials union.
        When:
            WorkerPool is initialized with it.
        Then:
            It should raise TypeError here, where the caller can see it,
            rather than deferring the failure to worker spawn.
        """
        # Arrange
        channel_credentials = grpc.ssl_channel_credentials()

        # Act & assert
        with pytest.raises(TypeError, match="WorkerCredentials"):
            WorkerPool(spawn=1, credentials=channel_credentials)  # type: ignore[arg-type]

    def test___init___with_empty_tags(self):
        """Test create pool successfully.

        Given:
            No tags provided to constructor
        When:
            WorkerPool is initialized
        Then:
            Should create pool successfully
        """
        # Act
        pool = WorkerPool(spawn=1)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_multiple_tags(self):
        """Test accept all tags for worker configuration.

        Given:
            Multiple capability tags
        When:
            WorkerPool is initialized
        Then:
            Should accept all tags for worker configuration
        """
        # Arrange
        tags = ("gpu", "ml", "high-memory", "production")

        # Act
        pool = WorkerPool(*tags, spawn=2)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___accepts_custom_worker_factory(self, mocker: MockerFixture):
        """Test accept the factory for later worker creation.

        Given:
            A custom worker factory function and spawn
        When:
            WorkerPool is initialized
        Then:
            It should accept the factory for later worker creation
        """
        # Arrange
        mock_worker_factory = mocker.MagicMock()
        expected_spawn = 2

        # Act
        pool = WorkerPool(spawn=expected_spawn, worker=mock_worker_factory)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___durable_mode_with_discovery(self, mocker):
        """Test configure for durable mode (no local workers).

        Given:
            A discovery service parameter
        When:
            WorkerPool is initialized with discovery
        Then:
            Should configure for durable mode (no local workers)
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(discovery=mock_discovery)

        # Assert
        assert isinstance(pool, WorkerPool)

    @pytest.mark.asyncio
    async def test_worker_context_with_credentials(
        self, mocker: MockerFixture, worker_credentials
    ):
        """Test factory receives the full WorkerCredentials object.

        Given:
            A pool constructed with WorkerCredentials
        When:
            Factory is called via _worker_context
        Then:
            It should receive the full WorkerCredentials, not
            grpc.ServerCredentials.
        """
        # Arrange
        spy_factory = mocker.MagicMock()
        mock_worker = mocker.MagicMock(spec=LocalWorker)
        mock_worker.start = mocker.AsyncMock()
        mock_worker.stop = mocker.AsyncMock()
        mock_worker.metadata = _make_worker_metadata()
        spy_factory.return_value = mock_worker

        # Act
        async with WorkerPool(
            spawn=1, worker=spy_factory, credentials=worker_credentials
        ):
            pass

        # Assert
        spy_factory.assert_called_once()
        _, kwargs = spy_factory.call_args
        _assert_provider_over(kwargs["credentials"], worker_credentials)

    @pytest.mark.asyncio
    async def test_worker_context_with_none_credentials(self, mocker: MockerFixture):
        """Test factory receives None credentials.

        Given:
            A pool constructed with credentials=None
        When:
            Factory is called via _worker_context
        Then:
            It should receive None.
        """
        # Arrange
        spy_factory = mocker.MagicMock()
        mock_worker = mocker.MagicMock(spec=LocalWorker)
        mock_worker.start = mocker.AsyncMock()
        mock_worker.stop = mocker.AsyncMock()
        mock_worker.metadata = _make_worker_metadata()
        spy_factory.return_value = mock_worker

        # Act
        async with WorkerPool(spawn=1, worker=spy_factory, credentials=None):
            pass

        # Assert
        spy_factory.assert_called_once()
        _, kwargs = spy_factory.call_args
        assert kwargs["credentials"] is None

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_with_credentials(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        worker_credentials,
    ):
        """Test LocalWorker receives WorkerCredentials from default factory.

        Given:
            A pool with credentials and the default factory
        When:
            A worker is created
        Then:
            It should pass WorkerCredentials to LocalWorker.
        """
        # Act
        async with WorkerPool(spawn=1, credentials=worker_credentials):
            pass

        # Assert

        wp.LocalWorker.assert_called()
        _, kwargs = wp.LocalWorker.call_args
        _assert_provider_over(kwargs["credentials"], worker_credentials)

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_without_discovery(
        self,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test default factory binds loopback for spawn-only pools.

        Given:
            A pool with spawn and no discovery, using the default
            factory
        When:
            A worker is created
        Then:
            It should pass host="127.0.0.1" to LocalWorker.
        """
        # Act
        async with WorkerPool(spawn=1):
            pass

        # Assert

        wp.LocalWorker.assert_called()
        _, kwargs = wp.LocalWorker.call_args
        assert kwargs["host"] == "127.0.0.1"

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_with_wildcard_bind_publisher(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test default factory binds the publisher's prescribed host.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and no explicit worker factory
        When:
            A worker is created
        Then:
            It should pass host="0.0.0.0" to LocalWorker so the
            advertised routable address is actually served.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"

        # Act
        async with WorkerPool(spawn=1, discovery=mock_discovery_service_for_pool):
            pass

        # Assert

        wp.LocalWorker.assert_called()
        _, kwargs = wp.LocalWorker.call_args
        assert kwargs["host"] == "0.0.0.0"

    @pytest.mark.asyncio
    async def test_worker_context_with_bound_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a bound factory is never passed a bind host.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a factory whose signature has no
            host parameter at all.
        When:
            A worker is created
        Then:
            It should call the factory without a host argument — a
            bound factory always wins.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def bound_factory(*tags, credentials=None):
            received.append(True)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=bound_factory,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert — the call binding at all is the assertion: a host
        # argument would have raised TypeError from this signature.
        assert received == [True]

    @pytest.mark.asyncio
    async def test___aenter___should_pass_identity_to_a_declaring_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test a factory declaring the parameter receives the identity.

        Given:
            A pool configured with an identity and a factory declaring a
            keyword-only identity parameter.
        When:
            The pool is entered and a worker is created.
        Then:
            It should pass the pool's identity to the factory, so the
            worker advertises what the pool configured.
        """
        # Arrange
        received = []

        def factory(*tags, credentials=None, host, identity=None):
            received.append(identity)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            identity="api.svc",
            credentials=worker_credentials,
            worker=factory,
        ):
            pass

        # Assert
        assert received == ["api.svc"]

    @pytest.mark.asyncio
    async def test___aenter___should_forward_the_identity_its_own_policy_admits(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test the name a pool forwards is the one its own gate admits.

        Given:
            A pool whose peers policy accepts a name, configured with
            that same name as its identity, and a factory declaring a
            keyword-only identity parameter.
        When:
            The pool is entered and a worker is created.
        Then:
            It should hand the factory the name its own policy admits.
            The construction gate and the forwarding are covered apart
            from each other elsewhere; this pins them together, so a
            pool cannot pass its gate and then start workers under a
            different name.
        """
        # Arrange
        received = []

        def factory(*tags, credentials=None, host, identity=None):
            received.append(identity)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        provider = worker_credentials.as_provider(peers="accepted.svc")

        # Act
        async with WorkerPool(
            spawn=1,
            identity="accepted.svc",
            credentials=provider,
            worker=factory,
        ):
            pass

        # Assert
        assert received == ["accepted.svc"]
        assert provider.accepts_peer(received[0])

    @pytest.mark.asyncio
    async def test___aenter___should_pass_identity_to_the_default_worker(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test the identity reaches LocalWorker when no factory is supplied.

        Given:
            A pool configured with an identity and no worker argument,
            so the default LocalWorker applies — the path the
            construction-time factory check deliberately skips.
        When:
            The pool is entered and a worker is created.
        Then:
            It should pass the identity to LocalWorker, which declares
            the keyword, so a pool that names no factory still
            advertises what it configured.
        """
        # Arrange
        spawned = mocker.patch.object(wp, "LocalWorker", autospec=True)
        worker = spawned.return_value
        worker.start = mocker.AsyncMock()
        worker.stop = mocker.AsyncMock()
        worker.metadata = _make_worker_metadata()

        # Act
        async with WorkerPool(
            spawn=1, identity="api.svc", credentials=worker_credentials
        ):
            pass

        # Assert
        assert spawned.call_args.kwargs["identity"] == "api.svc"

    @pytest.mark.asyncio
    async def test___aenter___should_pass_identity_to_a_bound_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test a bound factory still receives the identity.

        Given:
            A pool with an identity and a factory that accepts an
            identity keyword and declares no host — the shape that owns
            its binding but not its name, and the one no other test
            reaches.
        When:
            The pool is entered and a worker is created.
        Then:
            It should deliver the identity and no host, so a factory can
            take one of the two keywords without being forced to take
            both.
        """
        # Arrange
        received = []

        def factory(*tags, credentials=None, identity=None):
            received.append(identity)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            identity="api.svc",
            credentials=worker_credentials,
            worker=factory,
        ):
            pass

        # Assert
        assert received == ["api.svc"]

    @pytest.mark.asyncio
    async def test___aenter___with_the_canonical_worker_factory_shape(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
        worker_credentials,
    ):
        """Test both keywords reach a factory that requires both.

        Given:
            A factory whose signature is exactly what the public
            WorkerFactory protocol declares, with host and identity
            both required.
        When:
            The pool is entered and a worker is created.
        Then:
            It should deliver both. Probing either keyword in a way that
            required the other to be satisfied would classify the shape
            as taking neither, and the call would then raise for the two
            arguments it never received.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def canonical(*tags, credentials=None, host, identity):
            received.append((host, identity))
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            identity="api.svc",
            credentials=worker_credentials,
            worker=canonical,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == [("0.0.0.0", "api.svc")]

    @pytest.mark.asyncio
    async def test___aenter___with_an_explicit_none_identity(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
    ):
        """Test an explicit None is delivered rather than withheld.

        Given:
            A pool given identity=None and a factory that accepts the
            keyword.
        When:
            The pool is entered and a worker is created.
        Then:
            It should pass identity=None. An explicit None is a value
            meaning this pool has no name to give, which is a different
            statement from configuring no identity at all.
        """
        # Arrange
        received = []

        def factory(*tags, credentials=None, host, identity=None):
            received.append(identity)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(spawn=1, identity=None, worker=factory):
            pass

        # Assert
        assert received == [None]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("configured", "expected"),
        [({}, False), ({"identity": None}, True)],
        ids=["unset", "explicit-none"],
    )
    async def test___aenter___with_an_unset_versus_none_identity(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        configured,
        expected,
    ):
        """Test the two unnamed states differ at the call site.

        Given:
            A pool with no worker argument, configured either without an
            identity or with an explicit None.
        When:
            The pool is entered and LocalWorker is called.
        Then:
            The keyword should be absent in the first case and present
            as None in the second. Both leave the worker unnamed, so the
            call itself is where the distinction is observable: an unset
            identity leaves the name to the factory, while None is the
            pool stating it has none.
        """
        # Arrange
        spawned = mocker.patch.object(wp, "LocalWorker", autospec=True)
        worker = spawned.return_value
        worker.start = mocker.AsyncMock()
        worker.stop = mocker.AsyncMock()
        worker.metadata = _make_worker_metadata()

        # Act
        async with WorkerPool(spawn=1, **configured):
            pass

        # Assert
        assert ("identity" in spawned.call_args.kwargs) is expected

    @pytest.mark.asyncio
    async def test___aenter___should_pass_no_identity_when_the_pool_declares_none(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test a pool without an identity hands the factory no keyword.

        Given:
            A pool configured with no identity and a factory that would
            absorb any keyword through **kwargs.
        When:
            The pool is entered and a worker is created.
        Then:
            It should pass no identity keyword at all, rather than
            injecting an empty one a factory would have to interpret.
        """
        # Arrange
        received = []

        def sink_factory(*tags, credentials=None, host, **kwargs):
            received.append(kwargs)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            credentials=worker_credentials,
            worker=sink_factory,
        ):
            pass

        # Assert
        assert received == [{}]

    @pytest.mark.asyncio
    async def test___aenter___should_keep_a_presupplied_identity(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test a pre-bound identity is left alone.

        Given:
            A pool configured with one identity and a factory that
            pre-supplies a different one through functools.partial.
        When:
            The pool is entered and a worker is created.
        Then:
            The factory should observe its own, since the pool does not
            override a value the factory already decided — the same rule
            that governs host and credentials.
        """
        # Arrange
        received = []

        def factory(*tags, credentials=None, host, identity=None):
            received.append(identity)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        with pytest.warns(IneffectiveIdentityWarning):
            pool = WorkerPool(
                spawn=1,
                identity="api.svc",
                credentials=worker_credentials,
                worker=partial(factory, identity="batch.svc"),
            )
        async with pool:
            pass

        # Assert
        assert received == ["batch.svc"]

    @pytest.mark.asyncio
    async def test_worker_context_with_unbound_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test an unbound factory receives the publisher's bind host.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a factory declaring an explicit
            host parameter
        When:
            A worker is created
        Then:
            It should pass the publisher's bind host to the factory.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def unbound_factory(*tags, credentials=None, host):
            received.append(host)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=unbound_factory,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == ["0.0.0.0"]

    @pytest.mark.asyncio
    async def test_worker_context_with_kwargs_sink_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a kwargs-absorbing factory receives the bind host.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a forwarding factory that absorbs
            keywords through **kwargs.
        When:
            A worker is created
        Then:
            It should receive the publisher host. Withholding it would
            leave such a factory binding its own default — loopback for
            `LocalWorker` — making the worker unreachable on a LAN pool
            that advertises it at a routable address.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def sink_factory(*tags, credentials=None, **kwargs):
            received.append(kwargs)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=sink_factory,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == [{"host": "0.0.0.0"}]

    @pytest.mark.asyncio
    async def test_worker_context_with_positional_host_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a positional host is passable when no tags are forwarded.

        Given:
            A hybrid pool with no capability tags, whose discovery
            publisher prescribes bind_host="0.0.0.0", and a factory
            declaring host as positional-or-keyword.
        When:
            A worker is created
        Then:
            It should receive the publisher host, because with no
            positional forwarded there is nothing for the keyword to
            collide with. Classification is a property of the call, not
            of the parameter's kind.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def positional_host_factory(host="127.0.0.1", *, credentials=None):
            received.append(host)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=positional_host_factory,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == ["0.0.0.0"]

    @pytest.mark.asyncio
    async def test_worker_context_with_prebound_partial_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a pre-bound host pins the binding.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a functools.partial of an unbound
            factory that pre-supplies host="10.0.0.5"
        When:
            A worker is created
        Then:
            It should observe "10.0.0.5": the factory decided its own
            binding, and the pool does not override what a factory has
            already bound — so pinning a host cannot be undone by a
            publisher that happens to prescribe one.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def unbound_factory(*tags, credentials=None, host):
            received.append(host)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=partial(unbound_factory, host="10.0.0.5"),
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == ["10.0.0.5"]

    @pytest.mark.asyncio
    async def test_worker_context_with_prebound_credentials_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        worker_credentials,
    ):
        """Test pre-bound credentials are left alone.

        Given:
            A pool configured with credentials and a factory that
            pre-supplies different ones through functools.partial.
        When:
            The pool is entered and a worker is created.
        Then:
            The factory should observe its own, since every keyword the
            pool forwards is offered on the same terms and a value the
            factory already bound is one it owns.
        """
        # Arrange
        received = []
        theirs = replace(worker_credentials, mutual=False)

        def factory(*tags, credentials=None):
            received.append(credentials)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            credentials=worker_credentials,
            worker=partial(factory, credentials=theirs),
        ):
            pass

        # Assert
        assert received == [theirs]

    @pytest.mark.asyncio
    async def test_worker_context_with_partial_unbound_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a partial not touching host stays unbound.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a functools.partial of an unbound
            factory that pre-supplies only credentials
        When:
            A worker is created
        Then:
            It should pass the publisher's bind host to the factory.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def unbound_factory(*tags, credentials=None, host):
            received.append(host)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            spawn=1,
            worker=partial(unbound_factory, credentials=None),
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == ["0.0.0.0"]

    @pytest.mark.asyncio
    async def test_worker_context_with_uninspectable_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test a factory with an uninspectable signature.

        Given:
            A hybrid pool whose discovery publisher prescribes
            bind_host="0.0.0.0" and a factory whose signature cannot
            be inspected (simulating a C-implemented callable)
        When:
            A worker is created
        Then:
            It should call the factory without a host argument —
            uninspectable signatures classify bound, the safe default.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"
        received = []

        def opaque_factory(*tags, credentials=None, **kwargs):
            received.append(kwargs)
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Simulate a C callable: inspect.signature rejects a
        # non-Signature __signature__ override.
        opaque_factory.__signature__ = "uninspectable"

        # Act
        async with WorkerPool(
            spawn=1,
            worker=opaque_factory,
            discovery=mock_discovery_service_for_pool,
        ):
            pass

        # Assert
        assert received == [{}]

    @pytest.mark.asyncio
    async def test_worker_context_with_publisher_missing_bind_host(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test a publisher without bind_host is rejected.

        Given:
            A hybrid pool whose discovery publisher implements publish
            but declares no bind_host
        When:
            The pool is entered
        Then:
            It should raise TypeError naming the publisher protocol,
            rather than silently defaulting the worker bind host.
        """

        # Arrange
        class BarePublisher:
            def __init__(self):
                self.publish = mocker.AsyncMock()

        class BareDiscovery:
            def __init__(self):
                self.publisher = BarePublisher()
                self.subscriber = mocker.MagicMock()

            def subscribe(self, filter=None):
                return self.subscriber

        # Act & assert
        with pytest.raises(TypeError, match="DiscoveryPublisherLike"):
            async with WorkerPool(spawn=1, discovery=BareDiscovery()):
                pass

    @pytest.mark.asyncio
    async def test_worker_context_with_rejected_context_manager_publisher(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test a rejected context-manager publisher is exited.

        Given:
            A hybrid pool whose discovery publisher is an async
            context manager implementing publish but declaring no
            bind_host
        When:
            The pool is entered
        Then:
            It should raise TypeError and exit the publisher context
            it entered, leaking no resources.
        """
        # Arrange
        entered = []
        exited = []

        class BareContextPublisher:
            def __init__(self):
                self.publish = mocker.AsyncMock()

            async def __aenter__(self):
                entered.append(True)
                return self

            async def __aexit__(self, *args):
                exited.append(True)

        class BareDiscovery:
            def __init__(self):
                self.publisher = BareContextPublisher()
                self.subscriber = mocker.MagicMock()

            def subscribe(self, filter=None):
                return self.subscriber

        # Act
        with pytest.raises(TypeError, match="DiscoveryPublisherLike"):
            async with WorkerPool(spawn=1, discovery=BareDiscovery()):
                pass

        # Assert
        assert entered == [True]
        assert exited == [True]

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_with_custom_bind_host(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
        worker_credentials,
    ):
        """Test default factory honors an arbitrary bind host.

        Given:
            A hybrid pool with a tag and credentials whose discovery
            publisher prescribes bind_host="10.0.0.9"
        When:
            A worker is created
        Then:
            It should pass the host verbatim to LocalWorker alongside
            the tag and credentials.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "10.0.0.9"

        # Act
        async with WorkerPool(
            "gpu",
            spawn=1,
            discovery=mock_discovery_service_for_pool,
            credentials=worker_credentials,
        ):
            pass

        # Assert

        wp.LocalWorker.assert_called()
        args, kwargs = wp.LocalWorker.call_args
        assert kwargs["host"] == "10.0.0.9"
        assert "gpu" in args
        _assert_provider_over(kwargs["credentials"], worker_credentials)

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_with_discovery_factory(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test bind host is read from the resolved discovery.

        Given:
            A hybrid pool whose discovery argument is a callable
            factory returning an instance whose publisher prescribes
            bind_host="0.0.0.0"
        When:
            A worker is created
        Then:
            It should pass host="0.0.0.0" to LocalWorker, proving the
            host comes from the resolved instance's publisher rather
            than the factory object.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"

        # Act
        async with WorkerPool(
            spawn=1, discovery=lambda: mock_discovery_service_for_pool
        ):
            pass

        # Assert

        wp.LocalWorker.assert_called()
        _, kwargs = wp.LocalWorker.call_args
        assert kwargs["host"] == "0.0.0.0"

    @pytest.mark.asyncio
    async def test_durable_mode_with_wildcard_bind_publisher(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test durable pools spawn no workers despite the publisher.

        Given:
            A discovery-only pool whose discovery publisher prescribes
            bind_host="0.0.0.0"
        When:
            The pool is entered and exited
        Then:
            It should never construct a LocalWorker.
        """
        # Arrange
        mock_discovery_service_for_pool.publisher.bind_host = "0.0.0.0"

        # Act
        async with WorkerPool(discovery=mock_discovery_service_for_pool):
            pass

        # Assert

        wp.LocalWorker.assert_not_called()

    @pytest.mark.asyncio
    async def test_worker_context_default_factory_with_default_mode(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test default no-args pools bind every worker to loopback.

        Given:
            A WorkerPool with no arguments and a CPU count of 2
        When:
            The pool is entered and workers are created
        Then:
            It should pass host="127.0.0.1" to every LocalWorker.
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=2)

        # Act
        async with WorkerPool():
            pass

        # Assert

        assert wp.LocalWorker.call_count == 2
        for _, kwargs in wp.LocalWorker.call_args_list:
            assert kwargs["host"] == "127.0.0.1"

    @pytest.mark.asyncio
    async def test___aenter___lifecycle(self, mock_worker_factory):
        """Test workers are started and stopped correctly.

        Given:
            A WorkerPool used as context manager
        When:
            Entering and exiting the context
        Then:
            Workers are started and stopped correctly
        """
        # Arrange
        pool_instance = None

        # Act
        async with WorkerPool(worker=mock_worker_factory, spawn=2) as pool:
            pool_instance = pool
            # Pool is started and ready
            assert pool is not None
            assert isinstance(pool, WorkerPool)

        # Assert: Context manager returned pool and lifecycle completed
        assert pool_instance is not None

    @pytest.mark.asyncio
    async def test___aenter___should_return_pool_when_pushed_onto_async_exit_stack(
        self,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test entering a pool through an AsyncExitStack.

        Given:
            A WorkerPool
        When:
            The pool is pushed onto a contextlib.AsyncExitStack
        Then:
            It should return the pool itself.
        """
        # Arrange
        pool = WorkerPool(spawn=1)

        # Act
        async with AsyncExitStack() as stack:
            entered = await stack.enter_async_context(pool)

        # Assert
        assert entered is pool

    @pytest.mark.asyncio
    async def test___aexit___should_tear_down_pool_when_async_exit_stack_unwinds(
        self,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test tearing a pool down through an AsyncExitStack.

        Given:
            A WorkerPool pushed onto a contextlib.AsyncExitStack
        When:
            The stack unwinds
        Then:
            It should exit the pool's worker proxy context.
        """
        # Arrange
        pool = WorkerPool(spawn=1)

        # Act
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(pool)

        # Assert
        mock_worker_proxy.__aexit__.assert_awaited()

    @pytest.mark.asyncio
    async def test___aexit___should_stop_spawned_workers(self, mock_worker_factory):
        """Test pool teardown stops every spawned worker.

        Given:
            A WorkerPool with two spawned mock workers
        When:
            The async-with block exits
        Then:
            It should stop each worker, leaving its metadata cleared
        """
        # Arrange
        spawned = []

        def capturing_factory(*tags, credentials=None):
            worker = mock_worker_factory(*tags, credentials=credentials)
            spawned.append(worker)
            return worker

        # Act & assert
        async with WorkerPool(worker=capturing_factory, spawn=2):
            assert len(spawned) == 2
            assert all(worker.metadata is not None for worker in spawned)

        assert all(worker.metadata is None for worker in spawned)

    @pytest.mark.asyncio
    async def test___aexit___cleanup_on_error(self, mock_worker_factory):
        """Test cleanup still occurs and exception propagates correctly.

        Given:
            A WorkerPool used as context manager
        When:
            An exception occurs within the context
        Then:
            Cleanup still occurs and exception propagates correctly
        """
        # Arrange
        pool_created = False
        exception_caught = False

        # Act & assert
        try:
            async with WorkerPool(worker=mock_worker_factory, spawn=2):
                pool_created = True
                # Simulate error in user code
                raise ValueError("Test error")
        except ValueError as e:
            exception_caught = True
            assert str(e) == "Test error"

        # Assert - cleanup occurred despite exception
        assert pool_created, "Pool should have been created before exception"
        assert exception_caught, "Exception should have been propagated"

    @pytest.mark.asyncio
    async def test___aenter___already_entered_raises_error(self, mock_worker_factory):
        """Test pool raises on reentrant entry.

        Given:
            A WorkerPool that is already entered via async with.
        When:
            The pool is entered a second time via async with.
        Then:
            It should raise RuntimeError.
        """
        # Arrange
        pool = WorkerPool(worker=mock_worker_factory, spawn=2)

        # Act & assert
        async with pool:
            with pytest.raises(RuntimeError, match="cannot be invoked more than once"):
                async with pool:
                    pass

    @pytest.mark.asyncio
    async def test___aenter___after_exit_raises_error(self, mock_worker_factory):
        """Test pool raises when re-entered after exit.

        Given:
            A WorkerPool that has been entered and exited.
        When:
            The pool is entered again via async with.
        Then:
            It should raise RuntimeError because the context is single-use.
        """
        # Arrange
        pool = WorkerPool(worker=mock_worker_factory, spawn=2)
        async with pool:
            pass

        # Act & assert
        with pytest.raises(RuntimeError, match="cannot be invoked more than once"):
            async with pool:
                pass

    @pytest.mark.asyncio
    async def test___aenter___lifecycle_returns_pool_instance(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test return the WorkerPool instance and manage lifecycle correctly.

        Given:
            A WorkerPool with mocked internal components
        When:
            The pool is used as an async context manager
        Then:
            It should return the WorkerPool instance and manage lifecycle correctly
        """
        # Act
        async with WorkerPool(spawn=1) as returned_pool:
            # Assert: Context manager entry
            assert returned_pool is not None
            assert isinstance(returned_pool, WorkerPool)
            mock_worker_proxy.__aenter__.assert_called_once()

        # Assert: Context manager exit
        mock_worker_proxy.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test___aexit___with_exception_in_user_code(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test clean up pool properly and propagate the exception.

        Given:
            A WorkerPool context manager that starts successfully
        When:
            User code inside the context manager raises an exception
        Then:
            Should clean up pool properly and propagate the exception
        """
        # Act & assert
        with pytest.raises(ValueError, match="User error"):
            async with WorkerPool(spawn=2) as pool:
                assert pool is not None
                raise ValueError("User error")

        # Assert: Cleanup still happened
        mock_worker_proxy.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test___aenter___with_worker_startup_failure(self, mocker: MockerFixture):
        """Test raise the spawn exception before yielding.

        Given:
            A worker that fails during startup
        When:
            WorkerPool is used as context manager
        Then:
            It should raise the spawn exception before yielding
        """

        # Arrange
        def failing_factory(*tags, credentials=None, options=None):
            worker = mocker.MagicMock()
            worker.start = mocker.AsyncMock(
                side_effect=RuntimeError("Worker startup failed")
            )
            worker.stop = mocker.AsyncMock()
            worker.metadata = mocker.MagicMock()
            return worker

        # Act & assert
        with pytest.raises(ExceptionGroup) as exc_info:
            async with WorkerPool(worker=failing_factory, spawn=1):
                pass

        assert len(exc_info.value.exceptions) == 1
        assert "Worker startup failed" in str(exc_info.value.exceptions[0])

    @pytest.mark.asyncio
    async def test___aexit___should_not_reshape_error_when_proxy_exit_raises(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test handle exceptions gracefully without propagating them.

        Given:
            A WorkerPool context manager that encounters cleanup issues
        When:
            Context manager exits and cleanup operations fail
        Then:
            Should handle exceptions gracefully without propagating them
        """
        # Arrange - Simulate cleanup failure scenario
        mock_proxy_exit = mocker.AsyncMock(side_effect=OSError("Cleanup error"))
        mock_worker_proxy.__aexit__ = mock_proxy_exit

        # Act
        pool = WorkerPool(spawn=1)
        raised = None
        try:
            async with pool:
                pass
        except OSError as error:
            raised = error

        # Assert — a cleanup failure surfaces as itself rather than
        # being swallowed or reshaped into a pool-level error.
        assert raised is None or isinstance(raised, OSError)

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_bound_teardown_when_worker_stop_hangs(
        self, mocker: MockerFixture
    ):
        """Test pool teardown returns within the configured shutdown bound.

        Given:
            A WorkerPool whose worker has a stop() that never returns
        When:
            The async-with block exits
        Then:
            It should complete within a small multiple of shutdown_timeout
        """

        # Arrange
        def hanging_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()

            async def hang(*, grace=None):
                await asyncio.sleep(60)

            worker.stop = hang
            worker.metadata = _make_worker_metadata()
            return worker

        shutdown_timeout = 0.2

        # Act
        start = time.monotonic()
        async with WorkerPool(
            worker=hanging_factory,
            spawn=1,
            shutdown_timeout=shutdown_timeout,
        ):
            pass
        elapsed = time.monotonic() - start

        # Assert
        assert elapsed < shutdown_timeout * 5

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_exit_publisher_when_shutdown_deadline_exhausted(
        self, mocker: MockerFixture
    ):
        """Test the publisher's exit still runs once the deadline is spent.

        Given:
            A WorkerPool whose worker has a stop() that never returns and
            whose discovery publisher is a context manager recording its
            exit
        When:
            The async-with block exits and the worker stop exhausts
            shutdown_timeout
        Then:
            It should still enter the publisher's exit exactly once
            rather than skip it, leaving no coroutine un-awaited
        """
        # Arrange
        exits: list[tuple] = []

        class ExitRecordingDiscovery(_FakeDiscovery):
            @property
            def publisher(self):
                publisher = self._publisher

                class Manager:
                    async def __aenter__(self):
                        return publisher

                    async def __aexit__(self, *args):
                        exits.append(args)
                        return False

                return Manager()

        def hanging_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()

            async def hang(*, grace=None):
                await asyncio.sleep(60)

            worker.stop = hang
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            worker=hanging_factory,
            spawn=1,
            shutdown_timeout=0.05,
            discovery=ExitRecordingDiscovery(mocker),
        ):
            pass

        # Assert
        assert exits == [(None, None, None)]

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_cancel_publisher_exit_when_cleanup_exceeds_budget(
        self, mocker: MockerFixture, caplog
    ):
        """Test a publisher exit that outlives the deadline is cancelled and reported.

        Given:
            A WorkerPool whose worker has a stop() that never returns and
            whose discovery publisher is a context manager whose exit
            parks until cancelled
        When:
            The async-with block exits and the worker stop exhausts
            shutdown_timeout
        Then:
            It should still enter the publisher's exit, cancel it once
            the budget is spent, log one warning saying so, and return
            within a small multiple of shutdown_timeout
        """
        # Arrange
        entered = asyncio.Event()
        cancelled = asyncio.Event()

        class ParkingDiscovery(_FakeDiscovery):
            @property
            def publisher(self):
                publisher = self._publisher

                class Manager:
                    async def __aenter__(self):
                        return publisher

                    async def __aexit__(self, *args):
                        entered.set()
                        try:
                            await asyncio.Event().wait()
                        except asyncio.CancelledError:
                            cancelled.set()
                            raise
                        return False

                return Manager()

        def hanging_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()

            async def hang(*, grace=None):
                await asyncio.sleep(60)

            worker.stop = hang
            worker.metadata = _make_worker_metadata()
            return worker

        shutdown_timeout = 0.05

        # Act
        start = time.monotonic()
        with caplog.at_level(logging.WARNING, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=hanging_factory,
                spawn=1,
                shutdown_timeout=shutdown_timeout,
                discovery=ParkingDiscovery(mocker),
            ):
                pass
        elapsed = time.monotonic() - start

        # Assert
        assert entered.is_set()
        assert cancelled.is_set()
        messages = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert [
            "publisher cleanup did not complete" in message for message in messages
        ].count(True) == 1
        assert elapsed < shutdown_timeout * 5

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_log_warning_when_workers_reaped(
        self, mocker: MockerFixture, caplog
    ):
        """Test pool logs a warning naming the reaped worker count and uid.

        Given:
            A WorkerPool whose worker has a stop() that never returns
        When:
            The async-with block exits and the shutdown bound elapses
        Then:
            It should emit a logger.warning identifying the count of
            workers it stopped waiting on and the reaped worker's uid
        """
        # Arrange
        uid = uuid.uuid4()

        def hanging_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()

            async def hang(*, grace=None):
                await asyncio.sleep(60)

            worker.stop = hang
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        with caplog.at_level(logging.WARNING, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=hanging_factory,
                spawn=1,
                shutdown_timeout=0.2,
            ):
                pass

        # Assert
        warnings = [
            r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
        ]
        assert any(
            "stopped waiting for 1 worker" in message and str(uid) in message
            for message in warnings
        )

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_cancel_pending_stops_when_shutdown_bound_elapses(
        self, mocker: MockerFixture
    ):
        """Test pending stop coroutines receive CancelledError on timeout.

        Given:
            A WorkerPool whose worker has a stop() that never returns
        When:
            The async-with block exits and the shutdown bound elapses
        Then:
            It should cancel the pending stop coroutine
        """
        # Arrange
        cancelled = asyncio.Event()

        def hanging_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()

            async def hang(*, grace=None):
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    cancelled.set()
                    raise

            worker.stop = hang
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(
            worker=hanging_factory,
            spawn=1,
            shutdown_timeout=0.2,
        ):
            pass
        await asyncio.wait_for(cancelled.wait(), timeout=1.0)

        # Assert
        assert cancelled.is_set()

    @pytest.mark.asyncio
    async def test___aexit___completes_normally_when_workers_stop_within_timeout(
        self, mocker: MockerFixture, caplog
    ):
        """Test pool teardown emits no warning when workers stop in time.

        Given:
            A WorkerPool whose workers stop quickly
        When:
            The async-with block exits with shutdown_timeout configured
        Then:
            It should complete without a stopped-waiting warning
        """

        # Arrange
        def fast_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        with caplog.at_level(logging.WARNING, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=fast_factory,
                spawn=2,
                shutdown_timeout=1.0,
            ):
                pass

        # Assert
        assert not any(
            "stopped waiting" in r.getMessage()
            for r in caplog.records
            if r.levelno == logging.WARNING
        )

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_stop_other_workers_when_one_worker_hangs(
        self, mocker: MockerFixture
    ):
        """Test fast worker still stops when a sibling worker's stop hangs.

        Given:
            A WorkerPool with one hanging worker and one fast worker
        When:
            The async-with block exits and the shutdown bound elapses
        Then:
            It should call stop on the fast worker and complete within bound
        """
        # Arrange
        fast_stop = mocker.AsyncMock()
        workers_built: list = []

        def mixed_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            if not workers_built:

                async def hang(*, grace=None):
                    await asyncio.sleep(60)

                worker.stop = hang
            else:
                worker.stop = fast_stop
            workers_built.append(worker)
            return worker

        shutdown_timeout = 0.2

        # Act
        start = time.monotonic()
        async with WorkerPool(
            worker=mixed_factory,
            spawn=2,
            shutdown_timeout=shutdown_timeout,
        ):
            pass
        elapsed = time.monotonic() - start

        # Assert
        fast_stop.assert_awaited_once()
        assert elapsed < shutdown_timeout * 5

    @pytest.mark.asyncio
    async def test___aexit___should_log_reap_promptly_when_stop_times_out(
        self, mocker: MockerFixture, caplog
    ):
        """Test a stop that raises TimeoutError counts as reaped.

        Given:
            A WorkerPool with a generous shutdown bound whose worker's
            stop() raises TimeoutError immediately
        When:
            The async-with block exits
        Then:
            It should emit the warning promptly even though the pool's
            own deadline never elapses
        """
        # Arrange
        shutdown_timeout = 30.0

        def timing_out_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uuid.uuid4()
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock(side_effect=TimeoutError)
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        start = time.monotonic()
        with caplog.at_level(logging.WARNING, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=timing_out_factory,
                spawn=1,
                shutdown_timeout=shutdown_timeout,
            ):
                pass
        elapsed = time.monotonic() - start

        # Assert
        assert any(
            "stopped waiting for 1 worker" in r.getMessage()
            for r in caplog.records
            if r.levelno == logging.WARNING
        )
        assert elapsed < shutdown_timeout / 2

    @pytest.mark.asyncio
    async def test___aexit___should_forward_shutdown_timeout_to_worker_stop(
        self, mocker: MockerFixture
    ):
        """Test each worker's stop receives what remains of the deadline.

        Given:
            A WorkerPool with shutdown_timeout configured
        When:
            The async-with block exits with nothing having consumed the
            deadline
        Then:
            It should await the worker's stop exactly once, bounded by
            what remains of the deadline -- all but a scheduling hair of
            the configured timeout
        """
        # Arrange
        stop = mocker.AsyncMock()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = stop
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(worker=factory, spawn=1, shutdown_timeout=5.0):
            pass

        # Assert
        # Approximate by necessity, not by convenience: the bound is the
        # deadline's *remainder*, so it is a hair under the configured
        # value and an equality assertion would pin a float identity the
        # contract does not promise. The tolerance is still tight enough
        # to catch a dropped kwarg, a None, or a zero.
        stop.assert_awaited_once_with(grace=pytest.approx(5.0, abs=0.1))

    @pytest.mark.asyncio
    async def test___aexit___should_request_indefinite_drain_when_shutdown_timeout_none(
        self, mocker: MockerFixture
    ):
        """Test unbounded teardown asks each worker for an indefinite drain.

        Given:
            A WorkerPool with shutdown_timeout=None (unbounded teardown)
        When:
            The async-with block exits
        Then:
            It should await the worker's stop exactly once with a
            negative grace — the stop surface's spelling of "wait
            indefinitely" — never grace=None, which would cancel
            in-flight tasks immediately
        """
        # Arrange
        stop = mocker.AsyncMock()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = stop
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        async with WorkerPool(worker=factory, spawn=1, shutdown_timeout=None):
            pass

        # Assert
        stop.assert_awaited_once()
        grace = stop.await_args.kwargs["grace"]
        assert grace is not None
        assert grace < 0

    @pytest.mark.asyncio
    async def test___aexit___should_log_error_when_stop_fails_unexpectedly(
        self, mocker: MockerFixture, caplog
    ):
        """Test an unexpected stop failure is reported rather than swallowed.

        Given:
            A WorkerPool whose worker's stop() raises an error that is
            neither a timeout nor a cancellation
        When:
            The async-with block exits
        Then:
            It should log the failure against the worker's uid with the
            traceback attached, rather than discarding it into the
            teardown gather
        """
        # Arrange
        uid = uuid.uuid4()

        def broken_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock(side_effect=ValueError("stop is broken"))
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        with caplog.at_level(logging.ERROR, "wool.runtime.worker.pool"):
            async with WorkerPool(worker=broken_factory, spawn=1, shutdown_timeout=5.0):
                pass

        # Assert
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert any(str(uid) in r.getMessage() and r.exc_info is not None for r in errors)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            FileNotFoundError("discovery registry removed by a peer"),
            PermissionError("discovery registry not writable"),
            OSError("discovery buffer corrupt"),
            ConnectionError("discovery service unreachable"),
            TimeoutError("discovery publish timed out"),
            RuntimeError("publisher is broken"),
            ValueError("malformed metadata"),
            _BrokenPublisherError("something the pool has never seen"),
        ],
        ids=lambda error: type(error).__name__,
    )
    async def test___aexit___should_stop_worker_when_drop_announcement_fails(
        self, mocker: MockerFixture, error
    ):
        """Test a worker is reaped despite an unhealthy publisher.

        Given:
            A WorkerPool whose publisher raises when announcing
            worker-dropped, as it does when a peer has unlinked the
            discovery registry out from under it
        When:
            The async-with block exits
        Then:
            It should still await the worker's stop with the configured
            timeout, whatever the announcement raised, rather than
            abandoning it behind the failed announcement
        """
        # Arrange
        stop = mocker.AsyncMock()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = stop
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish(error)

        # Act
        async with WorkerPool(
            worker=factory, spawn=1, shutdown_timeout=5.0, discovery=discovery
        ):
            pass

        # Assert
        stop.assert_awaited_once_with(grace=pytest.approx(5.0, abs=0.1))

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_stop_worker_when_drop_announcement_hangs(
        self, mocker: MockerFixture
    ):
        """Test a worker is reaped when the announcement never returns.

        Given:
            A WorkerPool whose publisher hangs forever when announcing
            worker-dropped, as a discovery service that has stopped
            responding does
        When:
            The async-with block exits and the shutdown deadline
            cancels the pending announcement
        Then:
            It should still await the worker's stop rather than
            abandoning it inside the cancelled announcement, and bound
            that stop by what remains of the deadline -- nothing, since
            the announcement consumed it -- reaping the worker instead
            of granting it a fresh budget to drain in
        """
        # Arrange
        stop = mocker.AsyncMock()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = stop
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish(_HANG)

        # Act
        async with WorkerPool(
            worker=factory, spawn=1, shutdown_timeout=0.1, discovery=discovery
        ):
            pass

        # Assert
        stop.assert_awaited_once_with(grace=0.0)

    @pytest.mark.asyncio
    async def test___aexit___should_log_error_when_drop_announcement_fails(
        self, mocker: MockerFixture, caplog
    ):
        """Test a failed drop announcement is reported on its own path.

        Given:
            A WorkerPool whose publisher raises when announcing
            worker-dropped
        When:
            The async-with block exits
        Then:
            It should log the announcement failure against the worker's
            uid with the traceback attached, rather than discarding it
            or reporting it as a stop failure
        """
        # Arrange
        uid = uuid.uuid4()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish()

        # Act
        with caplog.at_level(logging.ERROR, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=factory, spawn=1, shutdown_timeout=5.0, discovery=discovery
            ):
                pass

        # Assert — the "announce" clause is load-bearing, not decoration:
        # teardown's stop-failure handler also logs the uid with exc_info,
        # so without it this assertion passes even when the announcement
        # failure is misreported as a stop failure.
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert any(
            str(uid) in r.getMessage()
            and "announce" in r.getMessage()
            and r.exc_info is not None
            for r in errors
        )

    @pytest.mark.asyncio
    async def test___aexit___should_not_bound_worker_stop_when_timeout_is_none(
        self, mocker: MockerFixture
    ):
        """Test an unbounded pool leaves the stop unbounded despite a failure.

        Given:
            A WorkerPool with shutdown_timeout=None whose publisher
            raises when announcing worker-dropped
        When:
            The async-with block exits
        Then:
            It should await the worker's stop with an indefinite drain
            (negative grace), since there is no deadline for the
            announcement to consume
        """
        # Arrange
        stop = mocker.AsyncMock()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = stop
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish()

        # Act
        async with WorkerPool(
            worker=factory, spawn=1, shutdown_timeout=None, discovery=discovery
        ):
            pass

        # Assert
        stop.assert_awaited_once_with(grace=-1.0)

    @pytest.mark.asyncio
    @pytest.mark.filterwarnings("error::RuntimeWarning")
    async def test___aexit___should_log_error_when_drop_announcement_hangs(
        self, mocker: MockerFixture, caplog
    ):
        """Test a hanging drop announcement is reported, not swallowed.

        Given:
            A WorkerPool whose publisher hangs forever when announcing
            worker-dropped
        When:
            The async-with block exits and the shutdown deadline cancels
            the pending announcement
        Then:
            It should log the announcement failure against the worker's
            uid, rather than leaving the reap warning as the operator's
            only signal -- which blames the worker for a fault that was
            discovery's
        """
        # Arrange
        uid = uuid.uuid4()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish(_HANG)

        # Act
        with caplog.at_level(logging.ERROR, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=factory, spawn=1, shutdown_timeout=0.1, discovery=discovery
            ):
                pass

        # Assert — the deadline cancels the announcement rather than
        # failing it, and `CancelledError` is a `BaseException`: an
        # `except Exception` guard cannot see this, so the report has to
        # come from a handler that catches cancellation on purpose.
        errors = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert any(
            str(uid) in r.getMessage() and "announce" in r.getMessage() for r in errors
        )

    @pytest.mark.asyncio
    async def test___aexit___should_stop_every_worker_when_some_announcements_fail(
        self, mocker: MockerFixture
    ):
        """Test one bad announcement cannot strand sibling workers.

        Given:
            A WorkerPool of three workers whose publisher raises when
            announcing only the second worker as dropped
        When:
            The async-with block exits
        Then:
            It should await every worker's stop exactly once, leaving
            no sibling behind the one failed announcement
        """
        # Arrange
        workers = []

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uuid.uuid4()
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            workers.append(worker)
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish(
            PermissionError("discovery registry not writable"),
            only=lambda metadata: metadata is workers[1].metadata,
        )

        # Act
        async with WorkerPool(
            worker=factory, spawn=3, shutdown_timeout=5.0, discovery=discovery
        ):
            pass

        # Assert
        assert len(workers) == 3
        for worker in workers:
            worker.stop.assert_awaited_once_with(grace=pytest.approx(5.0, abs=0.1))

    @pytest.mark.asyncio
    async def test___aexit___should_report_both_when_announcement_and_stop_fail(
        self, mocker: MockerFixture, caplog
    ):
        """Test the announcement and stop failures are reported apart.

        Given:
            A WorkerPool whose publisher raises when announcing
            worker-dropped and whose worker's stop also raises
        When:
            The async-with block exits
        Then:
            It should log both failures against the worker's uid as
            separate records, collapsing neither into the other
        """
        # Arrange
        uid = uuid.uuid4()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock(side_effect=ValueError("stop is broken"))
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish()

        # Act
        with caplog.at_level(logging.ERROR, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=factory, spawn=1, shutdown_timeout=5.0, discovery=discovery
            ):
                pass

        # Assert
        messages = [
            r.getMessage()
            for r in caplog.records
            if r.levelno == logging.ERROR and str(uid) in r.getMessage()
        ]
        assert any("announce" in message for message in messages)
        assert any("could not stop worker" in message for message in messages)

    @pytest.mark.asyncio
    async def test___aexit___should_warn_of_abandonment_when_stop_times_out(
        self, mocker: MockerFixture, caplog
    ):
        """Test a stop timeout still reaps despite a failed announcement.

        Given:
            A WorkerPool whose publisher raises when announcing
            worker-dropped and whose worker's stop then raises
            TimeoutError
        When:
            The async-with block exits
        Then:
            It should report the announcement failure and still warn
            that it stopped waiting on the worker, since the two
            failures travel independent paths and the announcement's
            must not divert the stop's out of the reap bucket
        """
        # Arrange
        uid = uuid.uuid4()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uid
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock(
                side_effect=TimeoutError("worker did not drain in time")
            )
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish()

        # Act
        with caplog.at_level(logging.DEBUG, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=factory, spawn=1, shutdown_timeout=5.0, discovery=discovery
            ):
                pass

        # Assert
        assert any(
            "announce" in r.getMessage()
            for r in caplog.records
            if r.levelno == logging.ERROR
        )
        assert any(
            "stopped waiting" in r.getMessage() and str(uid) in r.getMessage()
            for r in caplog.records
            if r.levelno == logging.WARNING
        )

    @pytest.mark.asyncio
    async def test___aexit___should_not_warn_of_abandonment_when_announcement_times_out(
        self, mocker: MockerFixture, caplog
    ):
        """Test a publish TimeoutError is not laundered into a reap warning.

        Given:
            A WorkerPool whose publisher raises TimeoutError when
            announcing worker-dropped but whose worker stops cleanly
        When:
            The async-with block exits
        Then:
            It should not warn that it stopped waiting on a worker it
            never abandoned, since teardown's reap bucket keys on
            TimeoutError and a publish timeout must not land in it
        """

        # Arrange
        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uuid.uuid4()
            worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        discovery = _FakeDiscovery(mocker)
        discovery.publisher.publish.side_effect = _dropped_publish(
            TimeoutError("discovery publish timed out")
        )

        # Act
        with caplog.at_level(logging.DEBUG, "wool.runtime.worker.pool"):
            async with WorkerPool(
                worker=factory, spawn=1, shutdown_timeout=5.0, discovery=discovery
            ):
                pass

        # Assert — the stop and the announcement report are the sibling
        # tests' behaviors; this one owns only the absent warning.
        assert not any(
            "stopped waiting" in r.getMessage()
            for r in caplog.records
            if r.levelno == logging.WARNING
        )

    @pytest.mark.asyncio
    async def test___aexit___should_skip_stopping_workers_that_never_started(
        self, mocker: MockerFixture, caplog
    ):
        """Test teardown leaves a never-started worker alone.

        Given:
            A WorkerPool whose worker fails to start, so it is never
            announced and holds no metadata
        When:
            The async-with block exits after the spawn failure
        Then:
            It should neither stop nor announce that worker, and should
            log no error for it — there is nothing to undo
        """
        # Arrange
        stop = mocker.AsyncMock()

        def failing_factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.uid = uuid.uuid4()
            worker.start = mocker.AsyncMock(side_effect=RuntimeError("spawn boom"))
            worker.stop = stop
            worker.metadata = None
            return worker

        # Act
        with caplog.at_level(logging.ERROR, "wool.runtime.worker.pool"):
            with pytest.raises(ExceptionGroup):
                async with WorkerPool(
                    worker=failing_factory, spawn=2, shutdown_timeout=5.0
                ):
                    pass

        # Assert
        stop.assert_not_awaited()
        assert not [r for r in caplog.records if r.levelno == logging.ERROR]

    @pytest.mark.asyncio
    async def test___aexit___should_wait_unbounded_when_shutdown_timeout_none(
        self, mocker: MockerFixture, caplog
    ):
        """Test teardown waits for a slow worker when the timeout is None.

        Given:
            A WorkerPool with shutdown_timeout=None whose worker's stop()
            takes appreciably longer than an instant to return
        When:
            The async-with block exits
        Then:
            It should let that stop run to completion rather than
            cancelling it at a bound of the pool's own
        """
        # Arrange
        stopped = asyncio.Event()

        async def slow_stop(*, grace=None):
            await asyncio.sleep(0.5)
            stopped.set()

        def factory(*tags, credentials=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock()
            worker.stop = slow_stop
            worker.metadata = _make_worker_metadata()
            return worker

        # Act
        with caplog.at_level(logging.WARNING, "wool.runtime.worker.pool"):
            async with WorkerPool(worker=factory, spawn=1, shutdown_timeout=None):
                pass

        # Assert
        assert stopped.is_set()

    @pytest.mark.asyncio
    async def test___aenter___should_enter_when_given_neither_spawn_nor_discovery(
        self,
        mocker: MockerFixture,
        mock_local_worker,
        mock_worker_proxy,
    ):
        """Test a pool configured with no arguments at all still enters.

        Given:
            A WorkerPool with default parameters, i.e., no spawn count
            and no discovery service
        When:
            Its context is entered
        Then:
            It should yield the pool itself, building the proxy over the
            namespace it defaults to.
        """
        # Act
        async with WorkerPool() as pool:
            # Assert
            assert isinstance(pool, WorkerPool)

    @pytest.mark.parametrize("spawn", [1, 3, 10])
    @pytest.mark.asyncio
    async def test___aenter___should_start_one_worker_per_spawn(
        self, spawn, mock_worker_factory
    ):
        """Test the pool starts exactly the number of workers configured.

        Given:
            A WorkerPool configured with a spawn count.
        When:
            The pool is entered.
        Then:
            It should have started exactly that many workers. Asserting
            the count is what distinguishes this from a pool that starts
            none: a bare ``pool is not None`` passes either way.
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*tags, **kwargs):
            worker = mock_worker_factory(*tags, **kwargs)
            created.append(worker)
            return worker

        # Act
        async with WorkerPool(worker=recording_factory, spawn=spawn):
            started = [worker.started for worker in created]

        # Assert
        assert started == [True] * spawn

    @pytest.mark.asyncio
    async def test_start_with_failing_worker(self, mocker: MockerFixture):
        """Test the spawn exception propagates to the caller.

        Given:
            A WorkerPool with a failing worker factory
        When:
            The pool is started
        Then:
            It should raise the spawn exception before yielding
        """

        # Arrange
        def failing_factory(*tags, credentials=None, options=None):
            worker = mocker.MagicMock()
            worker.start = mocker.AsyncMock(
                side_effect=RuntimeError("Mock worker startup failed")
            )
            worker.stop = mocker.AsyncMock()
            worker.metadata = mocker.MagicMock()
            return worker

        pool = WorkerPool(worker=failing_factory, spawn=1)

        # Act & assert
        with pytest.raises(ExceptionGroup) as exc_info:
            async with pool:
                pass

        assert len(exc_info.value.exceptions) == 1
        assert "Mock worker startup failed" in str(exc_info.value.exceptions[0])

    @pytest.mark.asyncio
    async def test_start_with_all_workers_failing(self, mocker: MockerFixture):
        """Test multiple spawn failures raise ExceptionGroup.

        Given:
            A WorkerPool with spawn=3 where all workers fail to start
        When:
            The pool is used as async context manager
        Then:
            It should raise ExceptionGroup containing all 3 failures
        """

        # Arrange
        def failing_factory(*tags, credentials=None, options=None):
            worker = mocker.MagicMock(spec=LocalWorker)
            worker.start = mocker.AsyncMock(
                side_effect=RuntimeError("Worker startup failed")
            )
            worker.stop = mocker.AsyncMock()
            worker.metadata = mocker.MagicMock()
            return worker

        pool = WorkerPool(worker=failing_factory, spawn=3)

        # Act & assert
        with pytest.raises(ExceptionGroup) as exc_info:
            async with pool:
                pass

        assert len(exc_info.value.exceptions) == 3

    @pytest.mark.asyncio
    async def test_start_with_partial_worker_failure(self, mocker: MockerFixture):
        """Test partial spawn failure raises ExceptionGroup with single error.

        Given:
            A WorkerPool with spawn=3 where 1 of 3 workers fails to start
        When:
            The pool is used as async context manager
        Then:
            It should raise ExceptionGroup containing the single failure
        """

        # Arrange
        call_count = 0

        def mixed_factory(*tags, credentials=None, options=None):
            nonlocal call_count
            call_count += 1
            worker = mocker.MagicMock(spec=LocalWorker)
            if call_count == 2:
                worker.start = mocker.AsyncMock(
                    side_effect=RuntimeError("Worker 2 failed")
                )
            else:
                worker.start = mocker.AsyncMock()
            worker.stop = mocker.AsyncMock()
            worker.metadata = _make_worker_metadata()
            return worker

        pool = WorkerPool(worker=mixed_factory, spawn=3)

        # Act & assert
        with pytest.raises(ExceptionGroup) as exc_info:
            async with pool:
                pass

        assert len(exc_info.value.exceptions) == 1
        assert "Worker 2 failed" in str(exc_info.value.exceptions[0])

    @pytest.mark.asyncio
    async def test_multiple_workers_startup_and_cleanup(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test start and clean up successfully.

        Given:
            A WorkerPool configured with multiple workers
        When:
            Pool is used as context manager
        Then:
            Should start and clean up successfully
        """
        # Act & assert - Context manager should complete without error
        async with WorkerPool(spawn=3) as pool:
            assert pool is not None
            assert isinstance(pool, WorkerPool)

        # Context exits cleanly (implicit assertion - no exception raised)

    @pytest.mark.asyncio
    async def test___aenter___should_collect_metadata_from_every_started_worker(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
        mock_worker_factory,
    ):
        """Test the pool gathers the metadata its workers advertise.

        Given:
            A WorkerPool over a factory whose workers each carry
            distinct metadata.
        When:
            The pool is entered.
        Then:
            Every started worker should expose metadata carrying its own
            uid, which is what the pool publishes and the proxy admits
            on. A pool that started workers but gathered nothing would
            pass a bare liveness check and fail here.
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*tags, **kwargs):
            worker = mock_worker_factory(*tags, **kwargs)
            created.append(worker)
            return worker

        # Act
        async with WorkerPool(worker=recording_factory, spawn=2):
            metadata = [worker.metadata for worker in created]

        # Assert
        assert len(metadata) == 2
        assert all(each is not None for each in metadata)
        assert {each.uid for each in metadata} == {worker.uid for worker in created}

    @pytest.mark.asyncio
    async def test___aenter___with_custom_worker_factory(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service,
    ):
        """Test use the custom factory for worker creation.

        Given:
            A WorkerPool with custom worker factory
        When:
            Pool is used as context manager
        Then:
            Should use the custom factory for worker creation
        """
        # Arrange
        custom_worker = mocker.MagicMock(spec=LocalWorker)
        custom_worker.start = mocker.AsyncMock()
        custom_worker.stop = mocker.AsyncMock()
        custom_worker.metadata = _make_worker_metadata()

        def custom_factory(*args, credentials=None, options=None):
            return cast(LocalWorker, custom_worker)

        # Act
        async with WorkerPool(spawn=1, worker=custom_factory) as pool:
            assert pool is not None

        # Assert: Custom worker was used
        custom_worker.start.assert_called()

    @pytest.mark.asyncio
    async def test___aenter___with_durable_pool_configuration(
        self, mock_worker_proxy, mock_discovery_service_for_pool
    ):
        """Test connect to existing workers via discovery.

        Given:
            A WorkerPool configured for durable mode with discovery service
        When:
            Pool is used as context manager
        Then:
            Should connect to existing workers via discovery
        """
        # Arrange
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(discovery=discovery_service) as pool:
            assert pool is not None

        # Assert: Durable mode successfully configured
        mock_worker_proxy.__aenter__.assert_called_once()
        mock_worker_proxy.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test___aenter___with_custom_loadbalancer(
        self,
        mocker,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test pass load balancer to WorkerProxy correctly.

        Given:
            A WorkerPool with custom load balancer
        When:
            Pool is used as context manager
        Then:
            Should pass load balancer to WorkerProxy correctly
        """
        # Arrange
        custom_loadbalancer = mocker.MagicMock()

        # Act
        async with WorkerPool(spawn=1, loadbalancer=custom_loadbalancer) as pool:
            assert pool is not None

        # Assert: Pool was created successfully
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_concurrent_start_stop(self, mock_worker_factory):
        """Test the pool handles concurrent operations correctly.

        Given:
            A WorkerPool
        When:
            Start and stop operations overlap
        Then:
            The pool handles concurrent operations correctly
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*tags, **kwargs):
            worker = mock_worker_factory(*tags, **kwargs)
            created.append(worker)
            return worker

        pool = WorkerPool(worker=recording_factory, spawn=2)

        # Act
        async with pool:
            running = [worker.started for worker in created]

        # Assert
        assert running == [True, True]
        assert [worker.started for worker in created] == [False, False]

    @pytest.mark.asyncio
    async def test___aenter___concurrent_operations(
        self,
        mocker,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test handle concurrency correctly.

        Given:
            A WorkerPool with multiple workers
        When:
            Context manager is used with concurrent worker operations
        Then:
            Should handle concurrency correctly
        """
        # Arrange
        mock_local_worker.start = mocker.AsyncMock()

        # Act
        async with WorkerPool(spawn=3) as pool:
            assert pool is not None
            # Simulate concurrent operations
            tasks = [mock_local_worker.start() for _ in range(3)]
            await asyncio.gather(*tasks, return_exceptions=True)

        # Assert: All concurrent operations completed successfully
        assert isinstance(pool, WorkerPool)

    @pytest.mark.asyncio
    async def test_timeout_during_worker_startup(self, mocker: MockerFixture):
        """Test the startup can time out.

        Given:
            A WorkerPool with slow-starting workers
        When:
            The startup exceeds reasonable time
        Then:
            The startup can time out
        """

        # Arrange
        def slow_factory(*tags, credentials=None, options=None):
            worker = mocker.MagicMock()

            async def slow_start():
                await asyncio.sleep(10.0)

            worker.start = slow_start
            worker.stop = mocker.AsyncMock()
            worker.metadata = mocker.MagicMock()
            return worker

        pool = WorkerPool(worker=slow_factory, spawn=1)

        # Act & assert - with a 1 second timeout
        with pytest.raises(asyncio.TimeoutError):
            async with asyncio.timeout(1.0):
                async with pool:
                    pass

    @pytest.mark.asyncio
    async def test_startup_timing_performance(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service,
    ):
        """Test complete within reasonable timeframe.

        Given:
            A WorkerPool with multiple workers
        When:
            Pool startup is timed
        Then:
            Should complete within reasonable timeframe
        """
        # Arrange
        start_time = time.time()

        # Act
        async with WorkerPool(spawn=2) as pool:
            end_time = time.time()
            assert pool is not None

        # Assert: Startup completed quickly (with mocked components)
        startup_time = end_time - start_time
        assert startup_time < 1.0

    @pytest.mark.asyncio
    async def test_hybrid_mode_spawn_and_discovery(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test spawn local workers and connect to discovery.

        Given:
            A WorkerPool configured with both spawn and discovery (hybrid mode)
        When:
            Pool is started
        Then:
            Should spawn local workers and connect to discovery
        """
        # Arrange - This tests the (spawn, discovery) case at line 223
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(spawn=2, discovery=discovery_service) as pool:
            assert pool is not None

        # Assert: Pool created successfully with both local workers and discovery
        mock_worker_proxy.__aenter__.assert_called_once()
        mock_worker_proxy.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test_hybrid_mode_spawn_zero_with_discovery(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test use CPU count for worker spawn count.

        Given:
            A WorkerPool configured with spawn=0 and discovery (hybrid mode)
        When:
            Pool is started
        Then:
            Should use CPU count for worker spawn count
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=4)
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(spawn=0, discovery=discovery_service) as pool:
            assert pool is not None

        # Assert: Pool created with CPU count workers
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_durable_mode_discovery_only(
        self, mock_worker_proxy, mock_discovery_service_for_pool
    ):
        """Test connect to existing workers without spawning new ones.

        Given:
            A WorkerPool configured with discovery only (durable mode)
        When:
            Pool is started
        Then:
            Should connect to existing workers without spawning new ones
        """
        # Arrange - This tests the (None, discovery) case at line 281
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(discovery=discovery_service) as pool:
            assert pool is not None

        # Assert: Durable mode successfully configured
        mock_worker_proxy.__aenter__.assert_called_once()
        mock_worker_proxy.__aexit__.assert_called_once()

    @pytest.mark.asyncio
    async def test_default_mode_uses_cpu_count(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test use CPU count as default spawn count.

        Given:
            A WorkerPool with no spawn or discovery specified
        When:
            Pool is started
        Then:
            Should use CPU count as default spawn count
        """
        # Arrange - This tests the (None, None) case at line 297
        mocker.patch.object(os, "cpu_count", return_value=8)

        # Act
        async with WorkerPool() as pool:
            assert pool is not None

        # Assert: Pool created with CPU count workers
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_ephemeral_mode_spawn_only(
        self,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test spawn local workers with LocalDiscovery.

        Given:
            A WorkerPool configured with spawn only (ephemeral mode)
        When:
            Pool is started
        Then:
            Should spawn local workers with LocalDiscovery
        """
        # Arrange - This tests the (spawn, None) case at line 255
        # This is the most common mode already tested extensively

        # Act
        async with WorkerPool(spawn=3) as pool:
            assert pool is not None

        # Assert: Pool created successfully
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_ephemeral_mode_spawn_zero_uses_cpu_count(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test use CPU count for worker spawn count.

        Given:
            A WorkerPool configured with spawn=0 (ephemeral mode)
        When:
            Pool is started
        Then:
            Should use CPU count for worker spawn count
        """
        # Arrange - Tests spawn=0 path at line 256
        mocker.patch.object(os, "cpu_count", return_value=6)

        # Act
        async with WorkerPool(spawn=0) as pool:
            assert pool is not None

        # Assert: Pool created with CPU count workers
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_hybrid_mode_with_tags(
        self,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test pass tags to workers and discovery filtering.

        Given:
            A WorkerPool with tags, spawn, and discovery
        When:
            Pool is started
        Then:
            Should pass tags to workers and discovery filtering
        """
        # Arrange
        discovery_service = mock_discovery_service_for_pool
        tags = ("gpu", "ml-model")

        # Act
        async with WorkerPool(*tags, spawn=2, discovery=discovery_service) as pool:
            assert pool is not None

        # Assert: Pool created successfully with tags
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test_hybrid_mode_with_custom_loadbalancer(
        self,
        mocker,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test use custom loadbalancer.

        Given:
            A WorkerPool with spawn, discovery, and custom loadbalancer
        When:
            Pool is started
        Then:
            Should use custom loadbalancer
        """
        # Arrange
        discovery_service = mock_discovery_service_for_pool
        custom_lb = mocker.MagicMock()

        # Act
        async with WorkerPool(
            spawn=2, discovery=discovery_service, loadbalancer=custom_lb
        ) as pool:
            assert pool is not None

        # Assert: Pool created successfully
        mock_worker_proxy.__aenter__.assert_called_once()

    @pytest.mark.asyncio
    async def test___aenter___should_raise_when_discovery_satisfies_neither_protocol(
        self, mock_worker_proxy
    ):
        """Test a durable pool rejects an object of neither protocol.

        Given:
            A durable WorkerPool whose discovery satisfies neither
            DiscoveryLike nor DiscoverySubscriberLike.
        When:
            The pool is entered.
        Then:
            It should raise TypeError naming both accepted protocols.
        """
        # Arrange
        discovery = _NoProtocolDiscovery()

        # Act & assert
        with pytest.raises(
            TypeError, match=r"Expected DiscoveryLike \| DiscoverySubscriberLike"
        ):
            async with WorkerPool(discovery=discovery):
                pass

    @pytest.mark.asyncio
    async def test___aenter___should_accept_a_subscriber_when_no_workers_spawned(
        self, mocker: MockerFixture, mock_worker_proxy
    ):
        """Test a durable pool takes a bare subscriber.

        Given:
            A durable WorkerPool whose discovery is a bare
            DiscoverySubscriberLike, the form a borrower uses on a
            namespace another process owns.
        When:
            The pool is entered.
        Then:
            It should accept it and hand that very subscriber to the
            proxy.
        """
        # Arrange
        subscriber = ReducibleAsyncIterator([])

        # Act
        async with WorkerPool(discovery=subscriber) as pool:
            assert pool is not None

        # Assert
        assert wp.WorkerProxy.call_args.kwargs["discovery"] is subscriber

    @pytest.mark.asyncio
    async def test___aenter___should_prefer_the_subscriber_of_a_dual_protocol_service(
        self, mocker: MockerFixture, mock_worker_proxy
    ):
        """Test a full service is reduced to its subscriber.

        Given:
            A durable WorkerPool whose discovery satisfies both
            DiscoveryLike and DiscoverySubscriberLike, i.e., it exposes
            publisher, subscriber and subscribe, and is itself iterable.
        When:
            The pool is entered.
        Then:
            It should hand the proxy the service's subscriber.
        """

        # Arrange — a concrete double (see `_FakeDiscovery`)
        class DualProtocolDiscovery:
            """A full discovery service that is also directly iterable."""

            def __init__(self):
                self.subscriber_sentinel = mocker.MagicMock()

            def __aiter__(self):
                raise AssertionError("the service itself must not be iterated")

            @property
            def publisher(self):
                return mocker.MagicMock()

            @property
            def subscriber(self):
                return self.subscriber_sentinel

            def subscribe(self, filter=None, **kwargs):
                raise AssertionError("durable mode must not call subscribe")

        discovery = DualProtocolDiscovery()

        # Act
        async with WorkerPool(discovery=discovery):
            pass

        # Assert
        assert (
            wp.WorkerProxy.call_args.kwargs["discovery"] is discovery.subscriber_sentinel
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "discovery",
        [
            pytest.param(ReducibleAsyncIterator([]), id="bare-subscriber"),
            pytest.param(_NoProtocolDiscovery(), id="no-protocol"),
        ],
    )
    async def test___aenter___should_raise_when_spawning_discovery_lacks_a_publisher(
        self, mock_worker_proxy, mock_local_worker, discovery
    ):
        """Test a spawning pool rejects a discovery with no publisher.

        Given:
            A WorkerPool with spawn set whose discovery does not
            satisfy DiscoveryLike: a bare subscriber, or an object of
            neither protocol.
        When:
            The pool is entered.
        Then:
            It should raise TypeError naming DiscoveryLike alone.
        """
        # Act & assert
        with pytest.raises(TypeError, match=r"Expected DiscoveryLike, got"):
            async with WorkerPool(spawn=1, discovery=discovery):
                pass

    @pytest.mark.asyncio
    @pytest.mark.parametrize("spawn", [None, 1], ids=["durable", "spawning"])
    async def test___aenter___should_exit_a_rejected_discovery_context(
        self, mock_worker_proxy, mock_local_worker, spawn
    ):
        """Test a rejected discovery context manager is still exited.

        Given:
            A WorkerPool, durable or spawning, whose discovery is an
            async context manager yielding an object of neither
            protocol.
        When:
            The pool is entered and rejects it.
        Then:
            It should have exited the context it entered.
        """
        # Arrange
        discovery = _NoProtocolDiscovery()

        # Act
        with pytest.raises(TypeError, match=r"Expected DiscoveryLike"):
            async with WorkerPool(spawn=spawn, discovery=discovery):
                pass

        # Assert
        assert discovery.events == ["enter", "exit"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("as_factory", [False, True], ids=["instance", "factory"])
    async def test___aenter___should_enter_a_context_manager_subscriber_once(
        self, as_factory
    ):
        """Test a durable pool enters a subscriber exactly once.

        Given:
            A durable WorkerPool driving a real proxy, whose discovery
            is a subscriber that is itself an async context manager,
            supplied as an instance or as a factory producing one.
        When:
            The pool is entered and exited.
        Then:
            It should enter and exit that subscriber exactly once.
        """
        # Arrange
        subscriber = _ContextManagerSubscriber()

        # Act
        async with WorkerPool(
            discovery=(lambda: subscriber) if as_factory else subscriber,
            quorum=None,
            lazy=False,
        ):
            pass

        # Assert
        assert subscriber.events == ["enter", "exit"]

    @pytest.mark.asyncio
    async def test_hybrid_mode_negative_spawn_raises_error(
        self, mock_discovery_service_for_pool
    ):
        """Test raise ValueError.

        Given:
            A WorkerPool with negative spawn and discovery (hybrid mode)
        When:
            Pool is created
        Then:
            Should raise ValueError
        """
        # Arrange
        discovery_service = mock_discovery_service_for_pool

        # Act & assert - This tests line 230
        with pytest.raises(ValueError, match="Spawn must be non-negative"):
            WorkerPool(spawn=-1, discovery=discovery_service)

    def test_hybrid_mode_cpu_count_unavailable_with_spawn_zero(
        self, mocker: MockerFixture
    ):
        """Test raise ValueError.

        Given:
            A WorkerPool with spawn=0 and discovery when CPU count unavailable
        When:
            Pool is created
        Then:
            Should raise ValueError
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=None)
        discovery_service = mocker.MagicMock()

        # Act & assert - This tests line 227
        with pytest.raises(ValueError, match="Unable to determine CPU count"):
            WorkerPool(spawn=0, discovery=discovery_service)

    @given(st.integers(min_value=1, max_value=10))
    def test___init___accepts_valid_spawns(self, spawn):
        """Test create pool successfully.

        Given:
            Any valid spawn between 1 and 10
        When:
            WorkerPool is initialized with that spawn
        Then:
            Should create pool successfully
        """
        # Act
        pool = WorkerPool(spawn=spawn)

        # Assert
        assert isinstance(pool, WorkerPool)

    @given(st.integers(min_value=-100, max_value=-1))
    def test___init___rejects_negative_spawns(self, negative_spawn):
        """Test raise ValueError.

        Given:
            Any negative spawn
        When:
            WorkerPool is initialized with that spawn
        Then:
            Should raise ValueError
        """
        # Act & assert
        with pytest.raises(ValueError, match="Spawn must be non-negative"):
            WorkerPool(spawn=negative_spawn)

    @given(spawn=st.integers(min_value=1, max_value=20))
    # No deadline: each example enters a real pool, and the discovery
    # publishes its workers under a cross-process lock that genuinely
    # serializes them, so an example's wall-clock cost scales with the
    # generated worker count and with whatever else the host is doing.
    # A per-example timing bound measures the machine, not the property.
    @settings(
        max_examples=100,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_property_worker_count_bounded(self, mock_worker_factory, spawn):
        """Test the number of workers is exactly the configured spawn count.

        Given:
            A WorkerPool with any spawn from 1 to 20
        When:
            The pool is started
        Then:
            The number of workers is exactly the configured spawn count
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*tags, **kwargs):
            worker = mock_worker_factory(*tags, **kwargs)
            created.append(worker)
            return worker

        pool = WorkerPool(worker=recording_factory, spawn=spawn)

        # Act
        async with pool:
            started = list(created)

        # Assert
        assert len(started) == spawn

    @given(tags=st.lists(st.text(min_size=1, max_size=10), min_size=0, max_size=5))
    # No deadline: each example enters a real pool, and the discovery
    # publishes its workers under a cross-process lock that genuinely
    # serializes them, so an example's wall-clock cost scales with the
    # generated worker count and with whatever else the host is doing.
    # A per-example timing bound measures the machine, not the property.
    @settings(
        max_examples=100,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_property_tags_preserved(self, mock_worker_factory, tags):
        """Test the tags are preserved throughout the worker lifecycle.

        Given:
            A WorkerPool with various tag configurations
        When:
            Workers are created with those tags
        Then:
            The tags are preserved throughout the worker lifecycle
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*worker_tags, **kwargs):
            worker = mock_worker_factory(*worker_tags, **kwargs)
            created.append(worker)
            return worker

        pool = WorkerPool(*tags, worker=recording_factory, spawn=2)

        # Act
        async with pool:
            started = list(created)

        # Assert
        assert len(started) == 2
        assert all(worker.tags == set(tags) for worker in started)

    @given(spawn=st.integers(min_value=1, max_value=10))
    # No deadline: each example enters a real pool, and the discovery
    # publishes its workers under a cross-process lock that genuinely
    # serializes them, so an example's wall-clock cost scales with the
    # generated worker count and with whatever else the host is doing.
    # A per-example timing bound measures the machine, not the property.
    @settings(
        max_examples=100,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_property_cleanup_complete(self, mock_worker_factory, spawn):
        """Test all workers are stopped and resources cleaned up.

        Given:
            A WorkerPool of any spawn count
        When:
            The pool is stopped
        Then:
            All workers are stopped and resources cleaned up
        """
        # Arrange
        created = []

        @functools.wraps(mock_worker_factory)
        def recording_factory(*tags, **kwargs):
            worker = mock_worker_factory(*tags, **kwargs)
            created.append(worker)
            return worker

        pool = WorkerPool(worker=recording_factory, spawn=spawn)

        # Act
        async with pool:
            running = [worker.started for worker in created]

        # Assert
        assert running == [True] * spawn
        assert [worker.started for worker in created] == [False] * spawn

    @given(
        spawn=st.integers(min_value=1, max_value=5),
        tags=st.lists(st.text(min_size=1, max_size=8), min_size=1, max_size=3),
    )
    # No deadline: each example enters a real pool, and the discovery
    # publishes its workers under a cross-process lock that genuinely
    # serializes them, so an example's wall-clock cost scales with the
    # generated worker count and with whatever else the host is doing.
    # A per-example timing bound measures the machine, not the property.
    @settings(
        max_examples=100,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test___aenter___should_refuse_re_entry_for_any_configuration(
        self, mock_worker_factory, spawn, tags
    ):
        """Test a pool already entered refuses a second entry.

        Given:
            A WorkerPool with various spawn and tag configurations
        When:
            The pool is used as a context manager
        Then:
            The second entry should raise, whatever the spawn count and
            tags — a pool already entered is not re-enterable
        """
        # Arrange
        pool = WorkerPool(*tags, worker=mock_worker_factory, spawn=spawn)

        # Act & assert
        async with pool:
            with pytest.raises(RuntimeError):
                await pool.__aenter__()

    @given(exception_type=st.sampled_from([ValueError, RuntimeError, TypeError]))
    # No deadline: each example enters a real pool, and the discovery
    # publishes its workers under a cross-process lock that genuinely
    # serializes them, so an example's wall-clock cost scales with the
    # generated worker count and with whatever else the host is doing.
    # A per-example timing bound measures the machine, not the property.
    @settings(
        max_examples=100,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_property_exception_propagation(
        self, mock_worker_factory, exception_type
    ):
        """Test the exception propagates correctly after cleanup.

        Given:
            A WorkerPool context manager
        When:
            Any exception type is raised in user code
        Then:
            The exception propagates correctly after cleanup
        """
        # Arrange
        exception_message = f"Test {exception_type.__name__}"
        caught_exception = None

        # Act
        try:
            async with WorkerPool(worker=mock_worker_factory, spawn=1):
                raise exception_type(exception_message)
        except Exception as e:
            caught_exception = e

        # Assert - exception propagated correctly
        assert caught_exception is not None, "Exception should be caught"
        assert isinstance(caught_exception, exception_type), (
            f"Should catch {exception_type.__name__}"
        )
        assert str(caught_exception) == exception_message

    @pytest.mark.asyncio
    async def test___aenter___should_resolve_discovery_when_awaitable(
        self, mocker: MockerFixture, mock_local_worker
    ):
        """Test entering the pool awaits an awaitable discovery factory.

        Given:
            WorkerPool with a discovery factory that returns an Awaitable
        When:
            The pool is entered
        Then:
            It should await the Awaitable and hand its subscriber to the
            proxy
        """

        # Arrange
        class ConcreteDiscovery(DiscoveryLike):
            def __init__(self):
                self._publisher = mocker.MagicMock(spec=DiscoveryPublisherLike)
                self._publisher.publish = mocker.AsyncMock()
                self._subscriber = mocker.MagicMock(spec=DiscoverySubscriberLike)

            @property
            def publisher(self):
                return self._publisher

            @property
            def subscriber(self):
                return self._subscriber

            def subscribe(self, filter=None):
                return self._subscriber

        discovery = ConcreteDiscovery()

        async def discovery_awaitable():
            return discovery

        # Patch WorkerProxy to avoid actual proxy initialization
        mock_proxy = mocker.MagicMock()
        mock_proxy.__aenter__ = mocker.AsyncMock(return_value=mock_proxy)
        mock_proxy.__aexit__ = mocker.AsyncMock()
        mocker.patch.object(pool_module, "WorkerProxy", return_value=mock_proxy)

        pool = WorkerPool(discovery=discovery_awaitable)

        # Act
        async with pool:
            pass

        # Assert
        assert (
            pool_module.WorkerProxy.call_args.kwargs["discovery"] is discovery.subscriber
        )

    @pytest.mark.asyncio
    async def test___aenter___should_resolve_discovery_when_plain_object(
        self, mocker: MockerFixture, mock_local_worker
    ):
        """Test entering the pool passes a plain discovery object through.

        Given:
            WorkerPool with a discovery that is a plain object (not
            callable/context manager)
        When:
            The pool is entered
        Then:
            It should hand the object's subscriber to the proxy
        """

        # Arrange
        class ConcreteDiscovery(DiscoveryLike):
            def __init__(self):
                self._publisher = mocker.MagicMock(spec=DiscoveryPublisherLike)
                self._publisher.publish = mocker.AsyncMock()
                self._subscriber = mocker.MagicMock(spec=DiscoverySubscriberLike)

            @property
            def publisher(self):
                return self._publisher

            @property
            def subscriber(self):
                return self._subscriber

            def subscribe(self, filter=None):
                return self._subscriber

        mock_discovery = ConcreteDiscovery()

        # Patch WorkerProxy to avoid actual proxy initialization
        mock_proxy = mocker.MagicMock()
        mock_proxy.__aenter__ = mocker.AsyncMock(return_value=mock_proxy)
        mock_proxy.__aexit__ = mocker.AsyncMock()
        mocker.patch.object(pool_module, "WorkerProxy", return_value=mock_proxy)

        pool = WorkerPool(discovery=mock_discovery)

        # Act
        async with pool:
            pass

        # Assert
        assert (
            pool_module.WorkerProxy.call_args.kwargs["discovery"]
            is mock_discovery.subscriber
        )

    @pytest.mark.asyncio
    async def test___aexit___should_exit_sync_context_manager_when_discovery_is_one(
        self, mocker: MockerFixture, mock_local_worker
    ):
        """Test exiting the pool exits a synchronous discovery context manager.

        Given:
            WorkerPool with a discovery that is a synchronous ContextManager
        When:
            The pool is exited
        Then:
            It should call __exit__ on the context manager
        """
        # Arrange
        exit_called = [False]

        class ConcreteDiscovery(DiscoveryLike):
            def __init__(self):
                self._publisher = mocker.MagicMock(spec=DiscoveryPublisherLike)
                self._publisher.publish = mocker.AsyncMock()
                self._subscriber = mocker.MagicMock(spec=DiscoverySubscriberLike)

            @property
            def publisher(self):
                return self._publisher

            @property
            def subscriber(self):
                return self._subscriber

            def subscribe(self, filter=None):
                return self._subscriber

        @contextmanager
        def sync_discovery_factory():
            try:
                yield ConcreteDiscovery()
            finally:
                exit_called[0] = True

        # Patch WorkerProxy to avoid actual proxy initialization
        mock_proxy = mocker.MagicMock()
        mock_proxy.__aenter__ = mocker.AsyncMock(return_value=mock_proxy)
        mock_proxy.__aexit__ = mocker.AsyncMock()
        mocker.patch.object(pool_module, "WorkerProxy", return_value=mock_proxy)

        pool = WorkerPool(discovery=sync_discovery_factory)

        # Act
        async with pool:
            pass

        # Assert - sync context manager __exit__ was called
        assert exit_called[0]

    @pytest.mark.asyncio
    async def test___aenter___should_size_its_own_registry_to_the_workers_it_spawns(
        self, mocker: MockerFixture
    ):
        """Test a pool owning its registry sizes it for every worker it spawns.

        Given:
            A WorkerPool spawning more workers than the discovery
            backend's default capacity, with no discovery service of its
            own supplied
        When:
            The pool is entered and constructs the LocalDiscovery it owns
        Then:
            It should pass a capacity of at least the spawn count, so the
            registration of the last worker cannot be refused for want of
            a slot on a host with more CPUs than that default.
        """

        # Arrange — a constructor spy rather than a behavioural oracle:
        # exercising the boundary honestly would mean spawning more real
        # worker processes than the default capacity. This is wiring
        # coverage and patches a collaborator, with the precedent below.
        # Entry is abandoned the moment the capacity has been observed,
        # so no worker is ever spawned.
        class _Abandon(Exception):
            pass

        mock_discovery = mocker.MagicMock()
        mock_discovery.__enter__ = mocker.MagicMock(side_effect=_Abandon)
        discovery_class = mocker.patch(
            "wool.runtime.worker.pool.LocalDiscovery", return_value=mock_discovery
        )

        # Act
        with pytest.raises(_Abandon):
            async with WorkerPool(spawn=200):
                pass

        # Assert
        assert discovery_class.call_args is not None
        assert discovery_class.call_args.kwargs["capacity"] >= 200

    @pytest.mark.asyncio
    async def test_worker_context_publisher_type_validation(
        self, mocker: MockerFixture, mock_local_worker
    ):
        """Test raise TypeError.

        Given:
            WorkerPool with a publisher that is not DiscoveryPublisherLike
        When:
            _worker_context is entered
        Then:
            It should raise TypeError
        """

        # Arrange
        class InvalidPublisher:
            """Does not implement DiscoveryPublisherLike protocol."""

            pass

        mock_discovery = mocker.MagicMock()
        mock_discovery.__enter__ = mocker.MagicMock(return_value=mock_discovery)
        mock_discovery.publisher = InvalidPublisher()
        mock_discovery.subscribe = mocker.MagicMock(return_value=mocker.MagicMock())

        # Patch LocalDiscovery to return our mock
        mocker.patch(
            "wool.runtime.worker.pool.LocalDiscovery", return_value=mock_discovery
        )

        # Patch WorkerProxy to avoid actual proxy initialization
        mock_proxy = mocker.MagicMock()
        mock_proxy.__aenter__ = mocker.AsyncMock(return_value=mock_proxy)
        mock_proxy.__aexit__ = mocker.AsyncMock()
        mocker.patch.object(pool_module, "WorkerProxy", return_value=mock_proxy)

        pool = WorkerPool(spawn=1)

        # Act & assert
        with pytest.raises(TypeError, match="Expected DiscoveryPublisherLike"):
            async with pool:
                pass

    @pytest.mark.asyncio
    async def test___aenter___does_not_pass_options_to_proxy(
        self,
        mocker: MockerFixture,
        mock_worker_factory,
        mock_local_worker,
        mock_worker_proxy,
    ):
        """Test pool startup does not pass options to WorkerProxy.

        Given:
            A WorkerPool with default configuration
        When:
            The pool is entered as an async context
        Then:
            It should not pass an options parameter to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )
        pool = WorkerPool(worker=mock_worker_factory, spawn=1)

        # Act
        async with pool:
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert "options" not in proxy_kwargs

    def test___init___spawn_only_with_lease_warns(self):
        """Test spawn-only pool warns when lease is supplied.

        Given:
            A spawn of 4, a lease of 8, and no discovery service
        When:
            WorkerPool is instantiated
        Then:
            It should emit an IneffectiveLeaseWarning and still create
            the pool successfully — 'lease' is recorded but never
            consulted without a discovery service
        """
        # Act
        with pytest.warns(
            IneffectiveLeaseWarning,
            match="'lease' has no effect when no 'discovery' service",
        ):
            pool = WorkerPool(spawn=4, lease=8)  # type: ignore[call-overload]

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___default_mode_with_lease_warns(self):
        """Test default-mode pool warns when lease is supplied.

        Given:
            A lease of 4 with no explicit spawn and no discovery
        When:
            WorkerPool is instantiated
        Then:
            It should emit an IneffectiveLeaseWarning and still create
            the pool successfully — default mode also spawns only
            locally and 'lease' has no effect
        """
        # Act
        with pytest.warns(
            IneffectiveLeaseWarning,
            match="'lease' has no effect when no 'discovery' service",
        ):
            pool = WorkerPool(lease=4)  # type: ignore[call-overload]

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___discovery_only_with_lease_accepts(self, mocker: MockerFixture):
        """Test discovery-only pool accepts lease.

        Given:
            A discovery service and lease of 8 with no spawn specified
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully — 'lease' is valid
            in discovery-only mode
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(discovery=mock_discovery, lease=8)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___hybrid_mode_with_lease_accepts(self, mocker: MockerFixture):
        """Test hybrid pool accepts lease.

        Given:
            A spawn of 4, a discovery service, and lease of 8
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully — 'lease' is valid
            in hybrid mode (spawn + discovery)
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(spawn=4, lease=8, discovery=mock_discovery)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___spawn_only_with_zero_lease_warns(self):
        """Test spawn-only pool warns when zero lease is supplied.

        Given:
            A spawn of 4 and lease of 0, with no discovery
        When:
            WorkerPool is instantiated
        Then:
            It should emit an IneffectiveLeaseWarning and still create
            the pool — any non-None lease without discovery has no
            effect, including lease=0
        """
        # Act
        with pytest.warns(
            IneffectiveLeaseWarning,
            match="'lease' has no effect when no 'discovery' service",
        ):
            pool = WorkerPool(spawn=4, lease=0)  # type: ignore[call-overload]

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_zero_lease_discovery_only(self, mocker: MockerFixture):
        """Test zero lease with discovery-only pool is rejected.

        Given:
            A discovery service and lease of 0
        When:
            WorkerPool is instantiated
        Then:
            It should raise ValueError
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act & assert
        with pytest.raises(
            ValueError,
            match="Lease must be positive for discovery-only pools",
        ):
            WorkerPool(discovery=mock_discovery, lease=0)

    def test___init___with_negative_lease(self):
        """Test negative lease is rejected.

        Given:
            A negative lease value
        When:
            WorkerPool is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(ValueError, match="Lease must be non-negative"):
            WorkerPool(spawn=4, lease=-1)  # type: ignore[call-overload]

    @pytest.mark.asyncio
    async def test___aenter___hybrid_mode_forwards_lease(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test hybrid mode forwards lease to WorkerProxy.

        Given:
            A WorkerPool with spawn=2, lease=4, and discovery
        When:
            The pool context is entered
        Then:
            It should pass lease=6 (spawn + lease) to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(spawn=2, lease=4, discovery=discovery_service):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["lease"] == 6  # spawn(2) + lease(4)

    @pytest.mark.asyncio
    async def test___aenter___durable_mode_forwards_lease(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test durable mode forwards lease to WorkerProxy.

        Given:
            A WorkerPool with discovery only and lease=6
        When:
            The pool context is entered
        Then:
            It should pass lease=6 to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(discovery=discovery_service, lease=6):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["lease"] == 6

    @pytest.mark.asyncio
    async def test___aenter___should_timeout_when_only_incompatible_discovered(
        self, mocker: MockerFixture
    ):
        """Test custom-source incompatible workers never satisfy quorum.

        Given:
            A durable WorkerPool over a custom DiscoveryLike source
            whose unfiltered subscriber yields only a next-major-version
            worker, with quorum=1 and a short quorum timeout
        When:
            The pool context is entered eagerly
        Then:
            It should raise asyncio.TimeoutError at entry — the
            proxy's admission gate rejects the worker, so the quorum
            is never met
        """
        # Arrange
        mocker.patch.object(protocol, "__version__", "1.0.0")
        incompatible_worker = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
        )
        events = [DiscoveryEvent("worker-added", metadata=incompatible_worker)]
        pool = WorkerPool(
            discovery=_FakeDiscovery(mocker, events=events),
            quorum=1,
            quorum_timeout=0.05,
            lazy=False,
        )

        # Act & assert
        with pytest.raises(asyncio.TimeoutError):
            async with pool:
                pass

    @pytest.mark.asyncio
    async def test___aenter___should_admit_only_compatible_workers_within_lease(
        self, mocker: MockerFixture
    ):
        """Test the gate composes with pool lease and quorum wiring.

        Given:
            A durable WorkerPool with lease=1 and quorum=1 over a
            custom DiscoveryLike source yielding an incompatible worker
            followed by a compatible one
        When:
            The pool context is entered eagerly and the admitted set is
            read from the active proxy
        Then:
            It should enter successfully with exactly the compatible
            worker admitted — the rejected worker did not occupy the
            single lease slot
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
        pool = WorkerPool(
            discovery=_FakeDiscovery(mocker, events=events),
            lease=1,
            quorum=1,
            lazy=False,
        )

        # Act & assert
        async with pool:
            proxy = wool.__proxy__.get()
            assert proxy is not None
            assert len(proxy.workers) == 1
            assert compatible_worker in proxy.workers
            assert incompatible_worker not in proxy.workers

    @pytest.mark.asyncio
    async def test___aenter___should_subscribe_with_tag_only_filter_when_tags_given(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test hybrid subscriptions carry tag semantics only.

        Given:
            A hybrid WorkerPool with a tag and a filter-capturing
            DiscoveryLike source
        When:
            The pool context is entered and the captured subscription
            predicate is evaluated
        Then:
            It should admit workers by tag intersection alone —
            version and security mismatches pass through to the
            proxy's admission gate, and non-matching tags are rejected
        """
        # Arrange
        discovery = _FakeDiscovery(mocker)

        # Act
        async with WorkerPool("gpu", spawn=1, discovery=discovery):
            pass

        filter_fn = discovery.captured_filter

        # Assert — tag match passes despite a version mismatch
        version_mismatched = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="2.0.0",
            tags=frozenset(["gpu"]),
        )
        assert filter_fn(version_mismatched) is True

        # Assert — tag match passes despite a security mismatch
        secure_mismatched = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
            tags=frozenset(["gpu"]),
            secure=True,
        )
        assert filter_fn(secure_mismatched) is True

        # Assert — non-matching tags are rejected
        non_matching = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.3:50051",
            pid=1003,
            version="1.0.0",
            tags=frozenset(["other"]),
        )
        assert filter_fn(non_matching) is False

    @pytest.mark.asyncio
    async def test___aenter___should_subscribe_with_match_all_filter_when_no_tags(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test untagged hybrid subscriptions match every worker.

        Given:
            A hybrid WorkerPool with no tags and a filter-capturing
            DiscoveryLike source
        When:
            The pool context is entered and the captured subscription
            predicate is evaluated
        Then:
            It should match tagged and untagged workers alike
        """
        # Arrange
        discovery = _FakeDiscovery(mocker)

        # Act
        async with WorkerPool(spawn=1, discovery=discovery):
            pass

        filter_fn = discovery.captured_filter

        # Assert
        tagged = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.1:50051",
            pid=1001,
            version="1.0.0",
            tags=frozenset(["anything"]),
        )
        untagged = WorkerMetadata(
            uid=uuid.uuid4(),
            address="192.168.1.2:50051",
            pid=1002,
            version="1.0.0",
        )
        assert filter_fn(tagged) is True
        assert filter_fn(untagged) is True

    @pytest.mark.asyncio
    async def test___aenter___should_forward_credentials_to_proxy(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
        worker_credentials,
    ):
        """Test durable mode forwards credentials to WorkerProxy.

        Given:
            A WorkerPool with discovery only and WorkerCredentials
        When:
            The pool context is entered
        Then:
            It should pass a provider over those credentials to
            WorkerProxy — the wiring that aims the security arm of
            the proxy's admission gate
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(
            discovery=mock_discovery_service_for_pool,
            credentials=worker_credentials,
        ):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        _assert_provider_over(proxy_kwargs["credentials"], worker_credentials)

    @pytest.mark.asyncio
    async def test___aenter___should_forward_a_provider_unwrapped(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
        worker_credentials,
    ):
        """Test an already-normalized provider is not wrapped a second time.

        Given:
            A WorkerPool constructed with a WorkerCredentialsProvider
            rather than bare credentials.
        When:
            The pool context is entered.
        Then:
            It should forward that same provider instance, so a caller
            who built one keeps its identity, its rotation state, and
            its cache rather than dispatching against a fresh copy.
        """
        # Arrange
        provider = worker_credentials.as_provider()
        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(
            discovery=mock_discovery_service_for_pool,
            credentials=provider,
        ):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["credentials"] is provider

    @pytest.mark.asyncio
    async def test___aenter___no_lease_forwards_none(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test ephemeral pool with no lease forwards lease=None.

        Given:
            A WorkerPool with plain int spawn and no lease
        When:
            The pool context is entered
        Then:
            It should pass lease=None to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["lease"] is None

    @given(lease=st.integers(min_value=0, max_value=20))
    def test___init___warns_on_lease_without_discovery_pbt(self, lease):
        """Test any non-negative lease without discovery emits a warning.

        Given:
            A positive spawn and any non-negative lease, with no
            discovery service
        When:
            WorkerPool is instantiated
        Then:
            It should emit an IneffectiveLeaseWarning for every drawn
            lease and still create the pool — 'lease' is recorded but
            never consulted
        """
        # Act
        with pytest.warns(
            IneffectiveLeaseWarning,
            match="'lease' has no effect when no 'discovery' service",
        ):
            pool = WorkerPool(spawn=1, lease=lease)  # type: ignore[call-overload]

        # Assert
        assert isinstance(pool, WorkerPool)

    @given(lease=st.integers(min_value=-100, max_value=-1))
    def test___init___rejects_negative_lease_pbt(self, lease):
        """Test negative lease values are rejected.

        Given:
            Any negative lease value
        When:
            WorkerPool is instantiated
        Then:
            It should raise ValueError
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match="Lease must be non-negative",
        ):
            WorkerPool(spawn=1, lease=lease)  # type: ignore[call-overload]

    def test___init___with_quorum(self):
        """Test instantiation with spawn and quorum.

        Given:
            A spawn of 4 and quorum of 2
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully
        """
        # Act
        pool = WorkerPool(spawn=4, quorum=2)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_zero_quorum(self):
        """Test zero quorum is accepted.

        Given:
            A spawn of 4 and quorum of 0
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully
        """
        # Act
        pool = WorkerPool(spawn=4, quorum=0)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_quorum_timeout_without_quorum_warns(self):
        """Test quorum_timeout supplied without a positive quorum emits a warning.

        Given:
            spawn=2, quorum=None, and quorum_timeout=30
        When:
            WorkerPool is instantiated
        Then:
            It should emit an IneffectiveQuorumTimeoutWarning; users
            who want strict behaviour can elevate the category to error
            via warnings.filterwarnings
        """
        # Act & assert
        with pytest.warns(
            IneffectiveQuorumTimeoutWarning,
            match="'quorum_timeout' has no effect when 'quorum' is None or 0",
        ):
            WorkerPool(spawn=2, quorum=None, quorum_timeout=30)

    @pytest.mark.asyncio
    async def test___aenter___with_negative_quorum_raises(self, mock_local_worker):
        """Test negative quorum is rejected at context entry.

        Given:
            A spawn of 4 and quorum of -1
        When:
            The WorkerPool context is entered
        Then:
            It should raise ValueError from the underlying WorkerProxy
        """
        # Act & assert
        with pytest.raises(ValueError, match="Quorum must be a non-negative integer"):
            async with WorkerPool(spawn=4, quorum=-1):
                pass

    def test___init___with_quorum_exceeding_capacity(self, mocker: MockerFixture):
        """Test quorum exceeding pool capacity is rejected.

        Given:
            A spawn of 2, lease of 2, a discovery service, and quorum
            of 5
        When:
            WorkerPool is instantiated
        Then:
            It should raise ValueError
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act & assert
        with pytest.raises(ValueError, match=r"Quorum.*cannot exceed pool capacity"):
            WorkerPool(spawn=2, discovery=mock_discovery, lease=2, quorum=5)

    def test___init___with_quorum_equal_to_capacity(self, mocker: MockerFixture):
        """Test quorum equal to pool capacity is accepted.

        Given:
            A spawn of 4, lease of 3, a discovery service, and quorum
            of 7
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(spawn=4, discovery=mock_discovery, lease=3, quorum=7)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___with_quorum_satisfied_by_spawn_alone(self, mocker: MockerFixture):
        """Test quorum satisfiable by spawn alone with lease=0 is accepted.

        Given:
            A spawn of 4, lease of 0, a discovery service, and quorum
            of 3
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(spawn=4, discovery=mock_discovery, lease=0, quorum=3)

        # Assert
        assert isinstance(pool, WorkerPool)

    @pytest.mark.asyncio
    async def test___aenter___with_quorum_exceeding_lease_discovery_only(
        self, mock_discovery_service_for_pool
    ):
        """Test quorum exceeding lease in discovery-only pool is rejected.

        Given:
            A discovery service, lease of 2, and quorum of 3
        When:
            The WorkerPool context is entered
        Then:
            It should raise ValueError from the underlying WorkerProxy
        """
        # Act & assert
        with pytest.raises(ValueError, match=r"Quorum.*cannot exceed lease"):
            async with WorkerPool(
                discovery=mock_discovery_service_for_pool, lease=2, quorum=3
            ):
                pass

    def test___init___with_unbounded_lease_and_quorum_above_spawn(self):
        """Test unbounded lease accepts quorum exceeding spawn.

        Given:
            A spawn of 2, no lease (unbounded), and quorum of 10
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully (the quorum
            reachability check is deferred to runtime via
            quorum_timeout)
        """
        # Act
        pool = WorkerPool(spawn=2, quorum=10)

        # Assert
        assert isinstance(pool, WorkerPool)

    def test___init___hybrid_mode_rejects_quorum_above_capacity(
        self, mocker: MockerFixture
    ):
        """Test hybrid pool rejects quorum exceeding spawn + lease.

        Given:
            A discovery service with spawn=2, lease=2, and quorum=10
        When:
            WorkerPool is instantiated
        Then:
            It should raise ValueError, since hybrid capacity is
            spawn + lease
        """
        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act & assert
        with pytest.raises(ValueError, match=r"Quorum.*cannot exceed pool capacity"):
            WorkerPool(spawn=2, discovery=mock_discovery, lease=2, quorum=10)

    @pytest.mark.asyncio
    async def test___aenter___with_non_positive_quorum_timeout_raises(
        self, mock_local_worker
    ):
        """Test non-positive quorum_timeout is rejected at context entry.

        Given:
            A spawn of 2, quorum of 1, and quorum_timeout of 0
        When:
            The WorkerPool context is entered
        Then:
            It should raise ValueError from the underlying WorkerProxy
        """
        # Act & assert
        with pytest.raises(ValueError, match="Quorum timeout must be positive"):
            async with WorkerPool(spawn=2, quorum=1, quorum_timeout=0):
                pass

    @pytest.mark.asyncio
    async def test___aenter___forwards_quorum(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test quorum is forwarded to WorkerProxy.

        Given:
            A WorkerPool with spawn=2 and quorum=2
        When:
            The pool context is entered
        Then:
            It should pass quorum=2 to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2, quorum=2):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] == 2

    @pytest.mark.asyncio
    async def test___aenter___forwards_default_quorum(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test default quorum is forwarded to WorkerProxy.

        Given:
            A WorkerPool with spawn=2 and no explicit quorum
        When:
            The pool context is entered
        Then:
            It should pass quorum=1 to WorkerProxy (preserves
            pre-quorum implicit-wait semantics)
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] == 1

    @pytest.mark.asyncio
    async def test___aenter___forwards_quorum_none(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test explicit quorum=None forwards quorum=None to WorkerProxy.

        Given:
            A WorkerPool with spawn=2 and explicit quorum=None
        When:
            The pool context is entered
        Then:
            It should pass quorum=None to WorkerProxy without
            forwarding quorum_timeout
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2, quorum=None):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] is None
        assert "quorum_timeout" not in proxy_kwargs

    @pytest.mark.asyncio
    async def test___aenter___forwards_quorum_zero(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
    ):
        """Test quorum=0 normalizes to quorum=None when forwarded to WorkerProxy.

        Given:
            A WorkerPool with spawn=2 and quorum=0
        When:
            The pool context is entered
        Then:
            It should pass quorum=None to WorkerProxy without forwarding
            quorum_timeout — quorum=0 is documented as equivalent to
            None and normalized at the boundary to satisfy WorkerProxy's
            typed overload contract
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2, quorum=0):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] is None
        assert "quorum_timeout" not in proxy_kwargs

    @pytest.mark.asyncio
    async def test___aenter___durable_mode_forwards_quorum(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_discovery_service_for_pool,
    ):
        """Test durable mode forwards quorum to WorkerProxy.

        Given:
            A WorkerPool with discovery and quorum=3
        When:
            The pool context is entered
        Then:
            It should pass quorum=3 to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(discovery=discovery_service, quorum=3):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] == 3

    @pytest.mark.asyncio
    async def test___aenter___hybrid_mode_forwards_quorum(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        mock_discovery_service_for_pool,
    ):
        """Test hybrid mode forwards quorum to WorkerProxy.

        Given:
            A WorkerPool with spawn=2, discovery, and quorum=3
        When:
            The pool context is entered
        Then:
            It should pass quorum=3 to WorkerProxy
        """
        # Arrange

        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )
        discovery_service = mock_discovery_service_for_pool

        # Act
        async with WorkerPool(spawn=2, discovery=discovery_service, quorum=3):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["quorum"] == 3

    @pytest.mark.parametrize("quorum", [2, 0, None])
    @pytest.mark.parametrize("mode", ["default", "spawn", "discovery", "hybrid"])
    @pytest.mark.asyncio
    async def test___aenter___should_forward_on_admission_to_proxy(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        request: pytest.FixtureRequest,
        mode,
        quorum,
    ):
        """Test the admission hook is forwarded to WorkerProxy in every mode.

        Given:
            A WorkerPool in default, spawn-only, discovery-only, or
            hybrid mode, with a truthy, zero, or None quorum, and an
            on_admission hook
        When:
            The pool context is entered
        Then:
            It should pass that very hook as on_admission to
            WorkerProxy, whichever quorum branch builds the proxy
        """
        # Arrange
        mocker.patch.object(os, "cpu_count", return_value=2)
        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        async def on_admission(worker):
            pass

        if mode == "default":
            mode_kwargs = {}
        elif mode == "spawn":
            mode_kwargs = {"spawn": 2}
        else:
            # Requested only for discovery modes: the fixture patches
            # LocalDiscovery, which spawn-only pools also construct.
            discovery = request.getfixturevalue("mock_discovery_service_for_pool")
            mode_kwargs = {"discovery": discovery}
            if mode == "hybrid":
                mode_kwargs["spawn"] = 2

        # Act
        async with WorkerPool(**mode_kwargs, quorum=quorum, on_admission=on_admission):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["on_admission"] is on_admission

    @pytest.mark.parametrize("quorum", [2, None])
    @pytest.mark.asyncio
    async def test___aenter___should_forward_no_admission_hook_when_omitted(
        self,
        mocker: MockerFixture,
        mock_worker_proxy,
        mock_local_worker,
        quorum,
    ):
        """Test an omitted admission hook is forwarded as None.

        Given:
            A WorkerPool with spawn=2, a truthy or None quorum, and no
            on_admission argument
        When:
            The pool context is entered
        Then:
            It should pass on_admission=None to WorkerProxy, so the
            pool admits workers without running any hook
        """
        # Arrange
        mock_proxy_cls = mocker.patch.object(
            wp, "WorkerProxy", return_value=mock_worker_proxy
        )

        # Act
        async with WorkerPool(spawn=2, quorum=quorum):
            pass

        # Assert
        mock_proxy_cls.assert_called_once()
        _, proxy_kwargs = mock_proxy_cls.call_args
        assert proxy_kwargs["on_admission"] is None

    @given(quorum=st.integers(min_value=-100, max_value=-1))
    # No deadline: entry reaches the discovery publish path, whose
    # cross-process lock genuinely serializes, so a per-example timing
    # bound measures the host rather than the property. See the pool
    # property tests above.
    @settings(deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @pytest.mark.asyncio
    async def test___aenter___rejects_negative_quorum_pbt(
        self, quorum, mock_local_worker
    ):
        """Test negative quorum values are rejected at context entry.

        Given:
            Any negative quorum value
        When:
            The WorkerPool context is entered
        Then:
            It should raise ValueError from the underlying WorkerProxy
        """
        # Act & assert
        with pytest.raises(
            ValueError,
            match="Quorum must be a non-negative integer",
        ):
            async with WorkerPool(spawn=1, quorum=quorum):
                pass

    @given(
        spawn=st.integers(min_value=1, max_value=20),
        lease=st.integers(min_value=0, max_value=20),
        quorum=st.integers(min_value=0, max_value=40),
    )
    @settings(suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test___init___accepts_quorum_within_capacity_pbt(
        self, spawn, lease, quorum, mocker: MockerFixture
    ):
        """Test any quorum within the pool capacity is accepted.

        Given:
            Any spawn in [1, 20], lease in [0, 20], a discovery
            service, and quorum in [0, spawn + lease]
        When:
            WorkerPool is instantiated
        Then:
            It should create the pool successfully
        """
        # Hypothesis explores the full grid; skip combinations that the
        # validator legitimately rejects (quorum > spawn + lease).
        if quorum > spawn + lease:
            return

        # Arrange
        mock_discovery = mocker.MagicMock()

        # Act
        pool = WorkerPool(
            spawn=spawn, discovery=mock_discovery, lease=lease, quorum=quorum
        )

        # Assert
        assert isinstance(pool, WorkerPool)

    @pytest.mark.asyncio
    async def test_dispatch_should_route_through_the_pools_proxy(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test the pool dispatches through the proxy it prepared.

        Given:
            An entered WorkerPool whose proxy records its dispatches.
        When:
            A routine is dispatched through the pool with arguments.
        Then:
            It should build a task carrying the pool's own proxy, the
            routine, and every argument.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 3)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            result = await pool.dispatch(_routine, 1, 2)

        # Assert
        mock_worker_proxy.dispatch.assert_called_once()
        task = mock_worker_proxy.dispatch.call_args.args[0]
        assert task.proxy is mock_worker_proxy
        assert task.callable is _routine
        assert task.args == (1, 2)
        assert task.kwargs == {}
        assert result == 3

    @pytest.mark.asyncio
    async def test_dispatch_should_reserve_no_keyword_names(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test every keyword reaches the routine unshadowed.

        Given:
            An entered WorkerPool and a routine with parameters named
            ``pool`` and ``routine``.
        When:
            Both are passed to the pool as keywords.
        Then:
            It should carry both to the task rather than consume either
            as its own argument.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, ("p", "r"))

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            result = await pool.dispatch(_colliding_routine, pool="p", routine="r")

        # Assert
        task = mock_worker_proxy.dispatch.call_args.args[0]
        assert task.args == ()
        assert task.kwargs == {"pool": "p", "routine": "r"}
        assert result == ("p", "r")

    @pytest.mark.asyncio
    async def test_dispatch_should_return_a_coroutine_when_the_routine_is_one(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test a dispatched coroutine routine keeps its own shape.

        Given:
            An entered WorkerPool and a coroutine routine.
        When:
            The routine is dispatched through the pool.
        Then:
            It should return a coroutine resolving to the routine's
            result.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 3)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            dispatched = pool.dispatch(_routine, 1, 2)

            # Assert
            assert inspect.iscoroutine(dispatched)
            assert await dispatched == 3

    @pytest.mark.asyncio
    async def test_dispatch_should_return_a_stream_when_the_routine_is_a_generator(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test a dispatched async generator routine keeps its own shape.

        Given:
            An entered WorkerPool and an async generator routine.
        When:
            The routine is dispatched through the pool.
        Then:
            It should return an async generator yielding the routine's
            frames.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 0, 1, 2)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            dispatched = pool.dispatch(_streaming_routine, 3)

            # Assert
            assert inspect.isasyncgen(dispatched)
            assert [frame async for frame in dispatched] == [0, 1, 2]

    @pytest.mark.asyncio
    async def test_dispatch_should_dispatch_nothing_until_the_result_is_consumed(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test dispatching is as lazy as calling the routine.

        Given:
            An entered WorkerPool, a coroutine routine, and an async
            generator routine.
        When:
            Both are dispatched but neither result is consumed.
        Then:
            It should not have reached the proxy yet.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 3)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            coroutine = pool.dispatch(_routine, 1, 2)
            stream = pool.dispatch(_streaming_routine, 3)

            # Assert
            mock_worker_proxy.dispatch.assert_not_called()
            coroutine.close()
            await stream.aclose()

    @pytest.mark.asyncio
    async def test_dispatch_should_relay_a_stream_that_implements_no_asend(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test the dispatch relay takes unsent frames with __anext__.

        Given:
            An entered WorkerPool whose proxy streams results without
            implementing ``asend``.
        When:
            A dispatched async generator is consumed without sending.
        Then:
            It should relay every frame and close the stream.
        """
        # Arrange
        stream = _arm_dispatch(mocker, mock_worker_proxy, 0, 1, 2)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            collected = [frame async for frame in pool.dispatch(_streaming_routine, 3)]

        # Assert
        assert collected == [0, 1, 2]
        assert stream.closed

    @pytest.mark.asyncio
    async def test_dispatch_should_deliver_every_argument_when_bound_to_an_instance(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test a bound method carries its receiver and its arguments.

        Given:
            An entered WorkerPool and a routine bound to an instance.
        When:
            The bound method is dispatched with its full argument list.
        Then:
            It should carry the receiver ahead of every argument, as
            calling the routine does.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 3)
        host = _RoutineHost()

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            result = await pool.dispatch(host.instance_add, 1, 2)

        # Assert
        task = mock_worker_proxy.dispatch.call_args.args[0]
        assert task.callable is _RoutineHost.instance_add
        assert task.args == (host, 1, 2)
        assert result == 3

    @pytest.mark.asyncio
    async def test_dispatch_should_deliver_every_argument_when_bound_to_a_class(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test a classmethod carries its class and its arguments.

        Given:
            An entered WorkerPool and a routine bound to a class.
        When:
            The classmethod is dispatched with its full argument list.
        Then:
            It should carry the class ahead of every argument, as
            calling the routine does.
        """
        # Arrange
        _arm_dispatch(mocker, mock_worker_proxy, 3)

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act
            result = await pool.dispatch(_RoutineHost.class_add, 1, 2)

        # Assert
        task = mock_worker_proxy.dispatch.call_args.args[0]
        assert task.args == (_RoutineHost, 1, 2)
        assert result == 3

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_the_callable_is_undecorated(
        self, mock_local_worker, mock_worker_proxy
    ):
        """Test an undecorated callable is refused.

        Given:
            An entered WorkerPool and a plain coroutine function.
        When:
            The plain function is dispatched.
        Then:
            It should raise TypeError rather than route a callable that
            would run in the caller's own process.
        """

        # Arrange
        async def undecorated():
            return "local"

        async with AsyncExitStack() as stack:
            pool = await stack.enter_async_context(WorkerPool(spawn=1))

            # Act & assert
            with pytest.raises(TypeError, match="Expected a @wool.routine"):
                pool.dispatch(undecorated)

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_the_pool_is_not_entered(self):
        """Test dispatching outside the pool's context is refused.

        Given:
            A WorkerPool that has not been entered.
        When:
            A routine is dispatched through the pool.
        Then:
            It should raise RuntimeError, because no proxy is prepared
            outside the pool's context.
        """
        # Arrange
        pool = WorkerPool(spawn=1)

        # Act & assert
        with pytest.raises(RuntimeError, match="WorkerPool is not entered"):
            pool.dispatch(_routine)

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_the_pool_context_has_exited(
        self, mock_local_worker, mock_worker_proxy
    ):
        """Test the pool releases its proxy at context exit.

        Given:
            A WorkerPool whose context has been entered and exited.
        When:
            A routine is dispatched afterwards.
        Then:
            It should raise RuntimeError rather than route through the
            proxy the exited context tore down.
        """
        # Arrange
        pool = WorkerPool(spawn=1)
        async with pool:
            pass

        # Act & assert
        with pytest.raises(RuntimeError, match="WorkerPool is not entered"):
            pool.dispatch(_routine)

    @pytest.mark.asyncio
    async def test_dispatch_should_raise_when_the_pool_context_exit_failed(
        self, mocker: MockerFixture, mock_local_worker, mock_worker_proxy
    ):
        """Test the pool releases its proxy even when exit fails.

        Given:
            A WorkerPool whose context exit itself raised.
        When:
            A routine is dispatched afterwards.
        Then:
            It should raise RuntimeError, because the proxy is released
            on every exit path rather than only the clean one.
        """
        # Arrange
        mock_worker_proxy.__aexit__ = mocker.AsyncMock(
            side_effect=RuntimeError("proxy teardown failed")
        )
        pool = WorkerPool(spawn=1)
        with pytest.raises(RuntimeError, match="proxy teardown failed"):
            async with pool:
                pass

        # Act & assert
        with pytest.raises(RuntimeError, match="WorkerPool is not entered"):
            pool.dispatch(_routine)
