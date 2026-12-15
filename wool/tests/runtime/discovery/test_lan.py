import asyncio
import json
import logging
import os
import pickle
import re
import socket
import traceback
import uuid
import warnings
from types import MappingProxyType

import pytest
from hypothesis import HealthCheck
from hypothesis import assume
from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st
from pytest_mock import MockerFixture
from zeroconf import ServiceInfo
from zeroconf import ServiceListener

import wool
import wool.runtime.discovery.lan as lan
from wool.runtime.discovery.base import DiscoverySubscriberLike
from wool.runtime.discovery.lan import AdvertiseHostError
from wool.runtime.discovery.lan import LanDiscovery
from wool.runtime.discovery.lan import LinkLocalAdvertisementWarning
from wool.runtime.discovery.lan import LoopbackAdvertisementWarning
from wool.runtime.worker.metadata import WorkerMetadata
from wool.utilities.afilter import afilter

# Unique per test run so concurrent suites on the same network segment
# do not see each other's mDNS records now that zeroconf binds all
# interfaces instead of loopback only.
_TEST_NAMESPACE = f"test-{uuid.uuid4().hex}"
_TEST_SERVICE_TYPE = f"_wool-{uuid.uuid4().hex[:6]}._tcp.local."

_ipv4 = st.ip_addresses(v=4)
_link_local_ipv6 = st.ip_addresses(network="fe80::/10")
_routable_ipv6 = st.ip_addresses(v=6).filter(
    lambda a: (
        not (
            a.is_link_local
            or a.is_loopback
            or a.is_unspecified
            or a.is_multicast
            or a.ipv4_mapped
        )
    )
)
_ports = st.integers(min_value=1, max_value=65535)
_json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=5),
    lambda children: (
        st.lists(children, max_size=3)
        | st.dictionaries(st.text(max_size=5), children, max_size=3)
    ),
    max_leaves=6,
)


@pytest.fixture
def metadata():
    """Provides sample WorkerMetadata for testing.

    Creates a WorkerMetadata instance with typical field values for use in
    tests that need a well-formed worker instance.
    """
    return WorkerMetadata(
        uid=uuid.UUID("12345678-1234-5678-1234-567812345678"),
        address="127.0.0.1:50051",
        pid=12345,
        version="1.0.0",
        tags=frozenset(["test", "worker"]),
        extra=MappingProxyType({"key": "value"}),
    )


@pytest.fixture
def worker_factory():
    """Factory for creating multiple unique workers.

    Provides a factory function that creates WorkerMetadata instances with
    unique UIDs and customizable address/tags for tests requiring multiple
    distinct workers.
    """

    def _create_worker(
        address: str,
        tags: frozenset[str] | None = None,
        identity: str | None = None,
    ) -> WorkerMetadata:
        return WorkerMetadata(
            uid=uuid.uuid4(),
            address=address,
            pid=os.getpid(),
            version="1.0.0",
            tags=tags or frozenset(),
            extra=MappingProxyType({}),
            identity=identity,
        )

    return _create_worker


@pytest.fixture
def mock_zeroconf(mocker: MockerFixture):
    """Patches AsyncZeroconf in the lan module with an async mock.

    Isolates publisher tests from the network so registered
    ServiceInfo records can be inspected without real mDNS traffic.
    """
    instance = mocker.MagicMock()
    instance.async_register_service = mocker.AsyncMock()
    instance.async_unregister_service = mocker.AsyncMock()
    instance.async_update_service = mocker.AsyncMock()
    instance.async_close = mocker.AsyncMock()
    mocker.patch.object(lan, "AsyncZeroconf", return_value=instance)
    return instance


class _SubscriberDriver:
    """Feeds a `LanDiscovery.Subscriber` service records directly.

    Stands in for the mDNS network so the subscriber's own translation
    of records into `DiscoveryEvent` values can be tested without
    multicast, wall-clock waits, or a network the CI host may not have.
    What crosses the wire is proved end to end in
    ``tests/integration/test_lan_discovery.py``.
    """

    def __init__(self, service_type: str) -> None:
        self._service_type = service_type
        self._records: dict[str, ServiceInfo] = {}
        self._listeners: list[object] = []
        self.browsed: list[str] = []
        self.browsing = asyncio.Event()

    def resolve(self, name: str) -> ServiceInfo | None:
        """Answer what the subscriber's service-info lookup would."""
        return self._records.get(name)

    def attach(self, listener, service_type: str) -> None:
        """Record the listener and service type the subscriber browses."""
        self._listeners.append(listener)
        self.browsed.append(service_type)
        self.browsing.set()

    async def _announce(self, callback: str, info: ServiceInfo) -> None:
        """Invoke a listener callback and await the work it schedules.

        The listener's callbacks are synchronous and schedule the real
        handling with `asyncio.create_task`, so returning before those
        tasks finish would let the next announcement overwrite a record
        the previous handler has not read yet. Awaiting exactly the
        tasks this call spawned keeps announcements ordered without a
        sleep to tune.
        """
        await self.browsing.wait()
        before = asyncio.all_tasks()
        for listener in self._listeners:
            getattr(listener, callback)(None, self._service_type, info.name)
        if spawned := asyncio.all_tasks() - before:
            await asyncio.wait(spawned)

    async def added(self, info: ServiceInfo) -> None:
        """Announce ``info`` as a newly discovered service."""
        self._records[info.name] = info
        await self._announce("add_service", info)

    async def updated(self, info: ServiceInfo) -> None:
        """Re-announce ``info`` with changed properties."""
        self._records[info.name] = info
        await self._announce("update_service", info)

    async def removed(self, info: ServiceInfo) -> None:
        """Withdraw a previously announced service."""
        await self._announce("remove_service", info)
        self._records.pop(info.name, None)


@pytest.fixture
def subscriber_driver_factory(mocker: MockerFixture):
    """Return an installer that patches the subscriber's zeroconf seams.

    `LanDiscovery.Subscriber` opens exactly two: it constructs an
    ``AsyncZeroconf`` to resolve service info, and an
    ``AsyncServiceBrowser`` that calls back as records appear. Both are
    network boundaries, which is the only place the test guide permits
    mocking, and replacing them leaves every line of wool's own
    listener under test.

    Returns a callable that installs a fresh `_SubscriberDriver` for a
    service type, defaulting to the module's. Each call re-patches both
    seams, so a Hypothesis test can start every example with a driver
    no earlier example has attached to; the patches stack and are all
    undone at teardown.
    """

    def install(service_type: str = _TEST_SERVICE_TYPE) -> _SubscriberDriver:
        driver = _SubscriberDriver(service_type)

        aiozc = mocker.MagicMock()
        aiozc.async_close = mocker.AsyncMock()
        aiozc.async_get_service_info = mocker.AsyncMock(
            side_effect=lambda type_, name, *args, **kwargs: driver.resolve(name)
        )
        mocker.patch.object(lan, "AsyncZeroconf", return_value=aiozc)

        def browse(zc, service_type, listener, *args, **kwargs):
            driver.attach(listener, service_type)
            browser = mocker.MagicMock()
            browser.async_cancel = mocker.AsyncMock()
            return browser

        mocker.patch.object(lan, "AsyncServiceBrowser", side_effect=browse)
        return driver

    return install


@pytest.fixture
def subscriber_driver(subscriber_driver_factory):
    """Install a `_SubscriberDriver` for the module's service type."""
    return subscriber_driver_factory()


def _record(
    uid=None, *, port=9999, addresses=("127.0.0.1",), **properties
) -> ServiceInfo:
    """Build a raw service record advertising ``properties``.

    Each of ``addresses`` is an IPv4 or IPv6 literal, packed in order.
    """
    uid = uid if uid is not None else uuid.uuid4()
    return ServiceInfo(
        _TEST_SERVICE_TYPE,
        f"{uid}.{_TEST_SERVICE_TYPE}",
        addresses=[
            socket.inet_pton(socket.AF_INET6 if ":" in a else socket.AF_INET, a)
            for a in addresses
        ],
        port=port,
        properties={"pid": "1001", "version": "1.0.0", **properties},
    )


async def _collect(subscriber, count, *, timeout=2.0):
    """Collect ``count`` events, failing rather than hanging."""
    events = []

    async def drain():
        async for event in subscriber:
            events.append(event)
            if len(events) >= count:
                return

    await asyncio.wait_for(drain(), timeout=timeout)
    return events


def _logged(caplog) -> list[logging.LogRecord]:
    """Return the records the LAN discovery module logged."""
    return [r for r in caplog.records if r.name == lan.__name__]


@pytest.fixture
def mock_route_probe(mocker: MockerFixture):
    """Patches the UDP probe socket with a deterministic routable IP.

    Returns the patched ``socket.socket`` mock so tests can assert
    how many times the default-route probe was opened.
    """
    probe = mocker.MagicMock()
    probe.getsockname.return_value = ("192.0.2.7", 0)
    return mocker.patch.object(socket, "socket", return_value=probe)


@st.composite
def _addresses_including(draw, required, pool):
    """Draw addresses from ``pool`` with one ``required`` address among them."""
    others = draw(st.lists(pool, max_size=5))
    index = draw(st.integers(min_value=0, max_value=len(others)))
    return [*others[:index], draw(required), *others[index:]]


def _unresolvable_lookup(name: str) -> ServiceInfo | None:
    """Answer a service-info lookup with nothing, as a vanished peer would."""
    return None


def _malformed_lookup(name: str) -> ServiceInfo | None:
    """Answer a service-info lookup with a record whose pid does not parse."""
    return _record(uuid.UUID(name.split(".")[0]), pid="not-a-pid", version="2.0.0")


def _failing_lookup(name: str) -> ServiceInfo | None:
    """Fail a service-info lookup with an unexpected error."""
    raise RuntimeError("lookup failed")


@pytest.fixture
def namespaced_driver(subscriber_driver_factory):
    """Drive the subscriber a `LanDiscovery` namespace hands out.

    Announces records under the service type a fresh namespace maps
    to, so tests can iterate ``LanDiscovery(namespace).subscriber``
    rather than a subscriber constructed for a fixed service type.
    Returns the discovery and its driver.
    """
    discovery = LanDiscovery(f"test-{uuid.uuid4().hex}")
    driver = subscriber_driver_factory(discovery.publisher.service_type)
    return discovery, driver


class TestLanDiscovery:
    """Tests for LanDiscovery class.

    Fully qualified name: wool.runtime.discovery.lan.LanDiscovery
    """

    def test___init___with_auto_generated_namespace(self):
        """Test LanDiscovery auto-generates a namespace.

        Given:
            No namespace argument
        When:
            LanDiscovery is instantiated
        Then:
            It should have a namespace starting with "pool-".
        """
        # Act
        discovery = LanDiscovery()

        # Assert
        assert discovery.namespace.startswith("pool-")

    def test___init___with_explicit_namespace(self):
        """Test LanDiscovery stores an explicit namespace.

        Given:
            An explicit namespace string
        When:
            LanDiscovery is instantiated with that namespace
        Then:
            It should return the provided namespace.
        """
        # Act
        discovery = LanDiscovery("my-pool")

        # Assert
        assert discovery.namespace == "my-pool"

    def test___init___with_unique_auto_namespaces(self):
        """Test auto-generated namespaces are unique.

        Given:
            Two LanDiscovery instances with no namespace argument
        When:
            Both are instantiated
        Then:
            Their namespace values should differ.
        """
        # Act
        d1 = LanDiscovery()
        d2 = LanDiscovery()

        # Assert
        assert d1.namespace != d2.namespace

    def test___hash___with_same_namespace(self):
        """Test hash equality for same namespace.

        Given:
            Two LanDiscovery instances with the same namespace.
        When:
            Their hashes are compared.
        Then:
            It should produce equal hashes.
        """
        # Arrange
        a = LanDiscovery("shared-ns")
        b = LanDiscovery("shared-ns")

        # Act & assert
        assert hash(a) == hash(b)

    def test___hash___with_different_namespace(self):
        """Test hash inequality for different namespaces.

        Given:
            Two LanDiscovery instances with different namespaces.
        When:
            Their hashes are compared.
        Then:
            It should produce different hashes.
        """
        # Arrange
        a = LanDiscovery("ns-a")
        b = LanDiscovery("ns-b")

        # Act & assert
        assert hash(a) != hash(b)

    def test___eq___with_same_namespace(self):
        """Test equality for same namespace.

        Given:
            Two LanDiscovery instances with the same namespace.
        When:
            They are compared with ==.
        Then:
            It should return True.
        """
        # Arrange
        a = LanDiscovery("shared-ns")
        b = LanDiscovery("shared-ns")

        # Act & assert
        assert a == b

    def test___eq___with_different_namespace(self):
        """Test inequality for different namespaces.

        Given:
            Two LanDiscovery instances with different namespaces.
        When:
            They are compared with ==.
        Then:
            It should return False.
        """
        # Arrange
        a = LanDiscovery("ns-a")
        b = LanDiscovery("ns-b")

        # Act & assert
        assert a != b

    def test___eq___with_non_lan_discovery(self):
        """Test equality with a non-LanDiscovery object.

        Given:
            A LanDiscovery instance and a non-LanDiscovery object.
        When:
            They are compared with ==.
        Then:
            It should not be equal.
        """
        # Act & assert
        assert LanDiscovery("ns") != "not-a-discovery"

    @pytest.mark.parametrize("advertise_host", ["0.0.0.0", "::", "::0", ""])
    def test___init___with_wildcard_advertise_host(self, advertise_host):
        """Test LanDiscovery rejects a wildcard advertise_host eagerly.

        Given:
            A wildcard or empty advertise_host string
        When:
            LanDiscovery is instantiated
        Then:
            It should raise ValueError at construction, surfacing the
            misconfiguration where it was written instead of at first
            publish.
        """
        # Act & assert
        with pytest.raises(ValueError, match="wildcard or empty"):
            LanDiscovery("ns", advertise_host=advertise_host)

    def test___eq___with_different_advertise_host(self):
        """Test equality is unaffected by advertise_host.

        Given:
            Two LanDiscovery instances with the same namespace but
            different advertise_host values.
        When:
            They are compared with == and their hashes are compared.
        Then:
            It should compare equal with equal hashes — identity is
            namespace-only.
        """
        # Arrange
        a = LanDiscovery("shared-ns", advertise_host="10.0.0.1")
        b = LanDiscovery("shared-ns")

        # Act & assert
        assert a == b
        assert hash(a) == hash(b)

    def test_publisher_with_default_instance(self):
        """Test publisher property returns Publisher instance.

        Given:
            A LanDiscovery instance
        When:
            Accessing publisher property
        Then:
            It should return a new Publisher instance.
        """
        # Arrange
        discovery = LanDiscovery()

        # Act
        publisher = discovery.publisher

        # Assert
        assert isinstance(publisher, LanDiscovery.Publisher)

    @pytest.mark.asyncio
    async def test_publisher_with_advertise_host(self, mock_zeroconf, metadata):
        """Test publisher property threads advertise_host into Publisher.

        Given:
            A LanDiscovery constructed with an explicit advertise_host
        When:
            A worker is published through the publisher property
        Then:
            It should advertise the advertise_host instead of the
            worker's bind host.
        """
        # Arrange
        discovery = LanDiscovery("ns", advertise_host="10.4.5.6")
        publisher = discovery.publisher
        assert isinstance(publisher, LanDiscovery.Publisher)

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)

            # Assert
            service_info = publisher.services[str(metadata.uid)]
            assert service_info.addresses == [socket.inet_aton("10.4.5.6")]

    @pytest.mark.parametrize(
        "namespace", [None, ""], ids=["namespace-omitted", "namespace-empty"]
    )
    def test_publisher_should_use_distinct_service_types_when_namespace_unset(
        self, namespace
    ):
        """Test separately constructed default instances are isolated.

        Given:
            Two LanDiscovery instances constructed separately with an
            omitted or empty namespace
        When:
            Their publishers' service types are read
        Then:
            It should give each a different service type.
        """
        # Arrange
        a = LanDiscovery(namespace)
        b = LanDiscovery(namespace)

        # Act
        service_type_a = a.publisher.service_type
        service_type_b = b.publisher.service_type

        # Assert
        assert service_type_a != service_type_b

    @given(namespace=st.text(min_size=1))
    @settings(max_examples=100)
    def test_publisher_should_share_service_type_when_namespace_arbitrary(
        self, namespace
    ):
        """Test service type derivation is deterministic over namespaces.

        Given:
            Any non-empty namespace string, including arbitrary Unicode
            and whitespace
        When:
            Two LanDiscovery instances are constructed separately with
            that namespace and their publishers' service types are read
        Then:
            It should give both the same service type.
        """
        # Arrange
        a = LanDiscovery(namespace)
        b = LanDiscovery(namespace)

        # Act
        service_type_a = a.publisher.service_type
        service_type_b = b.publisher.service_type

        # Assert
        assert service_type_a == service_type_b

    def test_publisher_should_use_pinned_service_type_when_namespace_explicit(
        self,
    ):
        """Test a known namespace derives a fixed service type.

        Given:
            A LanDiscovery instance constructed with the namespace
            "my-namespace"
        When:
            Its publisher's service type is read
        Then:
            It should be "_wool-266ea5._tcp.local.", a value that
            does not vary with the process deriving it.
        """
        # Arrange
        discovery = LanDiscovery("my-namespace")

        # Act
        service_type = discovery.publisher.service_type

        # Assert
        assert service_type == "_wool-266ea5._tcp.local."

    def test_publisher_should_share_service_type_when_namespace_reused(self):
        """Test reusing a drawn namespace joins the original's service type.

        Given:
            A LanDiscovery instance constructed without a namespace, and
            a second instance constructed with the first's namespace
        When:
            Their publishers' service types are read
        Then:
            It should give both the same service type.
        """
        # Arrange
        original = LanDiscovery()
        reused = LanDiscovery(original.namespace)

        # Act
        service_type_original = original.publisher.service_type
        service_type_reused = reused.publisher.service_type

        # Assert
        assert service_type_reused == service_type_original

    @given(namespace=st.one_of(st.none(), st.just(""), st.text(min_size=1)))
    @settings(max_examples=100)
    def test_publisher_should_use_valid_dns_sd_service_type_when_namespace_arbitrary(
        self, namespace
    ):
        """Test derived service types are well-formed DNS-SD types.

        Given:
            A namespace that is omitted, empty, or any non-empty string,
            including arbitrary Unicode and whitespace
        When:
            A LanDiscovery instance is constructed with that namespace
            and its publisher's service type is read
        Then:
            It should be of the form ``_wool-<hash>._tcp.local.``, with
            ``<hash>`` in lowercase hex and a service label within the
            DNS-SD 15-character limit.
        """
        # Arrange
        discovery = LanDiscovery(namespace)

        # Act
        service_type = discovery.publisher.service_type

        # Assert
        match = re.fullmatch(r"_(wool-[0-9a-f]+)\._tcp\.local\.", service_type)
        assert match is not None
        assert len(match.group(1)) <= 15

    @given(namespace=st.one_of(st.none(), st.just(""), st.text(min_size=1)))
    @settings(max_examples=100)
    def test_pickle_should_preserve_namespace_when_namespace_arbitrary(self, namespace):
        """Test a pickled copy stays in the original's namespace.

        Given:
            A LanDiscovery instance constructed with an omitted, empty,
            or arbitrary non-empty namespace
        When:
            The instance is pickled and unpickled
        Then:
            It should have the original's namespace, compare equal to the
            original, and publish on the original's service type.
        """
        # Arrange
        discovery = LanDiscovery(namespace)

        # Act
        restored = pickle.loads(pickle.dumps(discovery))

        # Assert
        assert restored.namespace == discovery.namespace
        assert restored == discovery
        assert restored.publisher.service_type == discovery.publisher.service_type

    @given(namespace=st.one_of(st.none(), st.just(""), st.text(min_size=1)))
    @settings(max_examples=100)
    def test_publisher_should_preserve_service_type_when_pickled(self, namespace):
        """Test a pickled publisher stays on its instance's service type.

        Given:
            The publisher of a LanDiscovery instance constructed with an
            omitted, empty, or arbitrary non-empty namespace
        When:
            The publisher is pickled and unpickled
        Then:
            It should have the original publisher's service type.
        """
        # Arrange
        publisher = LanDiscovery(namespace).publisher

        # Act
        restored = pickle.loads(pickle.dumps(publisher))

        # Assert
        assert restored.service_type == publisher.service_type

    def test_subscriber_with_default_instance(self):
        """Test subscriber property returns Subscriber instance.

        Given:
            A LanDiscovery instance
        When:
            Accessing subscriber property
        Then:
            It should return a new Subscriber instance.
        """
        # Arrange
        discovery = LanDiscovery()

        # Act
        subscriber = discovery.subscriber

        # Assert
        assert isinstance(subscriber, DiscoverySubscriberLike)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pickled", [False, True], ids=["direct", "pickled"])
    async def test_subscriber_should_browse_own_service_type_when_namespace_omitted(
        self, subscriber_driver, pickled
    ):
        """Test a default instance's subscriber browses its publisher's type.

        Given:
            A LanDiscovery instance constructed without a namespace, and
            its subscriber, either as created or after a pickle round
            trip
        When:
            The subscriber is iterated
        Then:
            It should browse the service type that instance's publisher
            advertises on.
        """
        # Arrange
        discovery = LanDiscovery()
        subscriber = discovery.subscriber
        if pickled:
            subscriber = pickle.loads(pickle.dumps(subscriber))

        # Act
        iteration = asyncio.create_task(_collect(subscriber, 1))
        try:
            await asyncio.wait_for(subscriber_driver.browsing.wait(), timeout=2.0)
        finally:
            iteration.cancel()
            try:
                await iteration
            except asyncio.CancelledError:
                pass

        # Assert
        assert subscriber_driver.browsed == [discovery.publisher.service_type]

    @pytest.mark.asyncio
    async def test_subscribe_with_default_filter(self, worker_factory):
        """Test subscribe() propagates the constructor's default filter.

        Given:
            A LanDiscovery with a default filter
        When:
            subscribe() is called without a filter
        Then:
            It should use the default filter for the event stream.
        """

        # Arrange
        def predicate(w):
            return w.address.endswith(":50051")

        discovery = LanDiscovery(_TEST_NAMESPACE, filter=predicate)
        publisher = discovery.publisher
        subscriber = discovery.subscribe()

        worker_match = worker_factory(
            address="127.0.0.1:50051", tags=frozenset(["match"])
        )
        worker_no_match = worker_factory(
            address="127.0.0.1:9999", tags=frozenset(["no-match"])
        )

        events = []
        event_received = asyncio.Event()

        async def collect():
            async for event in subscriber:
                events.append(event)
                event_received.set()
                await asyncio.sleep(0.3)
                break

        # Act
        async with publisher:
            task = asyncio.create_task(collect())
            await asyncio.sleep(0.1)

            await publisher.publish("worker-added", worker_match)
            await publisher.publish("worker-added", worker_no_match)

            try:
                await asyncio.wait_for(event_received.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        # Assert
        assert len(events) >= 1
        assert all(e.metadata.address.endswith(":50051") for e in events)

    @pytest.mark.asyncio
    async def test_subscribe_with_explicit_filter(self, worker_factory):
        """Test subscribe(filter=predicate) uses the provided filter.

        Given:
            A LanDiscovery instance
        When:
            subscribe(filter=predicate) is called
        Then:
            It should use the provided filter for the event stream.
        """

        # Arrange
        def predicate(w):
            return w.address.endswith(":50051")

        discovery = LanDiscovery(_TEST_NAMESPACE)
        publisher = discovery.publisher
        subscriber = discovery.subscribe(filter=predicate)

        worker_match = worker_factory(
            address="127.0.0.1:50051", tags=frozenset(["match"])
        )
        worker_no_match = worker_factory(
            address="127.0.0.1:9999", tags=frozenset(["no-match"])
        )

        events = []
        event_received = asyncio.Event()

        async def collect():
            async for event in subscriber:
                events.append(event)
                event_received.set()
                await asyncio.sleep(0.3)
                break

        # Act
        async with publisher:
            task = asyncio.create_task(collect())
            await asyncio.sleep(0.1)

            await publisher.publish("worker-added", worker_match)
            await publisher.publish("worker-added", worker_no_match)

            try:
                await asyncio.wait_for(event_received.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        # Assert
        assert len(events) >= 1
        assert all(e.metadata.address.endswith(":50051") for e in events)

    @pytest.mark.asyncio
    async def test_subscriber_should_raise_to_every_iteration_when_link_local_escalated(
        self, namespaced_driver
    ):
        """Test an escalated link-local warning reaches pooled consumers.

        Given:
            Two concurrent iterations of the subscriber a LanDiscovery
            namespace hands out, under a warnings filter that escalates
            LinkLocalAdvertisementWarning to an error.
        When:
            A record whose only address is link-local IPv6 is
            announced in that namespace.
        Then:
            It should raise LinkLocalAdvertisementWarning in both
            iterations, since they share one underlying subscriber.
        """
        # Arrange
        discovery, driver = namespaced_driver
        link_local = _record(addresses=("fe80::1",))

        with warnings.catch_warnings():
            warnings.simplefilter("error", LinkLocalAdvertisementWarning)
            first = asyncio.create_task(_collect(discovery.subscriber, 1))
            second = asyncio.create_task(_collect(discovery.subscriber, 1))

            # Act
            await driver.added(link_local)
            outcomes = await asyncio.gather(first, second, return_exceptions=True)

        # Assert
        assert len(outcomes) == 2
        for outcome in outcomes:
            assert isinstance(outcome, LinkLocalAdvertisementWarning)
            assert link_local.name in str(outcome)

    @pytest.mark.asyncio
    async def test_subscribe_should_raise_through_filter_when_link_local_escalated(
        self, namespaced_driver
    ):
        """Test an escalated link-local warning passes through a filter.

        Given:
            An iteration of a filtered subscriber from a LanDiscovery
            namespace, under a warnings filter that escalates
            LinkLocalAdvertisementWarning to an error.
        When:
            A record whose only address is link-local IPv6 is
            announced in that namespace.
        Then:
            It should raise LinkLocalAdvertisementWarning to the
            consumer rather than the filter swallowing it.
        """
        # Arrange
        discovery, driver = namespaced_driver
        subscriber = discovery.subscribe(lambda worker: True)
        link_local = _record(addresses=("fe80::1",))

        with warnings.catch_warnings():
            warnings.simplefilter("error", LinkLocalAdvertisementWarning)
            collected = asyncio.create_task(_collect(subscriber, 1))

            # Act
            await driver.added(link_local)

            # Assert
            with pytest.raises(LinkLocalAdvertisementWarning, match=link_local.name):
                await collected


class TestLanDiscoveryPublisher:
    """Tests for LanDiscovery.Publisher class.

    Fully qualified name:
    wool.runtime.discovery.lan.LanDiscovery.Publisher
    """

    def test_bind_host_with_default_value(self):
        """Test bind_host prescribes the wildcard address.

        Given:
            A LanDiscovery Publisher
        When:
            The bind_host attribute is accessed
        Then:
            It should be "0.0.0.0" so advertised workers accept
            off-host connections.
        """
        # Act
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Assert
        assert publisher.bind_host == "0.0.0.0"

    def test_aiozc_with_uninitialized_publisher(self):
        """Test aiozc is None before entering async context.

        Given:
            A Publisher instance
        When:
            aiozc attribute is accessed before entering context
        Then:
            It should be None.
        """
        # Act
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Assert
        assert publisher.aiozc is None

    @pytest.mark.asyncio
    async def test___aenter___and___aexit___lifecycle(self):
        """Test Publisher async context manager lifecycle.

        Given:
            A Publisher instance
        When:
            Used as an async context manager via async with
        Then:
            It should initialize aiozc on entry and set to None on
            exit.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act & assert
        async with publisher:
            assert publisher.aiozc is not None

        assert publisher.aiozc is None

    @pytest.mark.asyncio
    async def test_publish_worker_added(self, metadata):
        """Test publish("worker-added") registers service.

        Given:
            An initialized Publisher
        When:
            publish("worker-added", metadata) is called
        Then:
            It should register the worker as a DNS-SD service.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)

            # Assert
            service_name = f"{metadata.uid}.{_TEST_SERVICE_TYPE}"
            assert publisher.aiozc is not None
            service_info = await publisher.aiozc.async_get_service_info(
                _TEST_SERVICE_TYPE,
                service_name,
            )
            assert service_info is not None
            assert service_info.port == int(metadata.address.split(":")[1])

    @pytest.mark.asyncio
    async def test_publish_worker_dropped(self, metadata):
        """Test publish("worker-dropped") unregisters service.

        Given:
            A published worker
        When:
            publish("worker-dropped", metadata) is called
        Then:
            It should unregister the worker service.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)
            assert str(metadata.uid) in publisher.services

            await publisher.publish("worker-dropped", metadata)

            # Assert
            assert str(metadata.uid) not in publisher.services

    @pytest.mark.asyncio
    async def test_publish_worker_updated(self, metadata):
        """Test publish("worker-updated") updates service properties.

        Given:
            A published worker
        When:
            publish("worker-updated", updated_metadata) is called
        Then:
            It should update the worker service properties.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        updated_worker = WorkerMetadata(
            uid=metadata.uid,
            address=metadata.address,
            pid=metadata.pid,
            version="2.0.0",
            tags=frozenset(["updated"]),
            extra=MappingProxyType({"new": "data"}),
        )

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)
            await publisher.publish("worker-updated", updated_worker)

            # Assert
            service_info = publisher.services[str(metadata.uid)]
            properties = service_info.decoded_properties
            assert properties["version"] == "2.0.0"

    @pytest.mark.asyncio
    async def test_publish_with_uninitialized_publisher(self, metadata):
        """Test publish() when publisher not initialized.

        Given:
            A Publisher not inside an async context
        When:
            publish("worker-added", metadata) is called
        Then:
            It should raise RuntimeError.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act & assert
        with pytest.raises(RuntimeError, match="not properly initialized"):
            await publisher.publish("worker-added", metadata)

    @pytest.mark.asyncio
    async def test_publish_with_invalid_event_type(self, metadata):
        """Test publish() with unexpected event type.

        Given:
            An initialized Publisher
        When:
            publish("invalid-type", metadata) is called
        Then:
            It should raise RuntimeError.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act & assert
        async with publisher:
            with pytest.raises(
                RuntimeError,
                match="Unexpected discovery event type",
            ):
                await publisher.publish(
                    "invalid-type",
                    metadata,  # type: ignore
                )

    @pytest.mark.asyncio
    async def test_services_with_published_worker(self, metadata):
        """Test services attribute tracks published workers.

        Given:
            A Publisher with a published worker
        When:
            services attribute is accessed
        Then:
            It should contain the published worker's ServiceInfo
            keyed by UID string.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)

            # Assert
            assert str(metadata.uid) in publisher.services
            service_info = publisher.services[str(metadata.uid)]
            assert service_info is not None
            assert b"pid" in service_info.properties

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_explicit_advertise_host(
        self, mock_zeroconf, metadata
    ):
        """Test publish substitutes an explicit advertise_host.

        Given:
            A Publisher with advertise_host set to a concrete address
            and a worker bound to a different host
        When:
            publish("worker-added", metadata) is called
        Then:
            It should advertise the advertise_host verbatim while
            keeping the worker's port.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host="10.1.2.3")

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)

            # Assert
            service_info = publisher.services[str(metadata.uid)]
            assert service_info.addresses == [socket.inet_aton("10.1.2.3")]
            assert service_info.port == 50051

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_callable_advertise_host(
        self, mock_zeroconf, worker_factory
    ):
        """Test publish resolves a callable advertise_host lazily once.

        Given:
            A Publisher with a callable advertise_host and two workers
        When:
            Both workers are published
        Then:
            It should invoke the callable only at first publish,
            exactly once, and advertise its result for both workers.
        """
        # Arrange
        calls = []

        def resolve() -> str:
            calls.append(1)
            return "10.9.8.7"

        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host=resolve)
        first = worker_factory("127.0.0.1:5001")
        second = worker_factory("127.0.0.1:5002")

        # Act
        async with publisher:
            await publisher.publish("worker-added", first)
            await publisher.publish("worker-added", second)

            # Assert
            assert len(calls) == 1
            for worker in (first, second):
                service_info = publisher.services[str(worker.uid)]
                assert service_info.addresses == [socket.inet_aton("10.9.8.7")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "bind_address",
        [
            "0.0.0.0:50051",
            "[::]:50051",
            "[0:0:0:0:0:0:0:0]:50051",
            ":::50051",
            ":50051",
        ],
    )
    async def test_publish_worker_added_with_wildcard_bind_host(
        self, mock_zeroconf, mock_route_probe, worker_factory, bind_address
    ):
        """Test publish auto-resolves every wildcard bind form.

        Given:
            A Publisher with no advertise_host and a worker bound to a
            wildcard address — IPv4, bracketed IPv6, bare IPv6, or an
            empty host
        When:
            publish("worker-added", metadata) is called
        Then:
            It should advertise the routable address resolved from
            the default-route interface instead of the wildcard.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory(bind_address)

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton("192.0.2.7")]
            assert service_info.port == 50051

    @pytest.mark.parametrize("advertise_host", ["0.0.0.0", "::", "::0", ""])
    def test___init___with_wildcard_advertise_host(self, advertise_host):
        """Test the Publisher rejects a wildcard advertise_host eagerly.

        Given:
            A wildcard or empty advertise_host string
        When:
            The Publisher is instantiated
        Then:
            It should raise ValueError at construction because a
            wildcard is never a connectable advertised address.
        """
        # Act & assert
        with pytest.raises(ValueError, match="wildcard or empty"):
            LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host=advertise_host)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("resolved_host", ["0.0.0.0", "::", "::0", ""])
    async def test_publish_worker_added_with_callable_returning_wildcard_host(
        self, mock_zeroconf, metadata, resolved_host
    ):
        """Test publish rejects a callable yielding a wildcard host.

        Given:
            A Publisher with a callable advertise_host returning a
            wildcard or empty string
        When:
            publish("worker-added", metadata) is called
        Then:
            It should raise ValueError because a wildcard is never a
            connectable advertised address.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(
            _TEST_SERVICE_TYPE, advertise_host=lambda: resolved_host
        )

        # Act & assert
        async with publisher:
            with pytest.raises(ValueError, match="wildcard or empty"):
                await publisher.publish("worker-added", metadata)

    @pytest.mark.asyncio
    async def test_publish_with_wildcard_bind_across_repeated_events(
        self, mock_zeroconf, mock_route_probe, worker_factory
    ):
        """Test publish caches the auto-resolved host across events.

        Given:
            A Publisher with no advertise_host and wildcard-bound
            workers
        When:
            A worker is added, updated, and a second worker is added
        Then:
            It should open the default-route probe exactly once and
            reuse the cached address for every subsequent event.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        first = worker_factory("0.0.0.0:5001")
        updated_first = WorkerMetadata(
            uid=first.uid,
            address=first.address,
            pid=first.pid,
            version="2.0.0",
            tags=frozenset(["updated"]),
            extra=MappingProxyType({}),
        )
        second = worker_factory("0.0.0.0:5002")
        mock_route_probe.assert_not_called()

        # Act
        async with publisher:
            await publisher.publish("worker-added", first)
            await publisher.publish("worker-updated", updated_first)
            await publisher.publish("worker-added", second)

            # Assert
            assert mock_route_probe.call_count == 1
            for worker in (first, second):
                service_info = publisher.services[str(worker.uid)]
                assert service_info.addresses == [socket.inet_aton("192.0.2.7")]

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_concrete_bind_host(
        self, mock_zeroconf, mock_route_probe, worker_factory
    ):
        """Test publish advertises a concrete bind host verbatim.

        Given:
            A Publisher with no advertise_host and a worker bound to a
            concrete non-loopback address
        When:
            publish("worker-added", metadata) is called
        Then:
            It should advertise the bind host verbatim and never open
            the default-route probe.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("192.0.2.50:50051")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton("192.0.2.50")]
            mock_route_probe.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_loopback_bind_host(
        self, mock_zeroconf, worker_factory
    ):
        """Test publish with a loopback bind and no advertise_host.

        Given:
            A Publisher with no advertise_host and a worker bound to
            127.0.0.1
        When:
            publish("worker-added", metadata) is called
        Then:
            It should emit LoopbackAdvertisementWarning, since
            off-host subscribers cannot reach the advertised address.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("127.0.0.1:5001")

        # Act & assert
        async with publisher:
            with pytest.warns(LoopbackAdvertisementWarning, match="loopback"):
                await publisher.publish("worker-added", worker)

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_explicit_loopback_advertise_host(
        self, mock_zeroconf, worker_factory
    ):
        """Test publish with an explicitly loopback advertise_host.

        Given:
            A Publisher with advertise_host="127.0.0.1" set explicitly
        When:
            publish("worker-added", metadata) is called
        Then:
            It should not emit LoopbackAdvertisementWarning — an
            explicit advertise_host is a deliberate choice.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(
            _TEST_SERVICE_TYPE, advertise_host="127.0.0.1"
        )
        worker = worker_factory("127.0.0.1:5001")

        # Act & assert
        async with publisher:
            with warnings.catch_warnings():
                warnings.simplefilter("error", LoopbackAdvertisementWarning)
                await publisher.publish("worker-added", worker)

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_advertise_host_and_wildcard_bind(
        self, mock_zeroconf, mock_route_probe, worker_factory
    ):
        """Test publish prefers an explicit host over auto-resolution.

        Given:
            A Publisher with an explicit advertise_host and a worker
            bound to the wildcard address
        When:
            publish("worker-added", metadata) is called
        Then:
            It should advertise the advertise_host and never open the
            default-route probe.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host="10.0.0.9")
        worker = worker_factory("0.0.0.0:5001")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton("10.0.0.9")]
            mock_route_probe.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_worker_updated_with_unknown_worker_and_advertise_host(
        self, mock_zeroconf, worker_factory
    ):
        """Test update of an unknown worker registers substituted host.

        Given:
            A Publisher with an explicit advertise_host and a worker
            that was never added
        When:
            publish("worker-updated", metadata) is called
        Then:
            It should fall through to registration with the
            advertise_host substituted into the advertised record.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host="10.1.2.3")
        worker = worker_factory("127.0.0.1:5001")

        # Act
        async with publisher:
            await publisher.publish("worker-updated", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton("10.1.2.3")]

    @pytest.mark.asyncio
    async def test_publish_worker_updated_with_known_worker_and_advertise_host(
        self, mock_zeroconf, worker_factory
    ):
        """Test update of a known worker keeps the substituted host.

        Given:
            A Publisher with an explicit advertise_host and a worker
            that was already added
        When:
            publish("worker-updated", metadata) is called with changed
            properties
        Then:
            It should keep the substituted address on the updated
            record while the properties reflect the new metadata.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host="10.1.2.3")
        worker = worker_factory("127.0.0.1:5001")
        updated = WorkerMetadata(
            uid=worker.uid,
            address=worker.address,
            pid=worker.pid,
            version="2.0.0",
            tags=frozenset(["updated"]),
            extra=MappingProxyType({}),
        )

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)
            await publisher.publish("worker-updated", updated)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton("10.1.2.3")]
            assert service_info.decoded_properties["version"] == "2.0.0"

    @pytest.mark.asyncio
    async def test_publish_worker_dropped_with_unknown_worker(
        self, mock_zeroconf, metadata
    ):
        """Test drop of a never-added worker.

        Given:
            An initialized Publisher with no published workers
        When:
            publish("worker-dropped", metadata) is called
        Then:
            It should return without error and never unregister a
            service.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)

        # Act
        async with publisher:
            await publisher.publish("worker-dropped", metadata)

            # Assert
            assert publisher.services == {}
            mock_zeroconf.async_unregister_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_malformed_address(
        self, mock_zeroconf, worker_factory
    ):
        """Test publish with an address missing the port separator.

        Given:
            An initialized Publisher and a worker whose address has no
            port separator
        When:
            publish("worker-added", metadata) is called
        Then:
            It should raise ValueError rather than misread the address
            as a wildcard bind.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("50051")

        # Act & assert
        async with publisher:
            with pytest.raises(ValueError, match="port separator"):
                await publisher.publish("worker-added", worker)

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_raising_callable_advertise_host(
        self, mock_zeroconf, metadata
    ):
        """Test publish with a callable advertise_host that raises.

        Given:
            A Publisher whose callable advertise_host raises an
            exception
        When:
            publish("worker-added", metadata) is called
        Then:
            It should propagate the exception and register nothing.
        """

        # Arrange
        def resolve() -> str:
            raise OSError("resolution backend unavailable")

        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE, advertise_host=resolve)

        # Act & assert
        async with publisher:
            with pytest.raises(OSError, match="resolution backend unavailable"):
                await publisher.publish("worker-added", metadata)

            assert publisher.services == {}
            mock_zeroconf.async_register_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_failing_route_probe(
        self, mocker: MockerFixture, mock_zeroconf, worker_factory
    ):
        """Test publish when the default-route probe fails.

        Given:
            A Publisher with no advertise_host, a wildcard-bound worker,
            and a host without a default route (the probe socket's
            connect raises OSError)
        When:
            publish("worker-added", metadata) is called
        Then:
            It should raise AdvertiseHostError naming the
            advertise_host remedy and register nothing.
        """
        # Arrange
        probe = mocker.MagicMock()
        probe.connect.side_effect = OSError("Network is unreachable")
        mocker.patch.object(socket, "socket", return_value=probe)
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("0.0.0.0:5001")

        # Act & assert
        async with publisher:
            with pytest.raises(AdvertiseHostError, match="advertise_host"):
                await publisher.publish("worker-added", worker)

            assert publisher.services == {}
            mock_zeroconf.async_register_service.assert_not_called()

    @pytest.mark.parametrize(
        ("advertise_host", "bind_address"),
        [(None, "[fd00::1]:50051"), ("fd00::1", "0.0.0.0:50051")],
        ids=["bind-host", "advertise-host"],
    )
    @pytest.mark.asyncio
    async def test_publish_should_advertise_a_bracketed_address_when_host_is_ipv6(
        self, worker_factory, advertise_host, bind_address
    ):
        """Test an IPv6-advertised worker is discoverable by a subscriber.

        Given:
            A Publisher and Subscriber on the same host, and a worker
            whose advertised host is the routable IPv6 literal
            ``fd00::1``, either as its bracketed bind host or through
            an advertise_host over an IPv4 wildcard bind
        When:
            The worker is published and the subscriber is iterated
        Then:
            It should yield a worker-added event whose address is the
            IPv6 host bracketed with the worker's port.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(
            _TEST_SERVICE_TYPE, advertise_host=advertise_host
        )
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        worker = worker_factory(bind_address)

        events = []
        worker_discovered = asyncio.Event()

        async def collect():
            async for event in subscriber:
                events.append(event)
                if event.metadata.uid == worker.uid:
                    worker_discovered.set()
                    break

        # Act
        async with publisher:
            task = asyncio.create_task(collect())
            await asyncio.sleep(0.1)
            await publisher.publish("worker-added", worker)

            try:
                await asyncio.wait_for(worker_discovered.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pytest.fail("IPv6 worker not discovered within timeout")
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        # Assert
        (event,) = [e for e in events if e.metadata.uid == worker.uid]
        assert event.type == "worker-added"
        assert event.metadata.address == "[fd00::1]:50051"

    @pytest.mark.asyncio
    async def test_publish_worker_added_with_hostname_advertise_host(
        self, mocker: MockerFixture, mock_zeroconf, metadata
    ):
        """Test publish resolves a hostname advertise_host.

        Given:
            A Publisher whose advertise_host is a hostname and a DNS
            resolver returning a concrete address
        When:
            publish("worker-added", metadata) is called
        Then:
            It should advertise the resolved address.
        """
        # Arrange
        mocker.patch.object(socket, "gethostbyname", return_value="203.0.113.5")
        publisher = LanDiscovery.Publisher(
            _TEST_SERVICE_TYPE, advertise_host="node1.example.com"
        )

        # Act
        async with publisher:
            await publisher.publish("worker-added", metadata)

            # Assert
            service_info = publisher.services[str(metadata.uid)]
            assert service_info.addresses == [socket.inet_aton("203.0.113.5")]

    @given(
        advertise_host=st.ip_addresses(v=4).map(str).filter(lambda h: h != "0.0.0.0"),
        bind_host=st.one_of(
            st.ip_addresses(v=4).map(str),
            st.sampled_from(["0.0.0.0", "[::]", ""]),
        ),
        port=st.integers(min_value=1, max_value=65535),
    )
    @settings(
        max_examples=25,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_publish_with_arbitrary_advertise_host_and_bind(
        self,
        mock_zeroconf,
        mock_route_probe,
        worker_factory,
        advertise_host,
        bind_host,
        port,
    ):
        """Test advertise_host substitution over the IPv4 domain.

        Given:
            Any non-wildcard IPv4 advertise_host, any bind host
            (concrete or wildcard), and any port
        When:
            A worker bound to that address is published with that
            advertise_host
        Then:
            It should advertise exactly the advertise_host with the
            worker's port preserved.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(
            _TEST_SERVICE_TYPE, advertise_host=advertise_host
        )
        worker = worker_factory(f"{bind_host}:{port}")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton(advertise_host)]
            assert service_info.port == port

    @given(
        bind_host=st.ip_addresses(v=4)
        .map(str)
        .filter(lambda h: h not in ("0.0.0.0", "192.0.2.7")),
        port=st.integers(min_value=1, max_value=65535),
    )
    @settings(
        max_examples=25,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test_publish_with_arbitrary_concrete_bind_host(
        self, mock_zeroconf, mock_route_probe, worker_factory, bind_host, port
    ):
        """Test verbatim advertisement over the concrete IPv4 domain.

        Given:
            Any concrete non-wildcard IPv4 bind host (excluding the
            probe sentinel) and any port, with no advertise_host
        When:
            A worker bound to that address is published
        Then:
            It should advertise the bind host verbatim — never the
            probe's sentinel address — with the port preserved.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory(f"{bind_host}:{port}")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.addresses == [socket.inet_aton(bind_host)]
            assert service_info.port == port

    @pytest.mark.asyncio
    async def test_publish_should_advertise_the_declared_identity(
        self, mock_zeroconf, worker_factory
    ):
        """Test a worker's advertised identity reaches the TXT record.

        Given:
            A publisher and a worker declaring a logical identity.
        When:
            The worker is published.
        Then:
            The registered record should carry that identity, so a
            subscriber can read it back.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("127.0.0.1:5001", identity="alpha.svc")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.decoded_properties["identity"] == "alpha.svc"

    @pytest.mark.asyncio
    async def test_publish_should_raise_when_the_identity_exceeds_the_txt_limit(
        self, mock_zeroconf, worker_factory
    ):
        """Test an identity too large for a TXT record fails loudly.

        Given:
            A publisher and a worker declaring an identity longer than a
            single DNS-SD TXT string can hold.
        When:
            The worker is published.
        Then:
            It should raise rather than truncate, since a silently
            shortened name would be advertised as a peer identity a
            client then pins and cannot verify.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("127.0.0.1:5001", identity="a" * 250)

        # Act & assert
        async with publisher:
            with pytest.raises(ValueError, match="range"):
                await publisher.publish("worker-added", worker)

    @pytest.mark.asyncio
    async def test_publish_should_advertise_a_valueless_identity_when_none_declared(
        self, mock_zeroconf, worker_factory
    ):
        """Test a worker declaring no identity advertises a valueless key.

        Given:
            A publisher and a worker declaring no identity.
        When:
            The worker is published.
        Then:
            The record's identity property should be None. Zeroconf
            encodes that as a valueless TXT key rather than omitting
            it, and a subscriber reads it back as no identity at all.
        """
        # Arrange
        publisher = LanDiscovery.Publisher(_TEST_SERVICE_TYPE)
        worker = worker_factory("127.0.0.1:5001")

        # Act
        async with publisher:
            await publisher.publish("worker-added", worker)

            # Assert
            service_info = publisher.services[str(worker.uid)]
            assert service_info.decoded_properties["identity"] is None


class TestLanDiscoverySubscriber:
    """Tests for LanDiscovery.Subscriber class.

    These drive the subscriber's own translation of service records
    into `DiscoveryEvent` values through a stand-in for the mDNS
    network — see the ``subscriber_driver`` fixture. What actually
    crosses the wire between a publisher and a subscriber is proved in
    ``tests/integration/test_lan_discovery.py``.

    Fully qualified name:
    wool.runtime.discovery.lan.LanDiscovery.Subscriber
    """

    @pytest.mark.asyncio
    async def test___aiter___should_yield_worker_added_for_a_new_record(
        self, subscriber_driver
    ):
        """Test a newly announced service becomes a worker-added event.

        Given:
            A subscriber being iterated, and a service record for a
            worker it has not seen.
        When:
            The record is announced.
        Then:
            It should yield a worker-added event carrying that worker's
            deserialized metadata.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        record = _record(uid, port=50051)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(record)
        (event,) = await collected

        # Assert
        assert event.type == "worker-added"
        assert event.metadata.uid == uid
        assert event.metadata.address == "127.0.0.1:50051"

    @pytest.mark.asyncio
    async def test___aiter___should_yield_worker_dropped_when_a_record_withdraws(
        self, subscriber_driver
    ):
        """Test withdrawing a tracked service becomes a worker-dropped event.

        Given:
            A subscriber that has already yielded a worker-added event
            for a record.
        When:
            That record is withdrawn.
        Then:
            It should yield a worker-dropped event for the same worker,
            since the subscriber tracks what it has admitted.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        record = _record(uid)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 2))
        await subscriber_driver.added(record)
        await subscriber_driver.removed(record)
        added, dropped = await collected

        # Assert
        assert added.type == "worker-added"
        assert dropped.type == "worker-dropped"
        assert dropped.metadata.uid == uid

    @pytest.mark.asyncio
    async def test___aiter___should_yield_worker_updated_for_a_tracked_record(
        self, subscriber_driver
    ):
        """Test re-announcing a tracked service becomes a worker-updated event.

        Given:
            A subscriber that has already yielded a worker-added event
            for a record.
        When:
            The same record is re-announced with changed properties.
        Then:
            It should yield a worker-updated event carrying the new
            values, rather than a second worker-added.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 2))
        await subscriber_driver.added(_record(uid, version="1.0.0"))
        await subscriber_driver.updated(_record(uid, version="2.0.0"))
        added, updated = await collected

        # Assert
        assert added.type == "worker-added"
        assert updated.type == "worker-updated"
        assert updated.metadata.version == "2.0.0"

    @pytest.mark.asyncio
    async def test___aiter___should_promote_an_update_for_an_untracked_record(
        self, subscriber_driver
    ):
        """Test an update for a worker never added arrives as an addition.

        Given:
            A subscriber that has seen no record for a worker.
        When:
            An update is announced for it, as happens when the
            subscriber starts after the worker did.
        Then:
            It should yield worker-added rather than worker-updated, so
            a late subscriber still learns the worker exists.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.updated(_record(uid))
        (event,) = await collected

        # Assert
        assert event.type == "worker-added"
        assert event.metadata.uid == uid

    @pytest.mark.parametrize(
        ("uid", "properties"),
        [
            (None, {"pid": None, "version": None}),
            (None, {"addresses": ()}),
            (None, {"pid": "not-a-pid"}),
            (None, {"tags": "[unterminated"}),
            (None, {"extra": "{unterminated"}),
            ("not-a-uuid", {}),
            (None, {"tags": "5"}),
            (None, {"tags": '"ab"'}),
            (None, {"tags": "[[1]]"}),
            (None, {"tags": "[1, 2]"}),
            (None, {"extra": "[1, 2]"}),
            (None, {"extra": '"s"'}),
        ],
        ids=[
            "missing-required",
            "no-address",
            "non-int-pid",
            "invalid-tags-json",
            "invalid-extra-json",
            "non-uuid-name",
            "tags-number",
            "tags-string",
            "tags-nested",
            "tags-non-string",
            "extra-list",
            "extra-string",
        ],
    )
    @pytest.mark.parametrize("announce", ["added", "updated"])
    @pytest.mark.asyncio
    async def test___aiter___should_skip_and_log_a_malformed_record(
        self, subscriber_driver, caplog, announce, uid, properties
    ):
        """Test an unparsable announcement is reported without breaking the stream.

        Given:
            A subscriber being iterated, and a record that lacks a
            required property or an address, or carries a value that
            fails to parse: a non-integer pid, tags or extra that is
            not JSON of the expected shape, or a service name that
            does not start with a UUID.
        When:
            The malformed record is announced as a new or changed
            service, followed by a valid one.
        Then:
            It should yield only the valid worker, so one bad
            announcement cannot stall discovery for the rest, and log
            one WARNING without a traceback, carrying the backend, the
            ``malformed`` reason, and the service name as structured
            fields.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        malformed = _record(uid, **properties)
        good = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await getattr(subscriber_driver, announce)(malformed)
        await subscriber_driver.added(_record(good))
        (event,) = await collected

        # Assert
        assert event.metadata.uid == good
        (record,) = _logged(caplog)
        assert record.levelno == logging.WARNING
        assert getattr(record, "wool.discovery.backend") == "lan"
        assert getattr(record, "wool.discovery.reason") == "malformed"
        assert getattr(record, "wool.discovery.service") == malformed.name
        assert record.exc_info is None

    @pytest.mark.asyncio
    async def test___aiter___should_yield_a_bracketed_address_when_record_ipv6_only(
        self, subscriber_driver
    ):
        """Test an IPv6-only record surfaces with a dialable address.

        Given:
            A subscriber being iterated, and a record whose only
            address is a routable IPv6 address.
        When:
            The record is announced.
        Then:
            It should yield a worker-added event whose address is the
            bracketed ``[host]:port`` form.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(_record(uid, port=50051, addresses=("fd00::1",)))
        (event,) = await collected

        # Assert
        assert event.type == "worker-added"
        assert event.metadata.uid == uid
        assert event.metadata.address == "[fd00::1]:50051"

    @pytest.mark.asyncio
    async def test___aiter___should_prefer_ipv4_when_record_has_both_families(
        self, subscriber_driver
    ):
        """Test a dual-stack record surfaces its IPv4 address.

        Given:
            A subscriber being iterated, and a record listing an IPv6
            address ahead of an IPv4 address.
        When:
            The record is announced.
        Then:
            It should yield a worker-added event carrying the IPv4
            address.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(
            _record(uid, port=50051, addresses=("fd00::1", "10.0.0.5"))
        )
        (event,) = await collected

        # Assert
        assert event.metadata.address == "10.0.0.5:50051"

    @given(
        addresses=_addresses_including(
            _ipv4, st.one_of(_ipv4, _routable_ipv6, _link_local_ipv6)
        ),
        port=_ports,
    )
    @settings(
        max_examples=30,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_yield_first_ipv4_when_record_has_any_ipv4(
        self,
        subscriber_driver_factory,
        addresses,
        port,
    ):
        """Test IPv4 selection over arbitrary mixed-family records.

        Given:
            Any record whose addresses mix IPv4, routable IPv6, and
            link-local IPv6 in any order and include at least one IPv4
            address, advertised on any port.
        When:
            The record is announced to an iterating subscriber.
        Then:
            It should yield the worker at the first IPv4 address in
            record order, with the record's port.
        """
        # Arrange
        subscriber_driver = subscriber_driver_factory()
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        record = _record(uid, port=port, addresses=tuple(str(a) for a in addresses))
        expected = next(a for a in addresses if a.version == 4)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(record)
        (event,) = await collected

        # Assert
        assert event.metadata.uid == uid
        assert event.metadata.address == f"{expected}:{port}"

    @given(
        addresses=_addresses_including(
            _routable_ipv6, st.one_of(_routable_ipv6, _link_local_ipv6)
        ),
        port=_ports,
    )
    @settings(
        max_examples=30,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_yield_first_routable_ipv6_when_record_has_no_ipv4(
        self,
        subscriber_driver_factory,
        addresses,
        port,
    ):
        """Test IPv6 fallback selection over arbitrary IPv6-only records.

        Given:
            Any record with no IPv4 address whose IPv6 addresses mix
            routable and link-local addresses in any order and include
            at least one routable address, advertised on any port.
        When:
            The record is announced to an iterating subscriber.
        Then:
            It should yield the worker at the first routable IPv6
            address in record order, bracketed as ``[host]:port``, and
            the bracketed host should parse back to that address.
        """
        # Arrange
        subscriber_driver = subscriber_driver_factory()
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        record = _record(uid, port=port, addresses=tuple(str(a) for a in addresses))
        expected = next(a for a in addresses if not a.is_link_local)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(record)
        (event,) = await collected

        # Assert
        host, _, advertised_port = event.metadata.address.rpartition(":")
        assert event.metadata.uid == uid
        assert host.startswith("[") and host.endswith("]")
        assert socket.inet_pton(socket.AF_INET6, host[1:-1]) == expected.packed
        assert int(advertised_port) == port

    @pytest.mark.parametrize(
        ("lookup", "level", "reason"),
        [
            (_unresolvable_lookup, logging.DEBUG, "unresolvable"),
            (_malformed_lookup, logging.WARNING, "malformed"),
            (_failing_lookup, logging.ERROR, "error"),
        ],
        ids=["unresolvable", "malformed", "error"],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_keep_last_metadata_when_an_update_is_skipped(
        self, subscriber_driver, caplog, mocker: MockerFixture, lookup, level, reason
    ):
        """Test a skipped update leaves a tracked worker as it was.

        Given:
            A subscriber that has already yielded a worker-added event
            for a record, and a re-announcement of that record whose
            lookup is unresolvable, malformed, or fails unexpectedly.
        When:
            The re-announcement arrives, and the record is then
            withdrawn.
        Then:
            It should log one record at the level the skip reason
            calls for, yield no worker-updated event, and yield a
            worker-dropped event carrying the originally added
            metadata.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        original = _record(uid, version="1.0.0")
        collected = asyncio.create_task(_collect(subscriber, 2))
        await subscriber_driver.added(original)
        mocker.patch.object(subscriber_driver, "resolve", side_effect=lookup)

        # Act
        await subscriber_driver.updated(_record(uid, version="2.0.0"))
        await subscriber_driver.removed(original)
        added, dropped = await collected

        # Assert
        assert added.type == "worker-added"
        assert dropped.type == "worker-dropped"
        assert dropped.metadata == added.metadata
        assert dropped.metadata.version == "1.0.0"
        (record,) = _logged(caplog)
        assert record.levelno == level
        assert getattr(record, "wool.discovery.backend") == "lan"
        assert getattr(record, "wool.discovery.reason") == reason
        assert getattr(record, "wool.discovery.service") == original.name

    @given(prop=st.sampled_from(["tags", "extra"]), value=_json_values)
    @settings(
        max_examples=30,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_admit_a_record_only_when_tags_and_extra_fit(
        self, subscriber_driver_factory, caplog, prop, value
    ):
        """Test the shape rule for tags and extra over arbitrary JSON.

        Given:
            A subscriber being iterated, and a record whose tags or
            extra property is any JSON value: scalars, arrays and
            objects, nested.
        When:
            The record is announced, followed by a valid one.
        Then:
            It should yield the record's worker exactly when tags is
            an array of strings or extra is an object, and otherwise
            skip it with one ``malformed`` WARNING, still yielding the
            valid worker.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        caplog.clear()
        subscriber_driver = subscriber_driver_factory()
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        candidate = uuid.uuid4()
        sentinel = uuid.uuid4()
        if prop == "tags":
            fits = isinstance(value, list) and all(isinstance(t, str) for t in value)
        else:
            fits = isinstance(value, dict)
        encoded = json.dumps(value)
        # A TXT entry is "key=value" in at most 255 bytes; a longer one
        # cannot be advertised at all, so it is not a shape the
        # subscriber can be handed.
        assume(len(f"{prop}={encoded}".encode()) <= 255)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 2 if fits else 1))
        await subscriber_driver.added(_record(candidate, **{prop: encoded}))
        await subscriber_driver.added(_record(sentinel))
        events = await collected

        # Assert
        assert [e.metadata.uid for e in events] == (
            [candidate, sentinel] if fits else [sentinel]
        )
        assert [getattr(r, "wool.discovery.reason") for r in _logged(caplog)] == (
            [] if fits else ["malformed"]
        )

    @pytest.mark.asyncio
    async def test___aiter___should_log_nothing_when_records_decode(
        self, subscriber_driver, caplog
    ):
        """Test a record that decodes leaves no trace on the LAN logger.

        Given:
            A subscriber being iterated, and a valid record carrying
            tags and extra properties.
        When:
            The record is added, updated, and withdrawn.
        Then:
            It should yield worker-added, worker-updated, and
            worker-dropped events and log nothing on the LAN
            discovery logger at any level.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        record = _record(uid, tags='["gpu"]', extra='{"zone": "a"}')

        # Act
        collected = asyncio.create_task(_collect(subscriber, 3))
        await subscriber_driver.added(record)
        await subscriber_driver.updated(_record(uid, version="2.0.0"))
        await subscriber_driver.removed(record)
        events = await collected

        # Assert
        assert [e.type for e in events] == [
            "worker-added",
            "worker-updated",
            "worker-dropped",
        ]
        assert events[0].metadata.tags == frozenset({"gpu"})
        assert _logged(caplog) == []

    @pytest.mark.parametrize(
        ("lookup", "level", "reason"),
        [
            (_unresolvable_lookup, logging.DEBUG, "unresolvable"),
            (_failing_lookup, logging.ERROR, "error"),
        ],
        ids=["unresolvable", "error"],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_log_and_skip_when_a_lookup_yields_no_worker(
        self, subscriber_driver, caplog, mocker: MockerFixture, lookup, level, reason
    ):
        """Test a lookup that yields no worker is reported without breaking the stream.

        Given:
            A subscriber being iterated, and a service whose info
            lookup returns nothing or raises an unexpected error.
        When:
            The service is announced, followed by a valid one.
        Then:
            It should log one record at the level the skip reason
            calls for, with the failure's traceback only for an
            unexpected error, and still yield the valid worker.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        skipped = _record()
        uid = uuid.uuid4()
        collected = asyncio.create_task(_collect(subscriber, 1))
        patch = mocker.patch.object(subscriber_driver, "resolve", side_effect=lookup)

        # Act
        await subscriber_driver.added(skipped)
        mocker.stop(patch)
        await subscriber_driver.added(_record(uid))
        (event,) = await collected

        # Assert
        assert event.metadata.uid == uid
        (record,) = _logged(caplog)
        assert record.levelno == level
        assert getattr(record, "wool.discovery.reason") == reason
        assert getattr(record, "wool.discovery.service") == skipped.name
        assert (record.exc_info is not None) == (reason == "error")

    @pytest.mark.parametrize("announce", ["added", "updated"])
    @pytest.mark.asyncio
    async def test___aiter___should_warn_and_skip_when_record_only_link_local(
        self, subscriber_driver, caplog, announce
    ):
        """Test a link-local-only record is reported and skipped.

        Given:
            A subscriber being iterated that has seen no record for a
            worker, and a record for it whose only address is a
            link-local IPv6 address.
        When:
            The record is announced as a new or changed service,
            followed by a valid one.
        Then:
            It should issue a LinkLocalAdvertisementWarning, log a
            WARNING naming the record with the ``link-local`` reason,
            and yield only the valid worker as worker-added, rather
            than promoting the skipped update.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        link_local = _record(addresses=("fe80::1",))
        uid = uuid.uuid4()

        # Act
        with pytest.warns(LinkLocalAdvertisementWarning) as warned:
            collected = asyncio.create_task(_collect(subscriber, 1))
            await getattr(subscriber_driver, announce)(link_local)
            await subscriber_driver.added(_record(uid))
            (event,) = await collected

        # Assert
        assert event.type == "worker-added"
        assert event.metadata.uid == uid
        assert len(warned) == 1
        (record,) = _logged(caplog)
        assert record.levelno == logging.WARNING
        assert link_local.name in record.getMessage()
        assert getattr(record, "wool.discovery.reason") == "link-local"
        assert getattr(record, "wool.discovery.service") == link_local.name

    @given(addresses=st.lists(_link_local_ipv6, min_size=1, max_size=5))
    @settings(
        max_examples=30,
        deadline=None,
        suppress_health_check=[HealthCheck.function_scoped_fixture],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_skip_any_record_whose_addresses_are_all_link_local(
        self, subscriber_driver_factory, caplog, addresses
    ):
        """Test the link-local skip over arbitrary link-local address lists.

        Given:
            A subscriber being iterated, and a record whose addresses
            are any non-empty list drawn from ``fe80::/10``.
        When:
            The record is announced, followed by a valid one.
        Then:
            It should issue a LinkLocalAdvertisementWarning, log one
            ``link-local`` WARNING listing every address, and yield
            only the valid worker.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        caplog.clear()
        subscriber_driver = subscriber_driver_factory()
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        link_local = _record(addresses=tuple(str(a) for a in addresses))
        uid = uuid.uuid4()

        # Act
        with pytest.warns(LinkLocalAdvertisementWarning):
            collected = asyncio.create_task(_collect(subscriber, 1))
            await subscriber_driver.added(link_local)
            await subscriber_driver.added(_record(uid))
            (event,) = await collected

        # Assert
        assert event.metadata.uid == uid
        (record,) = _logged(caplog)
        assert getattr(record, "wool.discovery.reason") == "link-local"
        assert all(str(a) in record.getMessage() for a in addresses)

    @pytest.mark.parametrize(
        "category",
        [LinkLocalAdvertisementWarning, wool.WoolWarning],
        ids=["link-local", "wool-warning"],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_raise_when_link_local_warning_escalated(
        self, subscriber_driver, category
    ):
        """Test an escalated link-local warning fails the iteration.

        Given:
            A subscriber being iterated under a warnings filter that
            escalates LinkLocalAdvertisementWarning, or the umbrella
            wool.WoolWarning category, to an error.
        When:
            A record whose only address is link-local IPv6 is
            announced.
        Then:
            It should raise LinkLocalAdvertisementWarning, naming the
            record, to the consumer instead of skipping the record.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        link_local = _record(addresses=("fe80::1",))

        with warnings.catch_warnings():
            warnings.simplefilter("error", category)
            collected = asyncio.create_task(_collect(subscriber, 1))

            # Act
            await subscriber_driver.added(link_local)

            # Assert
            with pytest.raises(LinkLocalAdvertisementWarning, match=link_local.name):
                await collected

    @pytest.mark.asyncio
    async def test___aiter___should_raise_link_local_warning_without_listener_frames(
        self, subscriber_driver
    ):
        """Test the escalated warning does not carry the listener's frames.

        Given:
            A subscriber being iterated under a warnings filter that
            escalates LinkLocalAdvertisementWarning to an error.
        When:
            A record whose only address is link-local IPv6 is
            announced, and the iteration raises the warning.
        Then:
            Its traceback should run through the iteration but not
            through the listener frame that queued it, so a caller
            holding the warning does not keep the listener alive.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)

        with warnings.catch_warnings():
            warnings.simplefilter("error", LinkLocalAdvertisementWarning)
            collected = asyncio.create_task(_collect(subscriber, 1))

            # Act
            await subscriber_driver.added(_record(addresses=("fe80::1",)))
            with pytest.raises(LinkLocalAdvertisementWarning) as raised:
                await collected

        # Assert
        assert raised.value.__traceback__ is not None
        assert not [
            frame
            for frame, _ in traceback.walk_tb(raised.value.__traceback__)
            if isinstance(frame.f_locals.get("self"), ServiceListener)
        ]

    @pytest.mark.parametrize(
        ("addresses", "expected"),
        [
            (("fe80::1", "10.0.0.5"), "10.0.0.5:50051"),
            (("fe80::1", "fd00::1"), "[fd00::1]:50051"),
        ],
        ids=["ipv4", "routable-ipv6"],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_not_warn_when_link_local_has_routable_peer(
        self, subscriber_driver, addresses, expected
    ):
        """Test a routable address outranks a link-local one silently.

        Given:
            A subscriber being iterated, and a record listing a
            link-local IPv6 address ahead of a routable IPv4 or IPv6
            address.
        When:
            The record is announced.
        Then:
            It should yield the worker at the routable address without
            issuing a LinkLocalAdvertisementWarning.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            collected = asyncio.create_task(_collect(subscriber, 1))
            await subscriber_driver.added(_record(uid, port=50051, addresses=addresses))
            (event,) = await collected

        # Assert
        assert event.metadata.uid == uid
        assert event.metadata.address == expected
        assert not [
            w for w in caught if issubclass(w.category, LinkLocalAdvertisementWarning)
        ]

    @pytest.mark.asyncio
    async def test___aiter___should_keep_last_metadata_when_update_only_link_local(
        self, subscriber_driver
    ):
        """Test a tracked worker survives a link-local-only update.

        Given:
            A subscriber that has yielded worker-added for a record
            advertising an IPv4 address.
        When:
            The record is updated to advertise only a link-local IPv6
            address, and then withdrawn.
        Then:
            It should yield no worker-updated event for the skipped
            update, and the worker-dropped event should carry the
            metadata last admitted, IPv4 address included.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        routable = _record(uid, port=50051, version="1.0.0")
        link_local = _record(uid, port=50051, addresses=("fe80::1",), version="2.0.0")

        # Act
        with pytest.warns(LinkLocalAdvertisementWarning):
            collected = asyncio.create_task(_collect(subscriber, 2))
            await subscriber_driver.added(routable)
            await subscriber_driver.updated(link_local)
            await subscriber_driver.removed(link_local)
            added, dropped = await collected

        # Assert
        assert added.type == "worker-added"
        assert dropped.type == "worker-dropped"
        assert dropped.metadata.uid == uid
        assert dropped.metadata.address == "127.0.0.1:50051"
        assert dropped.metadata.version == "1.0.0"

    @pytest.mark.asyncio
    async def test___aiter___should_raise_when_link_local_update_escalated(
        self, subscriber_driver
    ):
        """Test an escalated link-local update fails the iteration.

        Given:
            A subscriber that has yielded worker-added for a record,
            under a warnings filter that escalates
            LinkLocalAdvertisementWarning to an error.
        When:
            The record is updated to advertise only a link-local IPv6
            address.
        Then:
            It should raise LinkLocalAdvertisementWarning to the
            consumer after the worker-added event.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()
        events = []

        async def consume():
            async for event in subscriber:
                events.append(event)

        with warnings.catch_warnings():
            warnings.simplefilter("error", LinkLocalAdvertisementWarning)
            consumer = asyncio.create_task(consume())

            # Act
            await subscriber_driver.added(_record(uid))
            await subscriber_driver.updated(_record(uid, addresses=("fe80::1",)))

            # Assert
            with pytest.raises(LinkLocalAdvertisementWarning):
                await asyncio.wait_for(consumer, timeout=2.0)
        assert [event.type for event in events] == ["worker-added"]

    @pytest.mark.parametrize("repeat", [True, False], ids=["same", "distinct"])
    @pytest.mark.asyncio
    async def test___aiter___should_warn_once_when_link_local_records_repeat(
        self, subscriber_driver, caplog, repeat
    ):
        """Test link-local skips share one warning but are each logged.

        Given:
            A subscriber being iterated under the default warnings
            action.
        When:
            Two link-local-only records are announced, either the same
            record twice or two distinct records, followed by a valid
            record.
        Then:
            It should record a single LinkLocalAdvertisementWarning,
            so the warnings registry does not grow per record, and log
            one WARNING naming the record for each skip.
        """
        # Arrange
        caplog.set_level(logging.DEBUG, logger=lan.__name__)
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        first = _record(addresses=("fe80::1",))
        second = first if repeat else _record(addresses=("fe80::1",))

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("default")
            collected = asyncio.create_task(_collect(subscriber, 1))
            await subscriber_driver.added(first)
            await subscriber_driver.added(second)
            await subscriber_driver.added(_record())
            await collected

        # Assert
        issued = [
            w for w in caught if issubclass(w.category, LinkLocalAdvertisementWarning)
        ]
        assert len(issued) == 1
        skips = [
            r.getMessage()
            for r in _logged(caplog)
            if getattr(r, "wool.discovery.reason", None) == "link-local"
        ]
        assert len(skips) == 2
        assert first.name in skips[0]
        assert second.name in skips[1]

    @pytest.mark.asyncio
    async def test___aiter___should_yield_to_every_concurrent_iteration(
        self, subscriber_driver
    ):
        """Test concurrent iterations each receive the full stream.

        Given:
            Two concurrent iterations of the same subscriber.
        When:
            A record is announced once.
        Then:
            Both should yield it, since the browser fans out rather
            than handing each event to whichever consumer asks first.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        uid = uuid.uuid4()

        # Act
        first = asyncio.create_task(_collect(subscriber, 1))
        second = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(_record(uid))
        (one,), (two,) = await asyncio.gather(first, second)

        # Assert
        assert one.metadata.uid == uid
        assert two.metadata.uid == uid

    @pytest.mark.asyncio
    async def test___aiter___should_yield_only_workers_a_filter_admits(
        self, subscriber_driver
    ):
        """Test a filter predicate excludes non-matching workers.

        Given:
            A subscriber wrapped in a predicate admitting one port.
        When:
            A matching and a non-matching worker are both announced.
        Then:
            It should yield only the matching one, so a caller filters
            without seeing what it filtered out.
        """

        # Arrange
        def matches(worker):
            return worker.address.endswith(":50051")

        subscriber = afilter(matches, LanDiscovery.Subscriber(_TEST_SERVICE_TYPE))
        wanted = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(_record(uuid.uuid4(), port=9999))
        await subscriber_driver.added(_record(wanted, port=50051))
        (event,) = await collected

        # Assert
        assert event.metadata.uid == wanted

    @pytest.mark.asyncio
    async def test___aiter___should_drop_a_worker_that_stops_matching(
        self, subscriber_driver
    ):
        """Test a worker whose properties leave a filter is reported dropped.

        Given:
            A subscriber filtering on a tag, and a worker that
            initially carries it.
        When:
            The worker re-announces itself without that tag.
        Then:
            It should yield a synthetic worker-dropped carrying the
            metadata the worker had while it still matched, so a
            consumer tracking the filtered set learns it left rather
            than silently keeping a worker the predicate now rejects.
        """

        # Arrange
        def matches(worker):
            return "gpu" in worker.tags

        subscriber = afilter(matches, LanDiscovery.Subscriber(_TEST_SERVICE_TYPE))
        uid = uuid.uuid4()

        # Act
        collected = asyncio.create_task(_collect(subscriber, 2))
        await subscriber_driver.added(_record(uid, tags='["gpu"]'))
        await subscriber_driver.updated(_record(uid, tags='["cpu"]'))
        added, dropped = await collected

        # Assert
        assert added.type == "worker-added"
        assert dropped.type == "worker-dropped"
        assert dropped.metadata.uid == uid
        assert dropped.metadata.tags == frozenset({"gpu"})

    @pytest.mark.asyncio
    async def test___aiter___should_carry_the_advertised_identity(
        self, subscriber_driver
    ):
        """Test an advertised identity reaches the subscriber verbatim.

        Given:
            A service record advertising a workload identity.
        When:
            The subscriber iterates events.
        Then:
            It should yield that worker carrying the same name, which
            is what a client's peers policy is judged against.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        record = _record(identity="api.wool.svc")

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(record)
        (event,) = await collected

        # Assert
        assert event.metadata.identity == "api.wool.svc"

    @pytest.mark.parametrize(
        "identity_property",
        [{}, {"identity": ""}],
        ids=["key-absent", "key-present-but-blank"],
    )
    @pytest.mark.asyncio
    async def test___aiter___should_default_identity_to_none_when_no_name_is_advertised(
        self, identity_property, subscriber_driver
    ):
        """Test a record declaring no identity deserializes either way.

        Given:
            A raw service record carrying no identity property at all,
            as published by a worker predating the field, or one
            carrying the key with an empty value.
        When:
            The subscriber iterates events.
        Then:
            It should yield that worker with no identity in both cases,
            rather than rejecting the record as malformed or admitting
            a worker that advertises the empty string.
        """
        # Arrange
        subscriber = LanDiscovery.Subscriber(_TEST_SERVICE_TYPE)
        record = _record(**identity_property)

        # Act
        collected = asyncio.create_task(_collect(subscriber, 1))
        await subscriber_driver.added(record)
        (event,) = await collected

        # Assert
        assert event.type == "worker-added"
        assert event.metadata.identity is None
