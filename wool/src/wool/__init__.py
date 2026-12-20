import contextvars
from contextvars import Context
from contextvars import copy_context
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version
from typing import TYPE_CHECKING
from typing import Final

from tblib import pickling_support

from wool.exceptions import WoolError
from wool.exceptions import WoolWarning
from wool.runtime.context.exceptions import ChainContention
from wool.runtime.context.exceptions import ChainSerializationError
from wool.runtime.context.exceptions import ContextVarCollision
from wool.runtime.context.exceptions import SerializationError
from wool.runtime.context.exceptions import SerializationWarning
from wool.runtime.context.exceptions import TaskFactoryDisplaced
from wool.runtime.context.factory import install_task_factory
from wool.runtime.context.runtime import RuntimeContext
from wool.runtime.context.threading import to_thread
from wool.runtime.context.token import Token
from wool.runtime.context.var import ContextVar
from wool.runtime.discovery.base import Discovery
from wool.runtime.discovery.base import DiscoveryEvent
from wool.runtime.discovery.base import DiscoveryEventType
from wool.runtime.discovery.base import DiscoveryLike
from wool.runtime.discovery.base import DiscoveryPublisherLike
from wool.runtime.discovery.base import DiscoverySubscriberLike
from wool.runtime.discovery.base import PredicateFunction
from wool.runtime.discovery.exceptions import DiscoveryBlockExhausted
from wool.runtime.discovery.exceptions import DiscoveryCapacityExhausted
from wool.runtime.discovery.exceptions import DiscoveryNamespaceContended
from wool.runtime.discovery.exceptions import DiscoveryNamespaceInUse
from wool.runtime.discovery.exceptions import DiscoveryNamespaceNotFound
from wool.runtime.discovery.exceptions import DiscoveryWorkerNotFound
from wool.runtime.discovery.lan import AdvertiseHostError
from wool.runtime.discovery.lan import LanDiscovery
from wool.runtime.discovery.lan import LinkLocalAdvertisementWarning
from wool.runtime.discovery.lan import LoopbackAdvertisementWarning
from wool.runtime.discovery.local import LocalDiscovery
from wool.runtime.loadbalancer.base import DispatchingLoadBalancerLike
from wool.runtime.loadbalancer.base import LoadBalancerContextLike
from wool.runtime.loadbalancer.base import LoadBalancerContextView
from wool.runtime.loadbalancer.base import LoadBalancerLike
from wool.runtime.loadbalancer.base import NoWorkersAvailable
from wool.runtime.loadbalancer.roundrobin import RoundRobinLoadBalancer
from wool.runtime.resourcepool import Resource
from wool.runtime.resourcepool import ResourcePool
from wool.runtime.routine.task import Task
from wool.runtime.routine.task import TaskException
from wool.runtime.routine.task import current_task
from wool.runtime.routine.wrapper import NoActiveWorkerPool
from wool.runtime.routine.wrapper import routine
from wool.runtime.serializer import CloudpickleSerializer
from wool.runtime.serializer import Serializer
from wool.runtime.typing import Factory
from wool.runtime.typing import UndefinedType
from wool.runtime.worker.admission import AdmissionHook
from wool.runtime.worker.admission import AdmissionHookWarning
from wool.runtime.worker.admission import AdmittedWorker
from wool.runtime.worker.admission import WorkerDeparted
from wool.runtime.worker.auth import WorkerCredentials
from wool.runtime.worker.auth import WorkerCredentialsProvider
from wool.runtime.worker.base import BoundWorkerFactory
from wool.runtime.worker.base import ChannelOptions
from wool.runtime.worker.base import IdentifiedBoundWorkerFactory
from wool.runtime.worker.base import IdentifiedWorkerFactory
from wool.runtime.worker.base import Worker
from wool.runtime.worker.base import WorkerFactory
from wool.runtime.worker.base import WorkerFactoryLike
from wool.runtime.worker.base import WorkerLike
from wool.runtime.worker.base import WorkerOptions
from wool.runtime.worker.connection import HandshakeError
from wool.runtime.worker.connection import IdleUnavailable
from wool.runtime.worker.connection import RpcError
from wool.runtime.worker.connection import TransientRpcError
from wool.runtime.worker.connection import UnexpectedResponse
from wool.runtime.worker.connection import WorkerConnection
from wool.runtime.worker.exceptions import IneffectivePeersWarning
from wool.runtime.worker.exceptions import SlowCredentialResolutionWarning
from wool.runtime.worker.exceptions import UnparsableVersionWarning
from wool.runtime.worker.local import LocalWorker
from wool.runtime.worker.metadata import WorkerMetadata
from wool.runtime.worker.pool import IneffectiveIdentityWarning
from wool.runtime.worker.pool import IneffectiveLeaseWarning
from wool.runtime.worker.pool import WorkerPool
from wool.runtime.worker.proxy import IneffectiveQuorumTimeoutWarning
from wool.runtime.worker.proxy import WorkerProxy
from wool.runtime.worker.service import BackpressureContext
from wool.runtime.worker.service import BackpressureLike
from wool.runtime.worker.service import WorkerService
from wool.utilities.refreshing import Refreshing

if TYPE_CHECKING:
    from wool.runtime.context.chain import Chain

pickling_support.install()

try:
    __version__ = version("wool")
except PackageNotFoundError:
    __version__ = "unknown"

__serializer__: Final[Serializer] = CloudpickleSerializer()

__chain__: Final[contextvars.ContextVar["Chain"]] = contextvars.ContextVar(
    "__wool_chain__"
)

__proxy__: Final[contextvars.ContextVar[WorkerProxy | None]] = contextvars.ContextVar(
    "__proxy__", default=None
)

__proxy_pool__: Final[contextvars.ContextVar[ResourcePool[WorkerProxy] | None]] = (
    contextvars.ContextVar("__proxy_pool__", default=None)
)

__worker_metadata__: WorkerMetadata | None = None

__worker_uds_address__: str | None = None

__worker_service__: Final[contextvars.ContextVar[WorkerService | None]] = (
    contextvars.ContextVar("__worker_service__", default=None)
)

__all__ = [
    "AdmissionHook",
    "AdmissionHookWarning",
    "AdmittedWorker",
    "AdvertiseHostError",
    "BackpressureContext",
    "BackpressureLike",
    "BoundWorkerFactory",
    "ChainContention",
    "ChainSerializationError",
    "ChannelOptions",
    "Context",
    "ContextVar",
    "ContextVarCollision",
    "Discovery",
    "DiscoveryBlockExhausted",
    "DiscoveryCapacityExhausted",
    "DiscoveryEvent",
    "DiscoveryEventType",
    "DiscoveryLike",
    "DiscoveryNamespaceContended",
    "DiscoveryNamespaceInUse",
    "DiscoveryNamespaceNotFound",
    "DiscoveryPublisherLike",
    "DiscoverySubscriberLike",
    "DiscoveryWorkerNotFound",
    "DispatchingLoadBalancerLike",
    "Factory",
    "HandshakeError",
    "IdentifiedBoundWorkerFactory",
    "IdentifiedWorkerFactory",
    "IdleUnavailable",
    "IneffectiveIdentityWarning",
    "IneffectiveLeaseWarning",
    "IneffectivePeersWarning",
    "IneffectiveQuorumTimeoutWarning",
    "LanDiscovery",
    "LinkLocalAdvertisementWarning",
    "LoadBalancerContextLike",
    "LoadBalancerContextView",
    "LoadBalancerLike",
    "LocalDiscovery",
    "LocalWorker",
    "LoopbackAdvertisementWarning",
    "NoActiveWorkerPool",
    "NoWorkersAvailable",
    "PredicateFunction",
    "Refreshing",
    "Resource",
    "ResourcePool",
    "RoundRobinLoadBalancer",
    "RpcError",
    "RuntimeContext",
    "SerializationError",
    "SerializationWarning",
    "Serializer",
    "SlowCredentialResolutionWarning",
    "Task",
    "TaskException",
    "TaskFactoryDisplaced",
    "Token",
    "TransientRpcError",
    "UndefinedType",
    "UnexpectedResponse",
    "UnparsableVersionWarning",
    "WoolError",
    "WoolWarning",
    "Worker",
    "WorkerConnection",
    "WorkerCredentials",
    "WorkerCredentialsProvider",
    "WorkerDeparted",
    "WorkerFactory",
    "WorkerFactoryLike",
    "WorkerLike",
    "WorkerMetadata",
    "WorkerOptions",
    "WorkerPool",
    "WorkerProxy",
    "WorkerService",
    "copy_context",
    "current_task",
    "install_task_factory",
    "routine",
    "to_thread",
]

for symbol in __all__:
    attribute = globals().get(symbol)
    try:
        if attribute and "wool" in attribute.__module__.split("."):
            # Set the module to reflect imports of the symbol
            attribute.__module__ = __name__
    except AttributeError:
        continue
