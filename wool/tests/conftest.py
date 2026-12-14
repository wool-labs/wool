import contextlib
import contextvars
import logging
from typing import Final

import debugpy
import pytest
import pytest_asyncio

import wool
from tests.helpers import eager_tasks
from tests.helpers import requires_eager_tasks
from wool.runtime.resourcepool import ResourcePool
from wool.runtime.worker.connection import clear_channel_pool

logger = logging.getLogger(__name__)

_automark = True
_ignore_unknown = True


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem):
    """Run each sync test in a fresh ``contextvars.copy_context`` so a
    ``wool.ContextVar`` set in one test cannot leak its armed chain into
    the next. Async tests self-isolate — their task copies the context —
    and are owned by pytest-asyncio's ``pytest_pyfunc_call``, so defer.
    """
    if pyfuncitem.get_closest_marker("asyncio") is not None:
        return None
    argnames = pyfuncitem._fixtureinfo.argnames
    testargs = {name: pyfuncitem.funcargs[name] for name in argnames}
    contextvars.copy_context().run(pyfuncitem.obj, **testargs)
    return True


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config):
    if config.getoption("--wait-for-debugger"):
        print("Waiting for debugger to attach...")
        debugpy.listen(("0.0.0.0", 5678))
        debugpy.wait_for_client()
        print("Debugger attached.")
    global _automark, _ignore_unknown
    _automark = config.getini("automark_dependency")
    _ignore_unknown = config.getoption("--ignore-unknown-dependency")
    config.addinivalue_line(
        "markers",
        "dependency(name=None, depends=[]): "
        "mark a test to be used as a dependency for "
        "other tests or to depend on other tests.",
    )


def pytest_addoption(parser):
    parser.addini(
        "automark_dependency",
        "Add the dependency marker to all tests automatically",
        type="bool",
        default=True,
    )
    parser.addoption(
        "--ignore-unknown-dependency",
        action="store_true",
        default=True,
        help="ignore dependencies whose outcome is not known",
    )
    parser.addoption(
        "-D",
        "--wait-for-debugger",
        action="store_true",
        default=False,
        help="Wait for a debugpy client to attach before running tests",
    )


@pytest_asyncio.fixture(autouse=True)
async def _clear_channel_pool():
    """Finalize the module-level gRPC channel pool on the loop that used it.

    This loop is the only place a channel a test left cached can still
    be closed, and a hold a test left open would strand its entry for
    the pool's discard to report (see
    `wool.runtime.resourcepool.ResourcePool`), where a record is meant
    to mean a real leak.
    """
    yield
    await clear_channel_pool()


@pytest.fixture
def mock_worker_proxy_cache(mocker):
    mock_pool = mocker.MagicMock(spec=ResourcePool)
    mock_proxy = mocker.MagicMock()  # This will be returned by the context manager
    mock_pool.get.return_value.__aenter__ = mocker.AsyncMock(return_value=mock_proxy)
    mock_pool.get.return_value.__aexit__ = mocker.AsyncMock(return_value=False)
    mock_pool.clear = mocker.AsyncMock()

    # Store original context var

    # Set the mock pool in the context var
    token = wool.__proxy_pool__.set(mock_pool)

    yield mock_pool

    # Restore original context var
    wool.__proxy_pool__.reset(token)


@pytest.fixture
def pool_uri():
    return "wiley-coyote"


@pytest.fixture(params=["default", pytest.param("eager", marks=requires_eager_tasks)])
def task_factory(request):
    """Return a callable producing a context manager for this task factory.

    Parametrizes a test over the default task factory and
    `asyncio.eager_task_factory`, which runs a task's first step inside
    `asyncio.create_task`; the eager case is skipped where it is absent.
    """
    if request.param == "eager":
        return eager_tasks
    return contextlib.nullcontext


# Removed mock_worker_thread fixture - WorkerThread no longer exists after refactoring


class DependencyItemStatus:
    """Status of a test item in a dependency manager."""

    _phases = ("setup", "call", "teardown")

    def __init__(self):
        self._results = dict.fromkeys(self._phases)

    def __str__(self):
        results = ", ".join(["%s: %s" % (w, self._results[w]) for w in self._phases])
        return f"Status({results})"

    def add_result(self, rep):
        self._results[rep.when] = rep.outcome

    @property
    def passed(self):
        return list(self._results.values()) == ["passed", "passed", "passed"]


class DependencyManager:
    """Dependency manager, stores the results of tests."""

    SCOPES: Final = {
        "session": pytest.Session,
        "package": pytest.Package,
        "module": pytest.Module,
        "class": pytest.Class,
    }

    @classmethod
    def get_manager(cls, item, scope):
        """Get the DependencyManager object from the node at scope level.
        Create it, if not yet present.
        """
        node = item.getparent(cls.SCOPES[scope])
        if not node:
            return None
        if not hasattr(node, "dependency_manager"):
            node.dependency_manager = cls(scope)
        return node.dependency_manager

    def __init__(self, scope):
        self._results = {}
        self.scope = scope

    def add_result(self, item, name, rep):
        if not name:
            # Old versions of pytest used to add an extra "::()" to
            # the node ids of class methods to denote the class
            # instance.  This has been removed in pytest 4.0.0.
            nodeid = item.nodeid.replace("::()::", "::")
            if self.scope in {"session", "package"}:
                name = nodeid
            elif self.scope == "module":
                name = nodeid.split("::", 1)[1]
            elif self.scope == "class":
                name = nodeid.split("::", 2)[2]
            else:
                raise RuntimeError("Internal error: invalid scope '%s'" % self.scope)
        status = self._results.setdefault(name, DependencyItemStatus())
        logger.debug(
            "register %s %s %s in %s scope",
            rep.when,
            name,
            rep.outcome,
            self.scope,
        )
        status.add_result(rep)

    def check_dependencies(self, dependencies, item):
        logger.debug("check dependencies of %s in %s scope ...", item.name, self.scope)
        for dependency in dependencies:
            if dependency in self._results:
                if self._results[dependency].passed:
                    logger.debug("... %s succeeded", dependency)
                    continue
                else:
                    logger.debug("... %s has not succeeded", dependency)
            else:
                logger.debug("... %s is unknown", dependency)
                if _ignore_unknown:
                    continue
            logger.metadata("skip %s because it depends on %s", item.name, dependency)
            pytest.skip("%s depends on %s" % (item.name, dependency))


def depends(request, other, scope="module"):
    """Add dependency on other test.

    Call pytest.skip() unless a successful outcome of all of the tests in
    other has been registered previously.  This has the same effect as
    the `depends` keyword argument to the :func:`pytest.mark.dependency`
    marker.  In contrast to the marker, this function may be called at
    runtime during a test.

    :param request: the value of the `request` pytest fixture related
        to the current test.
    :param other: dependencies, a list of names of tests that this
        test depends on.  The names of the dependencies must be
        adapted to the scope.
    :type other: iterable of :class:`str`
    :param scope: the scope to search for the dependencies.  Must be
        either `'session'`, `'package'`, `'module'`, or `'class'`.
    :type scope: :class:`str`
    """
    item = request.node
    manager = DependencyManager.get_manager(item, scope=scope)
    assert manager
    manager.check_dependencies(other, item)


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Record the setup and call reports on the item, and the dependency outcome.

    A fixture that reads ``item.rep_setup`` and ``item.rep_call`` can
    tell a test that passed from one whose leftovers are a symptom of an
    earlier failure. The dependency outcome is stored only for an item
    marked "dependency".
    """
    outcome = yield
    if call.when != "teardown":
        setattr(item, f"rep_{call.when}", outcome.get_result())
    marker = item.get_closest_marker("dependency")
    if marker is not None or _automark:
        rep = outcome.get_result()
        name = marker.kwargs.get("name") if marker is not None else None
        for scope in DependencyManager.SCOPES:
            manager = DependencyManager.get_manager(item, scope=scope)
            if manager:
                manager.add_result(item, name, rep)


def pytest_runtest_setup(item):
    """Check dependencies if this item is marked "dependency".
    Skip if any of the dependencies has not been run successfully.
    """
    marker = item.get_closest_marker("dependency")
    if marker is not None:
        dependencies = marker.args
        if dependencies:
            scope = marker.kwargs.get("scope", "module")
            manager = DependencyManager.get_manager(item, scope=scope)
            assert manager
            manager.check_dependencies(dependencies, item)
