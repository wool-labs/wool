"""End-to-end tests for using a routine outside a worker pool.

Covers what only a real pool or a real interpreter can witness: that
exiting a `wool.WorkerPool` unbinds its proxy, so a routine awaited or
iterated after the ``async with`` block raises `wool.NoActiveWorkerPool`
rather than failing opaquely, and that the same error survives an
interpreter that strips assertions, for both coroutine and async
generator routines.
"""

import asyncio
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

import wool

from . import routines

pytestmark = pytest.mark.integration

#: The same bound the other integration modules run under, so a worker
#: child that wedges before reporting its metadata fails the test
#: rather than hanging it.
_INTEGRATION_TIMEOUT = 30


class TestRoutineOutsidePool:
    @pytest.mark.asyncio
    async def test_routine_should_raise_no_active_worker_pool_when_awaited_after_exit(
        self, retry_grpc_internal
    ):
        """Test exiting a pool unbinds it for coroutine routines.

        Given:
            A pool that served a coroutine routine and has since exited.
        When:
            The same routine is awaited after the pool's block.
        Then:
            It should raise `wool.NoActiveWorkerPool`.
        """

        async def body():
            # Arrange
            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(spawn=1):
                    await routines.add(1, 2)

            # Act & assert
            with pytest.raises(wool.NoActiveWorkerPool):
                await routines.add(1, 2)

        await retry_grpc_internal(body)

    @pytest.mark.asyncio
    async def test_routine_should_raise_no_active_worker_pool_when_iterated_after_exit(
        self, retry_grpc_internal
    ):
        """Test exiting a pool unbinds it for async generator routines.

        Given:
            A pool that served an async generator routine and has since
            exited, and a fresh generator from the same routine created
            after the pool's block.
        When:
            The generator is advanced for the first time.
        Then:
            It should raise `wool.NoActiveWorkerPool`.
        """

        async def body():
            # Arrange
            async with asyncio.timeout(_INTEGRATION_TIMEOUT):
                async with wool.WorkerPool(spawn=1):
                    [value async for value in routines.gen_range(3)]
            stream = routines.gen_range(3)

            # Act & assert
            with pytest.raises(wool.NoActiveWorkerPool):
                await anext(stream)

        await retry_grpc_internal(body)

    @pytest.mark.parametrize(
        "body",
        [
            """
            @wool.routine
            async def add(a, b):
                return a + b

            asyncio.run(add(1, 2))
            """,
            """
            @wool.routine
            async def count(n):
                for i in range(n):
                    yield i

            async def main():
                await anext(count(3))

            asyncio.run(main())
            """,
        ],
        ids=["coroutine", "async_generator"],
    )
    def test_routine_should_raise_when_run_outside_pool_under_optimization(
        self, tmp_path: Path, body
    ):
        """Test the outside-pool error survives assertion stripping.

        Given:
            A script that awaits a @routine-decorated coroutine, or first
            iterates a @routine-decorated async generator, with no worker
            pool active, and an environment stripped of inherited PYTHON*
            variables except an import path pinned to the wool package
            under test.
        When:
            The script runs in a Python interpreter started with -O.
        Then:
            It should fail with `wool.NoActiveWorkerPool` rather than an
            unrelated downstream error.
        """
        # Arrange
        script = "import asyncio\nimport wool\n" + textwrap.dedent(body)
        env = {k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}
        env["PYTHONPATH"] = str(Path(wool.__file__).resolve().parents[1])

        # Act
        result = subprocess.run(
            [sys.executable, "-O", "-B", "-c", script],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=tmp_path,
        )

        # Assert
        assert result.returncode != 0
        assert "wool.NoActiveWorkerPool: No worker pool is active" in result.stderr
        assert "TypeError" not in result.stderr
