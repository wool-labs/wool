# Wool routines

A Wool routine is an async function decorated with `@wool.routine` that can be executed on remote workers. The decorator converts a normal coroutine or async generator into a distributable task — when called, the function is serialized and dispatched to a worker in the pool, with the result(s) streamed back to the caller.

## `@wool.routine` decorator

The `routine` decorator is the primary entry point. It wraps an async function so that calls are intercepted and routed to the worker pool:

```python
@wool.routine
async def fib(n: int) -> int:
    if n <= 1:
        return n
    async with asyncio.TaskGroup() as tg:
        a = tg.create_task(fib(n - 1))
        b = tg.create_task(fib(n - 2))
    return a.result() + b.result()
```

Async generators are also supported for streaming results:

```python
@wool.routine
async def fib(n: int):
    a, b = 0, 1
    for _ in range(n):
        yield a
        a, b = b, a + b
```

The decorated function, its arguments, returned or yielded values, and exceptions must all be serializable via `cloudpickle`. Avoid unpicklable objects like open file handles, database connections, and locks.

Instance, class, and static methods are all supported. Decorator order does not matter.

## Task dataclass

`Task` is the unit of work in the Wool runtime. Each Wool routine call produces a `Task` containing:

- **id** — unique UUID
- **callable** — the function to execute
- **args / kwargs** — serialized arguments
- **proxy** — the `WorkerProxyLike` that dispatches it, enbables nested routines
- **caller** — parent task UUID for nested task tracking, `None` for root tasks
- **tag** — the routine's definition site, formatted as `module.qualname:lineno`

Tasks are serialized to protobuf for gRPC transmission (`to_protobuf` / `from_protobuf`) using `cloudpickle` for the callable and its arguments.

## Task exceptions

When a routine raises on the worker, the original exception is serialized and shipped back on the dispatch stream's terminal `Response.exception` frame. The caller re-raises it with its original type and traceback, so for an `Exception` subclass or `asyncio.CancelledError` an `except` clause around the routine call matches as it would for a local call. Any other payload, such as `KeyboardInterrupt`, `SystemExit`, or another `BaseException` subclass, reaches the caller as `wool.UnexpectedResponse` with the original on `__context__`. See [Exception flow](../worker/README.md#exception-flow) in the worker README for the full failure-mode matrix.

`Task.timeout`, `Task.exception`, and `TaskException` are deprecated as of 0.17.1 and will be removed in 0.18. None of them carries behavior: the runtime neither enforces the timeout nor populates the exception. Passing a deprecated value to `Task` emits a `DeprecationWarning`, as does creating a `TaskException`; reading or assigning `task.timeout` or `task.exception` does not. The runtime has no per-task execution timeout; to bound a routine's run time, wrap the call in `asyncio.timeout(...)`; on expiry the dispatch is cancelled and the routine receives `CancelledError` at its next `await` on the worker (see [Cancellation](../../../../README.md#cancellation)). `wool.RuntimeContext(dispatch_timeout=...)` bounds only worker acquisition and acknowledgment, not execution.
