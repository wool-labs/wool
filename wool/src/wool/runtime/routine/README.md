# Wool routines

A Wool routine is an async function decorated with `@wool.routine` that can be executed on remote workers. The decorator converts a normal coroutine or async generator into a distributable task — when called, the function is serialized and dispatched to a worker in the pool, with the result(s) streamed back to the caller.

## `@wool.routine` decorator

The `routine` decorator is the primary entry point. It wraps an async function so that calls are intercepted and routed to the worker pool active in the caller's context. A routine awaited or iterated where no pool is active raises `wool.NoActiveWorkerPool` (see that exception for details), so enter one with `async with wool.WorkerPool(...)` before using a routine:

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

Instance, class, and static methods are all supported. On a `classmethod` or `staticmethod`, `@wool.routine` must be applied innermost, beneath the descriptor:

```python
class C:
    @classmethod
    @wool.routine
    async def f(cls): ...
```

## Task dataclass

`Task` is the unit of work in the Wool runtime. Each Wool routine call produces a `Task` containing:

- **id** — unique UUID
- **callable** — the function to execute
- **args / kwargs** — serialized arguments
- **proxy** — the `WorkerProxyLike` that dispatches it, enables nested routines
- **caller** — parent task UUID for nested task tracking, `None` for root tasks
- **tag** — the routine's definition site (format documented on `Task`)

Tasks are serialized to protobuf for gRPC transmission (`to_protobuf` / `from_protobuf`) using `cloudpickle` for the callable and its arguments.

## Routine exceptions

An exception raised in a routine is re-raised at the call site; the `wool.routine` docstring states the guarantee. See [Routine execution](../../../../README.md#routine-execution) in the top-level README for how the exception crosses the wire, including the serialization fallbacks, [Caller-side response decoding](../../../../README.md#caller-side-response-decoding) for payloads that arrive differently, and [Exception flow](../worker/README.md#exception-flow) in the worker README for the worker-side failure channels.

## Deprecated fields

`Task.timeout`, `Task.exception`, and `TaskException` are deprecated as of 0.17.1 and will be removed in 0.18. The `Task` and `TaskException` docstrings say what replaces each and when each emits a `DeprecationWarning`. `wool.RuntimeContext(dispatch_timeout=...)` is not a replacement for `Task.timeout`: it does not bound execution (see `WorkerConnection.dispatch` for what it bounds).
