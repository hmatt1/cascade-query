# Concurrency, Async & Snapshots

Cascade supports synchronous, asynchronous (`asyncio`), and multi-threaded parallel execution—including true parallel CPU scaling on free-threaded Python 3.14t (`PYTHON_GIL=0`).

## Synchronous vs. Asynchronous Queries

::::{tab-set}

:::{tab-item} Async (`async def`)
```python
import asyncio
from cascade import Engine

engine = Engine()

@engine.query
async def fetch_user(uid: str):
    await asyncio.sleep(0.1)
    return {"id": uid, "name": "Alice"}

@engine.query
async def greeting(uid: str):
    user = await fetch_user(uid)
    return f"Hello, {user['name']}!"

asyncio.run(greeting("123"))
```
:::

:::{tab-item} Sync (`def`)
```python
from cascade import Engine

engine = Engine()

@engine.input
def user_name(uid: str) -> str:
    return "Alice"

@engine.query
def greeting(uid: str) -> str:
    return f"Hello, {user_name(uid)}!"

greeting("123")
```
:::

::::

Synchronous and asynchronous queries compose freely, with one guard: a synchronous query running on an active `asyncio` event loop thread cannot block waiting for an uncached `async def` query—Cascade raises {exc}`~cascade.EventLoopBlockedError` immediately instead of deadlocking. Await the async query from async code, or offload the sync call with `await asyncio.to_thread(sync_query)`.

## Snapshot Isolation

Pin a consistent view of inputs using {meth}`~cascade.Engine.snapshot`:

```python
with engine.snapshot() as before:
    price.set(12)
    old_total = total(snapshot=before)
    new_total = total()
```

Cascade retains historical input versions only while an unreleased {class}`~cascade.Snapshot` or in-flight call needs them. Reading through a released snapshot after history trimming raises {exc}`~cascade.SnapshotExpiredError`.

## Parallel & Background Execution

- **`engine.compute_many(calls, workers=None)`:** Runs a batch of `(query, args)` calls in parallel on a thread pool and returns results in order. When called inside another query, every sub-query is automatically recorded as a dependency.
- **`engine.compute_many_stream(calls, workers=None)`:** Yields `(index, value, call_effects)` as each call completes.
- **`engine.submit(query, *args, executor=None, **kwargs)`:** Schedules a query in the background and returns a `concurrent.futures.Future`. If an input changes while the submitted query is still running, Cascade cancels it and raises {exc}`~cascade.QueryCancelled` rather than storing stale results.

:::{seealso}
Explore the runnable concurrency examples: [Asynchronous Execution](../auto_examples/03_concurrency_and_async/async_execution), [Snapshot Isolation](../auto_examples/03_concurrency_and_async/snapshot_isolation), and [Free-Threaded Parallel Speedup](../auto_examples/03_concurrency_and_async/gil_parallel_speedup).
:::
