# Persistence & Disk Cache

Passing `cache_dir` to {class}`~cascade.Engine` enables zero-config persistent caching across process restarts. Results are serialized deterministically with msgpack (never `pickle`) and fingerprinted with BLAKE2b.

## Choosing a Storage Backend

::::{tab-set}

:::{tab-item} MDBX (Default, Recommended)
Requires `pip install "query-cascade[disk]"`. High-throughput memory-mapped embedded key-value store, safe under parallel load on free-threaded Python 3.14t.

```python
from cascade import Engine

engine = Engine(cache_dir=".cascade_cache", cache_backend="mdbx")
```
:::

:::{tab-item} SQLite (Zero External Deps)
Uses Python's built-in `sqlite3` module—no extra packages required.

```python
from cascade import Engine

engine = Engine(cache_dir=".cascade_cache", cache_backend="sqlite")
```
:::

::::

## Flushing & Process Lifetime

Query results are written to disk asynchronously in batches by a background writer thread:
- Call {meth}`~cascade.Engine.flush_disk` at checkpoints where durability matters.
- Use `with Engine(cache_dir=...) as engine:` (or call {meth}`~cascade.Engine.shutdown`) to flush all queued writes cleanly before exit.
- If a background write fails (e.g., database locked or map full), `flush_disk()` / `shutdown()` raises {exc}`~cascade.PersistentCacheError`.

## Code-Aware Auto-Invalidation & `version=`

When a query is registered, Cascade hashes:
- the query's bytecode, constants, names, locals, nested functions, and comprehensions;
- helper functions and classes in your project referenced by the query (transitively);
- immutable module constants, closure values, and defaults.

Editing a helper or constant invalidates affected cached results automatically on the next run.

For changes outside the code hash—such as upgrading a third-party library or changing dynamically dispatched `obj.method()` behavior—bump `version=`:

```python
@engine.query(version=2)
def tokens(path: str) -> list[str]:
    return tokenizer.split(read_file(path))
```

To discard the entire cached result set at once, bump `Engine(cache_version=...)` or call {meth}`~cascade.Engine.clear_disk_cache` (named collections are preserved because they store user data, not derived cache).

## Pruning & Disk Vacuuming

- {meth}`~cascade.Engine.prune`: Evicts in-memory memos unreachable from `roots`. Pass `vacuum_disk=True` to also remove unreachable entries from the on-disk cache.
- {meth}`~cascade.Engine.sweep_unaccessed`: Generational eviction of memos not accessed since a prior {attr}`~cascade.Engine.access_id`.

:::{seealso}
See [Disk Cache Vacuuming](../disk_cache_vacuuming) for MDBX vacuuming caveats and [Zero-Config Disk Cache](../auto_examples/02_persistence_and_caching/zero_config_disk_cache) for a runnable walkthrough.
:::
