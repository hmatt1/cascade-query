# Incremental Collections

{class}`~cascade.CascadeList`, {class}`~cascade.CascadeSet`, and {class}`~cascade.CascadeDict` behave like standard Python collections, but every mutation appends a diff to an event log. Queries written with ordinary Python comprehensions and reducers are rewritten at registration time into diff-driven incremental pipelines.

```python
from cascade import CascadeList, Engine

engine = Engine()
docs = CascadeList(engine, ["alpha", "beta", "gamma"], name="docs")

@engine.query
def long_doc_count() -> int:
    # Rewritten into an incremental filter -> len pipeline over the diff stream.
    return len([d for d in docs if len(d) > 4])

long_doc_count()      # processes all 3 items once
docs.append("delta")  # appends 1 diff
long_doc_count()      # processes only "delta"
```

## Supported Reducers & Complexity

| Reducer | Ingest per Diff | Finalize |
| :--- | :--- | :--- |
| `sum` (ints), `len`, `any`, `all` | `O(1)` | `O(1)` |
| `sum` (floats / non-ints) | `O(1)` | `O(N)` exact builtin sum |
| `min`, `max` | `O(log N)` | `O(1)` |
| `sorted` | `O(log N)` | `O(output)` |
| `list`, `set`, `dict`, `str.join` | `O(1)` | `O(output)` |
| {func}`~cascade.groupby` | `O(1)` (or `O(log G_k)` for `min`/`max`) | `O(groups)` or `O(output)` |
| `reversed` | `O(1)` positional flip | inherited |

Rewritten expressions match plain Python semantics—including float rounding, tie-breaking in `min`/`max`/`sorted`, and exception behavior. Pass `@engine.query(incremental_per_element=False)` (or `Engine(incremental_per_element=False)`) to disable per-element rewriting for debugging or comparison.

## Batching Mutations for Disk Performance

Named collections on a disk-backed engine write diffs immediately on mutation. For bulk loads, batch writes with `.update()`, `.extend()`, or `with engine.transaction():`:

```python
# 1 single disk transaction instead of 10,000
docs.update({f"doc_{i}": i for i in range(10_000)})
```

## Pipeline Inspection

Call {meth}`~cascade.Engine.inspect_pipelines` to inspect every fused map/filter/reduce pipeline, its checkpoint revision, and its consuming queries.

:::{seealso}
Run [Incremental Collections & Map/Reduce](../auto_examples/04_collections_and_incremental/incremental_collections) and [Batching Collection Mutations](../auto_examples/04_collections_and_incremental/batching_performance).
:::
