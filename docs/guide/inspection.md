# Inspection, Hooks & Graph Export

Cascade provides built-in observability tools for visualizing dependency graphs, profiling query bodies, tracing internal events, and subscribing to live execution hooks.

## Graph Inspection & Export

Inspect the live computation graph with {meth}`~cascade.Engine.inspect_graph` or slice a specific root's dependencies with {meth}`~cascade.Engine.subgraph`, then render using {func}`~cascade.export_mermaid` or {func}`~cascade.export_dot`:

```python
from cascade import export_dot, export_mermaid

graph = engine.inspect_graph(condense=False)
mermaid_source = export_mermaid(graph)
dot_source = export_dot(graph)
```

For parameterized queries called across many arguments, pass `condense=True` (or call {func}`~cascade.condense_graph`) to collapse repeated instances into a single summary node.

```mermaid
flowchart TD
    Q1["report()"] --> Q2["process_item(x 100)"]
    Q2 --> I1["raw_items"]
```

## Observational Lifecycle Hooks

Attach scoped or long-lived callbacks via {meth}`~cascade.Engine.hooks` (returning a {class}`~cascade.HookHandle`) to receive frozen {class}`~cascade.QueryEvent` metadata without holding engine locks or polluting accumulators:

```python
with engine.hooks(
    on_start=lambda e: print(f"start {e.query_name}{e.args}"),
    on_complete=lambda e: print(
        f"done  {e.query_name} ({e.from_cache}, {(e.duration_ns or 0) / 1e6:.2f}ms)"
    ),
):
    result = my_query("pkg_a")
```

Memory cache hits are skipped by default (`include_cache_hits=False`) so hot hits stay zero-overhead; disk cache hydrations fire with `from_cache="disk"`.

## Stats & Event Traces

- **Execution stats:** Initialize `Engine(stats=True)` or call {meth}`~cascade.Engine.enable_stats`, then read {meth}`~cascade.Engine.stats_summary` for per-query body wall time and LRU eviction counts.
- **Internal traces:** Call {meth}`~cascade.Engine.traces` to inspect recorded {class}`~cascade.TraceEvent` entries (recomputes, backdates, invalidations) and {meth}`~cascade.Engine.clear_traces` to reset the buffer.

:::{seealso}
See [Observational Lifecycle Hooks](../auto_examples/06_observability_and_real_world/lifecycle_hooks), [Query Engine Stats](../auto_examples/06_observability_and_real_world/query_engine_stats), and [Condensed Graph Export](../auto_examples/06_observability_and_real_world/condensed_graph_precision_loss).
:::
