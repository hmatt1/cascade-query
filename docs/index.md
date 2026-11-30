# Cascade Query

**Minimal, demand-driven incremental computation for Python 3.12+.**

Cascade Query caches function results, tracks dependencies automatically, and re-executes only the minimal subset of computations affected when an input changes—with early bail-out, persistent disk caching (`mdbx` / `sqlite`), async & free-threaded concurrency, and incremental collections.

```bash
pip install query-cascade
# With persistent disk caching (libmdbx + msgpack):
pip install "query-cascade[disk]"
```

::::{grid} 1 1 2 2
:gutter: 3

:::{grid-item-card} User Guide
:link: guide/quickstart
:link-type: doc

Learn the core principles, the 7 rules every query must follow, persistence, async execution, and incremental collections.
:::

:::{grid-item-card} Examples Gallery
:link: auto_examples/index
:link-type: doc

Browse 31 runnable, tested examples with captured output—from incremental compilers to fixed-point spreadsheets.
:::

:::{grid-item-card} API Reference
:link: api/index
:link-type: doc

Complete reference generated directly from `src/cascade/` type annotations and docstrings.
:::

:::{grid-item-card} Guarantees & Verification
:link: guarantees
:link-type: doc

Formal TLA+ model, property-based state machine tests, guarantees matrix, and benchmark analysis.
:::

::::

```{toctree}
:maxdepth: 2
:caption: User Guide
:hidden:

guide/quickstart
guide/rules
guide/queries_and_inputs
guide/persistence
guide/concurrency
guide/collections
guide/fixed_points
guide/inspection
```

```{toctree}
:maxdepth: 2
:caption: Examples
:hidden:

auto_examples/index
```

```{toctree}
:maxdepth: 2
:caption: API Reference
:hidden:

api/index
```

```{toctree}
:maxdepth: 2
:caption: Verification & Internals
:hidden:

guarantees
verification-status
formal/README
disk_cache_vacuuming
performance_matrix_analysis
```
