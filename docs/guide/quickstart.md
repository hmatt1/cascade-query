# Quickstart

Cascade Query is a demand-driven incremental computation library for Python 3.12+. It memoizes function results, records every `@engine.input` and `@engine.query` read during execution, and recomputes only the minimal affected subgraph when an input changes.

## Core Principles

1. **Automatic Caching:** Results are stored in memory (and optionally on disk). If dependencies are unchanged, the function body does not execute.
2. **Dynamic Dependency Tracking:** Cascade records every `@engine.input`, `@engine.query`, and Cascade collection read during execution—including runtime-chosen branches.
3. **Targeted Updates:** When an input changes, Cascade verifies and invalidates only affected downstream queries.
4. **Early Bail-out:** If a query produces a value identical to its previous result after an upstream change, propagation stops for that branch.

```mermaid
flowchart LR
    A["@engine.input: source_code"] --> B["@engine.query: parse()"]
    B --> C["@engine.query: typecheck()"]
    C --> D["Accumulator: warnings"]
```

## Installation

::::{tab-set}

:::{tab-item} Core (In-memory & SQLite)
```bash
pip install query-cascade
```
:::

:::{tab-item} With MDBX Disk Cache (Recommended)
```bash
pip install "query-cascade[disk]"
```
:::

::::

## Your First Incremental Pipeline

Here is [`examples/01_basics/compiler.py`](../auto_examples/01_basics/compiler), pulled directly from the tested examples suite:

```{literalinclude} ../../examples/01_basics/compiler.py
:language: python
:lines: 9-52
```

Notice what happens across the three steps:
- **Step 1:** `parse()` and `typecheck()` both execute and cache their results.
- **Step 2:** Updating `source_code` invalidates `parse()`, which produces a new `AST` and triggers `typecheck()`, pushing a warning to the `warnings` accumulator.
- **Step 3:** Calling `typecheck(effects=effects)` again returns instantly from cache and **replays** the recorded `warnings` without re-running either query body.

:::{seealso}
Read [The 7 Rules Your Code Must Follow](rules) before writing production queries, or explore the full [Examples Gallery](../auto_examples/index).
:::
