# Fixed Points & Cyclic Graphs

By default, a query that calls itself directly or indirectly raises {exc}`~cascade.CycleError`. Passing `fixed_point=<initial_guess>` to `@engine.query` designates that query as the head of a cyclic computation that iterates until convergence.

```mermaid
flowchart LR
    BP["@engine.input: base_profit"] --> NP["@engine.query: net_profit()"]
    BONUS["@engine.query(fixed_point=0.0): bonus_pool()"] --> NP
    NP --> BONUS
```

```python
from cascade import Engine

engine = Engine()

@engine.input
def base_profit() -> float:
    return 1000.0

@engine.query(fixed_point=0.0)
def bonus_pool() -> float:
    return round(net_profit() * 0.10, 2)

@engine.query
def net_profit() -> float:
    return base_profit() - bonus_pool()
```

## Semantics

- **Convergence:** Each iteration feeds the previous result back as the guess until a run returns a value identical to its guess.
- **Iteration limit:** If a cycle does not converge within `max_iterations` (default `1000`), Cascade raises {exc}`~cascade.CycleError`.
- **Revision stability:** Fixed-point iteration happens entirely at the caller's revision (including inside `snapshot=s`) and never advances `engine.revision`.
- **Accumulators:** Only effects pushed during the final converged iteration are exposed to callers.

:::{seealso}
See all three runnable fixed-point examples: [Spreadsheet Solver](../auto_examples/05_fixed_points_and_cycles/fixed_point_spreadsheet), [Type Inference](../auto_examples/05_fixed_points_and_cycles/fixed_point_type_inference), and [UI Layout](../auto_examples/05_fixed_points_and_cycles/fixed_point_ui_layout).
:::
