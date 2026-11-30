# Queries, Inputs & Transactions

## Engine Configuration

Initialize an {class}`~cascade.Engine` to manage the dependency graph, memo cache, and optional disk persistence:

```python
from cascade import Engine

engine = Engine(
    max_entries=10_000,           # In-memory LRU capacity
    cache_dir=None,               # Optional persistent cache directory
    cache_backend="mdbx",         # "mdbx" (default) or "sqlite"
    incremental_per_element=True, # Diff-based comprehension rewriting
    check_mutations=False,        # Enable in tests to catch Rule 2 violations
)
```

Use `with Engine(...) as engine:` to guarantee clean background-thread shutdown and disk cache flushing on exit.

## Inputs and Queries

- **`@engine.input`** registers a mutable data root. Call `my_input.set(value)` (or `my_input.set(*args, value=value)` for keyed inputs) to update it. Setting an input to its current value is a no-op and does not bump `engine.revision`.
- **`@engine.query`** registers a memoized computation. It re-executes only when an upstream dependency's value actually changes.

### Naming & Factory Functions

By default, a query's identity is `module:qualname`. When creating multiple queries from a factory or loop, pass an explicit `name=` so each gets its own cache identity (and stable disk key):

```python
def make_scaler(k: int):
    @engine.query(name=f"scale_by_{k}")
    def scale(x: int) -> int:
        return k * x
    return scale
```

### Methods as Queries

Decorate methods directly on frozen dataclasses or `NamedTuple`s—`self` becomes part of the cache key just like any other argument:

```python
from dataclasses import dataclass

@dataclass(frozen=True)
class Document:
    path: str

    @engine.query
    def word_count(self) -> int:
        return len(read_file(self.path).split())
```

## Value Fingerprinting & `register_type`

Cascade fingerprints values deterministically (no `pickle`) so `1`, `1.0`, and `True` are distinct, and dict insertion order is preserved. Builtin primitives, containers, `Decimal`, `Fraction`, `UUID`, `Enum`, `Path`, `datetime`, dataclasses, `NamedTuple`s, exceptions, and NumPy arrays are supported out of the box.

For custom classes, register an encoder/decoder pair via {func}`~cascade.register_type`:

```python
from decimal import Decimal
from cascade import register_type

class Money:
    def __init__(self, amount: Decimal, currency: str):
        self.amount = amount
        self.currency = currency

register_type(
    Money,
    encode=lambda m: (m.amount, m.currency),
    decode=lambda fields: Money(*fields),
    name="billing.Money/1",
)
```

## Atomic Transactions

Batch multiple input and collection updates into a single revision using {meth}`~cascade.Engine.transaction`:

```python
with engine.transaction():
    theme.set("dark")
    layout.set("grid")
```

If an exception is raised inside the `with` block, all queued input updates and collection mutations roll back atomically.

## Side-Effect Accumulators

Use {meth}`~cascade.Engine.accumulator` to collect side effects (such as compiler warnings or audit logs) that replay deterministically on cache hits:

```python
warnings = engine.accumulator("warnings")

@engine.query
def validate():
    data = fetch_data()
    if not data:
        warnings.push("No data found")
    return data

effects = {}
validate(effects=effects)
print(effects.get("warnings", []))
```

## Special Query Options

- **Pass-through (`memoize=False`):** Tracks dependencies without keeping large intermediate results in the LRU cache.
- **Error caching (`cache_exceptions=...`):** Caches and re-raises exceptions on repeated calls with the same inputs (control-flow exceptions like {exc}`~cascade.QueryCancelled` are never cached).
- **Time-to-live (`ttl=seconds`):** Automatically re-evaluates time-sensitive queries once `ttl` seconds have elapsed, propagating downstream only if the new value differs.
