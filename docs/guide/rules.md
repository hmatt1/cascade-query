# The Rules Your Code Must Follow

:::{warning}
Cascade returns correct results only if queries follow these rules. Breaking one usually gives **a plausible wrong answer with no error**, so read them before writing your first query.
:::

## 1. Read only tracked state

A query must read only its arguments, `@engine.input` nodes, other `@engine.query` nodes, and Cascade collections. Files, environment variables, the clock, randomness, globals, and ordinary object attributes are invisible to Cascade—if they change, the old cached result is still served.

```python
CONFIG = {"factor": 1}

@engine.query
def scaled():
    return n() * CONFIG["factor"]   # wrong: CONFIG is not tracked
```

Put external data in an `@engine.input` and update it with `.set()`. For external data you cannot push in (such as an HTTP response), give the query a `ttl=`.

## 2. Never mutate a cached value

Cascade returns the cached object itself by reference, not a copy. Mutating a returned list, dict, or object corrupts the cache for every caller.

```python
rows = items()
rows.append(99)         # wrong: mutates the cached list in place
rows = [*items(), 99]   # right: build a new list
```

:::{tip}
In tests and development, enable mutation detection via `Engine(check_mutations=True)` or call {meth}`~cascade.Engine.check_mutations`. Cascade hashes cached values and raises {exc}`~cascade.MutatedValueError` naming any object modified in place.
:::

## 3. Return values, not iterators

A generator, `map`, or `zip` can only be consumed once; the second caller would see it empty. Return a `list` or `tuple` instead. Cascade raises {exc}`~cascade.UnencodableValueError` if a memoized query returns a one-shot iterator (`memoize=False` queries are exempt because they store no value).

## 4. Do not rely on side effects

On a cache hit the query body does not run, so `print()`, logging, or file writes will not execute. Use an {class}`~cascade.Accumulator` for side effects that must be replayed on cache hits, or [Observational Lifecycle Hooks](inspection) for live progress and timing.

## 5. Bump `version=` when external code changes

With `cache_dir`, Cascade's code hash automatically covers your query's bytecode, helper functions and classes in your program, module constants, closure values, and defaults. It does **not** cover upgraded third-party libraries or dynamically dispatched `obj.method()` calls. Bump `version=` on `@engine.query(version=2)` (or `Engine(cache_version=...)`) when those change.

## 6. Use Cascade collection methods directly

Certain CPython builtins bypass Python-level subclass hooks:
- On {class}`~cascade.CascadeSet`, avoid `frozenset(s)`, `{*s}`, and `plain | s` inside queries—use `s.copy()` or put the collection on the left (`s | plain`).
- On {class}`~cascade.CascadeList`, avoid `heapq.heapify(xs)` and `list.sort(xs)`—use `xs.sort()` instead.

## 7. Arguments must be immutable values (`self` included)

Pass plain values, tuples, `NamedTuple`s, frozen dataclasses, or types registered with {func}`~cascade.register_type`. Ordinary mutable objects (hashed by identity) are rejected with `TypeError`, because mutating an attribute would silently miss invalidation.

:::{tip}
If a result ever looks stale, compare it against a fresh `Engine()` without `cache_dir` (or after calling {meth}`~cascade.Engine.clear_disk_cache`). See [Cascade Guarantees](../guarantees) for the full contract and test strength of every guarantee.
:::
