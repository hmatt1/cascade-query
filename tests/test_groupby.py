from __future__ import annotations

import threading
from dataclasses import dataclass

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import cascade
from cascade import CascadeDict, CascadeList, CascadeSet, Engine, groupby


@dataclass(frozen=True)
class _Sym:
    uid: str
    kind: str
    pkg: str


@dataclass(frozen=True)
class _Check:
    code: str
    severity: str


def test_groupby_plain_python_and_validation() -> None:
    assert groupby([1, 2, 3, 4], lambda x: x % 2) == {1: (1, 3), 0: (2, 4)}
    assert groupby(
        [1, 2, 3, 4], key=lambda x: x % 2, value=lambda x: x * 10, reduce=sum
    ) == {1: 40, 0: 60}
    assert groupby([], key=lambda x: x) == {}
    with pytest.raises(TypeError, match="key must be callable"):
        groupby([1], 123)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="value must be callable"):
        groupby([1], lambda x: x, value=123)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="reduce must be callable"):
        groupby([1], lambda x: x, reduce=123)  # type: ignore[arg-type]


def test_groupby_vctx_patterns_and_incrementality() -> None:
    engine = Engine()
    pkg_symbols: CascadeDict = CascadeDict(
        engine,
        {
            "pkg_a": (_Sym("a:1", "component", "pkg_a"), _Sym("a:2", "wire", "pkg_a")),
            "pkg_b": (
                _Sym("b:1", "struct", "pkg_b"),
                _Sym("b:2", "component", "pkg_b"),
            ),
        },
    )
    pkg_imports: CascadeDict = CascadeDict(
        engine,
        {
            "pkg_a": ("std", "utils"),
            "pkg_b": ("pkg_a", "utils"),
        },
    )
    pkg_checks: CascadeDict = CascadeDict(
        engine,
        {
            "pkg_a": (_Check("E_WIDTH", "ERROR"), _Check("W_UNUSED", "WARN")),
            "pkg_b": (_Check("E_WIDTH", "ERROR"), _Check("E_PORT", "ERROR")),
        },
    )

    def kind_of(rec: _Sym) -> str:
        kind_of.calls += 1
        return rec.kind

    kind_of.calls = 0

    @engine.query
    def symbols_by_kind() -> dict[str, tuple[_Sym, ...]]:
        return groupby(
            (r for syms in pkg_symbols.values() for r in syms),
            key=kind_of,
        )

    @engine.query
    def importers_by_target() -> dict[str, tuple[str, ...]]:
        return groupby(
            (
                (pkg, target)
                for pkg, targets in pkg_imports.items()
                for target in targets
            ),
            key=lambda pair: pair[1],
            value=lambda pair: pair[0],
        )

    @engine.query
    def error_counts_by_code() -> dict[str, int]:
        return groupby(
            (
                c
                for checks in pkg_checks.values()
                for c in checks
                if c.severity == "ERROR"
            ),
            key=lambda c: c.code,
            reduce=len,
        )

    assert getattr(symbols_by_kind.raw, "__cascade_rewritten__", False)
    assert getattr(importers_by_target.raw, "__cascade_rewritten__", False)
    assert getattr(error_counts_by_code.raw, "__cascade_rewritten__", False)

    by_kind = symbols_by_kind()
    assert set(by_kind.keys()) == {"component", "wire", "struct"}
    assert [r.uid for r in by_kind["component"]] == ["a:1", "b:2"]
    assert kind_of.calls == 4

    # Updating 1 package only invokes kind_of on that package's symbols (+1, not +3)
    pkg_symbols["pkg_b"] = (_Sym("b:3", "bundle", "pkg_b"),)
    by_kind2 = symbols_by_kind()
    assert set(by_kind2.keys()) == {"component", "wire", "bundle"}
    assert [r.uid for r in by_kind2["component"]] == ["a:1"]
    assert kind_of.calls == 5

    # Reverse import graph updates incrementally
    assert importers_by_target() == {
        "std": ("pkg_a",),
        "utils": ("pkg_a", "pkg_b"),
        "pkg_a": ("pkg_b",),
    }
    pkg_imports["pkg_c"] = ("pkg_a",)
    assert importers_by_target()["pkg_a"] == ("pkg_b", "pkg_c")
    del pkg_imports["pkg_b"]
    assert importers_by_target() == {
        "std": ("pkg_a",),
        "utils": ("pkg_a",),
        "pkg_a": ("pkg_c",),
    }

    # Error counts by code
    assert error_counts_by_code() == {"E_WIDTH": 2, "E_PORT": 1}
    pkg_checks["pkg_b"] = ()
    assert error_counts_by_code() == {"E_WIDTH": 1}

    # Inspect pipelines shows reducer="groupby" with flatmap stage
    pipes = {
        p["site"].split(":")[0].split(".")[-1]: p for p in engine.inspect_pipelines()
    }
    for name in ("symbols_by_kind", "importers_by_target", "error_counts_by_code"):
        assert pipes[name]["reducer"] == "groupby"
        assert pipes[name]["stages"] == ["flatmap"]


def test_groupby_all_supported_reducers_and_module_attr() -> None:
    engine = Engine()
    xs = CascadeList(engine, [1, 2, 3, 4, 5, 6])

    @engine.query
    def all_reducers():
        return (
            groupby(xs, lambda x: x % 2, reduce=tuple),
            groupby(xs, lambda x: x % 2, reduce=list),
            groupby(xs, lambda x: x % 2, reduce=set),
            groupby(xs, lambda x: x % 2, reduce=frozenset),
            groupby(xs, lambda x: x % 2, reduce=len),
            groupby(xs, lambda x: x % 2, reduce=sum),
            groupby(xs, lambda x: x % 2, reduce=min),
            groupby(xs, lambda x: x % 2, reduce=max),
            groupby(xs, lambda x: x % 2, value=lambda x: x > 4, reduce=any),
            groupby(xs, lambda x: x % 2, value=lambda x: x > 0, reduce=all),
            cascade.groupby(xs, key=lambda x: x % 3, reduce=len),
            # Custom callable reducer falls back cleanly to plain Python
            groupby(xs, lambda x: x % 2, reduce=lambda vs: "-".join(map(str, vs))),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            groupby(xs, lambda x: x % 2, reduce=tuple),
            groupby(xs, lambda x: x % 2, reduce=list),
            groupby(xs, lambda x: x % 2, reduce=set),
            groupby(xs, lambda x: x % 2, reduce=frozenset),
            groupby(xs, lambda x: x % 2, reduce=len),
            groupby(xs, lambda x: x % 2, reduce=sum),
            groupby(xs, lambda x: x % 2, reduce=min),
            groupby(xs, lambda x: x % 2, reduce=max),
            groupby(xs, lambda x: x % 2, value=lambda x: x > 4, reduce=any),
            groupby(xs, lambda x: x % 2, value=lambda x: x > 0, reduce=all),
            cascade.groupby(xs, key=lambda x: x % 3, reduce=len),
            groupby(xs, lambda x: x % 2, reduce=lambda vs: "-".join(map(str, vs))),
        )

    assert all_reducers() == plain()
    xs[0] = 10  # moves from group 1 to group 0
    assert all_reducers() == plain()
    xs[1] = 8  # stays in group 0 (in-place replace)
    assert all_reducers() == plain()
    xs.insert(0, 7)
    assert all_reducers() == plain()
    xs.pop(2)
    assert all_reducers() == plain()


def test_groupby_key_identity_nan_keys_errors_and_reverse() -> None:
    engine = Engine()
    xs = CascadeList(engine, [1, 1.0, 2])

    @engine.query
    def by_self():
        return groupby(xs, lambda x: x)

    res0 = by_self()
    assert res0 == {1: (1, 1.0), 2: (2,)}
    assert type(next(iter(res0.keys()))) is int

    # Removing int 1 leaves float 1.0 as the group's first key -> must be float!
    xs.pop(0)
    res1 = by_self()
    assert list(res1.keys()) == [1.0, 2]
    assert type(next(iter(res1.keys()))) is float

    # NaN keys fall back to plain groupby (each NaN is its own bucket)
    nans = CascadeList(engine, [1.0, float("nan"), float("nan")])

    @engine.query
    def nan_groups():
        return groupby(nans, lambda x: x)

    assert len(nan_groups()) == 3
    nans[0] = float("nan")
    assert len(nan_groups()) == 3

    # Reversed source preserves exact reversed first-seen key & element order
    rev_xs = CascadeList(engine, [1, 2, 3, 4])

    @engine.query
    def rev_groups():
        return groupby(reversed(rev_xs), key=lambda x: x % 2)

    assert list(rev_groups().items()) == [(0, (4, 2)), (1, (3, 1))]
    rev_xs.append(5)
    assert list(rev_groups().items()) == [(1, (5, 3, 1)), (0, (4, 2))]

    # Unhashable key or raising key/value recovers cleanly when fixed
    bad = CascadeList(engine, [1, 2])

    @engine.query(cache_exceptions=False)
    def div_groups():
        return groupby(bad, key=lambda x: 10 // x)

    assert div_groups() == {10: (1,), 5: (2,)}
    bad.append(0)
    with pytest.raises(ZeroDivisionError):
        div_groups()
    bad.pop()
    assert div_groups() == {10: (1,), 5: (2,)}


def test_groupby_safety_guards_shadowing_and_disk_persistence(tmp_path) -> None:
    engine = Engine()
    xs = CascadeList(engine, [1, 2, 3])
    factor = engine.input(lambda: 2)
    acc = engine.accumulator("g_log")

    # Reading an input inside key= marks pipeline impure so updates stay fresh
    @engine.query
    def dynamic_key():
        return groupby(xs, key=lambda x: x % factor())

    assert dynamic_key() == {1: (1, 3), 0: (2,)}
    factor.set(3)
    assert dynamic_key() == {1: (1,), 2: (2,), 0: (3,)}

    # Accumulator inside key= replays in plain Python order
    @engine.query
    def effectful_key():
        return groupby(xs, key=lambda x: (acc.push(x), x % 2)[1])

    eff: dict[str, list[object]] = {}
    assert effectful_key(effects=eff) == {1: (1, 3), 0: (2,)}
    assert eff["g_log"] == [1, 2, 3]
    xs.append(4)
    eff2: dict[str, list[object]] = {}
    assert effectful_key(effects=eff2) == {1: (1, 3), 0: (2, 4)}
    assert eff2["g_log"] == [1, 2, 3, 4]

    # Mutable values rebuild safely (D62)
    @engine.query
    def mutable_values():
        g = groupby(xs, key=lambda x: x % 2, value=lambda x: [x], reduce=list)
        g[1][0].append(99)
        return g

    assert mutable_values()[1] == [[1, 99], [3]]
    xs.append(5)
    assert mutable_values()[1] == [[1, 99], [3], [5]]

    # Shadowing groupby locally or using itertools.groupby is NOT rewritten
    from itertools import groupby as iter_groupby

    @engine.query
    def uses_itertools():
        return [(k, list(g)) for k, g in iter_groupby([1, 1, 2])]

    assert uses_itertools() == [(1, [1, 1]), (2, [2])]

    @engine.query
    def local_shadow():
        def groupby(it, key):  # noqa: F811
            return ("shadowed", tuple(it))

        return groupby(xs, lambda x: x)

    assert not getattr(local_shadow.raw, "__cascade_rewritten__", False)
    assert local_shadow()[0] == "shadowed"

    # Snapshot + transaction + CascadeSet
    s = CascadeSet(engine, [1, 2, 3])

    @engine.query
    def set_grouped():
        return groupby(s, key=lambda x: x % 2, reduce=sum)

    assert set_grouped() == {1: 4, 0: 2}
    with engine.snapshot() as snap:
        with engine.transaction():
            s.add(4)
            s.add(5)
        assert set_grouped(snapshot=snap) == {1: 4, 0: 2}
        assert set_grouped() == {1: 9, 0: 6}

    # Disk persistence with named collection (both backends)
    for backend in ("mdbx", "sqlite"):
        cache_dir = tmp_path / f"gb_cache_{backend}"
        with Engine(cache_dir=cache_dir, cache_backend=backend) as e1:
            items = CascadeList(e1, [1, 2, 3], name="items")

            @e1.query(name="persisted_gb")
            def persisted_gb():
                return groupby(items, key=lambda x: x % 2)

            assert persisted_gb() == {1: (1, 3), 0: (2,)}

        with Engine(cache_dir=cache_dir, cache_backend=backend) as e2:
            items2 = CascadeList(e2, name="items")

            @e2.query(name="persisted_gb")
            def persisted_gb2():
                return groupby(items2, key=lambda x: x % 2)

            assert persisted_gb2() == {1: (1, 3), 0: (2,)}
            items2.append(4)
            assert persisted_gb2() == {1: (1, 3), 0: (2, 4)}


def test_groupby_replace_unfrozen_filtered_and_invalid_runtime_args() -> None:
    engine = Engine()
    xs = CascadeList(engine, [-2, 1, 2])

    # Filtered groupby: replacing a filtered-out element with a passing one
    # exercises _GroupByReducer.replace(old_k=None) and out-of-order result()
    # skipping filtered-out uids.
    @engine.query
    def pos_groups():
        return groupby((x for x in xs if x > 0), key=lambda x: x % 2)

    assert pos_groups() == {1: (1,), 0: (2,)}
    xs[0] = 3  # previously filtered out -> now enters group 1 at front
    assert pos_groups() == {1: (3, 1), 0: (2,)}
    xs[1] = -5  # leaves group 1, leaving a filtered-out uid in iteration_order
    assert pos_groups() == {1: (3,), 0: (2,)}

    # Replacing a frozen value with an unfrozen value triggers rebuild safety
    ys = CascadeList(engine, [1, 2])

    @engine.query
    def maybe_mutable():
        g = groupby(
            ys,
            key=lambda x: x,
            value=lambda x: [x] if x == 99 else x,
            reduce=list,
        )
        if 99 in g:
            g[99][0].append(1)
        return g

    assert maybe_mutable() == {1: [1], 2: [2]}
    ys[0] = 99
    assert maybe_mutable()[99] == [[99, 1]]
    ys.append(3)
    assert maybe_mutable()[99] == [[99, 1]]

    # Non-callable key= or value= at runtime inside a rewritten query falls back
    # cleanly and raises TypeError.
    bad_key = engine.input(lambda: 123, name="bad_key")
    bad_val = engine.input(lambda: 456, name="bad_val")

    @engine.query(cache_exceptions=False)
    def bad_key_q():
        return groupby(ys, key=bad_key())

    @engine.query(cache_exceptions=False)
    def bad_val_q():
        return groupby(ys, key=lambda x: 0, value=bad_val())

    with pytest.raises(TypeError, match="key must be callable"):
        bad_key_q()
    with pytest.raises(TypeError, match="value must be callable"):
        bad_val_q()


def test_groupby_reversed_min_max_tiebreaking() -> None:
    """groupby(reversed(xs), ..., reduce=min/max) must not double-reverse ties."""
    engine = Engine()
    xs = CascadeList(engine, [1, 1.0])

    @engine.query
    def rw():
        return (
            groupby(reversed(xs), key=lambda x: 0, reduce=min),
            groupby(reversed(xs), key=lambda x: 0, reduce=max),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            groupby(reversed(xs), key=lambda x: 0, reduce=min),
            groupby(reversed(xs), key=lambda x: 0, reduce=max),
        )

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    for step in range(4):
        r_min, r_max = rw()
        p_min, p_max = plain()
        assert type(r_min[0]) is type(p_min[0]), f"min mismatch at step {step}"
        assert type(r_max[0]) is type(p_max[0]), f"max mismatch at step {step}"
        if step == 0:
            xs.insert(0, 1.0)
        elif step == 1:
            xs[2] = 1
        elif step == 2:
            # Grow past 16 items so _settle uses positions() too
            xs.extend([2] * 18)
            xs.insert(0, 1.0)


def test_groupby_signed_zero_key_replacement() -> None:
    """Replacing +0.0 with -0.0 (or complex signed zero) must update the dict key sign."""
    import math

    engine = Engine()
    xs = CascadeList(engine, [0.0, 1.0])

    @engine.query
    def rw():
        return groupby(xs, key=lambda x: x)

    @engine.query(incremental_per_element=False)
    def plain():
        return groupby(xs, key=lambda x: x)

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    _ = rw(), plain()
    xs[0] = -0.0
    k_rw = next(iter(rw().keys()))
    k_pl = next(iter(plain().keys()))
    assert math.copysign(1.0, k_rw) == math.copysign(1.0, k_pl) == -1.0

    # Complex signed zero
    cs = CascadeList(engine, [complex(0.0, 0.0), complex(1.0, 0.0)])

    @engine.query
    def rw_c():
        return groupby(cs, key=lambda x: x)

    @engine.query(incremental_per_element=False)
    def plain_c():
        return groupby(cs, key=lambda x: x)

    _ = rw_c(), plain_c()
    cs[0] = complex(-0.0, -0.0)
    kc_rw = next(iter(rw_c().keys()))
    kc_pl = next(iter(plain_c().keys()))
    assert math.copysign(1.0, kc_rw.real) == math.copysign(1.0, kc_pl.real) == -1.0
    assert math.copysign(1.0, kc_rw.imag) == math.copysign(1.0, kc_pl.imag) == -1.0


def test_groupby_mutable_hashable_key_rebuilds_safely() -> None:
    """Mutable hashable group keys mutated by the query body must not leak across runs."""

    class _MutableKey:
        def __init__(self, v: int) -> None:
            self.v = v

    engine = Engine()
    xs = CascadeList(engine, [1, 2])

    @engine.query
    def rw() -> list[int]:
        g = groupby(xs, key=lambda x: _MutableKey(x), reduce=len)
        for k in g:
            k.v += 10
        return [k.v for k in g]

    @engine.query(incremental_per_element=False)
    def plain() -> list[int]:
        g = groupby(xs, key=lambda x: _MutableKey(x), reduce=len)
        for k in g:
            k.v += 10
        return [k.v for k in g]

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    assert rw() == plain() == [11, 12]
    xs.append(3)
    assert rw() == plain() == [11, 12, 13]


def test_groupby_nan_key_recovery_resumes_incrementality() -> None:
    """After a NaN key is removed or replaced, groupby resumes incremental execution."""
    engine = Engine()
    xs = CascadeList(engine, [1.0, 2.0, float("nan")])

    def key_fn(x: float) -> float:
        key_fn.calls += 1  # type: ignore[attr-defined]
        return x

    key_fn.calls = 0  # type: ignore[attr-defined]

    @engine.query
    def grouped():
        return groupby(xs, key=key_fn, reduce=len)

    assert getattr(grouped.raw, "__cascade_rewritten__", False)
    assert len(grouped()) == 3
    # Remove the NaN element -> next run recovers and stays incremental
    xs.pop()
    assert grouped() == {1.0: 1, 2.0: 1}
    calls_before = key_fn.calls  # type: ignore[attr-defined]
    xs.append(3.0)
    assert grouped() == {1.0: 1, 2.0: 1, 3.0: 1}
    # Only the single newly appended element should invoke key_fn
    assert key_fn.calls - calls_before == 1  # type: ignore[attr-defined]

    # Also test replace with NaN then replace back to normal
    xs[0] = float("nan")
    assert len(grouped()) == 3
    xs[0] = 4.0
    assert grouped() == {4.0: 1, 2.0: 1, 3.0: 1}
    calls_before2 = key_fn.calls  # type: ignore[attr-defined]
    xs.append(5.0)
    assert grouped() == {4.0: 1, 2.0: 1, 3.0: 1, 5.0: 1}
    assert key_fn.calls - calls_before2 == 1  # type: ignore[attr-defined]


def test_groupby_concurrent_reads_and_mutations() -> None:
    engine = Engine()
    d = CascadeDict(engine, {f"p{i}": (i, i + 1) for i in range(5)})

    @engine.query
    def grouped():
        return groupby(
            (v for vals in d.values() for v in vals), key=lambda x: x % 3, reduce=len
        )

    errors: list[BaseException] = []

    def reader() -> None:
        try:
            for _ in range(30):
                res = grouped()
                assert isinstance(res, dict)
                assert all(v > 0 for v in res.values())
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    def writer() -> None:
        try:
            for step in range(20):
                d[f"p{step % 5}"] = (step, step + 1, step + 2)
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(3)] + [
        threading.Thread(target=writer)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []


@settings(max_examples=40, deadline=None)
@given(
    initial=st.lists(st.integers(-4, 4), max_size=6),
    ops=st.lists(
        st.one_of(
            st.tuples(st.just("append"), st.integers(-4, 4)),
            st.tuples(st.just("insert0"), st.integers(-4, 4)),
            st.tuples(st.just("replace"), st.integers(0, 10), st.integers(-4, 4)),
            st.tuples(st.just("pop"), st.integers(0, 10)),
            st.tuples(st.just("clear"), st.none()),
        ),
        max_size=15,
    ),
)
def test_groupby_differential_against_plain_python(
    initial: list[int], ops: list[tuple]
) -> None:
    engine = Engine()
    xs = CascadeList(engine, list(initial))

    @engine.query
    def rw():
        return (
            groupby(xs, lambda x: x % 3, reduce=tuple),
            groupby(xs, lambda x: x % 3, value=lambda x: x * 2, reduce=list),
            groupby(xs, lambda x: x % 3, reduce=set),
            groupby(xs, lambda x: x % 3, reduce=frozenset),
            groupby(xs, lambda x: x % 3, reduce=len),
            groupby(xs, lambda x: x % 3, reduce=sum),
            groupby(xs, lambda x: x % 3, reduce=min),
            groupby(xs, lambda x: x % 3, reduce=max),
            groupby(xs, lambda x: x % 3, value=lambda x: x > 0, reduce=any),
            groupby(xs, lambda x: x % 3, value=lambda x: x >= 0, reduce=all),
            groupby(reversed(xs), lambda x: x % 3, reduce=tuple),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            groupby(xs, lambda x: x % 3, reduce=tuple),
            groupby(xs, lambda x: x % 3, value=lambda x: x * 2, reduce=list),
            groupby(xs, lambda x: x % 3, reduce=set),
            groupby(xs, lambda x: x % 3, reduce=frozenset),
            groupby(xs, lambda x: x % 3, reduce=len),
            groupby(xs, lambda x: x % 3, reduce=sum),
            groupby(xs, lambda x: x % 3, reduce=min),
            groupby(xs, lambda x: x % 3, reduce=max),
            groupby(xs, lambda x: x % 3, value=lambda x: x > 0, reduce=any),
            groupby(xs, lambda x: x % 3, value=lambda x: x >= 0, reduce=all),
            groupby(reversed(xs), lambda x: x % 3, reduce=tuple),
        )

    def _check() -> None:
        r_res = rw()
        p_res = plain()
        assert r_res == p_res
        # Also verify exact dict key order matches plain Python!
        for r_dict, p_dict in zip(r_res, p_res):
            assert list(r_dict.keys()) == list(p_dict.keys())

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    _check()
    for op in ops:
        kind = op[0]
        if kind == "append":
            xs.append(op[1])
        elif kind == "insert0":
            xs.insert(0, op[1])
        elif kind == "replace" and xs:
            xs[op[1] % len(xs)] = op[2]
        elif kind == "pop" and xs:
            xs.pop(op[1] % len(xs))
        elif kind == "clear":
            xs.clear()
        _check()


@settings(max_examples=40, deadline=None)
@given(
    ops=st.lists(
        st.one_of(
            st.tuples(
                st.just("set"),
                st.sampled_from(["p0", "p1", "p2", "p3"]),
                st.lists(
                    st.sampled_from([0, 1, 1.0, True, False, 2, -1]),
                    max_size=4,
                ).map(tuple),
            ),
            st.tuples(st.just("del"), st.sampled_from(["p0", "p1", "p2", "p3"])),
        ),
        min_size=1,
        max_size=15,
    )
)
def test_groupby_flatmap_differential_with_equal_across_types_keys(
    ops: list[tuple],
) -> None:
    engine = Engine()
    d: CascadeDict = CascadeDict(engine, {"p0": (1, 2), "p1": (1.0, True)})

    @engine.query
    def rw():
        return (
            groupby(
                (v for vals in d.values() for v in vals), lambda x: x, reduce=tuple
            ),
            groupby((v for vals in d.values() for v in vals), lambda x: x, reduce=len),
            groupby(
                (v for vals in d.values() for v in vals),
                lambda x: x % 2,
                reduce=sum,
            ),
            groupby(
                (v for vals in d.values() for v in vals),
                lambda x: x % 2,
                reduce=min,
            ),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            groupby(
                (v for vals in d.values() for v in vals), lambda x: x, reduce=tuple
            ),
            groupby((v for vals in d.values() for v in vals), lambda x: x, reduce=len),
            groupby(
                (v for vals in d.values() for v in vals),
                lambda x: x % 2,
                reduce=sum,
            ),
            groupby(
                (v for vals in d.values() for v in vals),
                lambda x: x % 2,
                reduce=min,
            ),
        )

    def _check() -> None:
        r_res = rw()
        p_res = plain()
        assert r_res == p_res
        for r_dict, p_dict in zip(r_res, p_res):
            assert list(r_dict.keys()) == list(p_dict.keys())
            assert [type(k) for k in r_dict.keys()] == [type(k) for k in p_dict.keys()]

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    _check()
    for op in ops:
        if op[0] == "set":
            d[op[1]] = op[2]
        else:
            d.pop(op[1], None)
        _check()
