from __future__ import annotations

from dataclasses import dataclass

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from cascade import CascadeDict, CascadeList, CascadeSet, Engine


@dataclass(frozen=True)
class _Symbol:
    uid: str
    kind: str
    is_top: bool = False


@dataclass(frozen=True)
class _Check:
    severity: str
    msg: str


@dataclass(frozen=True)
class _Report:
    checks: tuple[_Check, ...]


def test_flatmap_vctx_workspace_symbols_incremental() -> None:
    engine = Engine()
    pkg_symbols: CascadeDict = CascadeDict(
        engine,
        {
            f"pkg_{i}": (
                _Symbol(f"pkg_{i}:top", "component", is_top=(i % 2 == 0)),
                _Symbol(f"pkg_{i}:w", "wire", is_top=False),
            )
            for i in range(6)
        },
    )

    def keep_top(rec: _Symbol) -> bool:
        keep_top.calls += 1
        return rec.kind == "component" and rec.is_top

    keep_top.calls = 0

    @engine.query
    def top_components() -> list[_Symbol]:
        return [r for syms in pkg_symbols.values() for r in syms if keep_top(r)]

    assert getattr(top_components.raw, "__cascade_rewritten__", False)
    first = top_components()
    assert [r.uid for r in first] == ["pkg_0:top", "pkg_2:top", "pkg_4:top"]
    assert keep_top.calls == 12  # 6 packages * 2 symbols

    # Inspect pipeline reports flatmap stage and fused_stage_count == 1
    pipes = engine.inspect_pipelines()
    assert len(pipes) == 1
    assert "flatmap" in pipes[0]["stages"]
    assert pipes[0]["fused_stage_count"] == 1

    # Editing 1 package only re-evaluates that 1 package's symbols (3 symbols)
    pkg_symbols["pkg_1"] = (
        _Symbol("pkg_1:top", "component", is_top=True),
        _Symbol("pkg_1:sub", "component", is_top=False),
        _Symbol("pkg_1:w", "wire", is_top=False),
    )
    second = top_components()
    assert [r.uid for r in second] == [
        "pkg_0:top",
        "pkg_1:top",
        "pkg_2:top",
        "pkg_4:top",
    ]
    assert keep_top.calls == 15  # +3 only, not +13

    # Removing a package drops its emitted children without re-running other packages
    del pkg_symbols["pkg_2"]
    third = top_components()
    assert [r.uid for r in third] == ["pkg_0:top", "pkg_1:top", "pkg_4:top"]
    assert keep_top.calls == 15


def test_flatmap_vctx_package_reports_checks() -> None:
    engine = Engine()
    reports: CascadeDict = CascadeDict(
        engine,
        {
            "a": _Report((_Check("ERROR", "e1"), _Check("WARN", "w1"))),
            "b": _Report((_Check("WARN", "w2"),)),
        },
    )

    @engine.query
    def error_count() -> int:
        return sum(
            1 for r in reports.values() for c in r.checks if c.severity == "ERROR"
        )

    @engine.query
    def all_error_msgs() -> list[str]:
        return [
            c.msg for r in reports.values() for c in r.checks if c.severity == "ERROR"
        ]

    assert error_count() == 1
    assert all_error_msgs() == ["e1"]

    reports["b"] = _Report((_Check("ERROR", "e2"), _Check("ERROR", "e3")))
    assert error_count() == 3
    assert all_error_msgs() == ["e1", "e2", "e3"]

    reports["a"] = _Report(())
    assert error_count() == 2
    assert all_error_msgs() == ["e2", "e3"]


def test_flatmap_all_reducers_and_three_levels() -> None:
    engine = Engine()
    xs = CascadeList(engine, [(1, 2), (3,), ()])

    @engine.query
    def all_results():
        return (
            [y * 10 for row in xs if row for y in row],
            {y for row in xs for y in row},
            {y % 2: y for row in xs for y in row},
            sum(y for row in xs for y in row),
            len([y for row in xs for y in row]),
            min(y for row in xs for y in row),
            max(y for row in xs for y in row),
            sorted((y for row in xs for y in row), key=lambda v: v % 2),
            any(y > 2 for row in xs for y in row),
            all(y > 0 for row in xs for y in row),
            ",".join(str(y) for row in xs for y in row),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            [y * 10 for row in xs if row for y in row],
            {y for row in xs for y in row},
            {y % 2: y for row in xs for y in row},
            sum(y for row in xs for y in row),
            len([y for row in xs for y in row]),
            min(y for row in xs for y in row),
            max(y for row in xs for y in row),
            sorted((y for row in xs for y in row), key=lambda v: v % 2),
            any(y > 2 for row in xs for y in row),
            all(y > 0 for row in xs for y in row),
            ",".join(str(y) for row in xs for y in row),
        )

    assert all_results() == plain()
    xs[0] = (4, 5, 6)
    assert all_results() == plain()
    xs.insert(0, (0, 2))
    assert all_results() == plain()
    xs.pop(2)
    assert all_results() == plain()

    # 3-level nested comprehension + shadowed loop variable
    cube = CascadeList(engine, [((1, 2), (3,)), ((4,),)])

    @engine.query
    def deep():
        return [x for x in cube for x in x for x in x]

    assert deep() == [1, 2, 3, 4]
    cube.append(((5, 6),))
    assert deep() == [1, 2, 3, 4, 5, 6]


def test_flatmap_outer_and_inner_reverse_and_tiebreaking() -> None:
    engine = Engine()
    xs = CascadeList(engine, [(1, 2), (3, 4)])

    @engine.query
    def variants():
        return (
            [y for x in reversed(xs) for y in x],
            list(reversed([y for x in xs for y in x])),
            list(reversed([y for x in reversed(xs) for y in x])),
            sorted((y for x in reversed(xs) for y in x), key=lambda v: v % 2),
            min((y for x in reversed(xs) for y in x), key=lambda v: 0),
        )

    @engine.query(incremental_per_element=False)
    def plain():
        return (
            [y for x in reversed(xs) for y in x],
            list(reversed([y for x in xs for y in x])),
            list(reversed([y for x in reversed(xs) for y in x])),
            sorted((y for x in reversed(xs) for y in x), key=lambda v: v % 2),
            min((y for x in reversed(xs) for y in x), key=lambda v: 0),
        )

    assert variants() == plain()
    xs.append((5, 6))
    assert variants() == plain()
    xs[1] = (7,)
    assert variants() == plain()


def test_flatmap_chained_map_filter_and_non_cascade_fallback() -> None:
    engine = Engine()
    xs = CascadeList(engine, [(1, 2, 3), (4, 5)])

    @engine.query
    def chained():
        return list(
            map(
                lambda v: v * 10,
                filter(lambda v: v % 2 == 1, (y for row in xs for y in row)),
            )
        )

    assert chained() == [10, 30, 50]
    xs.append((6, 7))
    assert chained() == [10, 30, 50, 70]

    # Non-Cascade source executes via _fallback cleanly
    plain_rows = [(1, 2), (3,)]

    @engine.query
    def over_plain():
        return [y + 1 for row in plain_rows for y in row]

    assert over_plain() == [2, 3, 4]


def test_flatmap_lazy_short_circuit_and_error_recovery() -> None:
    engine = Engine()
    xs = CascadeList(engine, [(1, 0)])

    @engine.query
    def any_inv() -> bool:
        return any(1 / y for row in xs for y in row)

    # Plain Python stops at 1 / 1 and returns True without hitting 1 / 0
    assert any_inv() is True

    # Non-iterable element raises, then recovers once removed or replaced
    ys = CascadeList(engine, [(1, 2), 99])

    @engine.query(cache_exceptions=False)
    def flat_sum() -> int:
        return sum(v for row in ys for v in row)

    with pytest.raises(TypeError):
        flat_sum()

    ys[1] = (3, 4)
    assert flat_sum() == 10

    # Replace with a failing element mid-way, then remove it
    ys[0] = 42
    with pytest.raises(TypeError):
        flat_sum()
    del ys[0]
    assert flat_sum() == 7

    # Error mid-way through reducer.add() rolls back already-added children
    # (both on add and on replace).
    from cascade import groupby

    bad_gb = CascadeList(engine, [(1, [2])])

    @engine.query(cache_exceptions=False)
    def gb_flat() -> dict[int, tuple[int, ...]]:
        return groupby((v for row in bad_gb for v in row), key=lambda x: x)

    with pytest.raises(TypeError):
        gb_flat()
    bad_gb[0] = (1, 2)
    assert gb_flat() == {1: (1,), 2: (2,)}
    # Replace a valid row with one that adds child 0 then fails on child 1
    bad_gb[0] = (3, [4])
    with pytest.raises(TypeError):
        gb_flat()
    bad_gb[0] = (3, 4)
    assert gb_flat() == {3: (3,), 4: (4,)}


def test_flatmap_tiebreaking_positions_forward_and_reversed() -> None:
    """Exercise _flat_positions_at for both forward and outer-reversed flatmaps."""
    engine = Engine()
    # Need >= 16 emitted elements so _OrderedKeyReducer._settle uses
    # ctx.positions() (len(keys) * 16 <= tree._len) instead of _renumber().
    xs = CascadeList(
        engine,
        [((i, f"a{i}"), (i + 100, f"b{i}")) for i in range(10)],
    )

    @engine.query
    def fwd_sorted() -> list[tuple[int, str]]:
        return sorted((item for row in xs for item in row), key=lambda p: p[0])

    @engine.query
    def rev_sorted() -> list[tuple[int, str]]:
        return sorted(
            (item for row in reversed(xs) for item in row), key=lambda p: p[0]
        )

    assert fwd_sorted()[0] == (0, "a0")
    assert rev_sorted()[0] == (0, "a0")

    # Insert at index 0 with a key (0) that ties an existing element -> _settle
    # calls _flat_positions_at for both forward and outer-reversed flatmaps.
    xs.insert(0, ((0, "first"),))
    assert fwd_sorted()[:2] == [(0, "first"), (0, "a0")]
    assert rev_sorted()[:2] == [(0, "a0"), (0, "first")]


_FLATMAP_CANCEL_STATE: dict[str, object] = {}


def _flatmap_cancel_step_replace(v: int) -> int:
    if v >= 10:
        _FLATMAP_CANCEL_STATE["entered"].set()  # type: ignore[attr-defined]
        _FLATMAP_CANCEL_STATE["gate"].wait(5)  # type: ignore[attr-defined]
        return _FLATMAP_CANCEL_STATE["checked"](v)  # type: ignore[operator]
    return v


def test_flatmap_cancellation_during_add_and_replace() -> None:
    """QueryCancelled raised inside a flatmap stage propagates cleanly on add & replace."""
    import threading
    from cascade import QueryCancelled

    engine = Engine()
    xs = CascadeList(engine, [(1, 2)])
    gate = threading.Event()
    entered = threading.Event()

    @engine.input
    def bump() -> int:
        return 0

    @engine.query
    def checked(v: int) -> int:
        return v + bump()

    def maybe_block_add(v: int) -> int:
        entered.set()
        gate.wait(5)
        return checked(v)

    @engine.query
    def total_add() -> int:
        return sum(maybe_block_add(v) for row in xs for v in row)

    # 1. Cancel during initial/add ingestion
    fut = engine.submit(total_add)
    assert entered.wait(5)
    bump.set(1)
    gate.set()
    with pytest.raises(QueryCancelled):
        fut.result(timeout=5)
    assert total_add() == 5

    # 2. Cancel during replace ingestion: initial run is pure (no Cascade reads,
    # no unhashable closure cells) so the pipeline stays cached and ingests the
    # replace diff incrementally.
    ys = CascadeList(engine, [(1, 2)])
    gate.clear()
    entered.clear()
    _FLATMAP_CANCEL_STATE.update(gate=gate, entered=entered, checked=checked)

    @engine.query
    def total_replace() -> int:
        return sum(_flatmap_cancel_step_replace(v) for row in ys for v in row)

    try:
        assert total_replace() == 3
        ys[0] = (10, 20)
        fut2 = engine.submit(total_replace)
        assert entered.wait(5)
        bump.set(2)
        gate.set()
        with pytest.raises(QueryCancelled):
            fut2.result(timeout=5)
        assert total_replace() == 34
    finally:
        _FLATMAP_CANCEL_STATE.clear()
        engine.shutdown()


@pytest.mark.parametrize("backend", ("mdbx", "sqlite"))
def test_flatmap_disk_persistence(tmp_path, backend: str) -> None:
    cache_dir = tmp_path / f"flatmap_{backend}"
    with Engine(cache_dir=cache_dir, cache_backend=backend) as e1:
        groups = CascadeDict(e1, {"a": (1, 2), "b": (3,)}, name="groups")

        @e1.query(name="flat_total")
        def flat_total() -> int:
            return sum(v for vals in groups.values() for v in vals)

        assert flat_total() == 6

    with Engine(cache_dir=cache_dir, cache_backend=backend) as e2:
        groups2 = CascadeDict(e2, name="groups")

        @e2.query(name="flat_total")
        def flat_total2() -> int:
            return sum(v for vals in groups2.values() for v in vals)

        assert flat_total2() == 6
        groups2["b"] = (3, 4)
        assert flat_total2() == 10


def test_flatmap_concurrent_reads_and_mutations() -> None:
    import threading

    engine = Engine()
    d = CascadeDict(engine, {f"p{i}": (i, i + 1) for i in range(5)})

    @engine.query
    def flat_sum() -> int:
        return sum(v for vals in d.values() for v in vals)

    errors: list[BaseException] = []

    def reader() -> None:
        try:
            for _ in range(30):
                res = flat_sum()
                assert isinstance(res, int) and res >= 0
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


def test_flatmap_safety_guards_and_snapshots() -> None:
    engine = Engine()
    xs = CascadeList(engine, [1, 2])
    ys = CascadeList(engine, [10, 20])
    acc = engine.accumulator("seen")

    # Inner CascadeList marks pipeline impure so updates to ys stay fresh
    @engine.query
    def cross():
        return [x + y for x in xs for y in ys]

    assert cross() == [11, 21, 12, 22]
    ys.append(30)
    assert cross() == [11, 21, 31, 12, 22, 32]

    # Accumulator inside inner loop replays in plain Python order
    rows = CascadeList(engine, [(1, 2), (3,)])

    @engine.query
    def with_effects():
        return [acc.push(y) or y for row in rows for y in row]

    eff: dict[str, list[object]] = {}
    assert with_effects(effects=eff) == [1, 2, 3]
    assert eff["seen"] == [1, 2, 3]
    rows.append((4,))
    eff2: dict[str, list[object]] = {}
    assert with_effects(effects=eff2) == [1, 2, 3, 4]
    assert eff2["seen"] == [1, 2, 3, 4]

    # Mutable emitted values and NaNs rebuild safely (D62 / D63)
    @engine.query
    def mutable_and_nan():
        lists = [[y] for row in rows for y in row]
        lists[0].append(99)
        return lists

    assert mutable_and_nan()[0] == [1, 99]
    rows.append((5,))
    assert mutable_and_nan()[0] == [1, 99]

    # Snapshot isolation
    s_coll = CascadeSet(engine, [(1, 2), (3,)])

    @engine.query
    def set_flat():
        return sum(y for row in s_coll for y in row)

    assert set_flat() == 6
    with engine.snapshot() as snap:
        s_coll.add((4, 5))
        assert set_flat(snapshot=snap) == 6
        assert set_flat() == 15

    # Walrus, lambda closure, and local mutation are declined by rewriter
    @engine.query
    def declined():
        log: list[int] = []
        a = [z for row in rows for y in row if (z := y * 2) > 2]
        b = [lambda: y for row in rows for y in row]
        c = [log.append(y) or y for row in rows for y in row]
        b_vals = []
        for fn in b:
            b_vals.append(fn())
        return a, b_vals, c, log

    assert not getattr(declined.raw, "__cascade_rewritten__", False)
    a, b_vals, c, log = declined()
    assert a == [4, 6, 8, 10]
    assert b_vals == [5, 5, 5, 5, 5]
    assert c == [1, 2, 3, 4, 5]
    assert log == [1, 2, 3, 4, 5]


@settings(max_examples=40, deadline=None)
@given(
    initial=st.lists(st.tuples(st.integers(-5, 5)), max_size=5),
    ops=st.lists(
        st.one_of(
            st.tuples(
                st.just("append"), st.lists(st.integers(-5, 5), max_size=4).map(tuple)
            ),
            st.tuples(
                st.just("insert0"), st.lists(st.integers(-5, 5), max_size=4).map(tuple)
            ),
            st.tuples(
                st.just("replace"),
                st.integers(0, 10),
                st.lists(st.integers(-5, 5), max_size=4).map(tuple),
            ),
            st.tuples(st.just("pop"), st.integers(0, 10)),
        ),
        max_size=15,
    ),
)
def test_flatmap_differential_against_plain_python(
    initial: list[tuple[int, ...]], ops: list[tuple]
) -> None:
    engine = Engine()
    xs = CascadeList(engine, list(initial))

    @engine.query
    def rw():
        flat_list = [y for row in xs if len(row) > 0 for y in row if y != 0]
        flat_set = {y for row in xs for y in row}
        flat_dict = {y % 3: y for row in xs for y in row}
        flat_sum = sum(y for row in xs for y in row)
        flat_len = len([y for row in xs for y in row if y > 0])
        flat_sorted = sorted((y for row in xs for y in row), key=abs, reverse=True)
        flat_rev_outer = [y for row in reversed(xs) for y in row]
        flat_any = any(y < 0 for row in xs for y in row)
        flat_all = all(y >= -5 for row in xs for y in row)
        return (
            flat_list,
            flat_set,
            flat_dict,
            flat_sum,
            flat_len,
            flat_sorted,
            flat_rev_outer,
            flat_any,
            flat_all,
        )

    @engine.query(incremental_per_element=False)
    def plain():
        flat_list = [y for row in xs if len(row) > 0 for y in row if y != 0]
        flat_set = {y for row in xs for y in row}
        flat_dict = {y % 3: y for row in xs for y in row}
        flat_sum = sum(y for row in xs for y in row)
        flat_len = len([y for row in xs for y in row if y > 0])
        flat_sorted = sorted((y for row in xs for y in row), key=abs, reverse=True)
        flat_rev_outer = [y for row in reversed(xs) for y in row]
        flat_any = any(y < 0 for row in xs for y in row)
        flat_all = all(y >= -5 for row in xs for y in row)
        return (
            flat_list,
            flat_set,
            flat_dict,
            flat_sum,
            flat_len,
            flat_sorted,
            flat_rev_outer,
            flat_any,
            flat_all,
        )

    assert getattr(rw.raw, "__cascade_rewritten__", False)
    assert rw() == plain()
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
        assert rw() == plain()
