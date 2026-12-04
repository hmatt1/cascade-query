from __future__ import annotations

import asyncio
import dataclasses
import importlib.util
import operator
import traceback

import pytest

from cascade import CascadeDict, CascadeList, Engine


@pytest.fixture
def engine():
    return Engine()


def rewritten(handle):
    return getattr(handle.raw, "__cascade_rewritten__", False)


# --- requirement 1: opt-out configuration ---


def test_global_default_rewrites(engine):
    xs = CascadeList(engine, [1])

    @engine.query
    def q():
        return sum(x for x in xs)

    assert rewritten(q)


def test_global_opt_out():
    off = Engine(incremental_per_element=False)
    xs = CascadeList(off, [1])

    @off.query
    def q():
        return sum(x for x in xs)

    assert not rewritten(q)
    assert q() == 1
    xs.append(2)
    assert q() == 3  # read tracking still invalidates


def test_per_query_opt_out_and_force(engine):
    off = Engine(incremental_per_element=False)
    xs = CascadeList(engine, [1])
    ys = CascadeList(off, [2])

    @engine.query(incremental_per_element=False)
    def a():
        return sum(x for x in xs)

    @off.query(incremental_per_element=True)
    def b():
        return sum(y for y in ys)

    assert not rewritten(a) and rewritten(b)
    assert a() == 1 and b() == 2


# --- requirement 2: transparent interception of standard python ---


def test_metadata_preserved(engine):
    @engine.query
    def documented(a, b=3, *, c=4):
        "docstring survives"
        return sum(x for x in [a, b, c])

    assert rewritten(documented)
    fn = documented.raw
    assert fn.__doc__ == "docstring survives"
    assert fn.__name__ == "documented"
    assert "documented" in fn.__qualname__
    assert fn.__defaults__ == (3,)
    assert fn.__kwdefaults__ == {"c": 4}
    assert documented(1) == 8
    assert fn(1, 2, c=10) == 13


def test_closure_late_binding_preserved(engine):
    xs = CascadeList(engine, [1, 2])
    factor = 10

    @engine.query(memoize=False)
    def scaled():
        return sum(x * factor for x in xs)

    assert rewritten(scaled)
    assert scaled() == 30
    factor = 100
    assert scaled() == 300


def test_method_in_class_rewrites(engine):
    xs = CascadeList(engine, [1, 2, 3])

    @dataclasses.dataclass(frozen=True)
    class Service:
        def total(self):
            return sum(x for x in xs)

    svc = Service()
    q = engine.query(Service.total)
    assert rewritten(q)
    assert q(svc) == 6


def test_annotations_preserved_as_metadata(engine):
    xs = CascadeList(engine, [1])

    @engine.query
    def typed(scale: int = 2) -> int:
        return sum(x * scale for x in xs)

    assert rewritten(typed)
    # this module uses future annotations, so the originals are strings;
    # the rewrite must carry them over unchanged
    assert typed.raw.__annotations__ == {"scale": "int", "return": "int"}
    assert typed() == 2


def test_comprehensions_in_every_statement_position(engine):
    xs = CascadeList(engine, [1, 2, 3, 4])

    @engine.query
    def q(flag=True):
        counts = [len([x for x in xs if x > i]) for i in [0]]
        if sum(x for x in xs) > 5:
            with_total = sum(x * 2 for x in xs)
        else:
            with_total = 0
        while len([x for x in xs if x > 100]) > 0:
            break
        try:
            inner = min(x for x in xs)
        except ValueError:
            inner = None
        acc = 0
        for _ in range(2):
            acc += max(x for x in xs)
        return (counts, with_total, inner, acc, [x for x in xs if flag])

    assert rewritten(q)
    assert q() == ([4], 20, 1, 8, [1, 2, 3, 4])
    xs.append(10)
    assert q() == ([5], 40, 1, 20, [1, 2, 3, 4, 10])


def test_tuple_targets_and_nested_comprehensions(engine):
    d = CascadeDict(engine, {"a": 1, "bb": 2})

    @engine.query
    def q():
        return (
            [k * v for k, v in d.items()],
            {v: k for k, v in d.items()},
            sum(len([c for c in k]) for k, _ in d.items()),
        )

    assert rewritten(q)
    assert q() == (["a", "bbbb"], {1: "a", 2: "bb"}, 3)
    d["ccc"] = 3
    assert q() == (["a", "bbbb", "ccccccccc"], {1: "a", 2: "bb", 3: "ccc"}, 6)


def test_bare_dictcomp_and_setcomp(engine):
    xs = CascadeList(engine, [1, 2, 2, 3])

    @engine.query
    def q():
        return ({x: x * 10 for x in xs}, {x % 2 for x in xs})

    assert rewritten(q)
    assert q() == ({1: 10, 2: 20, 3: 30}, {0, 1})
    xs.append(4)
    assert q() == ({1: 10, 2: 20, 3: 30, 4: 40}, {0, 1})


# --- requirement 4: stack trace integrity ---


def test_error_in_comprehension_points_at_original_line(engine):
    xs = CascadeList(engine, [1, 0])

    @engine.query(cache_exceptions=False)
    def q():
        return sum(1 // x for x in xs)  # TRACE-MARKER-COMP

    with pytest.raises(ZeroDivisionError):
        q()
    try:
        q()
    except ZeroDivisionError:
        tb = traceback.format_exc()
    assert "test_ast_rewrite.py" in tb
    assert "TRACE-MARKER-COMP" in tb


def test_error_in_plain_code_after_rewrite_points_at_original_line(engine):
    xs = CascadeList(engine, [1])

    @engine.query(cache_exceptions=False)
    def q():
        total = sum(x for x in xs)
        raise RuntimeError(f"plain-{total}")  # TRACE-MARKER-PLAIN

    try:
        q()
    except RuntimeError:
        tb = traceback.format_exc()
    assert "TRACE-MARKER-PLAIN" in tb
    assert "test_ast_rewrite.py" in tb


# --- requirement 5: strict boundaries ---


def test_plain_for_loops_are_never_touched(engine):
    xs = CascadeList(engine, [1, 2, 3])
    runs = []

    @engine.query
    def loop_total():
        runs.append(1)
        acc = 0
        for x in xs:
            acc += x
        return acc

    # no rewrite sites means the function is registered unmodified
    assert not rewritten(loop_total)
    assert loop_total() == 6
    xs.append(4)
    assert loop_total() == 10  # read tracking invalidates the loop
    assert len(runs) == 2


def test_unsupported_call_shapes_stay_native(engine):
    xs = CascadeList(engine, [3, 1, 2])

    @engine.query
    def q():
        return (
            sum((x for x in xs), 0),  # start argument
            min(xs, key=lambda x: -x),  # key kwarg on min
            min(1, 2),  # multiple positionals
            dict(a=1),  # kwargs constructor
            sorted([y for y in xs], [], []) if False else sorted(xs, reverse=True),
            {x for a in [xs] for x in a},  # multiple generators
        )

    assert q() == (6, 3, 1, {"a": 1}, [3, 2, 1], {1, 2, 3})


def test_sorted_with_keywords_the_rewriter_does_not_know_is_left_as_written(engine):
    xs = CascadeList(engine, [3, 1, 2])
    options = {"reverse": True}

    @engine.query
    def unpacked():
        return sorted((x for x in xs), **options)

    @engine.query(cache_exceptions=False)
    def unknown():
        return sorted((x for x in xs), cmp=None)

    assert not rewritten(unpacked) and not rewritten(unknown)
    # Dropping the keywords would sort ascending, and accept ``cmp``.
    assert unpacked() == [3, 2, 1]
    with pytest.raises(TypeError) as got:
        unknown()
    with pytest.raises(TypeError) as want:
        sorted([3, 1, 2], cmp=None)
    assert str(got.value) == str(want.value)
    xs.append(5)
    assert unpacked() == [5, 3, 2, 1]
    assert engine.inspect_pipelines() == []


def test_reducer_with_unpacked_arguments_is_left_as_written(engine):
    xs = CascadeList(engine, [1, 2, 3])
    with_start = (xs, 10)  # what ``*`` unpacks is only known when the query runs

    @engine.query
    def q():
        return sum(*with_start)

    assert not rewritten(q)
    assert q() == 16
    xs.append(4)
    assert q() == 20


def test_async_generator_expression_under_a_reducer_is_left_as_written(engine):
    xs = CascadeList(engine, [2, 1])

    def body():
        # A TypeError in plain Python. As a pipeline it would sort xs.
        return sorted(x async for x in xs)

    q = engine.query(cache_exceptions=False)(body)
    assert not rewritten(q)
    with pytest.raises(TypeError) as got:
        q()
    with pytest.raises(TypeError) as want:
        body()
    assert str(got.value) == str(want.value)


def test_map_over_several_iterables_is_left_as_written(engine):
    xs = CascadeList(engine, [1, 2, 3])
    ys = CascadeList(engine, [10, 20, 30])
    both = (xs, ys)

    @engine.query
    def spelled_out():
        return sum(map(operator.mul, xs, ys))

    @engine.query
    def unpacked():
        return sum(map(operator.mul, *both))

    assert not rewritten(spelled_out) and not rewritten(unpacked)
    assert spelled_out() == unpacked() == 140
    xs.append(4)
    ys.append(40)
    assert spelled_out() == unpacked() == 300
    xs.insert(0, 0)  # every pair shifts
    assert spelled_out() == unpacked() == 200


def test_map_and_filter_over_enumerate_are_left_as_written(engine):
    xs = CascadeList(engine, [10, 20])

    @engine.query
    def weighted():
        return sum(map(lambda pair: pair[0] * pair[1], enumerate(xs)))

    @engine.query
    def odd_positions():
        return [x for _, x in filter(lambda pair: pair[0] % 2, enumerate(xs))]

    assert not rewritten(weighted) and not rewritten(odd_positions)
    assert (weighted(), odd_positions()) == (20, [20])
    xs.insert(0, 5)  # an insert at the front changes every index
    assert (weighted(), odd_positions()) == (50, [10])


def test_reversed_of_a_staged_pipeline_keeps_its_stages(engine):
    xs = CascadeList(engine, [3, 1, 2])

    @engine.query
    def backwards():
        # reversed() takes the finished list: only the comprehension inside
        # it is a pipeline.
        return list(reversed([x * 2 for x in xs]))

    @engine.query(cache_exceptions=False)
    def of_an_iterator():
        return list(reversed(map(abs, xs)))

    @engine.query(cache_exceptions=False)
    def of_enumerate():
        return list(reversed(enumerate(xs)))

    assert backwards() == [4, 2, 6]
    assert [(p["reducer"], p["stages"]) for p in engine.inspect_pipelines()] == [
        ("list", ["map"])
    ]
    xs.append(5)
    assert backwards() == [10, 4, 2, 6]

    assert not rewritten(of_an_iterator) and not rewritten(of_enumerate)
    for query, plain in (
        (of_an_iterator, lambda: list(reversed(map(abs, [3, 1, 2])))),
        (of_enumerate, lambda: list(reversed(enumerate([3, 1, 2])))),
    ):
        with pytest.raises(TypeError) as got:
            query()
        with pytest.raises(TypeError) as want:
            plain()
        assert str(got.value) == str(want.value)


def test_async_function_nested_in_a_query_is_left_as_written(engine):
    xs = CascadeList(engine, [1, 2, 3])

    @engine.query
    def q():
        async def doubled():
            return sum(x * 2 for x in xs)

        return (len(xs), asyncio.run(doubled()))

    assert rewritten(q)  # the len() site; nothing inside the async function
    assert q() == (3, 12)
    assert [p["reducer"] for p in engine.inspect_pipelines()] == ["len"]
    xs.append(4)
    assert q() == (4, 20)


def test_join_on_non_literal_receiver_untouched(engine):
    class Frame:
        def join(self, other):
            return ("joined", list(other))

    df = Frame()
    xs = CascadeList(engine, [1, 2])

    @engine.query
    def q():
        return df.join([x for x in xs])

    assert q() == ("joined", [1, 2])


def test_shadowed_builtin_disables_rewriting(engine):
    xs = CascadeList(engine, [1, 2])

    @engine.query
    def q():
        sum = lambda vals: 99  # noqa: E731
        return sum(x for x in xs)

    assert not rewritten(q)
    assert q() == 99


def test_import_that_binds_a_builtin_name_disables_rewriting(engine):
    xs = CascadeList(engine, [2, 3, 4])

    @engine.query
    def q():
        from math import prod as sum  # noqa: A004

        return sum(x for x in xs)

    assert not rewritten(q)
    assert q() == 24
    xs.append(5)
    assert q() == 120


def test_builtin_shadowed_in_the_module_disables_rewriting(engine, tmp_path):
    # A module with a ``sum`` of its own: in its functions the name is that
    # function, not the builtin.
    path = tmp_path / "module_with_its_own_sum.py"
    path.write_text(
        "xs = None\n"
        "\n\n"
        "def sum(values):\n"
        "    return ('module sum', list(values))\n"
        "\n\n"
        "def total():\n"
        "    return sum([x for x in xs])\n",
        encoding="utf-8",
    )
    spec = importlib.util.spec_from_file_location("module_with_its_own_sum", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.xs = CascadeList(engine, [1, 2])

    q = engine.query(module.total)
    assert not rewritten(q)
    assert q() == ("module sum", [1, 2])
    module.xs.append(3)
    assert q() == ("module sum", [1, 2, 3])


def _shadowing_sum(engine, xs):
    def sum(it):  # noqa: A001
        return "shadowed"

    @engine.query
    def q():
        return sum([x for x in xs])

    return q


def _shadowing_len(engine, xs):
    len = lambda it: "shadowed"  # noqa: E731, A001

    @engine.query
    def q():
        return len([x for x in xs])

    return q


def _shadowing_sorted(engine, xs):
    sorted = lambda it: "shadowed"  # noqa: E731, A001

    @engine.query
    def q():
        return sorted(x for x in xs)

    return q


def _shadowing_map(engine, xs):
    map = lambda fn, it: "shadowed"  # noqa: E731, A001

    @engine.query
    def q():
        return map(str, xs)

    return q


def _shadowing_filter(engine, xs):
    filter = lambda fn, it: ["shadowed"]  # noqa: E731, A001

    @engine.query
    def q():
        return list(filter(None, xs))[0]

    return q


def _shadowing_list_as_parameter(engine, xs, list=lambda it: "shadowed"):  # noqa: A002
    @engine.query
    def q():
        return list(x for x in xs)

    return q


@pytest.mark.parametrize(
    "make",
    [
        _shadowing_sum,
        _shadowing_len,
        _shadowing_sorted,
        _shadowing_map,
        _shadowing_filter,
        _shadowing_list_as_parameter,
    ],
)
def test_builtin_shadowed_in_an_enclosing_function_disables_rewriting(engine, make):
    xs = CascadeList(engine, [3, 1, 2])
    q = make(engine, xs)
    assert not rewritten(q)
    assert q() == "shadowed"
    xs.append(4)
    assert q() == "shadowed"


def test_builtin_shadowed_two_scopes_out_disables_rewriting(engine):
    xs = CascadeList(engine, [1, 2])

    def outermost():
        sum = lambda it: "shadowed"  # noqa: E731, A001

        def middle():
            @engine.query
            def q():
                return sum([x for x in xs])

            return q

        return middle()

    q = outermost()
    assert not rewritten(q)
    assert q() == "shadowed"


def test_builtin_shadowed_for_a_function_nested_in_the_query(engine):
    xs = CascadeList(engine, [1, 2])

    def outer():
        len = lambda it: "shadowed"  # noqa: E731, A001

        @engine.query
        def q():
            def inner():
                return len([x for x in xs])

            return inner()

        return q

    q = outer()
    assert not rewritten(q)
    assert q() == "shadowed"


def test_unrelated_closure_variables_do_not_disable_rewriting(engine):
    xs = CascadeList(engine, [1, 2])

    def outer():
        factor = 10
        total = "not a builtin the rewriter cares about"

        @engine.query
        def q():
            return sum(x * factor for x in xs), total

        return q

    q = outer()
    assert rewritten(q)
    assert q()[0] == 30
    xs.append(3)
    assert q()[0] == 60


def test_lambda_and_async_queries_not_rewritten(engine):
    xs = CascadeList(engine, [1, 2])
    lam = engine.query(lambda: sum(x for x in xs))
    assert not rewritten(lam)
    assert lam() == 3

    @engine.query
    async def aq():
        return sum(x for x in xs)

    assert not rewritten(aq)
    assert aq() == 3  # the engine resolves coroutines itself


def test_exec_defined_function_not_rewritten(engine):
    ns = {"src": CascadeList(engine, [5])}
    exec("def dynamic():\n    return sum(x for x in src)", ns)
    q = engine.query(ns["dynamic"])
    assert not rewritten(q)
    assert q() == 5


def test_comprehension_inside_lambda_body_untouched(engine):
    xs = CascadeList(engine, [2, 1])

    @engine.query
    def q():
        picker = lambda: [x for x in xs]  # noqa: E731
        return (sorted(xs), picker())

    assert rewritten(q)  # the sorted() site rewrites; the lambda body does not
    result = q()
    assert result[0] == [1, 2]
    assert sorted(result[1]) == [1, 2]


# --- requirement 6: enumerate and zip are explicitly excluded ---


def test_enumerate_and_zip_sources_untouched(engine):
    xs = CascadeList(engine, [10, 20])
    runs = []

    @engine.query
    def q():
        runs.append(1)
        pairs = [(i, x) for i, x in enumerate(xs)]
        zipped = [a + b for a, b in zip(xs, xs)]
        return (pairs, zipped, sum(i for i, _ in enumerate(xs)))

    assert not rewritten(q)  # every site aborts, function stays original
    assert q() == ([(0, 10), (1, 20)], [20, 40], 1)
    xs.insert(0, 5)  # index shifts recompute everything, correctly
    assert q() == ([(0, 5), (1, 10), (2, 20)], [10, 20, 40], 3)
    assert len(runs) == 2


def test_enumerate_alongside_rewritable_site(engine):
    xs = CascadeList(engine, [1, 2])

    @engine.query
    def q():
        return (sum(x for x in xs), [i for i, _ in enumerate(xs)])

    assert rewritten(q)  # the sum site rewrites; enumerate site stays native
    assert q() == (3, [0, 1])
    xs.append(3)
    assert q() == (6, [0, 1, 2])


# --- register-time equivalence: rewritten and plain agree ---


def test_rewritten_function_reregisters_cleanly(engine):
    xs = CascadeList(engine, [1, 2])

    def body():
        return sum(x for x in xs)

    q1 = engine.query(body)
    q2 = engine.query(incremental_per_element=False)(body)
    assert q1() == q2() == 3


def _element_runs(engine_options=None, **query_options):
    """Runs of the element function on the first call, and after one append."""
    engine = Engine(**(engine_options or {}))
    xs = CascadeList(engine, [1, 2, 3])
    runs = []

    def double(x):
        runs.append(x)
        return x * 2

    @engine.query(**query_options)
    def total():
        return sum(double(x) for x in xs)

    assert total() == 12
    first = len(runs)
    # Emptied, not left to grow: a pipeline is rebuilt when a value its
    # element function captured has changed, and ``runs`` is one.
    runs.clear()
    xs.append(4)
    assert total() == 20
    return first, len(runs)


def test_incremental_per_element_default_redoes_only_the_changed_element():
    assert _element_runs() == (3, 1)


def test_incremental_per_element_false_runs_plain_python_and_still_invalidates():
    assert _element_runs(incremental_per_element=False) == (3, 4)
    assert _element_runs({"incremental_per_element": False}) == (3, 4)


def test_incremental_per_element_on_a_query_overrides_the_engine():
    assert _element_runs(
        {"incremental_per_element": False}, incremental_per_element=True
    ) == (3, 1)


def test_incremental_per_element_must_be_a_bool_and_the_old_name_is_gone():
    with pytest.raises(TypeError, match="must be a bool"):
        Engine(incremental_per_element="no")
    engine = Engine()
    with pytest.raises(TypeError, match="must be a bool"):
        engine.query(incremental_per_element=0)
    with pytest.raises(TypeError, match="incremental"):
        Engine(**{"incremental": False})
    with pytest.raises(TypeError, match="incremental"):
        engine.query(**{"incremental": False})


def test_groupby_call_shapes_declined_by_rewriter(engine):
    from cascade import groupby

    xs = CascadeList(engine, [1, 2, 3])
    pair = (xs, lambda x: x % 2)
    kw = {"key": lambda x: x % 2}

    @engine.query
    def starred():
        return groupby(*pair)

    @engine.query
    def double_starred():
        return groupby(xs, **kw)

    @engine.query
    def wrong_arity():
        return groupby()  # type: ignore[call-arg]

    @engine.query
    def dup_key():
        return groupby(xs, lambda x: x, key=lambda x: x)  # type: ignore[misc]

    @engine.query
    def unknown_kw():
        return groupby(xs, key=lambda x: x, bogus=1)  # type: ignore[call-arg]

    @engine.query
    def missing_key():
        return groupby(xs, reduce=len)  # type: ignore[call-arg]

    for q in (starred, double_starred, wrong_arity, dup_key, unknown_kw, missing_key):
        assert not rewritten(q)
    assert starred() == {1: (1, 3), 0: (2,)}
    assert double_starred() == {1: (1, 3), 0: (2,)}
    with pytest.raises(TypeError):
        wrong_arity()
    with pytest.raises(TypeError):
        dup_key()
    with pytest.raises(TypeError):
        unknown_kw()
    with pytest.raises(TypeError):
        missing_key()


def test_nested_flatmap_referencing_kept_outer_loop_var(engine):
    xs = CascadeList(engine, [(1, 2), (3,)])

    @engine.query
    def iter_uses_outer():
        # Outer comprehension stays unrewritten because of walrus (:=);
        # inner flatmap references outer loop var `offset` in inner `g.iter`.
        return [
            [y for row in xs for y in (row + (offset,))]
            for offset in (10, 20)
            if (seen := offset) > 0  # noqa: F841
        ]

    @engine.query
    def cond_uses_outer():
        # Inner flatmap references outer loop var `skip` in inner `g.ifs`.
        return [
            [y for row in xs for y in row if y != skip]
            for skip in (1, 2)
            if (seen := skip) > 0  # noqa: F841
        ]

    @engine.query
    def body_uses_outer():
        # Inner flatmap references outer loop var `offset` in inner `body`.
        return [
            [y + offset for row in xs for y in row]
            for offset in (10, 20)
            if (seen := offset) > 0  # noqa: F841
        ]

    @engine.query
    def independent_inner_flatmap():
        # Inner flatmap inside a kept comprehension that does NOT reference
        # the outer loop var -> inner flatmap IS rewritten.
        return [
            [y for row in xs for y in row]
            for offset in (10, 20)
            if (seen := offset) > 0  # noqa: F841
        ]

    assert not rewritten(iter_uses_outer)
    assert not rewritten(cond_uses_outer)
    assert not rewritten(body_uses_outer)
    assert rewritten(independent_inner_flatmap)
    assert iter_uses_outer() == [[1, 2, 10, 3, 10], [1, 2, 20, 3, 20]]
    assert cond_uses_outer() == [[2, 3], [1, 3]]
    assert body_uses_outer() == [[11, 12, 13], [21, 22, 23]]
    assert independent_inner_flatmap() == [[1, 2, 3], [1, 2, 3]]


def test_join_generator_inside_comprehension_and_subscript_local_mutator(engine):
    xs = CascadeList(engine, [(1, 2), (3, 4)])

    # Generator inside "".join(...) is consumed immediately -> stays rewritten
    @engine.query
    def joined_rows():
        return [",".join(str(y) for y in row) for row in xs]

    assert rewritten(joined_rows)
    assert joined_rows() == ["1,2", "3,4"]
    xs.append((5,))
    assert joined_rows() == ["1,2", "3,4", "5"]

    # Generator inside groupby(...) is consumed immediately -> outer stays rewritten
    from cascade import groupby

    @engine.query
    def grouped_rows():
        return [
            (
                groupby((y for y in row), key=lambda v: v % 2),
                groupby((y for y in row), lambda v: v % 2),
            )
            for row in xs
        ]

    assert rewritten(grouped_rows)
    assert grouped_rows() == [
        ({1: (1,), 0: (2,)}, {1: (1,), 0: (2,)}),
        ({1: (3,), 0: (4,)}, {1: (3,), 0: (4,)}),
        ({1: (5,)}, {1: (5,)}),
    ]
    assert any(
        "grouped_rows" in p["site"] and p["reducer"] == "list"
        for p in engine.inspect_pipelines()
    )

    # Mutating a subscripted local variable inside a comprehension declines rewrite
    @engine.query
    def mutates_subscript_local():
        logs: list[list[tuple[int, ...]]] = [[]]
        out = [logs[0].append(row) or row[0] for row in xs]
        return out, logs[0]

    assert not rewritten(mutates_subscript_local)
    out, logged = mutates_subscript_local()
    assert out == [1, 3, 5]
    assert logged == [(1, 2), (3, 4), (5,)]
