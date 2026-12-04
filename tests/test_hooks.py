from __future__ import annotations

import asyncio
import threading
import time
import warnings

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from cascade import CycleError, Engine, HookHandle, QueryCancelled, QueryEvent


def test_engine_hooks_basic_lifecycle_and_context_manager() -> None:
    engine = Engine()

    @engine.input
    def factor() -> int:
        return 2

    @engine.query(name="scale")
    def scale(x: int, *, offset: int = 0) -> int:
        return x * factor() + offset

    events: list[tuple[str, QueryEvent]] = []
    with engine.hooks(
        on_start=lambda e: events.append(("start", e)),
        on_success=lambda e: events.append(("success", e)),
        on_failure=lambda e: events.append(("failure", e)),
        on_complete=lambda e: events.append(("complete", e)),
    ) as handle:
        assert isinstance(handle, HookHandle)
        assert scale(5, offset=1) == 11
        # Memory cache hit is skipped by default (include_cache_hits=False).
        assert scale(5, offset=1) == 11

    # After context exit, hooks are detached.
    factor.set(3)
    assert scale(5, offset=1) == 16

    assert [phase for phase, _ in events] == ["start", "success", "complete"]
    start_ev, ok_ev, done_ev = [ev for _, ev in events]

    assert start_ev.query_name == "scale"
    assert start_ev.args == (5,)
    assert start_ev.kwargs == {"offset": 1}
    assert start_ev.revision == 0
    assert start_ev.from_cache == "none"
    assert start_ev.duration_ns is None
    assert start_ev.error is None
    assert start_ev.cancelled is False
    assert start_ev.iterations is None

    assert ok_ev is not start_ev
    assert ok_ev.duration_ns is not None and ok_ev.duration_ns >= 0
    assert ok_ev.from_cache == "none"
    assert ok_ev.error is None
    assert ok_ev.cancelled is False
    assert done_ev == ok_ev

    # Idempotent manual remove
    handle.remove()
    handle.remove()


def test_hooks_validation_errors() -> None:
    engine = Engine()
    for kw in ("on_start", "on_success", "on_failure", "on_complete"):
        with pytest.raises(TypeError, match=f"{kw} must be callable"):
            engine.hooks(**{kw: "not callable"})  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="include_cache_hits must be a bool"):
        engine.hooks(include_cache_hits=1)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="on_complete must be callable"):

        @engine.query(on_complete=123)  # type: ignore[arg-type]
        def bad_q() -> int:
            return 1


def test_include_cache_hits_and_early_bailout() -> None:
    engine = Engine()

    @engine.input
    def raw() -> int:
        return 4

    @engine.query(name="parity")
    def parity() -> int:
        return raw() % 2

    @engine.query(name="label")
    def label() -> str:
        return "even" if parity() == 0 else "odd"

    events: list[tuple[str, str, str]] = []
    with engine.hooks(
        on_start=lambda e: events.append(("start", e.query_name, e.from_cache)),
        on_success=lambda e: events.append(("success", e.query_name, e.from_cache)),
        on_complete=lambda e: events.append(("complete", e.query_name, e.from_cache)),
        include_cache_hits=True,
    ):
        assert label() == "even"
        events.clear()

        # Direct memory cache hit
        assert label() == "even"
        assert events == [
            ("start", "label", "memory"),
            ("success", "label", "memory"),
            ("complete", "label", "memory"),
        ]
        events.clear()

        # Early bail-out: raw changes 4 -> 6, parity recomputes (0 -> 0), label stays green
        raw.set(6)
        assert label() == "even"
        assert ("complete", "parity", "none") in events
        assert ("complete", "label", "memory") in events


def test_hooks_on_cached_and_uncached_errors() -> None:
    engine = Engine()

    @engine.query(name="cached_err", cache_exceptions=True)
    def cached_err() -> int:
        raise ValueError("boom")

    @engine.query(name="uncached_err", cache_exceptions=False)
    def uncached_err() -> int:
        raise KeyError("nope")

    phases: list[tuple[str, str, str, type[BaseException] | None]] = []
    with engine.hooks(
        on_start=lambda e: phases.append(("start", e.query_name, e.from_cache, None)),
        on_success=lambda e: phases.append(
            ("success", e.query_name, e.from_cache, None)
        ),
        on_failure=lambda e: phases.append(
            ("failure", e.query_name, e.from_cache, type(e.error) if e.error else None)
        ),
        on_complete=lambda e: phases.append(
            ("complete", e.query_name, e.from_cache, type(e.error) if e.error else None)
        ),
        include_cache_hits=True,
    ):
        with pytest.raises(ValueError, match="boom"):
            cached_err()
        # Second call hits cached exception in memory
        with pytest.raises(ValueError, match="boom"):
            cached_err()
        with pytest.raises(KeyError):
            uncached_err()

    assert phases == [
        ("start", "cached_err", "none", None),
        ("failure", "cached_err", "none", ValueError),
        ("complete", "cached_err", "none", ValueError),
        ("start", "cached_err", "memory", None),
        ("failure", "cached_err", "memory", ValueError),
        ("complete", "cached_err", "memory", ValueError),
        ("start", "uncached_err", "none", None),
        ("failure", "uncached_err", "none", KeyError),
        ("complete", "uncached_err", "none", KeyError),
    ]


@pytest.mark.parametrize("backend", ("mdbx", "sqlite"))
def test_hooks_disk_hydration_sync_and_async(tmp_path, backend: str) -> None:
    cache_dir = tmp_path / f"cache_{backend}"

    def build(eng: Engine):
        @eng.input(name="x")
        def x() -> int:
            return 10

        @eng.query(name="double")
        def double() -> int:
            return x() * 2

        @eng.query(name="async_double")
        async def async_double() -> int:
            return x() * 2

        return x, double, async_double

    with Engine(cache_dir=cache_dir, cache_backend=backend) as e1:
        _, double1, async_double1 = build(e1)
        assert double1() == 20

        async def run_async1() -> int:
            return await async_double1()

        assert asyncio.run(run_async1()) == 20

    # New engine against same cache_dir: hydrates from disk
    with Engine(cache_dir=cache_dir, cache_backend=backend) as e2:
        _, double2, async_double2 = build(e2)

        seen: list[tuple[str, str, str]] = []
        with e2.hooks(
            on_start=lambda e: seen.append(("start", e.query_name, e.from_cache)),
            on_success=lambda e: seen.append(("success", e.query_name, e.from_cache)),
            on_complete=lambda e: seen.append(("complete", e.query_name, e.from_cache)),
        ):
            assert double2() == 20

            async def run_async2() -> int:
                return await async_double2()

            assert asyncio.run(run_async2()) == 20

        assert seen == [
            ("start", "double", "none"),
            ("success", "double", "disk"),
            ("complete", "double", "disk"),
            ("start", "async_double", "none"),
            ("success", "async_double", "disk"),
            ("complete", "async_double", "disk"),
        ]


def test_hooks_fixed_point_outer_only_and_cycle_error() -> None:
    engine = Engine()

    @engine.input
    def base() -> float:
        return 100.0

    @engine.query(name="bonus", fixed_point=0.0)
    def bonus() -> float:
        return round(net() * 0.1, 2)

    @engine.query(name="net")
    def net() -> float:
        return base() - bonus()

    events: list[tuple[str, QueryEvent]] = []
    with engine.hooks(
        on_start=lambda e: events.append(("start", e)),
        on_complete=lambda e: events.append(("complete", e)),
    ):
        val = bonus()
        assert val == 9.09

    bonus_completes = [
        e for p, e in events if p == "complete" and e.query_name == "bonus"
    ]
    bonus_starts = [e for p, e in events if p == "start" and e.query_name == "bonus"]
    assert len(bonus_starts) == 1
    assert len(bonus_completes) == 1
    assert bonus_completes[0].iterations is not None
    assert bonus_completes[0].iterations > 1

    # Non-converging fixed point -> CycleError with iterations == max_iterations
    @engine.query(name="diverge", fixed_point=0, max_iterations=3)
    def diverge() -> int:
        return diverge() + 1

    fail_events: list[QueryEvent] = []
    with engine.hooks(on_failure=fail_events.append):
        with pytest.raises(CycleError):
            diverge()

    assert len(fail_events) == 1
    assert isinstance(fail_events[0].error, CycleError)
    assert fail_events[0].iterations == 3


def test_hooks_fixed_point_enter_through_member() -> None:
    engine = Engine()

    @engine.input
    def base() -> float:
        return 100.0

    @engine.query(name="bonus_m", fixed_point=0.0)
    def bonus_m() -> float:
        return round(net_m() * 0.1, 2)

    @engine.query(name="net_m")
    def net_m() -> float:
        return base() - bonus_m()

    # First enter through head so the cycle is known; then change input and
    # enter through the non-head member (triggers _EnterThroughHead redirect).
    assert bonus_m() == 9.09
    base.set(200.0)

    failures: list[QueryEvent] = []
    completes: list[QueryEvent] = []
    with engine.hooks(on_failure=failures.append, on_complete=completes.append):
        assert net_m() == 181.82

    assert failures == []
    assert any(e.query_name == "net_m" for e in completes)


def test_mixed_include_cache_hits_listeners() -> None:
    engine = Engine()

    @engine.query(name="q")
    def q() -> int:
        return 1

    compute_only: list[str] = []
    with_hits: list[str] = []

    with (
        engine.hooks(on_complete=lambda e: compute_only.append(e.from_cache)),
        engine.hooks(
            on_complete=lambda e: with_hits.append(e.from_cache),
            include_cache_hits=True,
        ),
    ):
        assert q() == 1
        assert q() == 1

    assert compute_only == ["none"]
    assert with_hits == ["none", "memory"]


def test_hooks_cancellation_via_submit() -> None:
    engine = Engine()
    started = threading.Event()
    proceed = threading.Event()

    @engine.input
    def x() -> int:
        return 1

    @engine.query(name="slow")
    def slow() -> int:
        v = x()
        started.set()
        proceed.wait(timeout=2.0)
        return v * 10

    failures: list[QueryEvent] = []
    completes: list[QueryEvent] = []
    with engine.hooks(on_failure=failures.append, on_complete=completes.append):
        fut = engine.submit(slow)
        assert started.wait(timeout=2.0)
        x.set(2)
        proceed.set()
        with pytest.raises(QueryCancelled):
            fut.result(timeout=2.0)

    engine.shutdown()
    assert len(failures) == 1
    assert failures[0].cancelled is True
    assert isinstance(failures[0].error, QueryCancelled)
    assert len(completes) == 1
    assert completes[0].cancelled is True


@pytest.mark.asyncio
async def test_hooks_async_queries_and_errors() -> None:
    engine = Engine()

    @engine.input
    def val() -> int:
        return 2

    @engine.query(name="a_parity")
    async def a_parity() -> int:
        await asyncio.sleep(0)
        return val() % 2

    @engine.query(name="a_label")
    async def a_label() -> str:
        return "even" if await a_parity() == 0 else "odd"

    @engine.query(name="a_fail", cache_exceptions=False)
    async def a_fail() -> int:
        await asyncio.sleep(0)
        raise RuntimeError("async boom")

    @engine.query(name="a_diverge", fixed_point=0, max_iterations=2)
    async def a_diverge() -> int:
        await asyncio.sleep(0)
        return (await a_diverge()) + 1

    seen: list[tuple[str, str, str]] = []
    with engine.hooks(
        on_success=lambda e: seen.append(("success", e.query_name, e.from_cache)),
        on_failure=lambda e: seen.append(("failure", e.query_name, e.from_cache)),
        include_cache_hits=True,
    ):
        assert await a_label() == "even"
        assert await a_label() == "even"  # memory hit
        val.set(4)
        assert await a_label() == "even"  # early bail-out (cache_green)
        with pytest.raises(RuntimeError, match="async boom"):
            await a_fail()
        with pytest.raises(CycleError):
            await a_diverge()

    assert ("success", "a_label", "none") in seen
    assert ("success", "a_label", "memory") in seen
    assert ("failure", "a_fail", "none") in seen
    assert ("failure", "a_diverge", "none") in seen


def test_per_query_hooks_and_reregistration() -> None:
    engine = Engine()
    assert engine._hooks.has_any is False
    assert engine._hooks.has_cache_hit_hooks is False

    q_events: list[tuple[str, str]] = []
    eng_events: list[str] = []

    @engine.query(
        name="target",
        on_start=lambda e: q_events.append(("start", e.from_cache)),
        on_success=lambda e: q_events.append(("success", e.from_cache)),
        on_failure=lambda e: q_events.append(("failure", e.from_cache)),
        on_complete=lambda e: q_events.append(("complete", e.from_cache)),
        include_cache_hits=True,
    )
    def target(n: int) -> int:
        if n < 0:
            raise ValueError("neg")
        return n + 1

    assert engine._hooks.has_any is True
    assert engine._hooks.has_cache_hit_hooks is True

    @engine.query(name="other")
    def other(n: int) -> int:
        return n + 2

    with engine.hooks(on_complete=lambda e: eng_events.append(e.query_name)):
        assert target(1) == 2
        assert target(1) == 2  # per-query include_cache_hits=True
        with pytest.raises(ValueError, match="neg"):
            target(-1)
        assert other(1) == 3

    assert q_events == [
        ("start", "none"),
        ("success", "none"),
        ("complete", "none"),
        ("start", "memory"),
        ("success", "memory"),
        ("complete", "memory"),
        ("start", "none"),
        ("failure", "none"),
        ("complete", "none"),
    ]
    assert eng_events == ["target", "target", "other"]

    # Re-registering without hooks clears previous per-query hooks and flags
    q_events.clear()

    @engine.query(name="target")
    def target_v2(n: int) -> int:
        return n + 10

    assert engine._hooks.has_any is False
    assert engine._hooks.has_cache_hit_hooks is False
    assert target_v2(1) == 11
    assert q_events == []


def test_hook_exception_isolation_and_reentrancy_guard() -> None:
    engine = Engine()

    @engine.query(name="helper")
    def helper() -> int:
        return 42

    @engine.query(name="main")
    def main() -> int:
        return 7

    completed: list[str] = []
    reentry_errors: list[BaseException] = []

    def bad_start(event: QueryEvent) -> None:
        raise RuntimeError("hook exploded")

    def reentrant_success(event: QueryEvent) -> None:
        try:
            helper()
        except RuntimeError as exc:
            reentry_errors.append(exc)

    with engine.hooks(
        on_start=bad_start,
        on_success=reentrant_success,
        on_complete=lambda e: completed.append(e.query_name),
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            assert main() == 7

    assert len(caught) == 1
    assert caught[0].category is RuntimeWarning
    assert (
        str(caught[0].message)
        == "Cascade lifecycle hook on_start raised RuntimeError: hook exploded"
    )
    assert completed == ["main"]
    assert len(reentry_errors) == 1
    assert "cannot call a query from inside a lifecycle hook" in str(reentry_errors[0])


@pytest.mark.asyncio
async def test_hook_async_reentrancy_guard() -> None:
    engine = Engine()

    @engine.query(name="a_helper")
    async def a_helper() -> int:
        return 1

    @engine.query(name="a_main")
    async def a_main() -> int:
        return 2

    coro_holder: list[object] = []

    def capture_coro(event: QueryEvent) -> None:
        # Calling an async query from inside a hook fails immediately on await
        coro = a_helper()
        coro_holder.append(coro)
        # Running it synchronously via send(None) hits the guard immediately
        with pytest.raises(
            RuntimeError, match="cannot call a query from inside a lifecycle hook"
        ):
            coro.send(None)

    with engine.hooks(on_success=capture_coro):
        assert await a_main() == 2

    assert len(coro_holder) == 1


def test_hooks_with_compute_many_and_dedup_wait() -> None:
    engine = Engine()
    gate = threading.Event()

    @engine.query(name="work")
    def work(n: int) -> int:
        if n == 0:
            gate.wait(timeout=1.0)
        return n * n

    completed: list[tuple[tuple[int, ...], str]] = []
    lock = threading.Lock()

    def on_complete(e: QueryEvent) -> None:
        with lock:
            completed.append((e.args, e.from_cache))

    with engine.hooks(on_complete=on_complete, include_cache_hits=True):
        # Release gate shortly so parallel duplicate calls exercise dedup_wait
        timer = threading.Timer(0.05, gate.set)
        timer.start()
        try:
            res = engine.compute_many(
                [(work, (0,)), (work, (0,)), (work, (1,))], workers=3
            )
        finally:
            timer.cancel()

    assert res == [0, 0, 1]
    assert len(completed) == 3
    assert ((1,), "none") in completed
    assert any(args == (0,) and src == "none" for args, src in completed)
    assert any(args == (0,) and src == "memory" for args, src in completed)


@pytest.mark.parametrize("backend", ("mdbx", "sqlite"))
def test_hooks_disk_hydration_of_cached_error_and_disk_miss(
    tmp_path, backend: str
) -> None:
    cache_dir = tmp_path / f"err_cache_{backend}"

    def build(eng: Engine):
        @eng.input(name="x")
        def x() -> int:
            return 0

        @eng.query(name="inv", cache_exceptions=True)
        def inv() -> float:
            if x() == 0:
                raise ValueError("zero")
            return 1.0 / x()

        return x, inv

    # Session 1: disk miss falls through to recompute with exactly one start/complete
    miss_events: list[tuple[str, str, type[BaseException] | None]] = []
    with Engine(cache_dir=cache_dir, cache_backend=backend) as e1:
        _, inv1 = build(e1)
        with e1.hooks(
            on_start=lambda e: miss_events.append(
                ("start", e.from_cache, e.error and type(e.error))
            ),
            on_success=lambda e: miss_events.append(("success", e.from_cache, None)),
            on_failure=lambda e: miss_events.append(
                ("failure", e.from_cache, type(e.error) if e.error else None)
            ),
            on_complete=lambda e: miss_events.append(
                ("complete", e.from_cache, type(e.error) if e.error else None)
            ),
        ):
            with pytest.raises(ValueError, match="zero"):
                inv1()

    assert miss_events == [
        ("start", "none", None),
        ("failure", "none", ValueError),
        ("complete", "none", ValueError),
    ]

    # Session 2: hydrates cached ValueError from disk -> on_failure, NOT on_success
    hit_events: list[tuple[str, str, type[BaseException] | None]] = []
    with Engine(cache_dir=cache_dir, cache_backend=backend) as e2:
        _, inv2 = build(e2)
        with e2.hooks(
            on_start=lambda e: hit_events.append(("start", e.from_cache, None)),
            on_success=lambda e: hit_events.append(("success", e.from_cache, None)),
            on_failure=lambda e: hit_events.append(
                ("failure", e.from_cache, type(e.error) if e.error else None)
            ),
            on_complete=lambda e: hit_events.append(
                ("complete", e.from_cache, type(e.error) if e.error else None)
            ),
        ):
            with pytest.raises(ValueError, match="zero"):
                inv2()

    assert hit_events == [
        ("start", "none", None),
        ("failure", "disk", ValueError),
        ("complete", "disk", ValueError),
    ]


def test_hooks_memoize_false_always_recomputes() -> None:
    engine = Engine()

    @engine.input
    def n() -> int:
        return 3

    @engine.query(name="passthrough", memoize=False)
    def passthrough() -> list[int]:
        return [n(), n() + 1]

    sources: list[str] = []
    with engine.hooks(
        on_complete=lambda e: sources.append(e.from_cache),
        include_cache_hits=True,
    ):
        assert passthrough() == [3, 4]
        assert passthrough() == [3, 4]

    assert sources == ["none", "none"]


def test_hooks_snapshot_revision_and_ttl_expiry() -> None:
    engine = Engine()

    @engine.input
    def x() -> int:
        return 1

    @engine.query(name="read_x")
    def read_x() -> int:
        return x()

    revs: list[tuple[int, str]] = []
    with engine.snapshot() as snap0:
        x.set(2)
        assert engine.revision == 1
        with engine.hooks(
            on_complete=lambda e: revs.append((e.revision, e.from_cache)),
            include_cache_hits=True,
        ):
            assert read_x(snapshot=snap0) == 1
            assert read_x() == 2

    assert revs == [(0, "none"), (1, "none")]

    # TTL expiry recomputes at the same revision
    calls = 0

    @engine.query(name="ephemeral", ttl=0.02)
    def ephemeral() -> int:
        nonlocal calls
        calls += 1
        return calls

    ttl_events: list[tuple[int, str]] = []
    with engine.hooks(
        on_complete=lambda e: ttl_events.append((e.revision, e.from_cache)),
        include_cache_hits=True,
    ):
        assert ephemeral() == 1
        assert ephemeral() == 1
        time.sleep(0.04)
        assert ephemeral() == 2

    rev = engine.revision
    assert ttl_events == [(rev, "none"), (rev, "memory"), (rev, "none")]


@pytest.mark.asyncio
async def test_hooks_async_fixed_point_and_task_cancellation() -> None:
    engine = Engine()

    @engine.input
    def base() -> float:
        return 100.0

    @engine.query(name="a_bonus", fixed_point=0.0)
    async def a_bonus() -> float:
        await asyncio.sleep(0)
        return round((await a_net()) * 0.1, 2)

    @engine.query(name="a_net")
    async def a_net() -> float:
        await asyncio.sleep(0)
        return base() - (await a_bonus())

    completes: list[QueryEvent] = []
    failures: list[QueryEvent] = []
    with engine.hooks(on_failure=failures.append, on_complete=completes.append):
        assert await a_bonus() == 9.09
        base.set(200.0)
        # Enter through non-head member after cycle is established
        assert await a_net() == 181.82

    assert failures == []
    bonus_events = [e for e in completes if e.query_name == "a_bonus"]
    assert len(bonus_events) == 2
    assert all(e.iterations is not None and e.iterations > 1 for e in bonus_events)
    assert any(e.query_name == "a_net" for e in completes)

    # Async task cancellation mid-await must pair on_start with on_failure + on_complete
    gate = asyncio.Event()

    @engine.query(name="a_slow")
    async def a_slow() -> int:
        gate.set()
        await asyncio.sleep(10)
        return 1

    cancel_phases: list[str] = []
    with engine.hooks(
        on_start=lambda e: cancel_phases.append("start"),
        on_failure=lambda e: cancel_phases.append("failure"),
        on_complete=lambda e: cancel_phases.append("complete"),
    ):
        task = asyncio.create_task(a_slow())
        await gate.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert cancel_phases == ["start", "failure", "complete"]


def test_hooks_lock_safety_self_removal_and_input_isolation() -> None:
    engine = Engine(stats=True)

    @engine.input
    def primary() -> int:
        return 10

    @engine.input
    def unrelated() -> int:
        return 99

    runs = 0

    @engine.query(name="isolated")
    def isolated() -> int:
        nonlocal runs
        runs += 1
        return primary() * 2

    phases: list[str] = []
    handle_box: list[HookHandle] = []

    def on_start(event: QueryEvent) -> None:
        phases.append("start")
        # Must not deadlock when inspecting engine state or mutating hooks
        _ = engine.stats_summary()
        _ = engine.traces()
        _ = engine.inspect_graph()
        # Reading an input inside a hook must not attach a hidden dependency
        assert unrelated() == 99
        # Self-removal mid-flight: in-progress session still completes cleanly
        handle_box[0].remove()

    handle = engine.hooks(
        on_start=on_start,
        on_complete=lambda e: phases.append("complete"),
    )
    handle_box.append(handle)

    assert isolated() == 20
    assert phases == ["start", "complete"]
    assert runs == 1

    # Mutating `unrelated` must NOT invalidate `isolated`
    unrelated.set(123)
    assert isolated() == 20
    assert runs == 1

    # Subsequent recompute must NOT invoke the self-removed hook
    primary.set(20)
    assert isolated() == 40
    assert runs == 2
    assert phases == ["start", "complete"]


def test_hooks_nested_compute_many_inside_query() -> None:
    engine = Engine()

    @engine.query(name="leaf")
    def leaf(i: int) -> int:
        return i * 3

    @engine.query(name="fanout")
    def fanout() -> tuple[int, ...]:
        return tuple(engine.compute_many([(leaf, (i,)) for i in range(4)], workers=2))

    lock = threading.Lock()
    starts: list[str] = []
    completes: list[str] = []

    with engine.hooks(
        on_start=lambda e: (
            lock.acquire(),
            starts.append(e.query_name),
            lock.release(),
        ),
        on_complete=lambda e: (
            lock.acquire(),
            completes.append(e.query_name),
            lock.release(),
        ),
    ):
        assert fanout() == (0, 3, 6, 9)

    assert starts.count("fanout") == 1
    assert completes.count("fanout") == 1
    assert starts.count("leaf") == 4
    assert completes.count("leaf") == 4


def test_hooks_concurrent_register_remove_and_evaluate() -> None:
    engine = Engine()

    @engine.input
    def base() -> int:
        return 1

    @engine.query(name="compute")
    def compute(i: int) -> int:
        return base() + i

    lock = threading.Lock()
    counts = {"start": 0, "success": 0, "failure": 0, "complete": 0}

    def bump(key: str):
        def _cb(event: QueryEvent) -> None:
            with lock:
                counts[key] += 1

        return _cb

    stop = threading.Event()
    errors: list[BaseException] = []

    def churn_hooks() -> None:
        try:
            while not stop.is_set():
                with engine.hooks(
                    on_start=lambda e: None,
                    on_complete=lambda e: None,
                    include_cache_hits=True,
                ):
                    pass
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    def run_queries(worker_id: int) -> None:
        try:
            for step in range(40):
                if worker_id == 0 and step % 10 == 0:
                    base.set(step + 1)
                compute(step % 5)
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    with engine.hooks(
        on_start=bump("start"),
        on_success=bump("success"),
        on_failure=bump("failure"),
        on_complete=bump("complete"),
        include_cache_hits=True,
    ):
        churner = threading.Thread(target=churn_hooks)
        workers = [threading.Thread(target=run_queries, args=(i,)) for i in range(4)]
        churner.start()
        for w in workers:
            w.start()
        for w in workers:
            w.join()
        stop.set()
        churner.join()

    assert errors == []
    assert counts["start"] > 0
    assert counts["start"] == counts["complete"]
    assert counts["success"] + counts["failure"] == counts["complete"]
    assert counts["failure"] == 0


@settings(max_examples=40, deadline=None)
@given(
    ops=st.lists(
        st.one_of(
            st.tuples(st.just("set_a"), st.integers(-3, 3)),
            st.tuples(st.just("set_b"), st.integers(-3, 3)),
            st.tuples(st.just("call_top"), st.integers(0, 2)),
            st.tuples(st.just("call_risky"), st.integers(0, 1)),
            st.tuples(st.just("sweep"), st.none()),
            st.tuples(st.just("toggle_hits"), st.booleans()),
        ),
        min_size=1,
        max_size=25,
    )
)
def test_hooks_property_pairing_and_non_interference(
    ops: list[tuple[str, object]],
) -> None:
    def make_pair() -> tuple[Engine, dict[str, int], dict[str, object]]:
        eng = Engine(max_entries=16)
        acc = eng.accumulator("log")
        runs = {"mid": 0, "top": 0, "risky": 0}

        @eng.input(name="a")
        def a() -> int:
            return 1

        @eng.input(name="b")
        def b() -> int:
            return 2

        @eng.query(name="mid")
        def mid(k: int) -> int:
            runs["mid"] += 1
            acc.push(("mid", k))
            return (a() + k) % 3

        @eng.query(name="top")
        def top(k: int) -> int:
            runs["top"] += 1
            return mid(k) * 10 + b()

        @eng.query(name="risky")
        def risky(k: int) -> int:
            runs["risky"] += 1
            if a() == 0:
                raise ValueError("a is zero")
            return b() + k

        return eng, runs, {"a": a, "b": b, "top": top, "risky": risky}

    plain_eng, plain_runs, plain_h = make_pair()
    hooked_eng, hooked_runs, hooked_h = make_pair()

    counts = {"start": 0, "success": 0, "failure": 0, "complete": 0}

    def attach(include_hits: bool) -> HookHandle:
        def on_complete(e: QueryEvent) -> None:
            assert e.duration_ns is not None and e.duration_ns >= 0
            counts["complete"] += 1

        return hooked_eng.hooks(
            on_start=lambda e: counts.__setitem__("start", counts["start"] + 1),
            on_success=lambda e: counts.__setitem__("success", counts["success"] + 1),
            on_failure=lambda e: counts.__setitem__("failure", counts["failure"] + 1),
            on_complete=on_complete,
            include_cache_hits=include_hits,
        )

    handle = attach(include_hits=False)
    try:
        for op, arg in ops:
            if op == "set_a":
                plain_h["a"].set(arg)  # type: ignore[union-attr]
                hooked_h["a"].set(arg)  # type: ignore[union-attr]
            elif op == "set_b":
                plain_h["b"].set(arg)  # type: ignore[union-attr]
                hooked_h["b"].set(arg)  # type: ignore[union-attr]
            elif op == "call_top":
                pe: dict[str, list[object]] = {}
                he: dict[str, list[object]] = {}
                assert plain_h["top"](arg, effects=pe) == hooked_h["top"](
                    arg, effects=he
                )  # type: ignore[operator]
                assert pe == he
            elif op == "call_risky":
                p_err = h_err = None
                p_val = h_val = None
                try:
                    p_val = plain_h["risky"](arg)  # type: ignore[operator]
                except ValueError as exc:
                    p_err = str(exc)
                try:
                    h_val = hooked_h["risky"](arg)  # type: ignore[operator]
                except ValueError as exc:
                    h_err = str(exc)
                assert p_val == h_val
                assert p_err == h_err
            elif op == "sweep":
                plain_eng.sweep_unaccessed(plain_eng.access_id)
                hooked_eng.sweep_unaccessed(hooked_eng.access_id)
            elif op == "toggle_hits":
                handle.remove()
                handle = attach(include_hits=bool(arg))
    finally:
        handle.remove()

    # Non-interference: identical recompute counts
    assert plain_runs == hooked_runs
    # Strict pairing invariant
    assert counts["start"] == counts["complete"]
    assert counts["success"] + counts["failure"] == counts["complete"]


def test_per_query_cache_hit_hook_skips_unhooked_query_memory_hit() -> None:
    engine = Engine()
    seen: list[str] = []

    @engine.query(
        name="hooked_q",
        on_complete=lambda e: seen.append(f"{e.query_name}:{e.from_cache}"),
        include_cache_hits=True,
    )
    def hooked_q() -> int:
        return 1

    @engine.query(name="plain_q")
    def plain_q() -> int:
        return 2

    assert hooked_q() == 1
    assert hooked_q() == 1
    assert plain_q() == 2
    assert plain_q() == 2  # memory hit while has_cache_hit_hooks is True, no listener
    assert seen == ["hooked_q:none", "hooked_q:memory"]


def test_hooks_async_query_raising_after_cancellation() -> None:
    """Async query raising a regular exception after its cancel_epoch moved."""
    engine = Engine()

    @engine.input
    def x() -> int:
        return 1

    @engine.query(name="async_fail_after_cancel")
    async def async_fail_after_cancel() -> int:
        _ = x()
        await asyncio.sleep(0)
        x.set(2)
        raise ValueError("failed after stale")

    events: list[tuple[str, bool, type[BaseException] | None]] = []

    async def run() -> None:
        with engine.hooks(
            on_start=lambda e: events.append(("start", e.cancelled, None)),
            on_failure=lambda e: events.append(
                ("failure", e.cancelled, type(e.error) if e.error else None)
            ),
            on_complete=lambda e: events.append(
                ("complete", e.cancelled, type(e.error) if e.error else None)
            ),
        ):
            with pytest.raises(QueryCancelled):
                await engine._evaluator.query_call_async(  # noqa: SLF001
                    async_fail_after_cancel.id,
                    async_fail_after_cancel.raw,
                    (),
                    snapshot=None,
                    cancel_epoch=engine._store.cancel_epoch,  # noqa: SLF001
                )

    asyncio.run(run())
    engine.shutdown()
    assert events == [
        ("start", False, None),
        ("failure", True, QueryCancelled),
        ("complete", True, QueryCancelled),
    ]
