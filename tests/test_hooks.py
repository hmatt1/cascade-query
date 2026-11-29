from __future__ import annotations

import asyncio
import threading
import warnings

import pytest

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
    with pytest.raises(TypeError, match="on_start must be callable"):
        engine.hooks(on_start="not callable")  # type: ignore[arg-type]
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


def test_hooks_disk_hydration_sync_and_async(tmp_path) -> None:
    cache_dir = tmp_path / "cache"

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

    with Engine(cache_dir=cache_dir, cache_backend="sqlite") as e1:
        _, double1, async_double1 = build(e1)
        assert double1() == 20

        async def run_async1() -> int:
            return await async_double1()

        assert asyncio.run(run_async1()) == 20

    # New engine against same cache_dir: hydrates from disk
    with Engine(cache_dir=cache_dir, cache_backend="sqlite") as e2:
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
    q_events: list[str] = []
    eng_events: list[str] = []

    @engine.query(
        name="target",
        on_start=lambda e: q_events.append(f"start:{e.query_name}"),
        on_complete=lambda e: q_events.append(f"complete:{e.query_name}"),
    )
    def target(n: int) -> int:
        return n + 1

    @engine.query(name="other")
    def other(n: int) -> int:
        return n + 2

    with engine.hooks(on_complete=lambda e: eng_events.append(e.query_name)):
        assert target(1) == 2
        assert other(1) == 3

    assert q_events == ["start:target", "complete:target"]
    assert eng_events == ["target", "other"]

    # Re-registering without hooks clears previous per-query hooks
    q_events.clear()

    @engine.query(name="target")
    def target_v2(n: int) -> int:
        return n + 10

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

    assert any("hook exploded" in str(w.message) for w in caught)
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
