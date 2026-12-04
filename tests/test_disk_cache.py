from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, NamedTuple

import pytest

import cascade._canonical as canonical
import cascade._disk_cache as disk_cache_mod
from cascade import Engine, PersistentCacheError


@pytest.fixture(params=["mdbx", "sqlite"], autouse=True)
def engine_backend(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> str:
    original_init = Engine.__init__

    def new_init(self: Any, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("cache_backend", request.param)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(Engine, "__init__", new_init)

    original_disk_cache = disk_cache_mod.DiskCache

    def new_disk_cache(*args: Any, **kwargs: Any) -> Any:
        kwargs.setdefault("cache_backend", request.param)
        return original_disk_cache(*args, **kwargs)

    monkeypatch.setattr(disk_cache_mod, "DiskCache", new_disk_cache)
    return request.param


@dataclass(frozen=True)
class _Ast:
    name: str
    children: tuple[int, ...]


class _Point(NamedTuple):
    x: int
    y: int


# --- canonical serde ---


def test_encode_is_deterministic_for_dict_and_set_ordering() -> None:
    # A dict's insertion order is part of its value (a reader can iterate
    # it), so it is part of the encoding. Sets have no order.
    assert canonical.encode({"z": 1, "a": 2}) == canonical.encode({"z": 1, "a": 2})
    assert canonical.encode({"z": 1, "a": 2}) != canonical.encode({"a": 2, "z": 1})
    assert canonical.encode({3, 1, 2}) == canonical.encode({2, 3, 1})
    assert canonical.encode(frozenset(("b", "a"))) == canonical.encode(
        frozenset(("a", "b"))
    )
    assert canonical.value_digest({"k": [1, 2]}) == canonical.value_digest(
        {"k": [1, 2]}
    )
    assert canonical.value_digest([1, 2]) != canonical.value_digest([2, 1])


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -17,
        2**64 - 1,
        -(2**63),
        2**100,
        -(2**100),
        3.5,
        float("inf"),
        "text",
        b"raw",
        (1, "a", (2,)),
        [1, [2, 3]],
        {"a": 1, "b": {"c": (1, 2)}},
        {1: "int key", (2, 3): "tuple key"},
        {"s", "e", "t"},
        frozenset((1, 2)),
        _Ast("root", (1, 2)),
        _Point(3, 4),
        {"nested": [_Ast("leaf", ()), {_Point(0, 0): {"deep"}}]},
    ],
)
def test_round_trip(value: Any) -> None:
    assert canonical.decode(canonical.encode(value)) == value


def test_round_trip_preserves_container_types() -> None:
    out = canonical.decode(canonical.encode((1, [2], {3}, frozenset((4,)))))
    assert type(out) is tuple
    assert type(out[1]) is list
    assert type(out[2]) is set
    assert type(out[3]) is frozenset
    ast = canonical.decode(canonical.encode(_Ast("n", (1,))))
    assert type(ast) is _Ast
    point = canonical.decode(canonical.encode(_Point(1, 2)))
    assert type(point) is _Point


def test_bytearray_round_trips_and_nan_round_trips() -> None:
    # Disk format 4 keeps a bytearray a bytearray (format 3 gave bytes).
    out = canonical.decode(canonical.encode(bytearray(b"ab")))
    assert out == b"ab" and type(out) is bytearray
    out = canonical.decode(canonical.encode(float("nan")))
    assert out != out  # NaN


def test_unsupported_type_raises_type_error_with_guidance() -> None:
    with pytest.raises(TypeError, match="persistent cache"):
        canonical.encode(object())


def test_entry_key_is_deterministic_and_arg_sensitive() -> None:
    args_a = canonical.encode(("pkg",))
    args_b = canonical.encode(("other",))
    key_1 = disk_cache_mod.entry_key("query", "mod:fn", args_a)
    key_2 = disk_cache_mod.entry_key("query", "mod:fn", args_a)
    assert key_1 == key_2
    assert key_1 != disk_cache_mod.entry_key("query", "mod:fn", args_b)
    assert key_1 != disk_cache_mod.entry_key("query", "mod:other_fn", args_a)


# --- missing dependency errors ---


def test_missing_mdbx_raises_with_install_hint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, engine_backend: str
) -> None:
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    monkeypatch.setattr(disk_cache_mod, "mdbx", None)
    with pytest.raises(PersistentCacheError, match="pip install libmdbx"):
        Engine(cache_dir=tmp_path / "cache")


def test_missing_msgpack_raises_with_install_hint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(canonical, "msgpack", None)
    with pytest.raises(PersistentCacheError, match="pip install msgpack"):
        Engine(cache_dir=tmp_path / "cache")


# --- helpers for cross-session scenarios ---

# Query bodies run on worker threads in the compute_many tests. Without the
# GIL (3.14t), an unlocked ``runs[k] = runs.get(k, 0) + 1`` loses updates.
_RUNS_LOCK = threading.Lock()


def _count_run(runs: dict[str, int], name: str) -> None:
    with _RUNS_LOCK:
        runs[name] = runs.get(name, 0) + 1


def _build_file_pipeline(
    cache_dir: Path, runs: dict[str, int]
) -> tuple[Engine, Any, Any, Any]:
    engine = Engine(cache_dir=cache_dir)
    warnings = engine.accumulator("warnings")

    @engine.input
    def source_text(path: str) -> str:
        return Path(path).read_text()

    @engine.query
    def normalized(path: str) -> str:
        _count_run(runs, "normalized")
        text = source_text(path)
        if "\t" in text:
            warnings.push({"code": "tabs", "path": path})
        return " ".join(text.split())

    @engine.query
    def word_count(path: str) -> int:
        _count_run(runs, "word_count")
        return len(normalized(path).split())

    return engine, source_text, normalized, word_count


def _session(cache_dir: Path, runs: dict[str, int]) -> tuple[Engine, Any, Any, Any]:
    return _build_file_pipeline(cache_dir, runs)


# --- cross-session behavior ---


def test_cross_session_hit_skips_all_query_bodies(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two three")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 3
    assert runs == {"normalized": 1, "word_count": 1}
    engine_a.shutdown()

    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(data)) == 3
    assert runs == {"normalized": 1, "word_count": 1}
    events = [t.event for t in engine_b.traces()]
    assert events.count("disk_hit") == 2
    engine_b.shutdown()


def test_file_edit_invalidates_only_its_chain(tmp_path: Path) -> None:
    file_a = tmp_path / "a.txt"
    file_b = tmp_path / "b.txt"
    file_a.write_text("alpha beta")
    file_b.write_text("gamma")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(file_a)) == 2
    assert word_count_a(str(file_b)) == 1
    engine_a.shutdown()

    file_a.write_text("alpha beta gamma delta")

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(file_a)) == 4
    assert word_count_b(str(file_b)) == 1
    assert runs == {"normalized": 1, "word_count": 1}
    engine_b.shutdown()


def test_early_cutoff_survives_across_sessions(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two\tthree")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 3
    engine_a.shutdown()

    # Whitespace-only edit: normalized output is unchanged, so word_count must
    # keep hitting even though normalized recomputes.
    data.write_text("one    two\tthree")

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(data)) == 3
    assert runs == {"normalized": 1}
    engine_b.shutdown()

    # The refreshed fingerprint was re-persisted; a third session is a pure hit.
    runs.clear()
    engine_c, _, _, word_count_c = _session(cache, runs)
    assert word_count_c(str(data)) == 3
    assert runs == {}
    engine_c.shutdown()


def test_accumulator_effects_replay_on_disk_hit(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("uses\ttabs")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    effects_a: dict[str, list[Any]] = {}
    assert word_count_a(str(data), effects=effects_a) == 2
    assert effects_a == {"warnings": [{"code": "tabs", "path": str(data)}]}
    engine_a.shutdown()

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    effects_b: dict[str, list[Any]] = {}
    assert word_count_b(str(data), effects=effects_b) == 2
    assert runs == {}
    assert effects_b == effects_a
    engine_b.shutdown()


def test_set_based_inputs_hit_across_sessions_when_values_match(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build() -> tuple[Engine, Any, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def config() -> dict:
            return {}

        @engine.query
        def strictness() -> bool:
            runs["strictness"] = runs.get("strictness", 0) + 1
            return bool(config().get("strict", False))

        return engine, config, strictness

    engine_a, config_a, strictness_a = build()
    config_a.set({"strict": True, "version": 1})
    assert strictness_a() is True
    engine_a.shutdown()

    runs.clear()
    engine_b, config_b, strictness_b = build()
    config_b.set({"strict": True, "version": 1})  # same value, same key order
    assert strictness_b() is True
    assert runs == {}
    engine_b.shutdown()

    # Another key order is another value: a query can iterate the dict.
    runs.clear()
    engine_o, config_o, strictness_o = build()
    config_o.set({"version": 1, "strict": True})
    assert strictness_o() is True
    assert runs == {"strictness": 1}
    config_o.set({"strict": True, "version": 1})
    engine_o.shutdown()

    runs.clear()
    engine_c, config_c, strictness_c = build()
    config_c.set({"strict": False, "version": 1})
    assert strictness_c() is False
    assert runs == {"strictness": 1}
    engine_c.shutdown()


def test_in_session_invalidation_still_works_after_hydration(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 2
    engine_a.shutdown()

    runs.clear()
    engine_c, source_c, _, word_count_c = _session(cache, runs)
    assert word_count_c(str(data)) == 2
    assert runs == {}
    # Hydrated entries must react to in-session input updates like normal ones.
    source_c.set(str(data), "a b c d")
    assert word_count_c(str(data)) == 4
    assert runs == {"normalized": 1, "word_count": 1}
    engine_c.shutdown()


def test_disk_serves_entries_evicted_from_memory(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}
    engine = Engine(cache_dir=cache, max_entries=1)

    @engine.input
    def seed(name: str) -> int:
        return {"a": 1, "b": 2}[name]

    @engine.query
    def doubled(name: str) -> int:
        runs[name] = runs.get(name, 0) + 1
        return seed(name) * 2

    assert doubled("a") == 2
    assert doubled("b") == 4  # evicts "a" from the in-memory LRU
    engine.flush_disk()
    assert doubled("a") == 2  # rehydrated from disk instead of recomputed
    assert runs == {"a": 1, "b": 1}
    events = [t.event for t in engine.traces()]
    assert "disk_hit" in events
    engine.shutdown()


def test_clear_disk_cache_forces_recompute_next_session(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 1
    engine_a.clear_disk_cache()
    engine_a.shutdown()

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(data)) == 1
    assert runs == {"normalized": 1, "word_count": 1}
    engine_b.shutdown()


def test_clear_disk_cache_without_cache_dir_raises() -> None:
    engine = Engine()
    with pytest.raises(PersistentCacheError, match="cache_dir"):
        engine.clear_disk_cache()
    engine.shutdown()


def test_corrupt_blob_falls_back_to_recompute(
    tmp_path: Path, engine_backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Force even small values into the blob store, which this test corrupts.
    monkeypatch.setattr(disk_cache_mod, "INLINE_VALUE_MAX_BYTES", -1)
    data = tmp_path / "a.txt"
    data.write_text("one two")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 2
    engine_a.shutdown()

    if engine_backend == "mdbx":
        disk = disk_cache_mod.DiskCache(cache, map_size=1 << 24)
        import mdbx

        with disk._begin(write=True) as txn:  # noqa: SLF001
            with mdbx.Cursor(disk._blobs, txn) as cursor:  # noqa: SLF001
                keys = [bytes(key) for key, _ in cursor.iter()]
            for key in keys:
                disk._blobs.put(txn, key, b"corrupted")  # noqa: SLF001
        disk.close()
    else:
        import sqlite3

        conn = sqlite3.connect(cache / "cache.db")
        conn.execute("update blobs set v = ?", (b"corrupted",))
        conn.commit()
        conn.close()

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(data)) == 2
    assert runs == {"normalized": 1, "word_count": 1}
    engine_b.shutdown()


def test_format_bump_wipes_stale_cache(tmp_path: Path, engine_backend: str) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    assert word_count_a(str(data)) == 2
    engine_a.shutdown()

    if engine_backend == "mdbx":
        disk = disk_cache_mod.DiskCache(cache, map_size=1 << 24)
        with disk._begin(write=True) as txn:  # noqa: SLF001
            disk._sys.put(txn, b"format", (999).to_bytes(4, "big"))  # noqa: SLF001
        disk.close()
    else:
        import sqlite3

        conn = sqlite3.connect(cache / "cache.db")
        conn.execute(
            "insert or replace into sys (k, v) values (?, ?)",
            (b"format", (999).to_bytes(4, "big")),
        )
        conn.commit()
        conn.close()

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_b(str(data)) == 2
    assert runs == {"normalized": 1, "word_count": 1}
    engine_b.shutdown()


def test_sqlite_vacuum_deletes_unwanted_meta_and_blobs(
    tmp_path: Path, engine_backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if engine_backend != "sqlite":
        pytest.skip("sqlite vacuum delete verification")
    monkeypatch.setattr(disk_cache_mod, "INLINE_VALUE_MAX_BYTES", -1)
    cache = tmp_path / "cache"
    with Engine(cache_dir=cache, cache_backend="sqlite") as eng:

        @eng.query
        def keep() -> str:
            return "keep-payload"

        @eng.query
        def drop() -> str:
            return "drop-payload"

        assert keep() == "keep-payload"
        assert drop() == "drop-payload"
        eng.flush_disk()

        eng.prune([("query", keep.id, ())], vacuum_disk=True)

        import sqlite3

        conn = sqlite3.connect(cache / "cache.db")
        meta_count = conn.execute("select count(*) from meta").fetchone()[0]
        blob_count = conn.execute("select count(*) from blobs").fetchone()[0]
        conn.close()
        assert meta_count == 1
        assert blob_count == 1


def test_unserializable_query_arg_computes_but_skips_disk(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    runs = {"n": 0}

    def build() -> Callable[..., Any]:
        engine = Engine(cache_dir=cache)

        @engine.query
        def describe(marker: Any) -> str:
            runs["n"] += 1
            return type(marker).__name__

        return describe

    marker = object()
    describe_a = build()
    assert describe_a(marker) == "object"
    assert describe_a(marker) == "object"  # in-memory hit still works
    assert runs["n"] == 1

    describe_b = build()
    assert describe_b(marker) == "object"  # nothing was persisted for this key
    assert runs["n"] == 2


def test_unserializable_query_value_raises_with_query_context(tmp_path: Path) -> None:
    engine = Engine(cache_dir=tmp_path / "cache")

    @engine.query
    def bad() -> Any:
        return object()

    with pytest.raises(TypeError, match="persistent cache"):
        bad()
    engine.shutdown()


def test_dataclass_values_round_trip_through_disk(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    runs = {"n": 0}

    def build() -> Any:
        engine = Engine(cache_dir=cache)

        @engine.input
        def name() -> str:
            return "root"

        @engine.query
        def build_ast() -> _Ast:
            runs["n"] += 1
            return _Ast(name(), (1, 2, 3))

        return engine, build_ast

    engine_a, build_ast_a = build()
    assert build_ast_a() == _Ast("root", (1, 2, 3))
    engine_a.shutdown()

    engine_b, build_ast_b = build()
    result = build_ast_b()
    assert result == _Ast("root", (1, 2, 3))
    assert type(result) is _Ast
    assert runs["n"] == 1
    engine_b.shutdown()


def test_two_engines_share_one_cache_dir(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two three four")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    engine_b, _, _, word_count_b = _session(cache, runs)
    assert word_count_a(str(data)) == 4
    engine_a.flush_disk()
    assert word_count_b(str(data)) == 4
    # Engine B was a separate session reading the same store: it hydrates
    # rather than recomputing.
    assert runs == {"normalized": 1, "word_count": 1}
    engine_a.shutdown()
    engine_b.shutdown()


def test_in_memory_engine_untouched_by_feature(tmp_path: Path) -> None:
    engine = Engine()
    assert engine.cache_dir is None

    @engine.input
    def seed() -> int:
        return 1

    @engine.query
    def doubled() -> int:
        return seed() * 2

    assert doubled() == 2
    events = [t.event for t in engine.traces()]
    assert not any(event.startswith("disk") for event in events)
    engine.shutdown()


def test_compute_many_parallel_with_disk_cache(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    files = []
    for i in range(20):
        path = tmp_path / f"f{i}.txt"
        path.write_text(f"file {i} has five words")
        files.append(str(path))
    runs: dict[str, int] = {}

    engine_a, _, _, word_count_a = _session(cache, runs)
    results = engine_a.compute_many([(word_count_a, (p,)) for p in files], workers=8)
    assert results == [5] * 20
    assert sum(runs.values()) == 40
    engine_a.shutdown()

    runs.clear()
    engine_b, _, _, word_count_b = _session(cache, runs)
    results = engine_b.compute_many([(word_count_b, (p,)) for p in files], workers=8)
    assert results == [5] * 20
    assert runs == {}
    engine_b.shutdown()


def test_pinned_snapshot_isolation_holds_with_disk_cache(tmp_path: Path) -> None:
    cache = tmp_path / "cache"

    def build() -> tuple[Engine, Any, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def seed() -> int:
            return 0

        @engine.query
        def doubled() -> int:
            return seed() * 2

        return engine, seed, doubled

    engine_a, seed_a, doubled_a = build()
    seed_a.set(5)
    assert doubled_a() == 10
    engine_a.shutdown()

    engine_b, seed_b, doubled_b = build()
    pinned = engine_b.snapshot()
    seed_b.set(5)
    # The pinned snapshot predates the set(), so it must see the default seed
    # regardless of what the disk cache holds for the post-set value.
    assert doubled_b(snapshot=pinned) == 0
    assert doubled_b() == 10
    engine_b.shutdown()


def test_disk_cache_prune_vacuum(
    tmp_path: Path, engine_backend: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    # Force even small values into the blob store so blob pruning is exercised.
    monkeypatch.setattr(disk_cache_mod, "INLINE_VALUE_MAX_BYTES", -1)
    cache = tmp_path / "cache"

    def build() -> tuple[Engine, Any, Any, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def val_a() -> int:
            return 1

        @engine.input
        def val_b() -> int:
            return 2

        @engine.query
        def query_a() -> int:
            return val_a() + 10

        @engine.query
        def query_b() -> int:
            return val_b() + 20

        return engine, val_a, query_a, query_b

    engine, val_a, query_a, query_b = build()
    assert query_a() == 11
    assert query_b() == 22
    engine.flush_disk()

    # Verify both are in the disk cache
    disk = engine._disk
    assert disk is not None

    import mdbx

    def count_meta_entries() -> int:
        with disk._begin() as txn:
            with mdbx.Cursor(disk._meta, txn) as curs:
                return len(list(curs.iter()))

    def count_blob_entries() -> int:
        with disk._begin() as txn:
            with mdbx.Cursor(disk._blobs, txn) as curs:
                return len(list(curs.iter()))

    meta_count = count_meta_entries()
    blob_count = count_blob_entries()
    assert meta_count == 2
    assert blob_count == 2

    # Prune keeping only query_a
    # This should drop query_b from memory and disk cache
    engine.prune([("query", query_a.id, ())], vacuum_disk=True)

    meta_count_after = count_meta_entries()
    blob_count_after = count_blob_entries()

    assert meta_count_after == 1
    assert blob_count_after == 1

    engine.shutdown()

    # Verify we can still hydrate query_a
    engine_2, val_a_2, query_a_2, query_b_2 = build()
    assert query_a_2() == 11
    engine_2.shutdown()


def test_disk_cache_prune_vacuum_empty(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    engine = Engine(cache_dir=cache)

    # Prune empty cache
    engine.prune([], vacuum_disk=True)
    engine.shutdown()


def test_disk_cache_prune_vacuum_no_disk() -> None:
    engine = Engine()

    # Should safely return
    engine.prune([], vacuum_disk=True)
    engine.shutdown()


def test_disk_cache_prune_vacuum_edge_cases(
    tmp_path: Path, engine_backend: str
) -> None:
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    cache = tmp_path / "cache"
    engine = Engine(cache_dir=cache)
    disk = engine._disk
    assert disk is not None

    @engine.query
    def uncacheable_args(arg: Any) -> int:
        return 1

    @engine.query
    def normal_query() -> int:
        return 2

    # We manually populate the disk cache with a corrupted/fake record
    # to cover the `if record is None:` and missing value_hash branches.
    import cascade._canonical as canonical
    from cascade._disk_cache import entry_key

    fake_fid = "fake:query"
    args_blob = canonical.encode(())
    ekey = entry_key("query", fake_fid, args_blob)

    # Store a bad record using raw mdbx put
    with disk._begin(write=True) as txn:
        # A record with no value_hash and a non-query dep
        bad_record = canonical.encode(
            {
                "kind": "query",
                "id": fake_fid,
                # no value_hash
                "deps": [
                    ["input", "some_input", args_blob, "fingerprint"],
                ],
                "effects": {},
            }
        )
        disk._meta.put(txn, ekey, bad_record)

    # Now attempt to prune with the fake query as root
    # It will read the bad record, skip value_hash, and skip the input dep
    engine.prune(
        [("query", fake_fid, ()), ("query", uncacheable_args.id, (lambda: None,))],
        vacuum_disk=True,
    )

    # Also verify that a completely missing key handled gracefully
    engine.prune([("query", "missing:fid", ())], vacuum_disk=True)

    engine.shutdown()


def test_dynamic_graph_topology_cross_session(tmp_path: Path) -> None:
    data = tmp_path / "cond.txt"
    data.write_text("A")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build() -> tuple[Engine, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def condition() -> str:
            return data.read_text().strip()

        @engine.query
        def branch_a() -> str:
            runs["branch_a"] = runs.get("branch_a", 0) + 1
            return "A_out"

        @engine.query
        def branch_b() -> str:
            runs["branch_b"] = runs.get("branch_b", 0) + 1
            return "B_out"

        @engine.query
        def root() -> str:
            runs["root"] = runs.get("root", 0) + 1
            if condition() == "A":
                return branch_a()
            else:
                return branch_b()

        return engine, root

    # Session 1: cond is A
    engine_1, root_1 = build()
    assert root_1() == "A_out"
    assert runs == {"root": 1, "branch_a": 1}
    engine_1.shutdown()

    # Session 2: cond is still A, should hit
    runs.clear()
    engine_2, root_2 = build()
    assert root_2() == "A_out"
    assert runs == {}
    engine_2.shutdown()

    # Session 3: cond is B, must recompute root and branch_b
    data.write_text("B")
    runs.clear()
    engine_3, root_3 = build()
    assert root_3() == "B_out"
    assert runs == {"root": 1, "branch_b": 1}
    engine_3.shutdown()

    # Session 4: cond is B, should hit
    runs.clear()
    engine_4, root_4 = build()
    assert root_4() == "B_out"
    assert runs == {}
    engine_4.shutdown()

    # Session 5: cond is A again. root's fingerprint was overwritten by Session 3 (which depended on B),
    # so root must recompute. But branch_a will hit the cache from Session 1!
    data.write_text("A")
    runs.clear()
    engine_5, root_5 = build()
    assert root_5() == "A_out"
    assert runs == {"root": 1}
    engine_5.shutdown()


def test_errors_are_cached_across_sessions(tmp_path: Path) -> None:
    data = tmp_path / "state.txt"
    data.write_text("fail")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build() -> tuple[Engine, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def state() -> str:
            return data.read_text().strip()

        @engine.query
        def process() -> str:
            runs["process"] = runs.get("process", 0) + 1
            val = state()
            if val == "fail":
                raise ValueError("Oops")
            return "Success"

        return engine, process

    # Session 1: fails
    engine_1, process_1 = build()
    with pytest.raises(ValueError, match="Oops"):
        process_1()
    assert runs == {"process": 1}
    engine_1.shutdown()

    # Session 2: still failing, hydrated from disk
    runs.clear()
    engine_2, process_2 = build()
    with pytest.raises(ValueError, match="Oops"):
        process_2()
    assert runs == {}
    engine_2.shutdown()

    # Session 3: state fixed, runs and caches
    data.write_text("ok")
    runs.clear()
    engine_3, process_3 = build()
    assert process_3() == "Success"
    assert runs == {"process": 1}
    engine_3.shutdown()

    # Session 4: state still ok, hits cache
    runs.clear()
    engine_4, process_4 = build()
    assert process_4() == "Success"
    assert runs == {}
    engine_4.shutdown()


def test_deep_dependency_chain_cross_session(tmp_path: Path) -> None:
    data = tmp_path / "val.txt"
    data.write_text("0")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build() -> tuple[Engine, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def base() -> int:
            return int(data.read_text().strip())

        @engine.query
        def chain(idx: int) -> int:
            runs[f"q_{idx}"] = runs.get(f"q_{idx}", 0) + 1
            if idx == 0:
                return base() + 1
            return chain(idx - 1) + 1

        return engine, chain

    # Session 1: compute the chain
    engine_1, chain_1 = build()
    assert chain_1(49) == 50
    assert len(runs) == 50
    engine_1.shutdown()

    # Session 2: hit the chain
    runs.clear()
    engine_2, chain_2 = build()
    assert chain_2(49) == 50
    assert len(runs) == 0
    engine_2.shutdown()

    # Session 3: update base, recomputes all
    data.write_text("10")
    runs.clear()
    engine_3, chain_3 = build()
    assert chain_3(49) == 60
    assert len(runs) == 50
    engine_3.shutdown()


def test_collection_snapshot_does_not_scan_entire_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, engine_backend: str
) -> None:
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    cache = tmp_path / "cache"
    disk = disk_cache_mod.DiskCache(cache, map_size=1 << 24)
    name = "test_col"

    diffs = [(i, {"diff": i}) for i in range(1, 11)]
    disk.collection_append_many(name, diffs)

    iterations = 0
    import mdbx

    original_iter = mdbx.Cursor.iter

    def mocked_iter(self, start_key=None):
        nonlocal iterations
        for key, value in original_iter(self, start_key=start_key):
            iterations += 1
            yield key, value

    monkeypatch.setattr(mdbx.Cursor, "iter", mocked_iter)

    disk.collection_snapshot(name, {"snap": True}, upto_rev=5)

    # Revisions 1 through 5, plus revision 6 which breaks the loop
    assert iterations == 6
    disk.close()


def test_disk_cache_collections_basic(tmp_path: Path, engine_backend: str) -> None:
    cache = tmp_path / "cache"
    disk = disk_cache_mod.DiskCache(
        cache, map_size=1 << 24, cache_backend=engine_backend
    )

    # Empty
    snap, tail = disk.collection_load("my_col")
    assert snap is None
    assert tail == []

    # Append
    disk.collection_append_many("my_col", [(1, {"diff": 1}), (2, {"diff": 2})])
    snap, tail = disk.collection_load("my_col")
    assert snap is None
    assert tail == [(1, {"diff": 1}), (2, {"diff": 2})]

    # Snapshot
    disk.collection_snapshot("my_col", {"snap": True}, upto_rev=1)

    # Load after snapshot
    snap, tail = disk.collection_load("my_col")
    assert snap == {"snap": True}
    assert tail == [(2, {"diff": 2})]

    disk.close()


def test_format_bump_sqlite(tmp_path: Path) -> None:
    data = tmp_path / "a.txt"
    data.write_text("one two")
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    from cascade import Engine

    def session() -> tuple[Engine, Any]:
        # Every session registers the same query, so only the format stamp
        # decides whether the stored result is reused.
        engine = Engine(cache_dir=cache, cache_backend="sqlite")

        @engine.query(name="word_count")
        def word_count(p: str) -> int:
            runs["word_count"] = runs.get("word_count", 0) + 1
            return len(Path(p).read_text().split())

        return engine, word_count

    engine_a, word_count = session()
    assert word_count(str(data)) == 2
    assert runs == {"word_count": 1}
    engine_a.shutdown()

    # Same format: the stored result is served and the body does not run.
    runs.clear()
    engine_same, word_count_same = session()
    assert word_count_same(str(data)) == 2
    assert runs == {}
    engine_same.shutdown()

    # Manually bump sqlite format
    import sqlite3
    import cascade._disk_cache as disk_cache_mod

    conn = sqlite3.connect(cache / "cache.db")
    conn.execute(
        "update sys set v = ? where k = ?",
        ((999).to_bytes(4, "big"), disk_cache_mod._FORMAT_KEY),
    )
    conn.commit()
    conn.close()

    runs.clear()
    engine_b, word_count_b = session()
    assert word_count_b(str(data)) == 2
    assert runs == {"word_count": 1}

    # Check .path for coverage
    assert engine_b._disk.path == str(cache / "cache.db")
    engine_b.shutdown()


# --- what a loaded record becomes, and records that are not well formed ---
#
# Sync and async queries are loaded by separate code, so each test runs with
# both.


def _call(flavor: str, handle: Any) -> Any:
    """Call a query: directly, or awaited on an event loop.

    Called from plain code an async query takes the engine's sync path, so
    the async one is only reached from a running loop.
    """
    if flavor == "sync":
        return handle()

    async def main() -> Any:
        return await handle()

    return asyncio.run(main())


@pytest.mark.parametrize("flavor", ["sync", "async"])
def test_loaded_result_is_verified_like_a_computed_one(
    tmp_path: Path, flavor: str
) -> None:
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build() -> tuple[Engine, Any, Any]:
        engine = Engine(cache_dir=cache)

        @engine.input
        def number() -> int:
            return 12

        @engine.input
        def label() -> str:
            return "n"

        if flavor == "sync":

            @engine.query
            def tens() -> int:
                _count_run(runs, "tens")
                return number() // 10

            @engine.query
            def report() -> str:
                _count_run(runs, "report")
                return f"{label()}={tens()}"

        else:

            @engine.query
            async def tens() -> int:
                _count_run(runs, "tens")
                return number() // 10

            @engine.query
            async def report() -> str:
                _count_run(runs, "report")
                return f"{label()}={await tens()}"

        return engine, number, report

    engine_a, _, report_a = build()
    assert _call(flavor, report_a) == "n=1"
    engine_a.shutdown()

    runs.clear()
    engine_b, number_b, report_b = build()
    assert _call(flavor, report_b) == "n=1"
    assert runs == {}
    # `tens` runs again and gives the same value. `report` was only loaded,
    # so it is checked against the dependencies noted while loading it: an
    # input it read and a query it called, both unchanged. It must not run.
    number_b.set(15)
    assert _call(flavor, report_b) == "n=1"
    assert runs == {"tens": 1}
    engine_b.shutdown()


@pytest.mark.parametrize("flavor", ["sync", "async"])
def test_dependent_notices_a_result_loaded_again_with_another_value(
    tmp_path: Path, flavor: str
) -> None:
    """A result gets a new change stamp every time it is loaded.

    ``report`` is loaded and keeps the stamp ``doubled`` got when it was
    loaded. ``doubled`` then leaves memory, another engine on the same
    directory stores a new value for it, and it is loaded again. With the
    same stamp as before, ``report`` would be taken as still up to date.
    """
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}

    def build(**options: Any) -> tuple[Engine, Any, Any, Any]:
        engine = Engine(cache_dir=cache, **options)

        @engine.input
        def number() -> int:
            return 1

        if flavor == "sync":

            @engine.query
            def doubled() -> int:
                _count_run(runs, "doubled")
                return number() * 2

            @engine.query
            def report() -> str:
                _count_run(runs, "report")
                return f"doubled={doubled()}"

        else:

            @engine.query
            async def doubled() -> int:
                _count_run(runs, "doubled")
                return number() * 2

            @engine.query
            async def report() -> str:
                _count_run(runs, "report")
                return f"doubled={await doubled()}"

        return engine, number, doubled, report

    engine_a, _, _, report_a = build()
    assert _call(flavor, report_a) == "doubled=2"
    engine_a.shutdown()

    # Room for one result: `doubled` is loaded, then dropped when `report` is.
    runs.clear()
    engine_b, number_b, _, report_b = build(max_entries=1)
    assert _call(flavor, report_b) == "doubled=2"
    assert runs == {}

    engine_c, number_c, doubled_c, _ = build()
    number_c.set(5)
    assert _call(flavor, doubled_c) == 10
    engine_c.shutdown()

    runs.clear()
    number_b.set(5)
    assert _call(flavor, report_b) == "doubled=10"
    assert runs == {"report": 1}
    engine_b.shutdown()


def _rewrite_record(
    engine: Engine, handle: Any, change: Callable[[dict[str, Any]], None]
) -> None:
    """Apply ``change`` to the record stored for ``handle()`` and write it back."""
    evaluator = engine._internals._evaluator  # noqa: SLF001
    entry_key = evaluator._key_blobs_for(("query", handle.id, ()))[1]  # noqa: SLF001
    disk = engine._disk  # noqa: SLF001
    assert disk is not None
    record = disk.load_entry(entry_key)
    assert record is not None
    change(record)
    disk.store_entry_many(
        [(entry_key, canonical.encode(record), record["value_hash"], None)]
    )


def _doubled_session(
    cache: Path, runs: dict[str, int], flavor: str
) -> tuple[Engine, Any]:
    engine = Engine(cache_dir=cache)

    @engine.input
    def number() -> int:
        return 2

    if flavor == "sync":

        @engine.query
        def doubled() -> int:
            _count_run(runs, "doubled")
            return number() * 2

    else:

        @engine.query
        async def doubled() -> int:
            _count_run(runs, "doubled")
            return number() * 2

    return engine, doubled


# A dependency row is [kind, name, encoded arguments, fingerprint]. Neither of
# these can be compared with anything, so the record cannot be trusted.


def _drop_a_field_of_the_row(record: dict[str, Any]) -> None:
    record["deps"][0] = record["deps"][0][:3]


def _make_the_name_a_list(record: dict[str, Any]) -> None:
    record["deps"][0][1] = [record["deps"][0][1]]


@pytest.mark.parametrize(
    "damage",
    [_drop_a_field_of_the_row, _make_the_name_a_list],
    ids=["row-too-short", "name-not-a-string"],
)
@pytest.mark.parametrize("flavor", ["sync", "async"])
def test_malformed_dependency_row_falls_back_to_recompute(
    tmp_path: Path, flavor: str, damage: Callable[[dict[str, Any]], None]
) -> None:
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}
    engine_a, doubled_a = _doubled_session(cache, runs, flavor)
    assert _call(flavor, doubled_a) == 4
    engine_a.shutdown()

    runs.clear()
    engine_b, doubled_b = _doubled_session(cache, runs, flavor)
    _rewrite_record(engine_b, doubled_b, damage)
    # Not an error for the caller: the record is passed over.
    assert _call(flavor, doubled_b) == 4
    assert runs == {"doubled": 1}
    engine_b.shutdown()


@pytest.mark.parametrize("flavor", ["sync", "async"])
def test_record_without_an_error_flag_is_loaded_as_a_value(
    tmp_path: Path, flavor: str
) -> None:
    """A stored record is an error only if it says so.

    The engine writes ``is_error`` into every record, so one without it has
    to be made by hand. It loads as the value it holds and is not raised.
    """
    cache = tmp_path / "cache"
    runs: dict[str, int] = {}
    engine_a, doubled_a = _doubled_session(cache, runs, flavor)
    assert _call(flavor, doubled_a) == 4
    engine_a.shutdown()

    def drop_the_flag(record: dict[str, Any]) -> None:
        del record["is_error"]

    runs.clear()
    engine_b, doubled_b = _doubled_session(cache, runs, flavor)
    _rewrite_record(engine_b, doubled_b, drop_the_flag)
    assert _call(flavor, doubled_b) == 4
    assert runs == {}
    engine_b.shutdown()


# --- the newest revision of a collection on disk ---


def test_collection_head_is_the_newest_revision_on_disk(tmp_path: Path) -> None:
    """What an engine compares its own copy with before it changes a collection."""
    disk = disk_cache_mod.DiskCache(tmp_path / "cache", map_size=1 << 24)
    try:
        # Never stored: nothing an engine's copy could be behind.
        assert disk.collection_head("xs") == 0
        # A log and no snapshot, as written by another engine's appends.
        disk.collection_append_many("xs", [(1, {"diff": 1}), (2, {"diff": 2})])
        assert disk.collection_head("xs") == 2
        # Another collection's log does not count.
        assert disk.collection_head("other") == 0
        # Compaction folds the log into the snapshot; the revision stays.
        disk.collection_snapshot("xs", {"base_rev": 2}, upto_rev=2)
        assert disk.collection_load("xs") == ({"base_rev": 2}, [])
        assert disk.collection_head("xs") == 2
        disk.collection_append_many("xs", [(3, {"diff": 3})])
        assert disk.collection_head("xs") == 3
    finally:
        disk.close()


# --- a directory MDBX cannot open ---


def test_directory_whose_data_file_is_not_mdbx_is_refused_and_left_alone(
    tmp_path: Path, engine_backend: str
) -> None:
    if engine_backend != "mdbx":
        pytest.skip("mdbx internal test")
    cache = tmp_path / "cache"
    cache.mkdir()
    # Larger than the pages MDBX reads to find its header.
    not_mdbx = b"not an mdbx data file\n" * 50_000
    (cache / "mdbx.dat").write_bytes(not_mdbx)

    with pytest.raises(PersistentCacheError) as info:
        Engine(cache_dir=cache)
    message = str(info.value)
    assert "failed to open persistent cache" in message
    assert repr(str(cache)) in message
    assert (cache / "mdbx.dat").read_bytes() == not_mdbx

    # The failed open holds on to nothing: once the file is out of the way
    # the same directory opens as a new cache.
    (cache / "mdbx.dat").unlink()
    (cache / "mdbx.lck").unlink(missing_ok=True)
    engine = Engine(cache_dir=cache)

    @engine.query
    def answer() -> int:
        return 42

    assert answer() == 42
    engine.shutdown()
