"""Observational lifecycle hooks for query execution."""

from __future__ import annotations

import threading
import time
import warnings
from dataclasses import dataclass
from typing import Any, Callable, Literal

HookCallback = Callable[["QueryEvent"], None]
CacheSource = Literal["none", "memory", "disk"]


@dataclass(frozen=True, slots=True)
class QueryEvent:
    """Immutable metadata emitted to observational lifecycle hooks."""

    query_name: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    revision: int
    from_cache: CacheSource = "none"
    duration_ns: int | None = None
    error: BaseException | None = None
    cancelled: bool = False
    iterations: int | None = None


@dataclass(frozen=True, slots=True)
class _HookEntry:
    on_start: HookCallback | None
    on_success: HookCallback | None
    on_failure: HookCallback | None
    on_complete: HookCallback | None
    include_cache_hits: bool
    query_id: str | None = None


class HookHandle:
    """Registration handle returned by :meth:`Engine.hooks`.

    Supports ``with engine.hooks(...):`` for scoped registration as well as
    manual :meth:`remove` for long-lived listeners.
    """

    def __init__(self, registry: HookRegistry, entry: _HookEntry) -> None:
        self._registry = registry
        self._entry = entry
        self._active = True

    def remove(self) -> None:
        """Unregister this hook set. Safe to call more than once."""
        if self._active:
            self._active = False
            self._registry._remove(self._entry)

    def __enter__(self) -> HookHandle:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.remove()


@dataclass(slots=True)
class HookSession:
    """Active hook dispatch state for one query evaluation."""

    entries: list[_HookEntry]
    query_name: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    revision: int
    start_ns: int
    finished: bool = False


def _validate_hook_args(
    on_start: HookCallback | None,
    on_success: HookCallback | None,
    on_failure: HookCallback | None,
    on_complete: HookCallback | None,
    include_cache_hits: bool,
) -> None:
    for name, cb in (
        ("on_start", on_start),
        ("on_success", on_success),
        ("on_failure", on_failure),
        ("on_complete", on_complete),
    ):
        if cb is not None and not callable(cb):
            raise TypeError(f"{name} must be callable or None")
    if not isinstance(include_cache_hits, bool):
        raise TypeError("include_cache_hits must be a bool")


class HookRegistry:
    """Thread-safe registry of engine-wide and per-query lifecycle hooks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: list[_HookEntry] = []
        self._query_entries: dict[str, _HookEntry] = {}
        # Fast-path flags checked without locking on the query hot path.
        self.has_any: bool = False
        self.has_cache_hit_hooks: bool = False

    def _recompute_flags_locked(self) -> None:
        all_entries = self._entries or list(self._query_entries.values())
        self.has_any = bool(all_entries)
        self.has_cache_hit_hooks = any(
            e.include_cache_hits for e in self._entries
        ) or any(e.include_cache_hits for e in self._query_entries.values())

    def add(
        self,
        *,
        on_start: HookCallback | None = None,
        on_success: HookCallback | None = None,
        on_failure: HookCallback | None = None,
        on_complete: HookCallback | None = None,
        include_cache_hits: bool = False,
    ) -> HookHandle:
        _validate_hook_args(
            on_start, on_success, on_failure, on_complete, include_cache_hits
        )
        entry = _HookEntry(
            on_start=on_start,
            on_success=on_success,
            on_failure=on_failure,
            on_complete=on_complete,
            include_cache_hits=include_cache_hits,
            query_id=None,
        )
        with self._lock:
            self._entries.append(entry)
            self._recompute_flags_locked()
        return HookHandle(self, entry)

    def _remove(self, entry: _HookEntry) -> None:
        with self._lock:
            try:
                self._entries.remove(entry)
            except ValueError:  # pragma: no cover - defensive against races
                return
            self._recompute_flags_locked()

    def set_query_hooks(
        self,
        query_id: str,
        *,
        on_start: HookCallback | None = None,
        on_success: HookCallback | None = None,
        on_failure: HookCallback | None = None,
        on_complete: HookCallback | None = None,
        include_cache_hits: bool = False,
    ) -> None:
        _validate_hook_args(
            on_start, on_success, on_failure, on_complete, include_cache_hits
        )
        has_callbacks = any(
            cb is not None for cb in (on_start, on_success, on_failure, on_complete)
        )
        with self._lock:
            if has_callbacks:
                self._query_entries[query_id] = _HookEntry(
                    on_start=on_start,
                    on_success=on_success,
                    on_failure=on_failure,
                    on_complete=on_complete,
                    include_cache_hits=include_cache_hits,
                    query_id=query_id,
                )
            else:
                self._query_entries.pop(query_id, None)
            self._recompute_flags_locked()

    def snapshot_for(self, query_id: str, *, cache_hit: bool) -> list[_HookEntry]:
        if not self.has_any or (cache_hit and not self.has_cache_hit_hooks):
            return []
        with self._lock:
            matched: list[_HookEntry] = []
            for entry in self._entries:
                if not cache_hit or entry.include_cache_hits:
                    matched.append(entry)
            q_entry = self._query_entries.get(query_id)
            if q_entry is not None and (not cache_hit or q_entry.include_cache_hits):
                matched.append(q_entry)
            return matched

    @staticmethod
    def dispatch(
        entries: list[_HookEntry],
        phase: Literal["on_start", "on_success", "on_failure", "on_complete"],
        event: QueryEvent,
    ) -> None:
        for entry in entries:
            cb = getattr(entry, phase)
            if cb is None:
                continue
            try:
                cb(event)
            except Exception as exc:
                warnings.warn(
                    f"Cascade lifecycle hook {phase} raised {type(exc).__name__}: {exc}",
                    RuntimeWarning,
                    stacklevel=3,
                )

    @staticmethod
    def now_ns() -> int:
        return time.perf_counter_ns()
