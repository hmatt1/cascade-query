"""
Observational Lifecycle Hooks
=============================

Observational lifecycle hooks for live progress and timing.
"""

from __future__ import annotations

from cascade import Engine, QueryEvent


def main() -> None:
    engine = Engine()

    @engine.input
    def source(name: str) -> str:
        return ""

    @engine.query(name="parse")
    def parse(name: str) -> tuple[str, ...]:
        text = source(name)
        if not text:
            raise ValueError(f"{name}: empty source")
        return tuple(text.split())

    @engine.query(name="word_count")
    def word_count(name: str) -> int:
        return len(parse(name))

    def on_start(event: QueryEvent) -> None:
        print(f"  [start]    {event.query_name}{event.args}")

    def on_complete(event: QueryEvent) -> None:
        ms = (event.duration_ns or 0) / 1e6
        if event.error is not None:
            status = f"error={type(event.error).__name__}"
        else:
            status = f"ok (cache={event.from_cache})"
        print(f"  [complete] {event.query_name}{event.args} -> {status} ({ms:.2f}ms)")

    print("Step 1: Compute queries with scoped engine hooks")
    source.set("intro.txt", value="hello cascade hooks")
    with engine.hooks(on_start=on_start, on_complete=on_complete):
        print("word_count =", word_count("intro.txt"))
        print("Step 2: Memory cache hits are silent by default")
        print("word_count (cached) =", word_count("intro.txt"))

    print("Step 3: Opt into memory cache hits and observe failures")
    with engine.hooks(
        on_start=on_start,
        on_complete=on_complete,
        include_cache_hits=True,
    ):
        print("word_count (cached, observed) =", word_count("intro.txt"))
        try:
            word_count("empty.txt")
        except ValueError as exc:
            print(f"  caught expected error: {exc}")

    print("Example complete.")


if __name__ == "__main__":
    main()
