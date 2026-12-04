"""Hypothesis properties of the two value codecs (G18, G19).

The msgpack codec (``_canonical``, used with ``cache_dir``) must decode every
supported value to one no query could tell from the original. Both it and
the JSON digest (``_serde``, used without ``cache_dir``) must give two
values the same bytes only if no query could tell them apart.
"""

from __future__ import annotations

import collections
import datetime
import decimal
import fractions
import pathlib
import uuid
from typing import Any

from hypothesis import given, settings
from hypothesis import strategies as st

from cascade import _canonical as canonical
from cascade._serde import stable_value_digest

from .value_helpers import Box, Color, Level, Mode, Pair, Perm, Point, same_value

_offsets = st.integers(min_value=-23 * 60, max_value=23 * 60).map(
    lambda m: datetime.timezone(datetime.timedelta(minutes=m))
)
_tz = st.one_of(st.none(), _offsets)

hashable_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(),
    st.integers(min_value=-(2**70), max_value=2**70),
    st.floats(allow_nan=True, allow_infinity=True),
    st.text(max_size=6),
    st.binary(max_size=6),
    st.complex_numbers(allow_nan=False, allow_infinity=True),
    # A signaling NaN cannot be hashed; it is a value, not a key.
    st.decimals(allow_nan=True, allow_infinity=True).filter(lambda d: not d.is_snan()),
    st.fractions(),
    st.uuids(),
    st.sampled_from(
        [
            Color.RED,
            Color.GREEN,
            Color.BLUE,
            Level.LOW,
            Level.HIGH,
            Perm.R,
            Perm.R | Perm.W,
            Perm.R | Perm.W | Perm.X,
            Perm(0),
            Mode.FAST,
        ]
    ),
    st.text(max_size=6).map(pathlib.PurePosixPath),
    st.text(alphabet="abcXYZ/\\:.", max_size=6).map(pathlib.PureWindowsPath),
    st.text(alphabet="abc/.", max_size=6).map(pathlib.Path),
    st.datetimes(timezones=_tz),
    st.dates(),
    st.times(timezones=_tz),
    st.timedeltas(),
    st.builds(
        range, st.integers(-5, 5), st.integers(-5, 5), st.sampled_from([1, 2, -1])
    ),
)

scalars = st.one_of(
    hashable_scalars,
    st.binary(max_size=6).map(bytearray),
    st.just(decimal.Decimal("sNaN")),
    st.just(decimal.Decimal("-sNaN1")),
)


def _containers(children: st.SearchStrategy[Any]) -> st.SearchStrategy[Any]:
    keys = st.one_of(hashable_scalars, st.tuples(hashable_scalars, hashable_scalars))
    return st.one_of(
        st.lists(children, max_size=4),
        st.lists(children, max_size=4).map(tuple),
        st.dictionaries(keys, children, max_size=4),
        st.dictionaries(st.text(max_size=3), children, max_size=4),
        st.frozensets(hashable_scalars, max_size=4),
        st.sets(hashable_scalars, max_size=4),
        st.builds(
            collections.deque,
            st.lists(children, max_size=4),
            st.one_of(st.none(), st.integers(4, 6)),
        ),
        st.builds(Pair, children, children),
        st.builds(Box, st.text(max_size=3), children),
        st.builds(Point, children, children),
        st.builds(ValueError, children),
    )


values = st.recursive(scalars, _containers, max_leaves=12)


@settings(max_examples=300, deadline=None)
@given(values)
def test_every_supported_value_decodes_to_the_same_value(value: Any) -> None:
    decoded = canonical.decode(canonical.encode(value))
    assert same_value(decoded, value), (value, decoded)
    # Decoding is stable: the decoded value encodes to the same bytes.
    assert canonical.encode(decoded) == canonical.encode(value)


@settings(max_examples=300, deadline=None)
@given(values, values)
def test_equal_encodings_mean_values_no_query_can_tell_apart(a: Any, b: Any) -> None:
    if canonical.encode(a) == canonical.encode(b):
        assert same_value(a, b), (a, b)
    if stable_value_digest(a) == stable_value_digest(b):
        assert same_value(a, b), (a, b)


@settings(max_examples=200, deadline=None)
@given(values)
def test_a_value_and_its_decoded_copy_have_one_digest(value: Any) -> None:
    decoded = canonical.decode(canonical.encode(value))
    assert canonical.value_digest(decoded) == canonical.value_digest(value)
    assert stable_value_digest(decoded) == stable_value_digest(value)


@settings(max_examples=200, deadline=None)
@given(st.lists(hashable_scalars, max_size=6), st.randoms())
def test_set_encoding_ignores_insertion_order(items: list[Any], rnd: Any) -> None:
    a = frozenset(items)
    shuffled = list(a)
    rnd.shuffle(shuffled)
    b = frozenset(shuffled)
    assert canonical.encode(a) == canonical.encode(b)
    assert stable_value_digest(a) == stable_value_digest(b)


# Look-alikes: equal under ``==`` (or nearly), but a query can tell them apart.
LOOK_ALIKES = [
    (decimal.Decimal("1.0"), decimal.Decimal("1.00")),
    (decimal.Decimal("0"), decimal.Decimal("-0")),
    (decimal.Decimal(1), 1),
    (fractions.Fraction(1, 2), 0.5),
    (complex(1, 0), 1.0),
    (complex(0.0, 0.0), complex(0.0, -0.0)),
    (Level.LOW, 1),
    (Mode.FAST, "fast"),
    (Perm.R | Perm.W, Perm(6)),  # one member: no difference expected
    (pathlib.PurePosixPath("a"), pathlib.PureWindowsPath("a")),
    (pathlib.PureWindowsPath("A"), pathlib.PureWindowsPath("a")),
    (bytearray(b"ab"), b"ab"),
    (collections.deque([1, 2]), [1, 2]),
    (collections.deque([1, 2], 3), collections.deque([1, 2])),
    (range(0, 3), (0, 1, 2)),
    (range(0), range(1, 1)),
    (uuid.UUID(int=1), uuid.UUID(int=1).bytes),
    (Point(1, 2), (1, 2)),
    (Point(1, 2.0), Point(1, 2)),
]


def test_look_alikes_get_different_encodings_and_digests() -> None:
    for a, b in LOOK_ALIKES:
        if same_value(a, b):
            assert canonical.encode(a) == canonical.encode(b), (a, b)
            continue
        assert canonical.encode(a) != canonical.encode(b), (a, b)
        assert stable_value_digest(a) != stable_value_digest(b), (a, b)


def test_codecs_are_deterministic_across_pythonhashseed() -> None:
    """Both _canonical and _serde produce identical digests across PYTHONHASHSEED."""
    import json
    import os
    import subprocess
    import sys

    import cascade

    script = (
        "import datetime, decimal, fractions, json, pathlib, uuid\n"
        "from cascade import _canonical as canonical\n"
        "from cascade._serde import stable_value_digest\n"
        "samples = [\n"
        "    {'b': 1, 'a': 2, 'c': frozenset({'alpha', 'beta', 'gamma', 1, 2.5, (3, 'x')})},\n"
        "    {'s': {'red', 'green', 'blue'}, 'd': decimal.Decimal('1.230')},\n"
        "    [fractions.Fraction(3, 7), complex(1.5, -0.0), float('nan'), uuid.UUID(int=42)],\n"
        "    [pathlib.PurePosixPath('a/b'), datetime.datetime(2026, 1, 2, 3, 4, tzinfo=datetime.timezone.utc)],\n"
        "]\n"
        "out = [\n"
        "    [canonical.encode(v).hex(), canonical.value_digest(v), stable_value_digest(v)]\n"
        "    for v in samples\n"
        "]\n"
        "print(json.dumps(out))\n"
    )
    src = str(pathlib.Path(cascade.__file__).resolve().parent.parent)
    results = []
    for seed in ("1", "42", "987654321"):
        env = dict(os.environ)
        env["PYTHONHASHSEED"] = seed
        env["PYTHONPATH"] = os.pathsep.join(
            p for p in (src, env.get("PYTHONPATH", "")) if p
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        results.append(json.loads(proc.stdout))
    assert results[0] == results[1] == results[2]
