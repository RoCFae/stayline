"""Backoff strategies and jitter for spacing out retries.

A strategy produces a fresh, infinite iterator of delays for each retry sequence via
:meth:`Backoff.delays`: the first value is the wait before the first retry, the second before
the second retry, and so on. Per-sequence state (needed by decorrelated jitter) lives in that
iterator, so one strategy instance can safely serve many concurrent calls.

Jitter spreads retries from many clients apart in time so they do not hit a recovering
dependency in synchronized waves (a retry storm). See "Exponential Backoff And Jitter" on the
AWS Architecture Blog for the formulas used here.

Every strategy takes an optional ``rng`` so simulator runs and tests are seeded and repeatable.
"""

import math
import random
from collections.abc import Iterator
from typing import Literal, Protocol, TypeAlias, get_args

__all__ = ["Backoff", "Constant", "Exponential", "Jitter"]

Jitter: TypeAlias = Literal["none", "full", "equal", "decorrelated"]
"""How randomness is applied to a delay.

- ``"none"``: the exact delay.
- ``"full"``: uniform between 0 and the delay.
- ``"equal"``: half the delay plus uniform between 0 and the other half.
- ``"decorrelated"``: uniform between ``base`` and three times the previous delay, capped. It
  depends on the previous delay, so it keeps state per retry sequence.
"""

_JITTERS: frozenset[str] = frozenset(get_args(Jitter))


class Backoff(Protocol):
    """A source of retry delays."""

    def delays(self) -> Iterator[float]:
        """Return a new infinite iterator of delays, in seconds, for one retry sequence."""
        ...


class Exponential:
    """Exponentially growing delays, capped, with optional jitter.

    Without jitter the n-th delay (0-based) is ``min(cap, base * multiplier**n)``.

    Example:
        >>> backoff = Exponential(base=0.5, cap=4.0, jitter="none")
        >>> delays = backoff.delays()
        >>> [next(delays) for _ in range(5)]
        [0.5, 1.0, 2.0, 4.0, 4.0]

    Args:
        base: The first delay in seconds. Must be positive.
        multiplier: Growth factor per retry. Must be at least 1. Decorrelated jitter does not
            use it: it grows by a random factor of up to 3, as in the published algorithm.
        cap: The largest delay ever returned. Must be at least ``base``.
        jitter: How randomness is applied. See :data:`Jitter`.
        rng: Random source. Pass a seeded ``random.Random`` for repeatable runs.

    Raises:
        ValueError: If a parameter is out of range.
    """

    def __init__(
        self,
        base: float = 0.2,
        *,
        multiplier: float = 2.0,
        cap: float = 30.0,
        jitter: Jitter = "full",
        rng: random.Random | None = None,
    ) -> None:
        if not (math.isfinite(base) and base > 0):
            raise ValueError(f"base must be a positive finite number, got {base!r}")
        if not (math.isfinite(multiplier) and multiplier >= 1):
            raise ValueError(f"multiplier must be at least 1, got {multiplier!r}")
        if math.isnan(cap) or cap < base:
            raise ValueError(f"cap must be at least base ({base!r}), got {cap!r}")
        _check_jitter(jitter, _JITTERS)
        self.base = base
        self.multiplier = multiplier
        self.cap = cap
        self.jitter: Jitter = jitter
        self.rng = rng if rng is not None else random.Random()

    def __repr__(self) -> str:
        return (
            f"Exponential(base={self.base!r}, multiplier={self.multiplier!r}, "
            f"cap={self.cap!r}, jitter={self.jitter!r})"
        )

    def delays(self) -> Iterator[float]:
        """Return a new infinite iterator of delays for one retry sequence."""
        if self.jitter == "decorrelated":
            return self._decorrelated()
        return self._exponential()

    def _exponential(self) -> Iterator[float]:
        ceiling = self.base
        while True:
            yield _apply(self.jitter, ceiling, self.rng)
            # Multiply only until the cap is reached, so the value can never overflow.
            ceiling = min(self.cap, ceiling * self.multiplier)

    def _decorrelated(self) -> Iterator[float]:
        previous = self.base
        while True:
            previous = min(self.cap, self.rng.uniform(self.base, previous * 3))
            yield previous


class Constant:
    """The same delay before every retry, with optional jitter.

    Example:
        >>> delays = Constant(1.5).delays()
        >>> [next(delays) for _ in range(3)]
        [1.5, 1.5, 1.5]

    Args:
        delay: The delay in seconds. Zero is allowed.
        jitter: ``"none"``, ``"full"`` or ``"equal"``. Decorrelated jitter grows the delay, so
            it does not apply to a constant backoff.
        rng: Random source. Pass a seeded ``random.Random`` for repeatable runs.

    Raises:
        ValueError: If ``delay`` is negative or not finite, or ``jitter`` is not allowed.
    """

    def __init__(
        self,
        delay: float,
        *,
        jitter: Literal["none", "full", "equal"] = "none",
        rng: random.Random | None = None,
    ) -> None:
        if not (math.isfinite(delay) and delay >= 0):
            raise ValueError(f"delay must be a non-negative finite number, got {delay!r}")
        _check_jitter(jitter, _JITTERS - {"decorrelated"})
        self.delay = delay
        self.jitter: Literal["none", "full", "equal"] = jitter
        self.rng = rng if rng is not None else random.Random()

    def __repr__(self) -> str:
        return f"Constant(delay={self.delay!r}, jitter={self.jitter!r})"

    def delays(self) -> Iterator[float]:
        """Return a new infinite iterator of delays for one retry sequence."""
        while True:
            yield _apply(self.jitter, self.delay, self.rng)


def _apply(jitter: Jitter, delay: float, rng: random.Random) -> float:
    if jitter == "full":
        return rng.uniform(0.0, delay)
    if jitter == "equal":
        half = delay / 2
        return half + rng.uniform(0.0, half)
    return delay


def _check_jitter(jitter: str, allowed: frozenset[str]) -> None:
    if jitter not in allowed:
        options = ", ".join(sorted(allowed))
        raise ValueError(f"jitter must be one of {options}; got {jitter!r}")
