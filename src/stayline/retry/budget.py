"""A retry budget: a token bucket that caps retries to a fraction of normal traffic.

Retries multiply load. When a dependency struggles, every client retrying several times turns a
brownout into an outage (a retry storm). A budget bounds the extra load: each request earns
``ratio`` tokens, each retry costs one, and a small reserve of ``min_retries_per_second`` lets
low-traffic callers still retry. Tokens earned and spent both expire after ``window`` seconds,
so the budget tracks recent traffic. This follows the token retry budget described for
Finagle.
"""

import math

__all__ = ["RetryBudget"]

# Absorbs float rounding so that, for example, ten deposits of 0.1 buy exactly one retry.
_EPSILON = 1e-9


class RetryBudget:
    """Allow retries up to ``ratio`` of recent requests, plus a small per-second reserve.

    A ``Retry`` deposits once per call (its first attempt) and withdraws once per retry. One
    budget can be shared by several ``Retry`` instances to cap their combined retries. It is
    designed for use from a single event loop, not from several threads.

    The window is tracked in ``slices`` time slices, so earned and spent tokens expire within
    ``window / slices`` seconds of the exact window length.

    Example:
        >>> budget = RetryBudget(ratio=0.1, min_retries_per_second=0.0)
        >>> for _ in range(10):
        ...     budget.deposit(now=0.0)
        >>> budget.try_withdraw(now=0.0), budget.try_withdraw(now=0.0)
        (True, False)

    Args:
        ratio: Tokens earned per request; 0.1 allows retries for 10% of requests.
        min_retries_per_second: Reserve rate, so ``min_retries_per_second * window`` retries
            are always available within one window, even with no traffic.
        window: Seconds after which earned and spent tokens expire.
        slices: Number of time slices the window is split into.

    Raises:
        ValueError: If a parameter is out of range.
    """

    def __init__(
        self,
        ratio: float = 0.1,
        *,
        min_retries_per_second: float = 1.0,
        window: float = 10.0,
        slices: int = 10,
    ) -> None:
        if not (math.isfinite(ratio) and ratio >= 0):
            raise ValueError(f"ratio must be a non-negative finite number, got {ratio!r}")
        if not (math.isfinite(min_retries_per_second) and min_retries_per_second >= 0):
            raise ValueError(
                "min_retries_per_second must be a non-negative finite number, "
                f"got {min_retries_per_second!r}"
            )
        if not (math.isfinite(window) and window > 0):
            raise ValueError(f"window must be a positive finite number, got {window!r}")
        if slices < 1:
            raise ValueError(f"slices must be at least 1, got {slices!r}")
        self.ratio = ratio
        self.min_retries_per_second = min_retries_per_second
        self.window = window
        self._reserve = min_retries_per_second * window
        self._slice_length = window / slices
        self._amounts = [0.0] * slices
        self._slice_ids = [0] * slices

    def __repr__(self) -> str:
        return (
            f"RetryBudget(ratio={self.ratio!r}, "
            f"min_retries_per_second={self.min_retries_per_second!r}, window={self.window!r})"
        )

    def deposit(self, now: float) -> None:
        """Record one request, earning ``ratio`` tokens.

        Args:
            now: The current ``monotonic()`` time of the caller's clock.
        """
        self._add(now, self.ratio)

    def try_withdraw(self, now: float) -> bool:
        """Spend one token for a retry if the budget allows it.

        Args:
            now: The current ``monotonic()`` time of the caller's clock.

        Returns:
            ``True`` if the retry may go ahead, ``False`` if the budget is exhausted.
        """
        if self.balance(now) + _EPSILON < 1.0:
            return False
        self._add(now, -1.0)
        return True

    def balance(self, now: float) -> float:
        """Return the tokens available at ``now``, including the reserve."""
        current = self._slice_id(now)
        recent = sum(
            amount
            for amount, slice_id in zip(self._amounts, self._slice_ids, strict=True)
            if 0 <= current - slice_id < len(self._amounts)
        )
        return max(0.0, recent + self._reserve)

    def _slice_id(self, now: float) -> int:
        return math.floor(now / self._slice_length)

    def _add(self, now: float, amount: float) -> None:
        slice_id = self._slice_id(now)
        position = slice_id % len(self._amounts)
        if self._slice_ids[position] != slice_id:
            # The slot holds an expired slice; start it over for this one.
            self._slice_ids[position] = slice_id
            self._amounts[position] = 0.0
        self._amounts[position] += amount
