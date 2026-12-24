"""Matching errors against a user-supplied filter (types or a predicate)."""

from collections.abc import Callable
from typing import TypeAlias

from stayline.core.errors import BreakerOpen, BulkheadFull, DeadlineExceeded, NotAwaitable

__all__ = ["NEVER_RETRY", "ErrorMatcher", "is_retryable", "matches"]

NEVER_RETRY: tuple[type[BaseException], ...] = (
    BreakerOpen,
    BulkheadFull,
    DeadlineExceeded,
    NotAwaitable,
)
"""Errors that are never retried, whatever the filter says: they report the caller's budget, a
programming error or a protective policy's decision, not a transient failure."""

ErrorMatcher: TypeAlias = (
    type[BaseException] | tuple[type[BaseException], ...] | Callable[[BaseException], bool]
)
"""An exception type, a tuple of them, or a predicate that decides whether an error matches."""


def matches(error: BaseException, matcher: ErrorMatcher) -> bool:
    """Return whether ``error`` matches ``matcher``."""
    if isinstance(matcher, type | tuple):
        return isinstance(error, matcher)
    return matcher(error)


def is_retryable(error: BaseException, retry_on: ErrorMatcher) -> bool:
    """Return whether a policy that retries ``retry_on`` should try again after ``error``.

    Shared by ``Retry`` and ``ReconnectPolicy``, which keep different defaults for
    ``retry_on``. Errors in :data:`NEVER_RETRY` and anything that is not an ``Exception`` (such
    as ``CancelledError``) are never retried.
    """
    if not isinstance(error, Exception) or isinstance(error, NEVER_RETRY):
        return False
    return matches(error, retry_on)
