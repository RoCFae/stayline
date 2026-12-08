"""Matching errors against a user-supplied filter (types or a predicate)."""

from collections.abc import Callable
from typing import TypeAlias

__all__ = ["ErrorMatcher", "matches"]

ErrorMatcher: TypeAlias = (
    type[BaseException] | tuple[type[BaseException], ...] | Callable[[BaseException], bool]
)
"""An exception type, a tuple of them, or a predicate that decides whether an error matches."""


def matches(error: BaseException, matcher: ErrorMatcher) -> bool:
    """Return whether ``error`` matches ``matcher``."""
    if isinstance(matcher, type | tuple):
        return isinstance(error, matcher)
    return matcher(error)
