"""The outside world's record of side effects: what really happened, whatever the code believes."""

from collections import Counter

from sim.recorder import Recorder

__all__ = ["Ledger"]


class Ledger:
    """Count how often each event's side effect happened, such as a card being charged.

    By default nothing here prevents a repeat. With ``unique=True`` the downstream system enforces
    the event's ID as its own idempotency key, as a payment API or a unique constraint in a
    database would: a repeat succeeds without a second effect.

    It counts ``effects``, ``duplicate_effects`` and ``rejected_repeats``.

    Example:
        >>> from stayline.core import FakeClock
        >>> ledger = Ledger(Recorder(FakeClock()))
        >>> for event in ("a", "b", "a"):
        ...     ledger.apply(event)
        >>> ledger.duplicates, ledger.missing(["a", "b", "c"])
        (1, 1)

    Args:
        recorder: Gets the counters.
        unique: Whether the downstream system rejects repeats itself.
    """

    def __init__(self, recorder: Recorder, *, unique: bool = False) -> None:
        self.unique = unique
        self._recorder = recorder
        self._effects: Counter[str] = Counter()

    def apply(self, event_id: str) -> None:
        """Ask for the side effect for ``event_id``."""
        if self.unique and event_id in self._effects:
            self._recorder.count("rejected_repeats")
            return
        self._effects[event_id] += 1
        self._recorder.count("effects")
        if self._effects[event_id] > 1:
            self._recorder.count("duplicate_effects")

    @property
    def duplicates(self) -> int:
        """Effects beyond the first, over all events."""
        return self._effects.total() - len(self._effects)

    def missing(self, event_ids: list[str]) -> int:
        """How many of ``event_ids`` never had their effect."""
        return sum(event_id not in self._effects for event_id in event_ids)
