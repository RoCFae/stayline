"""Random streams derived from one master seed, so every run with the same seed repeats exactly.

Each component (the arrivals, a vendor's latencies, ...) draws from its own stream, named after
it. Adding a component, or drawing more numbers in one, then leaves every other stream as it was.
Streams are derived with SHA-256, never with the built-in ``hash()``, whose value for strings
changes from one Python process to the next.
"""

import hashlib
import random

__all__ = ["derive_seed", "stream"]

_SEPARATOR = "\x1f"  # a character no stream name uses, so ("a", "bc") and ("ab", "c") differ


def derive_seed(seed: int, *names: str) -> int:
    """Derive a 64-bit seed from a master seed and a path of names.

    Example:
        >>> derive_seed(7, "S1", "arrivals") == derive_seed(7, "S1", "arrivals")
        True
        >>> derive_seed(7, "S1", "arrivals") == derive_seed(8, "S1", "arrivals")
        False
    """
    text = _SEPARATOR.join([str(seed), *names])
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")


def stream(seed: int, *names: str) -> random.Random:
    """Return a random number generator seeded by :func:`derive_seed`."""
    return random.Random(derive_seed(seed, *names))
