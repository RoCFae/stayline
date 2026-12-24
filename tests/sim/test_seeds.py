"""Random streams derived from the master seed."""

import subprocess
import sys

from sim.seeds import derive_seed, stream


def test_a_seed_and_names_always_derive_the_same_value() -> None:
    # Pinned, so a change to the derivation, which would change every published result, is seen.
    assert derive_seed(7, "S1", "arrivals") == 16834230682311246521


def test_the_derivation_does_not_depend_on_the_process() -> None:
    # The built-in hash() of a string changes between processes; the derivation must not.
    code = "from sim.seeds import derive_seed; print(derive_seed(7, 'S1', 'arrivals'))"
    other = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    ).stdout
    assert int(other) == derive_seed(7, "S1", "arrivals")


def test_different_seeds_or_names_give_different_streams() -> None:
    values = {
        derive_seed(7, "S1", "arrivals"),
        derive_seed(8, "S1", "arrivals"),
        derive_seed(7, "S2", "arrivals"),
        derive_seed(7, "S1", "latency"),
        derive_seed(7, "S1arrivals"),
        derive_seed(7, "S", "1arrivals"),
    }
    assert len(values) == 6


def test_a_stream_repeats() -> None:
    one, again = stream(7, "x"), stream(7, "x")
    assert [one.random() for _ in range(5)] == [again.random() for _ in range(5)]
