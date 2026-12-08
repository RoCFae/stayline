"""Store environments for the lease store contract tests.

Every lease store runs the same contract tests. A ``LeaseEnv`` gives the tests a store, a way to
let time pass, and a time unit: the memory store runs on a fake clock, so one unit is one
virtual second.
"""

import pytest

from stayline.core import FakeClock
from stayline.supervision import LeaseStore, MemoryLeaseStore
from tests.supervision.support import LeaseEnv


@pytest.fixture(params=["memory"])
async def lease_env(request: pytest.FixtureRequest) -> LeaseEnv:
    clock = FakeClock()
    return LeaseEnv(store=MemoryLeaseStore(clock=clock), advance=clock.advance, unit=1.0)


# Static check: the memory store satisfies the protocol.
_memory: LeaseStore = MemoryLeaseStore()
