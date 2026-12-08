"""Helpers shared by the supervision tests."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from stayline.supervision import LeaseStore


@dataclass
class LeaseEnv:
    store: LeaseStore
    advance: Callable[[float], Awaitable[None]]
    unit: float
