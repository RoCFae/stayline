import importlib

import pytest

SUBPACKAGES = [
    "core",
    "timeout",
    "retry",
    "breaker",
    "bulkhead",
    "fallback",
    "idempotency",
    "supervision",
    "telemetry",
    "adapters",
]


@pytest.mark.parametrize("name", SUBPACKAGES)
def test_subpackage_imports(name: str) -> None:
    module = importlib.import_module(f"stayline.{name}")
    assert isinstance(module.__all__, list)


async def test_async_tests_run_in_auto_mode() -> None:
    # Guards the pytest-asyncio auto-mode configuration: without it this would be skipped.
    assert True
