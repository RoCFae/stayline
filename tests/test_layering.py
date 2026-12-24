"""Dependency direction between stayline's subpackages.

Lower layers never import higher ones: ``core`` and the policies know nothing of idempotency
or supervision, and ``supervision`` may build on ``retry`` but not the other way round. Each
subpackage lists the stayline subpackages it may import; a new subpackage must be added here,
which forces a decision about where it sits. There are no exceptions: imports that only type
checkers see (inside ``if TYPE_CHECKING:``) count too. Shared leaf data types that errors or
events carry live in ``telemetry``, the lowest layer.
"""

import ast
from collections.abc import Iterator
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parent.parent / "src" / "stayline"

ALLOWED: dict[str, set[str]] = {
    "telemetry": set(),
    "core": {"telemetry"},
    "timeout": {"core", "telemetry"},
    "retry": {"core", "telemetry"},
    "breaker": {"core", "telemetry"},
    "bulkhead": {"core", "telemetry"},
    "policy": {"core", "telemetry", "timeout", "retry", "breaker", "bulkhead"},
    "fallback": {"core", "telemetry", "policy"},
    "idempotency": {"core", "telemetry"},
    "supervision": {"core", "telemetry", "retry"},
    "adapters": {
        "core",
        "telemetry",
        "timeout",
        "retry",
        "breaker",
        "bulkhead",
        "policy",
        "fallback",
        "idempotency",
        "supervision",
    },
    "stayline": {"policy"},  # the package's own __init__
}


def subpackage(path: Path) -> str:
    parts = path.relative_to(SRC).parts
    if parts == ("__init__.py",):
        return "stayline"
    return parts[0].removesuffix(".py")


def stayline_imports(path: Path) -> Iterator[tuple[str, int]]:
    """Yield (imported subpackage, line) for each stayline import, type-checking ones included."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            modules = [node.module]
        elif isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        else:
            continue
        for module in modules:
            parts = module.split(".")
            if parts[0] == "stayline" and len(parts) > 1:
                yield parts[1], node.lineno


SOURCES = sorted(SRC.rglob("*.py"))


def test_every_subpackage_has_a_place_in_the_layering() -> None:
    assert {subpackage(path) for path in SOURCES} <= ALLOWED.keys()


@pytest.mark.parametrize("path", SOURCES, ids=lambda p: p.relative_to(SRC).as_posix())
def test_imports_point_down_the_layers(path: Path) -> None:
    owner = subpackage(path)
    for target, line in stayline_imports(path):
        if target == owner or target in ALLOWED[owner]:
            continue
        pytest.fail(f"{path.relative_to(SRC)}:{line}: {owner} must not import {target}")


def test_retry_and_core_never_import_supervision() -> None:
    # The rule this file exists for, stated directly.
    assert "supervision" not in ALLOWED["core"] | ALLOWED["retry"]


def test_core_imports_only_telemetry() -> None:
    assert ALLOWED["core"] == {"telemetry"}
