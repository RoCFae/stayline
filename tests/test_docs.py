"""Run every ``python`` code block in the README and the docs, so examples cannot go stale."""

import re
from pathlib import Path

import pytest

from tests.idempotency.support import new_redis_keys_removed

ROOT = Path(__file__).resolve().parent.parent
DOCUMENTS = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
BLOCK = re.compile(r"^```python\n(.*?)^```", re.MULTILINE | re.DOTALL)


def needs_redis(code: str) -> bool:
    return "from redis" in code


EXAMPLES = [
    pytest.param(
        code,
        id=f"{path.relative_to(ROOT).as_posix()}:{number}",
        marks=[pytest.mark.redis] if needs_redis(code) else [],
    )
    for path in DOCUMENTS
    for number, code in enumerate(BLOCK.findall(path.read_text(encoding="utf-8")), start=1)
]


def test_documents_have_examples() -> None:
    assert len(EXAMPLES) >= 10


@pytest.mark.parametrize("code", EXAMPLES)
def test_example_runs(code: str) -> None:
    if not needs_redis(code):
        run(code)
        return
    with new_redis_keys_removed():
        run(code)


def run(code: str) -> None:
    exec(compile(code, "<docs example>", "exec"), {"__name__": "__docs_example__"})
