import math
from typing import Any

import pytest

from stayline.retry import RetryBudget


def test_defaults_match_the_plan() -> None:
    budget = RetryBudget()
    assert (budget.ratio, budget.min_retries_per_second, budget.window) == (0.1, 1.0, 10.0)


def test_reserve_allows_retries_without_any_traffic() -> None:
    budget = RetryBudget(ratio=0.1, min_retries_per_second=1.0, window=10.0)
    allowed = [budget.try_withdraw(now=0.0) for _ in range(11)]
    assert allowed == [True] * 10 + [False]


def test_each_request_deposits_ratio_tokens() -> None:
    budget = RetryBudget(ratio=0.1, min_retries_per_second=0.0)
    assert not budget.try_withdraw(now=0.0)

    for _ in range(10):
        budget.deposit(now=0.0)
    assert budget.try_withdraw(now=0.0)  # ten requests at 10% earn exactly one retry
    assert not budget.try_withdraw(now=0.0)


def test_balance_reports_tokens_available() -> None:
    budget = RetryBudget(ratio=0.5, min_retries_per_second=0.2, window=10.0)
    assert budget.balance(now=0.0) == pytest.approx(2.0)
    budget.deposit(now=0.0)
    assert budget.balance(now=0.0) == pytest.approx(2.5)


def test_deposits_expire_after_the_window() -> None:
    budget = RetryBudget(ratio=1.0, min_retries_per_second=0.0, window=10.0)
    budget.deposit(now=0.0)
    assert budget.balance(now=9.0) == pytest.approx(1.0)
    assert budget.balance(now=10.0) == 0.0


def test_withdrawals_expire_after_the_window() -> None:
    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.1, window=10.0)  # reserve of 1
    assert budget.try_withdraw(now=0.0)
    assert not budget.try_withdraw(now=5.0)
    assert budget.try_withdraw(now=10.0)


def test_zero_ratio_and_zero_reserve_never_allows_a_retry() -> None:
    budget = RetryBudget(ratio=0.0, min_retries_per_second=0.0)
    budget.deposit(now=0.0)
    assert not budget.try_withdraw(now=0.0)


def test_long_gaps_reuse_slots_correctly() -> None:
    budget = RetryBudget(ratio=1.0, min_retries_per_second=0.0, window=10.0)
    budget.deposit(now=3.0)
    budget.deposit(now=1_003.0)  # same slot position, a thousand seconds later
    assert budget.balance(now=1_003.0) == pytest.approx(1.0)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"ratio": -0.1}, "ratio"),
        ({"ratio": math.nan}, "ratio"),
        ({"min_retries_per_second": -1.0}, "min_retries_per_second"),
        ({"window": 0.0}, "window"),
        ({"window": math.inf}, "window"),
    ],
)
def test_rejects_bad_parameters(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        RetryBudget(**kwargs)
