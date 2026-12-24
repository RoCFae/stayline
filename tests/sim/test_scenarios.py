"""Every scenario shows its problem in the "before" arm and what an "after" arm changes.

The checks leave a margin, so they hold for other seeds too.
"""

from collections.abc import Mapping
from dataclasses import replace

import pytest

from sim.cli import DEFAULT_SEED
from sim.result import to_json
from sim.runner import run_scenario
from sim.scenarios import SCENARIOS, s9_reconcile, s10_flapping
from sim.scenarios.s1_brownout import DEFAULT_BUDGET, TUNED_BUDGET
from sim.scenarios.s5_worker_crash import (
    CRASH_AFTER,
    CRASH_BEFORE,
    DOWNSTREAM_KEY,
    LOCK_TTL,
    REDELIVERY,
)
from sim.scenarios.s6_silent_stream import MAX_CALL
from sim.scenarios.s7_half_open_model import RECOVERY, WATCHDOG_ONLY
from sim.scenarios.s9_reconcile import ASK, ASK_WRONG, ASSUME_DEAD
from sim.scenarios.s10_flapping import PROBING, WITHOUT_PROBING
from stayline.retry import RetryBudget
from tests.sim.support import result


def metrics(scenario_id: str) -> tuple[Mapping[str, float], Mapping[str, float]]:
    found = result(scenario_id)
    return found.arm("before").metrics, found.arm("after").metrics


@pytest.mark.parametrize("scenario_id", [s.id for s in SCENARIOS.values() if s.default])
def test_the_same_seed_gives_byte_identical_results(scenario_id: str) -> None:
    again = run_scenario(SCENARIOS[scenario_id], seed=DEFAULT_SEED)
    assert to_json(again) == to_json(result(scenario_id))


@pytest.mark.parametrize("scenario_id", [s.id for s in SCENARIOS.values() if s.default])
def test_every_arm_gets_the_same_requests_and_reports_its_key_metrics(scenario_id: str) -> None:
    found = result(scenario_id)
    assert len({arm.counters["requests"] for arm in found.arms}) == 1
    for arm in found.arms:
        assert arm.counters["requests"] == arm.counters["ok"] + arm.counters.get("failed", 0)
    for arm in found.arms[1:]:
        assert set(found.key_metrics) <= set(arm.metrics)


# --- S1: brownout ---------------------------------------------------------------------------


def test_s1_a_tuned_budget_rescues_callers_for_nearly_twice_the_load() -> None:
    before = result("S1").arm("before").metrics
    tuned = result("S1").arm(TUNED_BUDGET).metrics
    assert before["success_rate"] < 0.92
    assert before["p90"] > 4.5  # one caller in ten waits until it gives up
    assert before["amplification"] == 1
    assert tuned["success_rate"] > 0.95
    assert tuned["p90"] < 3
    assert 1.5 < tuned["amplification"] < 2.1  # the price of the better success rate


def test_s1_the_default_budget_trades_success_for_less_load() -> None:
    # Not a win, and shown as such: the default budget refuses most of the retries needed here.
    before = result("S1").arm("before").metrics
    default = result("S1").arm(DEFAULT_BUDGET).metrics
    tuned = result("S1").arm(TUNED_BUDGET).metrics
    assert default["success_rate"] < before["success_rate"] - 0.03
    assert default["amplification"] < 1.3
    assert default["p90"] < tuned["p90"]


def test_s1_the_default_arm_really_uses_the_library_default() -> None:
    assert RetryBudget().ratio == 0.1  # the docs and the arm's label say 10%


# --- S2: outage with a second vendor --------------------------------------------------------


def test_s2_the_chain_answers_through_the_outage() -> None:
    before, after = metrics("S2")
    assert before["success_rate"] < 0.6
    assert after["success_rate"] > 0.99


def test_s2_the_breaker_opens_soon_and_closes_again_after_the_outage() -> None:
    before, after = metrics("S2")
    assert 0 < after["failover_time"] < 8
    assert 0 < after["return_time"] < 15
    assert after["refused_calls"] < 0.2 * before["refused_calls"]


# --- S3: retry storm ------------------------------------------------------------------------


def test_s3_naive_retries_multiply_the_load_and_a_budget_caps_it() -> None:
    before, after = metrics("S3")
    assert before["amplification"] > 2
    assert after["amplification"] < 1.2
    assert after["turned_away"] < 0.5 * before["turned_away"]


def test_s3_the_storm_s_extra_calls_help_nobody() -> None:
    before, after = metrics("S3")
    assert after["success_rate"] == pytest.approx(before["success_rate"], abs=0.05)


# --- S4: duplicate webhooks -----------------------------------------------------------------


def test_s4_without_a_guard_every_copy_repeats_the_effect() -> None:
    before, _ = metrics("S4")
    assert before["copies"] > 100
    assert before["duplicate_effects"] == before["copies"]


def test_s4_idempotency_leaves_one_effect_per_event() -> None:
    before, after = metrics("S4")
    assert after["copies"] == before["copies"]
    assert after["duplicate_effects"] == 0
    assert after["missing_effects"] == 0
    assert result("S4").arm("after").counters.get("failed", 0) == 0


def test_s4_copies_arrive_both_during_and_after_the_first_delivery() -> None:
    _, after = metrics("S4")
    assert 30 < after["waited_for_first"] < after["copies"] - 30


# --- S5: worker crash -----------------------------------------------------------------------


def test_s5_a_crash_before_the_effect_recovers_with_one_effect() -> None:
    before = result("S5").arm(CRASH_BEFORE).metrics
    assert before["crashes"] > 30
    assert before["duplicate_effects"] == 0
    assert before["missing_effects"] == 0


def test_s5_a_crash_after_the_effect_repeats_it_every_time() -> None:
    # The documented limit: no store can close this gap.
    after = result("S5").arm(CRASH_AFTER).metrics
    assert after["crashes"] == result("S5").arm(CRASH_BEFORE).metrics["crashes"]
    assert after["duplicate_effects"] == after["crashes"]
    assert after["missing_effects"] == 0


def test_s5_only_the_downstream_key_stops_the_repeat() -> None:
    after = result("S5").arm(CRASH_AFTER).metrics
    enforced = result("S5").arm(DOWNSTREAM_KEY).metrics
    assert enforced["duplicate_effects"] == 0
    assert enforced["missing_effects"] == 0
    # stayline still let every repeat through; the downstream system rejected them all.
    assert enforced["rejected_repeats"] == enforced["crashes"] == after["duplicate_effects"]
    assert after["rejected_repeats"] == 0
    # The lock costs the same time either way.
    assert enforced["recovery_p50"] == after["recovery_p50"]
    assert enforced["recovery_max"] == after["recovery_max"]


def test_s5_recovery_waits_for_the_dead_worker_s_lock() -> None:
    for arm in result("S5").arms:
        assert arm.metrics["recovery_p50"] > LOCK_TTL - 5
        assert arm.metrics["recovery_max"] < LOCK_TTL + REDELIVERY + 5


# --- S6: silent streams ---------------------------------------------------------------------


def test_s6_without_a_watchdog_only_the_maximum_call_length_ends_a_dead_call() -> None:
    before, _ = metrics("S6")
    assert before["silent_calls"] > 8
    assert before["detected_p50"] > 0.7 * MAX_CALL


def test_s6_the_watchdog_ends_dead_calls_within_its_limit_and_no_healthy_ones() -> None:
    before, after = metrics("S6")
    assert after["silent_calls"] == before["silent_calls"]
    assert 0 < after["detected_p50"] <= after["detected_max"] < 10
    assert after["healthy_calls_cut"] == 0
    healthy = after["calls"] - after["silent_calls"]
    assert result("S6").arm("after").counters["ok"] == healthy


# --- S7: half-open model connection ---------------------------------------------------------


def test_s7_the_watchdog_alone_ends_every_call_whose_model_went_quiet() -> None:
    alone = result("S7").arm(WATCHDOG_ONLY).metrics
    assert alone["half_open"] > 15
    assert alone["recovered"] == 0
    assert alone["completed_rate"] < 0.8


def test_s7_recovery_keeps_most_of_those_calls() -> None:
    alone = result("S7").arm(WATCHDOG_ONLY).metrics
    recovery = result("S7").arm(RECOVERY)
    assert recovery.metrics["half_open"] == alone["half_open"]
    assert recovery.metrics["recovered"] > 0.8 * alone["half_open"]
    assert recovery.metrics["completed_rate"] > 0.93
    assert recovery.metrics["healthy_calls_cut"] == 0
    # Every half-open call either recovered or gave up after its connection attempts.
    lost = alone["half_open"] - recovery.metrics["recovered"]
    assert recovery.counters.get("event.LegRecoveryFailed", 0) == lost


def test_s7_the_caller_hears_silence_until_the_new_connection_answers() -> None:
    recovery = result("S7").arm(RECOVERY).metrics
    assert 4 < recovery["silence_p50"] < 7
    assert recovery["silence_max"] < 9


# --- S8: killed workers ---------------------------------------------------------------------


def test_s8_without_a_lease_dead_workers_keep_their_slots_and_callers_are_refused() -> None:
    before, _ = metrics("S8")
    assert before["killed_sessions"] > 30
    assert before["slots_reclaimed"] == 0
    assert before["zombie_seconds"] > 5000
    assert before["refused_calls"] > 0


def test_s8_the_reaper_frees_every_dead_worker_s_slots() -> None:
    before, after = metrics("S8")
    assert after["killed_sessions"] >= before["killed_sessions"]
    assert after["slots_reclaimed"] == after["killed_sessions"]
    assert after["zombie_seconds"] < 0.2 * before["zombie_seconds"]
    assert after["refused_calls"] == 0


def test_s8_freeing_a_slot_takes_the_lease_ttl_and_a_reaper_pass() -> None:
    # 10 s is the least a lease can have left; a call found alive is checked again 15 s later.
    _, after = metrics("S8")
    assert 10 < after["freed_p50"] < 25
    assert after["freed_max"] < 45
    assert after["found_alive"] > 0


def test_s8_each_live_call_costs_a_renewal_every_five_seconds() -> None:
    _, after = metrics("S8")
    assert 10 < after["renewals_per_call_minute"] <= 12  # calls rarely end just after a renewal


def test_s8_the_reaper_touches_only_calls_whose_worker_died() -> None:
    counters = result("S8").arm("after").counters
    assert counters["event.SessionReaped"] == counters["killed_sessions"]
    assert counters["ok"] == counters["requests"] - counters["killed_sessions"]


# --- S9: asking the provider ----------------------------------------------------------------


def test_s9_assuming_that_calls_are_over_ends_live_ones() -> None:
    assumed = result("S9").arm(ASSUME_DEAD).metrics
    assert assumed["killed_sessions"] > 25
    assert assumed["wrongly_ended"] > 10


def test_s9_asking_ends_no_live_call_and_still_frees_every_slot() -> None:
    assumed = result("S9").arm(ASSUME_DEAD).metrics
    asked = result("S9").arm(ASK).metrics
    assert asked["killed_sessions"] == assumed["killed_sessions"]
    assert asked["unanswered"] > 0  # the provider was down for some of the checks
    assert asked["wrongly_ended"] == 0
    assert asked["stale_freed"] == asked["killed_sessions"]
    # The price: slots stay taken for longer after the call has ended.
    assert asked["stale_p50"] > assumed["stale_p50"]
    assert asked["stale_max"] < 120


def test_s9_a_wrong_dead_answer_is_not_noticed() -> None:
    assumed = result("S9").arm(ASSUME_DEAD).metrics
    wrong = result("S9").arm(ASK_WRONG).metrics
    assert 0 < wrong["wrongly_ended"] < 0.6 * assumed["wrongly_ended"]


def test_s9_no_call_is_cleaned_up_twice() -> None:
    assert [arm.metrics["cleaned_twice"] for arm in result("S9").arms] == [0, 0, 0]


def test_s9_an_outage_longer_than_the_threshold_raises_the_alarm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # S9's own outage is as long as the reaper's unresolved_after, so it may or may not alarm.
    monkeypatch.setattr(s9_reconcile, "OUTAGE", (125.0, 245.0))
    asking = replace(s9_reconcile.S9, arms=(s9_reconcile.S9.arms[1],))
    found = run_scenario(asking, seed=DEFAULT_SEED).arm(ASK).metrics
    assert found["wrongly_ended"] == 0
    assert 0 < found["alarms"] <= found["killed_sessions"]


# --- S10: flapping vendor -------------------------------------------------------------------


def test_s10_both_breakers_open_by_the_same_rule() -> None:
    # Up to the first trip nothing differs, so what follows comes from the trial calls alone.
    naive, probing = (arm.metrics for arm in result("S10").arms)
    assert 0 < naive["first_trip_after"] < 40
    assert naive["first_trip_after"] == probing["first_trip_after"]


def test_s10_with_probing_the_breaker_trips_once_per_outage() -> None:
    naive = result("S10").arm(WITHOUT_PROBING).metrics
    probing = result("S10").arm(PROBING).metrics
    assert probing["trips"] == probing["outages"] == 4
    assert naive["trips"] >= 2 * naive["outages"]


def test_s10_with_probing_the_breaker_never_closes_on_a_vendor_that_is_down() -> None:
    naive = result("S10").arm(WITHOUT_PROBING).metrics
    probing = result("S10").arm(PROBING).metrics
    assert probing["closed_while_down"] == 0
    assert naive["closed_while_down"] >= 4
    assert probing["refused_calls"] < naive["refused_calls"]


def test_s10_probing_is_about_steadiness_not_about_more_answers() -> None:
    naive = result("S10").arm(WITHOUT_PROBING).metrics
    probing = result("S10").arm(PROBING).metrics
    assert probing["success_rate"] == pytest.approx(naive["success_rate"], abs=0.05)
    assert probing["state_changes"] > naive["trips"]  # half-open adds changes of its own


def test_s10_when_the_vendor_is_only_back_briefly_probing_costs_answers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The price: a breaker that is still open, or still trying, misses short healthy spells.
    monkeypatch.setattr(s10_flapping, "FAILING", 25.0)
    monkeypatch.setattr(s10_flapping, "HEALTHY", 5.0)
    found = run_scenario(s10_flapping.S10, seed=DEFAULT_SEED)
    naive, probing = (arm.metrics for arm in found.arms)
    assert probing["success_rate"] < naive["success_rate"] - 0.03
    assert probing["refused_calls"] < 0.6 * naive["refused_calls"]
