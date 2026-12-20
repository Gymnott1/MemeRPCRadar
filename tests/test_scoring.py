"""Scoring: noisy-OR math, decay, youth discount, state machine, transition snapshots.

Policy tests use config/default.toml directly. If someone retunes the weights
so that E2 + E4 no longer reach EXIT_NOW, these tests should fail.
"""

from __future__ import annotations

import math

import pytest

from dev_radar.config import load_config
from dev_radar.detectors import build_detectors
from dev_radar.engine import Engine
from dev_radar.listener import abi
from dev_radar.monitor import Monitor
from dev_radar.scoring import RiskState, Scorer, noisy_or, youth_factor
from dev_radar.types import BlockHeader, Evidence
from helpers import AMM, DEPLOYER, E18, PAIR, ROUTER, T0, TOKEN, approval, make_state, sell_logs, tx, tx_hash

CFG = load_config()
H2 = CFG.evidence["E2"].half_life_s
H4 = CFG.evidence["E4"].half_life_s
H9 = CFG.evidence["E9"].half_life_s
MATURE = 2_000_000  # a block number (identity only)
OLD_START = T0 - 10**8  # monitoring started long before T0: youth factor ≈ 1


def scorer(started_ts: int = OLD_START) -> Scorer:
    st = make_state(monitoring_started_at_ts=started_ts)
    return Scorer(CFG, st)


def ev(det: str, t: int, *, s: float = 1.0, block: int | None = MATURE) -> Evidence:
    return Evidence(det, TOKEN, s, block, t, tx_hash(), f"{det} test evidence")


def advance(sc: Scorer, t: int, block: int = MATURE):
    return sc.tick(t, block)


# ------------------------------------------------------------------ math


def test_noisy_or_matches_formula():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E4", T0, s=0.8))
    advance(sc, T0 + 3600)
    sc.add(ev("E9", T0 + 3600, s=0.4))
    t = T0 + 5000
    w4, w9 = CFG.evidence["E4"], CFG.evidence["E9"]
    expected = 1 - (1 - w4.weight * 0.8 * math.exp(-5000 / w4.tau)) * (1 - w9.weight * 0.4 * math.exp(-1400 / w9.tau))
    assert sc.score(TOKEN, t) == pytest.approx(expected)
    assert noisy_or([]) == 0.0 and noisy_or([1.0, 0.3]) == 1.0


def test_contribution_halves_every_half_life():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E4", T0))
    w = CFG.evidence["E4"].weight
    assert sc.score(TOKEN, T0) == pytest.approx(w)
    assert sc.score(TOKEN, T0 + H4) == pytest.approx(w / 2)
    assert sc.score(TOKEN, T0 + 2 * H4) == pytest.approx(w / 4)


def test_future_timestamp_is_not_amplified():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E4", T0 + 30, block=None))  # pending tx seen-at clock slightly ahead of chain
    assert sc.score(TOKEN) == pytest.approx(CFG.evidence["E4"].weight)


def test_unknown_detector_rejected():
    with pytest.raises(KeyError):
        scorer().add(ev("E77", T0))


# -------------------------------------------------- policy (default.toml)


@pytest.mark.parametrize(
    "first, second, gap",
    [("E2", "E4", 0), ("E2", "E4", H2), ("E4", "E2", H4), ("E4", "E2", H2)],
    ids=["simultaneous", "E2-then-E4-one-E2-half-life", "E4-then-E2-one-E4-half-life", "E4-then-E2-short"],
)
def test_probe_plus_approve_within_one_half_life_reaches_exit_now(first, second, gap):
    sc = scorer()
    advance(sc, T0)
    sc.add(ev(first, T0))
    advance(sc, T0 + int(gap))
    sc.add(ev(second, T0 + int(gap)))
    assert sc.states[TOKEN] == RiskState.EXIT_NOW
    assert sc.score(TOKEN) >= CFG.thresholds.exit_now


def test_e2_probe_alone_only_arms():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E2", T0))
    assert sc.states[TOKEN] == RiskState.ARMED


def _e4_alone(lp_balances):
    """E4 from the real detector + config: DEPLOYER approves the LP token to the router."""
    state = make_state(lp_balances=lp_balances, monitoring_started_at_ts=OLD_START)
    sc = Scorer(CFG, state)
    mon = Monitor(Engine(state, build_detectors(CFG), amm=AMM, strict=True), sc)
    mon.process(BlockHeader(MATURE, hex(MATURE), hex(MATURE - 1), T0))
    step = mon.process(tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 2**256 - 1)], to=PAIR, block=MATURE))
    assert [e.detector for e in step.evidence] == ["E4"]
    return sc


def test_e4_dominant_lp_holder_alone_reaches_exit_now():
    sc = _e4_alone({DEPLOYER: 900 * E18})  # 90 % of LP
    assert sc.states[TOKEN] == RiskState.EXIT_NOW


@pytest.mark.parametrize("share", [0.14, 0.20])
def test_e4_minor_lp_holder_alone_only_arms(share):
    sc = _e4_alone({DEPLOYER: int(share * 1_000) * E18})
    assert sc.states[TOKEN] == RiskState.ARMED
    assert CFG.thresholds.armed <= sc.score(TOKEN) < CFG.thresholds.exit_now


def test_e4_tiny_lp_holder_alone_does_not_even_arm():
    sc = _e4_alone({DEPLOYER: 50 * E18})  # 5 %
    assert sc.states[TOKEN] == RiskState.TRACKING


def test_probe_plus_approve_through_real_detectors():
    """E2 (deployer test-sells 1 %) and E4 (deployer approves LP) from the actual
    detectors and config, one hour apart → EXIT_NOW."""
    state = make_state(monitoring_started_at_ts=OLD_START)
    sc = Scorer(CFG, state)
    mon = Monitor(Engine(state, build_detectors(CFG), amm=AMM, strict=True), sc)
    b0 = MATURE

    def block(n, t):
        return mon.process(BlockHeader(n, hex(n), hex(n - 1), t))

    block(b0, T0)
    s1 = mon.process(tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18 // 10), block=b0))
    assert [e.detector for e in s1.evidence] == ["E2"]
    assert sc.states[TOKEN] == RiskState.ARMED

    block(b0 + 1800, T0 + 3600)
    data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 2**256 - 1])
    s2 = mon.process(tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 2**256 - 1)], to=PAIR, input=data, block=b0 + 1800))
    assert [e.detector for e in s2.evidence] == ["E4"]
    assert [t.to_state for t in s2.transitions] == [RiskState.EXIT_NOW]
    snap = s2.transitions[0].snapshot
    assert {c.detector for c in snap} == {"E2", "E4"}


def test_single_e9_trap_goes_straight_to_exit_now():
    sc = scorer()
    advance(sc, T0)
    trs = sc.add(ev("E9", T0))
    assert [(t.from_state, t.to_state) for t in trs] == [(RiskState.TRACKING, RiskState.EXIT_NOW)]


def test_stale_evidence_decays_to_clear():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E4", T0))
    assert sc.states[TOKEN] == RiskState.EXIT_NOW
    trs = advance(sc, T0 + 24 * 3600)  # 4 E4 half-lives later, no new evidence
    assert sc.states[TOKEN] == RiskState.TRACKING
    assert trs[0].reason == "cleared" and trs[0].score < CFG.thresholds.clear
    assert sc.score(TOKEN) < CFG.thresholds.clear


def test_only_stale_evidence_never_arms():
    sc = scorer()
    advance(sc, T0 + 48 * 3600)
    assert sc.add(ev("E4", T0)) == []  # evidence from two days ago, scored now
    assert sc.states[TOKEN] == RiskState.TRACKING


def test_hysteresis_ladder():
    sc = scorer()
    th = CFG.thresholds
    w9, tau9 = CFG.evidence["E9"].weight, CFG.evidence["E9"].tau
    advance(sc, T0)
    sc.add(ev("E9", T0))
    assert sc.states[TOKEN] == RiskState.EXIT_NOW

    def t_at(level):  # time when the single E9 contribution decays to `level`
        return T0 + int(math.ceil(tau9 * math.log(w9 / level))) + 1

    advance(sc, t_at(th.exit_now) + 5)  # below exit_now but above armed: EXIT_NOW holds
    assert sc.states[TOKEN] == RiskState.EXIT_NOW
    trs = advance(sc, t_at(th.armed))
    assert sc.states[TOKEN] == RiskState.ARMED and trs[0].reason == "decay"
    advance(sc, t_at((th.armed + th.clear) / 2))  # between clear and armed: ARMED holds
    assert sc.states[TOKEN] == RiskState.ARMED
    trs = advance(sc, t_at(th.clear))
    assert sc.states[TOKEN] == RiskState.TRACKING and trs[0].reason == "cleared"


def test_negligible_evidence_is_pruned():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E9", T0))
    advance(sc, T0 + 30 * int(H9))
    assert sc.snapshot(TOKEN) == ()


# --------------------------------------------------------- youth discount


def test_youth_factor_shape():
    tau = CFG.scoring.youth.tau_s
    assert tau == 86400  # one day of chain time, whatever the block time
    assert youth_factor(0, tau) == 0.0
    assert youth_factor(tau, tau) == pytest.approx(1 - math.exp(-1))
    assert youth_factor(10 * tau, tau) == pytest.approx(1.0, abs=1e-4)
    assert youth_factor(-5, tau) == 0.0


def test_e2_discounted_when_watch_is_young_but_e4_is_not():
    tau = CFG.scoring.youth.tau_s
    sc = scorer(started_ts=T0)
    advance(sc, T0, block=5_000)
    sc.add(ev("E2", T0, block=5_000))  # the moment monitoring started
    sc.add(ev("E4", T0, block=5_000))
    contrib = {c.detector: c for c in sc.snapshot(TOKEN)}
    assert contrib["E2"].youth_factor == 0.0 and contrib["E2"].value == 0.0
    assert contrib["E4"].youth_factor == 1.0

    sc2 = scorer(started_ts=T0)
    later = T0 + int(tau)  # one tau of chain *time* later, however many blocks that is
    advance(sc2, later, block=5_001)
    sc2.add(ev("E2", later, block=5_001))
    c = sc2.snapshot(TOKEN)[0]
    assert c.youth_factor == pytest.approx(1 - math.exp(-1))
    assert c.value == pytest.approx(CFG.evidence["E2"].weight * (1 - math.exp(-1)))


def test_pending_evidence_uses_current_block_for_youth():
    sc = scorer()
    advance(sc, T0, block=MATURE)
    sc.add(ev("E2", T0, block=None))
    assert sc.snapshot(TOKEN)[0].youth_factor == pytest.approx(1.0)


# ------------------------------------------------------------- transitions


def test_transition_carries_trigger_and_snapshot():
    sc = scorer()
    advance(sc, T0)
    sc.add(ev("E2", T0, s=0.5))  # 0.325: below armed, no transition yet
    e4 = ev("E4", T0)
    (tr,) = sc.add(e4)  # 1 − (1−0.325)(1−0.65) = 0.764 → straight to EXIT_NOW
    assert tr.trigger == e4 and tr.reason == "evidence:E4"
    assert [c.detector for c in tr.snapshot] == ["E4", "E2"]  # sorted by contribution
    assert tr.score == pytest.approx(noisy_or(c.value for c in tr.snapshot))
    rec = tr.to_record()
    assert rec["to_state"] == "EXIT_NOW" and rec["trigger"]["detector"] == "E4" and len(rec["snapshot"]) == 2
