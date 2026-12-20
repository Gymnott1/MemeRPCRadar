"""Full rug lifecycle through the real detectors, scorer and config/default.toml.

    burst funding (E8) → distribution (E3) → unlock window (E1) → test sell (E2)
    → LP approve (E4) → liquidity removed (E6) → canary divergence (E9)

The score must rise at every stage, cross ARMED on the early evidence (E3) and
reach EXIT_NOW exactly at E4. Variants: nothing follows the early evidence, so
the score decays back below ARMED; and E1 + E8 alone are too weak to arm at all.
"""

from __future__ import annotations

import dataclasses

import pytest

from dev_radar.config import load_config
from dev_radar.detectors import build_detectors
from dev_radar.engine import Engine
from dev_radar.monitor import Monitor
from dev_radar.scoring import RiskState, Scorer
from dev_radar.types import BlockHeader, BurnLog, LockInfo, SyncLog, TransferLog
from helpers import (
    AMM, DEPLOYER, E18, LOCKER, PAIR, RANDO, ROUTER, T0, TOKEN, WETH, approval, make_state, reading, sell_logs, tx,
)  # fmt: skip

CFG = load_config()
B0 = 1_000_000  # monitoring starts here
ZERO = "0x" + "0" * 40
F1, F2, F3 = ("0x" + c * 20 for c in ("f1", "f2", "f3"))
E1_AT = 600  # block offset where the unlock window opens


def at(off: int) -> tuple[int, int]:
    return B0 + off, T0 + 2 * off


def txat(off: int, sender: str, logs=(), **kw):
    """tx() at block B0+off with the matching chain timestamp."""
    n, ts = at(off)
    return dataclasses.replace(tx(sender, logs, block=n, **kw), timestamp=ts)


class Run:
    def __init__(self):
        st = make_state(
            total_supply=1_000_000 * E18,
            balances={DEPLOYER: 300_000 * E18, PAIR: 500_000 * E18, RANDO: 50_000 * E18},
            lp_total_supply=1_000 * E18,
            lp_balances={DEPLOYER: 400 * E18, LOCKER: 550 * E18, RANDO: 50 * E18},
            monitoring_started_at_block=B0,
            monitoring_started_at_ts=T0,
            history_complete=True,
        )
        st.block_number, st.timestamp = B0, T0
        _, unlock_window_ts = at(E1_AT)
        st.tokens[TOKEN].locks = (LockInfo(LOCKER, "uncx_v2", 7, DEPLOYER, 550 * E18, unlock_window_ts + 86400, B0),)
        st.seen.add(RANDO)
        self.state = st
        self.scorer = Scorer(CFG, st)
        self.mon = Monitor(Engine(st, build_detectors(CFG), amm=AMM, strict=True), self.scorer)
        self.fired: list[str] = []
        self.trace: list[tuple[str, float, float, RiskState]] = []  # (detector, S before, S after, state after)

    @property
    def s(self) -> float:
        return self.scorer.score(TOKEN)

    def block(self, off: int):
        n, ts = at(off)
        before = self.s
        step = self.mon.process(BlockHeader(n, hex(n), hex(n - 1), ts))
        self._record(step, before)

    def obs(self, o):
        before = self.s
        self._record(self.mon.process(o), before)

    def _record(self, step, before):
        for ev in step.evidence:
            self.fired.append(ev.detector)
            self.trace.append((ev.detector, before, self.s, self.scorer.states[TOKEN]))

    # ----------------------------------------------------------- stages

    def burst_funding(self):
        for i, w in enumerate((F1, F2, F3)):
            self.block(30 + i)
            self.obs(txat(30 + i, DEPLOYER, to=w, value=E18 // 100))

    def distribution(self):
        self.block(300)
        logs = [TransferLog(TOKEN, i, DEPLOYER, w, 75_000 * E18) for i, w in enumerate((F1, F2, F3))]
        self.obs(txat(300, DEPLOYER, logs, to=TOKEN))

    def unlock_window(self):
        self.block(E1_AT)

    def probe(self):
        self.block(900)
        self.obs(txat(900, DEPLOYER, sell_logs(DEPLOYER, 750 * E18, E18 // 100)))  # 1 % of 75 k

    def approve(self):
        self.block(1200)
        self.obs(txat(1200, DEPLOYER, [approval(DEPLOYER, ROUTER, 2**256 - 1)], to=PAIR))

    def lp_out(self):
        self.block(1500)
        logs = [
            TransferLog(PAIR, 0, DEPLOYER, PAIR, 400 * E18),
            TransferLog(PAIR, 1, PAIR, ZERO, 400 * E18),
            TransferLog(TOKEN, 2, PAIR, DEPLOYER, 200_000 * E18),
            TransferLog(WETH, 3, PAIR, DEPLOYER, 20 * E18),
            SyncLog(PAIR, 4, 300_000 * E18, 30 * E18),
            BurnLog(PAIR, 5, ROUTER, 200_000 * E18, 20 * E18, DEPLOYER),
        ]
        self.obs(txat(1500, DEPLOYER, logs))

    def canary(self, off: int, quote_out: int):
        self.block(off)
        self.obs(dataclasses.replace(reading(at(off)[0], 1_000 * E18, quote_out), timestamp=at(off)[1]))


def test_full_lifecycle_rises_by_stages_and_exits_on_e4():
    run = Run()
    run.canary(10, 10**17)  # baseline exit quote
    run.burst_funding()
    run.distribution()
    run.unlock_window()
    run.probe()
    run.approve()
    run.lp_out()
    run.canary(1650, 4 * 10**16)  # −60 % exit value

    assert run.fired == ["E8", "E3", "E1", "E2", "E4", "E6", "E9"]
    th = CFG.thresholds
    for det, before, after, _ in run.trace:
        assert after > before, f"score did not rise at {det}"
    states = {det: st for det, _, _, st in run.trace}
    assert states["E8"] == RiskState.TRACKING  # weak alone
    assert states["E3"] == RiskState.ARMED  # early evidence arms
    assert states["E1"] == RiskState.ARMED and states["E2"] == RiskState.ARMED
    s_before_e4 = next(b for d, b, _, _ in run.trace if d == "E4")
    assert s_before_e4 < th.exit_now
    assert states["E4"] == RiskState.EXIT_NOW  # E4 is the step that says leave
    assert states["E6"] == states["E9"] == RiskState.EXIT_NOW
    assert run.s > 0.99

    # E2's young-watch discount is visible in the snapshot (watch is ~30 min old)
    contrib = {c.detector: c for c in run.scorer.snapshot(TOKEN)}
    assert contrib["E2"].youth_factor == pytest.approx(1 - 2.718281828 ** (-900 / 43200), rel=1e-6)


def test_early_evidence_alone_decays_back_below_armed():
    run = Run()
    run.burst_funding()
    run.distribution()
    run.unlock_window()
    assert run.scorer.states[TOKEN] == RiskState.ARMED
    run.block(E1_AT + 3 * 1800)  # +3 h, nothing new
    assert run.s < CFG.thresholds.armed
    assert run.scorer.states[TOKEN] == RiskState.ARMED  # hysteresis holds ARMED until S < clear
    run.block(E1_AT + 27 * 1800)  # +27 h: E1 (24 h half-life) has decayed too
    assert run.s < CFG.thresholds.clear
    assert run.scorer.states[TOKEN] == RiskState.TRACKING


def test_e1_plus_e8_alone_never_arm():
    run = Run()
    run.burst_funding()
    run.unlock_window()
    assert run.fired == ["E8", "E1"]
    assert run.scorer.states[TOKEN] == RiskState.TRACKING
    assert max(after for _, _, after, _ in run.trace) < CFG.thresholds.armed
    run.block(E1_AT + 48 * 1800)
    assert run.s < CFG.thresholds.clear
