"""E1, E2b, E3, E6, E8 and the E9 disabled-canary guard: scripted, deterministic."""

from __future__ import annotations

import dataclasses

import pytest

from dev_radar.config import load_config
from dev_radar.engine import Engine
from dev_radar.scoring import RiskState, Scorer
from dev_radar.detectors import REGISTRY, BoundDetector, DetectorContext, build_detectors
from dev_radar.listener import abi
from dev_radar.types import BlockHeader, BurnLog, LockInfo, LockSnapshot, MintLog, SyncLog, TransferLog
from helpers import (
    AMM, DEPLOYER, E18, FRESH, FRESH2, INSIDER, LOCKER, PAIR, RANDO, ROUTER, T0, TOKEN, WETH,
    make_engine, make_state, reading, sell_logs, tx,
)  # fmt: skip

CFG = load_config()
DETS = {d.id: d for d in build_detectors(CFG)}
P = {k: DETS[k].params for k in DETS}
ZERO = "0x" + "0" * 40
W1, W2, W3, W4 = ("0x" + c * 20 for c in ("71", "72", "73", "74"))


def ctx_of(state):
    return DetectorContext(state, state.tokens[TOKEN], AMM)


def hdr(n, ts):
    return BlockHeader(n, hex(n), hex(n - 1), ts)


def det(det_id, **overrides):
    return BoundDetector(REGISTRY[det_id], dataclasses.replace(P[det_id], **overrides))


# =============================================================== E1


class TestE1UnlockWindow:
    det = det("E1")

    def _state(self, unlock, *, amount=550 * E18, discovered=100):
        st = make_state(lp_balances={DEPLOYER: 400 * E18, LOCKER: 550 * E18}, lp_total_supply=1_000 * E18)
        st.tokens[TOKEN].locks = (LockInfo(LOCKER, "uncx_v2", 7, DEPLOYER, amount, unlock, discovered),)
        return st  # chain at block 100, timestamp T0

    def test_fires_when_window_opens(self):
        st = self._state(unlock=T0 + 2 + 86400)
        ev = self.det(ctx_of(st), hdr(101, T0 + 2))
        assert ev is not None and ev.strength == CFG.detector_params["E1"]["severity"]
        assert ev.details["lp_share"] == pytest.approx(0.55) and ev.tx_hash is None

    def test_not_before_window(self):
        st = self._state(unlock=T0 + 3 * 86400)
        assert self.det(ctx_of(st), hdr(101, T0 + 2)) is None

    def test_fires_once_if_already_open_at_start(self):
        st = self._state(unlock=T0 + 3600)  # window opened 23 h before monitoring
        assert self.det(ctx_of(st), hdr(101, T0 + 2)) is not None
        st.apply(hdr(101, T0 + 2))
        assert self.det(ctx_of(st), hdr(102, T0 + 4)) is None

    def test_does_not_refire_on_later_blocks(self):
        st = self._state(unlock=T0 + 2 + 86400)
        st.apply(hdr(101, T0 + 2))
        assert self.det(ctx_of(st), hdr(102, T0 + 4)) is None

    def test_small_lock_ignored(self):
        st = self._state(unlock=T0 + 2 + 86400, amount=10 * E18)  # 1 % of LP
        assert self.det(ctx_of(st), hdr(101, T0 + 2)) is None

    def test_lock_discovered_later_fires_on_next_block_only(self):
        st = self._state(unlock=T0 + 3600)
        st.tokens[TOKEN].locks = ()
        for n in range(101, 151):
            st.apply(hdr(n, T0 + 2 * (n - 100)))
        lk = LockInfo(LOCKER, "uncx_v2", 9, DEPLOYER, 550 * E18, T0 + 3600, 150)
        st.apply(LockSnapshot(TOKEN, 150, T0 + 100, (lk,), (LOCKER,)))
        assert self.det(ctx_of(st), hdr(151, T0 + 102)) is not None
        st.apply(hdr(151, T0 + 102))
        assert self.det(ctx_of(st), hdr(152, T0 + 104)) is None

    def test_refresh_keeps_discovery_block(self):
        st = self._state(unlock=T0 + 3600, discovered=50)
        again = LockInfo(LOCKER, "uncx_v2", 7, DEPLOYER, 550 * E18, T0 + 3600, 120)
        st.apply(LockSnapshot(TOKEN, 120, T0, (again,), (LOCKER,)))
        assert st.tokens[TOKEN].locks[0].discovered_block == 50

    def test_failed_locker_keeps_old_locks(self):
        st = self._state(unlock=T0 + 3600)
        st.apply(LockSnapshot(TOKEN, 120, T0, (), ()))  # locker not queried (read failed)
        assert len(st.tokens[TOKEN].locks) == 1
        st.apply(LockSnapshot(TOKEN, 121, T0, (), (LOCKER,)))  # queried: lock gone (withdrawn)
        assert st.tokens[TOKEN].locks == ()


# =============================================================== E2b


class TestE2bMassSell:
    det = det("E2b")

    def test_mass_sell_fires(self):
        st = make_state()
        ev = self.det(ctx_of(st), tx(DEPLOYER, sell_logs(DEPLOYER, 25_000 * E18, E18)))
        assert ev is not None and ev.detector == "E2b" and ev.strength == pytest.approx(0.95)

    def test_moderate_sell_does_not(self):
        st = make_state()
        assert self.det(ctx_of(st), tx(DEPLOYER, sell_logs(DEPLOYER, 10_000 * E18, E18))) is None

    def test_fires_on_every_mass_sell_not_only_first(self):
        st = make_state()
        st.apply(tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18)))  # first (test) sell
        assert self.det(ctx_of(st), tx(DEPLOYER, sell_logs(DEPLOYER, 50_000 * E18, E18))) is not None

    def test_unlinked_ignored(self):
        st = make_state()
        assert self.det(ctx_of(st), tx(RANDO, sell_logs(RANDO, 40_000 * E18, E18))) is None

    def test_no_band_gap_every_sell_size_is_covered(self):
        eng = make_engine()
        eng.detectors = [DETS["E2"], DETS["E2b"]]
        first = eng.process(tx(DEPLOYER, sell_logs(DEPLOYER, 10_000 * E18, E18)))  # 10 %, first sell
        assert [(e.detector, e.strength) for e in first] == [("E2", 1.0)]
        again = eng.process(tx(DEPLOYER, sell_logs(DEPLOYER, 9_000 * E18, E18)))  # 10 % of 90k, repeat
        assert [e.detector for e in again] == ["E2"] and 0.3 < again[0].strength < 1.0
        big = eng.process(tx(DEPLOYER, sell_logs(DEPLOYER, 30_000 * E18, E18)))  # 37 % repeat
        assert [e.detector for e in big] == ["E2b"]


# =============================================================== E2c


class TestE2cCumulative:
    def _sell(self, eng, frac, off):
        bal = eng.state.tokens[TOKEN].balances[DEPLOYER]
        t = dataclasses.replace(tx(DEPLOYER, sell_logs(DEPLOYER, int(bal * frac), E18), block=1000 + off),
                                timestamp=T0 + 2 * off)  # fmt: skip
        return eng.process(t)

    def test_three_six_percent_sells_fire_e2c_and_arm(self):
        """Spec case: 6 %, 6 %, 6 % → ≈ 17 % of the starting balance sold, ≈ 20.4 % of what is left."""
        st = make_state(monitoring_started_at_ts=T0 - 10**8)  # mature watch: no young-watch discount
        st.block_number, st.timestamp = 1000, T0
        eng = Engine(st, [DETS["E2"], DETS["E2b"], DETS["E2c"]], amm=AMM, strict=True)
        scorer = Scorer(CFG, st)
        out = []
        for i in range(3):
            evs = self._sell(eng, 0.06, 60 * i)
            out.append([e.detector for e in evs])
            for e in evs:
                scorer.add(e)
        assert out == [["E2"], ["E2"], ["E2", "E2c"]]
        assert len(st.tokens[TOKEN].sells[DEPLOYER]) == 3
        assert scorer.states[TOKEN] in (RiskState.ARMED, RiskState.EXIT_NOW)

    def test_e2c_details_and_severity(self):
        eng = Engine(make_state(), [DETS["E2c"]], amm=AMM, strict=True)
        evs = [self._sell(eng, 0.06, 60 * i) for i in range(3)]
        assert evs[:2] == [[], []]
        ev = evs[2][0]
        assert ev.details["cum_frac_of_start"] == pytest.approx(1 - 0.94**3, rel=1e-6)  # ≈ 16.9 %
        assert ev.details["cum_frac_of_remaining"] == pytest.approx((1 - 0.94**3) / 0.94**3, rel=1e-6)  # ≈ 20.4 %
        assert ev.strength == pytest.approx(ev.details["cum_frac_of_remaining"] / 0.40)

    def test_window_expiry_and_single_big_sell(self):
        eng = Engine(make_state(), [DETS["E2c"]], amm=AMM, strict=True)
        assert self._sell(eng, 0.30, 0) == []  # one sell: E2b's job (min_sells = 2)
        assert self._sell(eng, 0.06, 7 * 3600 // 2) == []  # 7 h later: the 30 % sell left the window
        assert self._sell(eng, 0.06, 7 * 3600 // 2 + 30) == []  # 2 × 6 %: ≈ 12.8 % of what is left

    def test_fires_again_only_per_step(self):
        eng = Engine(make_state(), [DETS["E2c"]], amm=AMM, strict=True)
        fired = [bool(self._sell(eng, 0.05, 30 * i)) for i in range(12)]
        assert fired.count(True) >= 2 and fired.count(True) < 12 and not any(fired[:3])


# =============================================================== E3


class TestE3Distribution:
    det = det("E3")

    def _state(self, **kw):
        st = make_state(balances={DEPLOYER: 300_000 * E18, PAIR: 500_000 * E18, INSIDER: 40_000 * E18}, **kw)
        st.tokens[TOKEN].history_complete = True
        return st

    def _dist(self, recipients, amount=75_000 * E18, src=DEPLOYER, block=200, ts=None):
        logs = [TransferLog(TOKEN, i, src, w, amount) for i, w in enumerate(recipients)]
        t = tx(src, logs, to=TOKEN, block=block)
        return dataclasses.replace(t, timestamp=ts) if ts is not None else t

    def test_one_tx_to_three_fresh_wallets_fires(self):
        st = self._state()
        ev = self.det(ctx_of(st), self._dist([W1, W2, W3]))
        assert ev is not None and ev.strength == pytest.approx(1.0)
        assert ev.details["supply_frac"] == pytest.approx(0.225) and ev.details["wallets"] == sorted([W1, W2, W3])

    def test_across_txs_fires_on_threshold_then_not_again(self):
        st = self._state()
        for i, w in enumerate([W1, W2]):
            t = self._dist([w], block=200 + i)
            assert self.det(ctx_of(st), t) is None
            st.apply(t)
        t3 = self._dist([W3], block=210)
        assert self.det(ctx_of(st), t3) is not None
        st.apply(t3)
        assert self.det(ctx_of(st), self._dist([W4], amount=1_000 * E18, block=211)) is None

    def test_below_supply_threshold(self):
        st = self._state()
        assert self.det(ctx_of(st), self._dist([W1, W2, W3], amount=60_000 * E18)) is None  # 18 %

    def test_old_wallets_are_not_fresh(self):
        st = self._state()
        dist = self._dist([W1, W2, W3], block=100_000)
        st.tokens[TOKEN].first_seen_ts[W1] = dist.timestamp - 5 * 3600  # held the token before the 4 h window
        assert self.det(ctx_of(st), dist) is None
        st.tokens[TOKEN].first_seen_ts[W1] = dist.timestamp - 200  # first seen 200 s ago: fresh
        assert self.det(ctx_of(st), dist) is not None

    def test_receipts_outside_window_do_not_count(self):
        st = self._state()
        for i, w in enumerate([W1, W2]):
            t = self._dist([w], block=200 + i, ts=T0)
            st.apply(t)
        late = self._dist([W3], block=200 + 9000, ts=T0 + 5 * 3600)  # 5 h later; window is 4 h
        assert self.det(ctx_of(st), late) is None

    def test_strength_drops_with_hops(self):
        st = self._state()
        ev = self.det(ctx_of(st), self._dist([W1, W2, W3], amount=75_000 * E18 // 2, src=INSIDER))
        # INSIDER holds only 40k: give it more first
        assert ev is None
        st.tokens[TOKEN].balances[INSIDER] = 300_000 * E18
        ev = self.det(ctx_of(st), self._dist([W1, W2, W3], src=INSIDER))
        assert ev is not None and ev.strength == pytest.approx(0.8)  # recipients at 2 hops

    def test_unverified_freshness_halves_strength(self):
        st = self._state()
        st.tokens[TOKEN].history_complete = False
        ev = self.det(ctx_of(st), self._dist([W1, W2, W3]))
        assert ev is not None and ev.strength == pytest.approx(0.5) and not ev.details["freshness_verified"]

    def test_unlinked_sender_ignored(self):
        st = self._state()
        st.tokens[TOKEN].balances[RANDO] = 900_000 * E18
        assert self.det(ctx_of(st), self._dist([W1, W2, W3], src=RANDO)) is None


# =============================================================== E6


def _removal_logs(holder, lp):
    return [
        TransferLog(PAIR, 0, holder, PAIR, lp),
        TransferLog(PAIR, 1, PAIR, ZERO, lp),
        TransferLog(TOKEN, 2, PAIR, holder, 1_000 * E18),
        TransferLog(WETH, 3, PAIR, holder, E18),
        SyncLog(PAIR, 4, 1, 1),
        BurnLog(PAIR, 5, ROUTER, 1_000 * E18, E18, holder),
    ]


class TestE6LiquidityLeaving:
    det = det("E6")

    def _state(self):
        return make_state(lp_balances={DEPLOYER: 400 * E18, LOCKER: 550 * E18, RANDO: 50 * E18},
                          lp_total_supply=1_000 * E18)  # fmt: skip

    def test_lp_withdrawn_from_locker(self):
        st = self._state()
        ev = self.det(ctx_of(st), tx(DEPLOYER, [TransferLog(PAIR, 0, LOCKER, DEPLOYER, 550 * E18)], to=LOCKER))
        assert ev is not None and ev.details["reason"] == "lp_left_locker" and ev.strength == 1.0

    def test_remove_liquidity_burn(self):
        st = self._state()
        ev = self.det(ctx_of(st), tx(DEPLOYER, _removal_logs(DEPLOYER, 400 * E18)))
        assert ev is not None and ev.details["reason"] == "liquidity_removed"
        assert ev.details["lp_share"] == pytest.approx(0.4)

    def test_liquidity_add_is_not_a_removal(self):
        st = self._state()
        add = [
            TransferLog(TOKEN, 0, DEPLOYER, PAIR, 1_000 * E18),
            TransferLog(WETH, 1, DEPLOYER, PAIR, E18),
            TransferLog(PAIR, 2, ZERO, DEPLOYER, 100 * E18),
            SyncLog(PAIR, 3, 1, 1),
            MintLog(PAIR, 4, ROUTER, 1_000 * E18, E18),
        ]
        assert self.det(ctx_of(st), tx(DEPLOYER, add)) is None

    def test_lp_moved_between_holders_without_burn_is_not_e6(self):
        st = self._state()
        assert self.det(ctx_of(st), tx(DEPLOYER, [TransferLog(PAIR, 0, DEPLOYER, FRESH, 400 * E18)], to=PAIR)) is None

    def test_lock_creation_is_not_e6(self):
        st = self._state()
        assert self.det(ctx_of(st), tx(DEPLOYER, [TransferLog(PAIR, 0, DEPLOYER, LOCKER, 400 * E18)], to=LOCKER)) is None

    def test_small_removal_ignored(self):
        st = self._state()
        assert self.det(ctx_of(st), tx(RANDO, _removal_logs(RANDO, 10 * E18))) is None  # 1 %

    def test_pending_remove_liquidity_eth(self):
        st = self._state()
        sel = abi.selector("removeLiquidityETH(address,uint256,uint256,uint256,address,uint256)")
        data = abi.encode_call(sel, ["address", "uint256", "uint256", "uint256", "address", "uint256"],
                               [TOKEN, 400 * E18, 0, 0, DEPLOYER, 2**32])  # fmt: skip
        ev = self.det(ctx_of(st), tx(DEPLOYER, to=ROUTER, input=data, pending=True))
        assert ev is not None and ev.details["reason"] == "pending_remove_liquidity"
        other = abi.encode_call(sel, ["address", "uint256", "uint256", "uint256", "address", "uint256"],
                                [RANDO, 400 * E18, 0, 0, DEPLOYER, 2**32])  # fmt: skip
        assert self.det(ctx_of(st), tx(DEPLOYER, to=ROUTER, input=other, pending=True)) is None

    def test_pending_then_confirmed_dedupes(self):
        eng = make_engine(self._state())
        eng.detectors = [DETS["E6"]]
        sel = abi.selector("removeLiquidity(address,address,uint256,uint256,uint256,address,uint256)")
        data = abi.encode_call(sel, ["address", "address", "uint256", "uint256", "uint256", "address", "uint256"],
                               [TOKEN, WETH, 400 * E18, 0, 0, DEPLOYER, 2**32])  # fmt: skip
        h = "0x" + "e6" * 32
        assert len(eng.process(tx(DEPLOYER, to=ROUTER, input=data, pending=True, hash=h))) == 1
        assert eng.process(tx(DEPLOYER, _removal_logs(DEPLOYER, 400 * E18), hash=h)) == []


# =============================================================== E8


class TestE8BurstFunding:
    det = det("E8")

    def _fund(self, wallet, block, funder=DEPLOYER):
        return tx(funder, to=wallet, value=E18 // 100, block=block)

    def test_third_fresh_wallet_within_window_fires_once(self):
        st = make_state()
        for i, w in enumerate([W1, W2]):
            t = self._fund(w, 200 + i)
            assert self.det(ctx_of(st), t) is None
            st.apply(t)
        t3 = self._fund(W3, 205)
        ev = self.det(ctx_of(st), t3)
        assert ev is not None and ev.strength == pytest.approx(0.5) and ev.details["wallets"] == sorted([W1, W2, W3])
        st.apply(t3)
        assert self.det(ctx_of(st), self._fund(W4, 206)) is None  # same burst

    def test_seen_wallets_do_not_count(self):
        st = make_state()
        st.seen.add(W2)
        for i, w in enumerate([W1, W2]):
            st.apply(self._fund(w, 200 + i))
        assert self.det(ctx_of(st), self._fund(W3, 202)) is None

    def test_window_is_seconds_of_chain_time(self):
        st = make_state()
        st.apply(self._fund(W1, 200))
        st.apply(self._fund(W2, 201))
        assert self.det(ctx_of(st), self._fund(W3, 230)) is not None  # W1 exactly 60 s earlier: inside window_s
        st = make_state()
        st.apply(self._fund(W1, 200))
        st.apply(self._fund(W2, 201))
        assert self.det(ctx_of(st), self._fund(W3, 232)) is None  # W1 64 s, W2 62 s earlier: outside 60 s

    def test_funder_must_be_insider(self):
        st = make_state()
        for i, w in enumerate([W1, W2]):
            st.apply(self._fund(w, 200 + i, funder=RANDO))
        assert self.det(ctx_of(st), self._fund(W3, 202, funder=RANDO)) is None

    def test_contract_calls_are_not_funding(self):
        st = make_state()
        assert self.det(ctx_of(st), tx(DEPLOYER, to=W1, value=E18, input="0xdeadbeef")) is None


def test_seen_set_is_fifo_capped():
    from dev_radar.state import SeenSet

    s = SeenSet(3)
    for a in (W1, W2, W3, W1, W4):  # W1 re-insert is a no-op (insert-only)
        s.add(a)
    assert len(s) == 3 and W1 not in s and {W2, W3, W4} <= {a for a in (W2, W3, W4) if a in s}


# ============================================================ E9 disabled


def test_disabled_canary_never_fires_and_resets_baseline():
    e9 = BoundDetector(REGISTRY["E9"], P["E9"])
    st = make_state()
    st.apply(reading(101, 1_000 * E18, 10**17))
    off = dataclasses.replace(reading(102, 1_000 * E18, None), disabled_reason="allowance_short")
    assert e9(ctx_of(st), off) is None  # would otherwise be "quote reverts" at 1.0
    st.apply(off)
    assert st.tokens[TOKEN].last_canary is None
    low = reading(103, 1_000 * E18, 10**16)  # −90 % vs. the old baseline: must NOT fire
    assert e9(ctx_of(st), low) is None
    st.apply(low)
    assert e9(ctx_of(st), reading(104, 1_000 * E18, 5 * 10**15)) is not None  # new baseline works


def test_fresh_wallet_from_funding_is_linked_and_seen():
    st = make_state()
    st.apply(tx(DEPLOYER, to=FRESH, value=E18))
    st.apply(tx(FRESH, to=FRESH2, value=E18 // 2))
    ts = st.tokens[TOKEN]
    assert ts.linked[FRESH] == 1 and ts.linked[FRESH2] == 2
    assert FRESH in st.seen and FRESH2 in st.seen
    assert [f.was_fresh for f in ts.fundings] == [True, True]
