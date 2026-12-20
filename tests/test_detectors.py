"""Detector unit tests: pure (state, obs) → Evidence | None."""

from __future__ import annotations

import pytest

from dev_radar.detectors import DetectorContext
from dev_radar.listener import abi
from dev_radar.types import TransferLog
from helpers import (
    AGG, AMM, DEPLOYER, E2_PARAMS, E4_PARAMS, E9_PARAMS, E18, FRESH, INSIDER, LOCKER, PAIR,
    RANDO, ROUTER, TOKEN, add_liquidity_logs, approval, bound, make_state, reading, sell_logs, tx,
)  # fmt: skip


def ctx_of(state):
    return DetectorContext(state, state.tokens[TOKEN], AMM)


# =============================================================== E2


class TestE2FirstSell:
    det = bound("E2", E2_PARAMS)

    def test_deployer_test_sell_in_band_fires_full_strength(self):
        state = make_state()
        ev = self.det(ctx_of(state), tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18 // 10)))  # 1 %
        assert ev is not None
        assert ev.detector == "E2" and ev.strength == 1.0
        assert ev.details["seller"] == DEPLOYER
        assert ev.details["fraction"] == pytest.approx(0.01)

    def test_insider_strength_discounted_by_depth(self):
        state = make_state()
        ev = self.det(ctx_of(state), tx(INSIDER, sell_logs(INSIDER, 400 * E18, E18 // 20)))  # 1 % of 40k
        assert ev is not None and ev.strength == pytest.approx(0.8)

    def test_below_min_frac_does_not_fire(self):
        state = make_state()
        assert self.det(ctx_of(state), tx(DEPLOYER, sell_logs(DEPLOYER, 100 * E18, E18))) is None  # 0.1 %

    @pytest.mark.parametrize("amount", [500 * E18, 10_000 * E18, 60_000 * E18])  # 0.5 %, 10 %, 60 %
    def test_first_sell_is_full_severity_at_any_size(self, amount):
        state = make_state()
        ev = self.det(ctx_of(state), tx(DEPLOYER, sell_logs(DEPLOYER, amount, E18)))
        assert ev is not None and ev.strength == 1.0 and ev.details["first_sell"]

    def test_unlinked_seller_ignored(self):
        state = make_state()
        assert self.det(ctx_of(state), tx(RANDO, sell_logs(RANDO, 1_000 * E18, E18))) is None

    def test_repeat_sells_are_log_scaled_and_repeat_mass_sells_left_to_e2b(self):
        state = make_state()
        first = tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18))
        assert self.det(ctx_of(state), first).strength == 1.0
        state.apply(first)
        assert DEPLOYER in state.tokens[TOKEN].sold
        bal = state.tokens[TOKEN].balances[DEPLOYER]

        def repeat(frac):
            return self.det(ctx_of(state), tx(DEPLOYER, sell_logs(DEPLOYER, int(bal * frac), E18)))

        assert repeat(0.004) is None  # below 0.5 %
        assert repeat(0.005).strength == pytest.approx(0.3)
        assert repeat(0.20).strength == pytest.approx(1.0)
        mid = repeat(0.0316)  # geometric midpoint of 0.5 % … 20 %
        assert mid.strength == pytest.approx(0.65, abs=0.01) and not mid.details["first_sell"]
        assert repeat(0.25) is None  # > 20 %: E2b's

    def test_sell_via_aggregator_attributed_to_seller(self):
        state = make_state()
        ev = self.det(ctx_of(state), tx(DEPLOYER, sell_logs(DEPLOYER, 2_000 * E18, E18, via=AGG), to=AGG))
        assert ev is not None and ev.details["seller"] == DEPLOYER

    def test_liquidity_add_is_not_a_sell(self):
        state = make_state()
        assert self.det(ctx_of(state), tx(DEPLOYER, add_liquidity_logs(DEPLOYER, 1_000 * E18, E18, E18))) is None

    def test_plain_transfer_to_pair_without_swap_is_not_a_sell(self):
        state = make_state()
        t = tx(DEPLOYER, [TransferLog(TOKEN, 0, DEPLOYER, PAIR, 1_000 * E18)])
        assert self.det(ctx_of(state), t) is None

    def test_unknown_balance_skipped(self):
        state = make_state()
        state.tokens[TOKEN].linked[FRESH] = 1  # linked but no tracked balance
        assert self.det(ctx_of(state), tx(FRESH, sell_logs(FRESH, 10 * E18, E18))) is None

    def test_wallet_linked_by_native_funding_then_test_sells(self):
        state = make_state()
        state.apply(tx(DEPLOYER, to=FRESH, value=E18 // 100))  # gas funding: FRESH now 1 hop
        state.apply(tx(DEPLOYER, [TransferLog(TOKEN, 0, DEPLOYER, FRESH, 20_000 * E18)], to=TOKEN))
        ev = self.det(ctx_of(state), tx(FRESH, sell_logs(FRESH, 200 * E18, E18 // 50)))  # 1 %
        assert ev is not None and ev.strength == pytest.approx(0.8)


# =============================================================== E4


class TestE4LpApprove:
    det = bound("E4", E4_PARAMS)

    def test_confirmed_approval_by_deployer_fires(self):
        state = make_state()
        ev = self.det(ctx_of(state), tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 2**256 - 1)], to=PAIR))
        assert ev is not None and ev.strength == 1.0  # 90 % of LP, linked
        assert ev.details["spender_is_router"] is True and ev.details["pending"] is False

    def test_small_lp_holder_ignored(self):
        state = make_state()  # RANDO holds 1 % of LP < 2 %
        assert self.det(ctx_of(state), tx(RANDO, [approval(RANDO, ROUTER, 10**30)], to=PAIR)) is None

    def test_unlinked_holder_strength_reduced(self):
        state = make_state(lp_balances={DEPLOYER: 800 * E18, RANDO: 100 * E18})  # RANDO 10 %
        ev = self.det(ctx_of(state), tx(RANDO, [approval(RANDO, ROUTER, 10**30)], to=PAIR))
        assert ev is not None and ev.strength == pytest.approx(0.10 / 0.25 * 0.5)

    def test_revocation_ignored(self):
        state = make_state()
        assert self.det(ctx_of(state), tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 0)], to=PAIR)) is None

    def test_approval_on_the_token_itself_is_not_lp(self):
        state = make_state()
        t = tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 10**30, address=TOKEN)], to=TOKEN)
        assert self.det(ctx_of(state), t) is None

    def test_pending_approve_calldata_fires(self):
        state = make_state()
        data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 2**256 - 1])
        ev = self.det(ctx_of(state), tx(DEPLOYER, to=PAIR, input=data, pending=True))
        assert ev is not None and ev.details["pending"] is True and ev.block_number is None

    def test_pending_permit_calldata_fires(self):
        state = make_state()
        body = b"".join(
            v.to_bytes(32, "big")
            for v in (int(DEPLOYER, 16), int(ROUTER, 16), 900 * E18, 2**32, 27, 1, 2)
        )
        data = abi.SEL_PERMIT + body.hex()
        ev = self.det(ctx_of(state), tx(ROUTER, to=PAIR, input=data, pending=True))
        assert ev is not None and ev.details["owner"] == DEPLOYER

    def test_pending_approve_to_other_contract_ignored(self):
        state = make_state()
        data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 1])
        assert self.det(ctx_of(state), tx(DEPLOYER, to=TOKEN, input=data, pending=True)) is None

    def test_locker_held_lp_counts_as_holder(self):
        state = make_state(lp_balances={LOCKER: 950 * E18})
        ev = self.det(ctx_of(state), tx(LOCKER, [approval(LOCKER, ROUTER, 10**30)], to=PAIR))
        assert ev is not None  # unlinked → reduced strength, but still evidence
        assert ev.strength == pytest.approx(0.5)


# =============================================================== E9


class TestE9Canary:
    det = bound("E9", E9_PARAMS)
    R = (500_000 * E18, 50 * E18)

    def _with_prev(self, prev):
        state = make_state()
        state.apply(prev)
        return state

    def test_no_previous_reading_no_evidence(self):
        assert self.det(ctx_of(make_state()), reading(101, E18, 10**16)) is None

    def test_drop_fires_scaled(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17))
        ev = self.det(ctx_of(state), reading(102, 1_000 * E18, 8 * 10**16))  # −20 %
        assert ev is not None
        assert ev.details["drop"] == pytest.approx(0.20)
        assert ev.strength == pytest.approx(0.20 / 0.5)
        assert ev.block_number == 102 and ev.tx_hash is None

    def test_small_drop_ignored(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17))
        assert self.det(ctx_of(state), reading(102, 1_000 * E18, 98 * 10**15)) is None  # −2 %

    def test_rise_ignored(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17))
        assert self.det(ctx_of(state), reading(102, 1_000 * E18, 2 * 10**17)) is None

    def test_sell_starts_reverting_is_full_strength(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17, sell_reverted=False))
        ev = self.det(ctx_of(state), reading(102, 1_000 * E18, 10**17, sell_reverted=True))
        assert ev is not None and ev.strength == 1.0 and ev.details["reason"] == "sell_reverts"

    def test_persistent_revert_is_edge_triggered(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17, sell_reverted=True))
        assert self.det(ctx_of(state), reading(102, 1_000 * E18, 10**17, sell_reverted=True)) is None

    def test_quote_starts_reverting_is_full_strength(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17))
        ev = self.det(ctx_of(state), reading(102, 1_000 * E18, None))
        assert ev is not None and ev.strength == 1.0 and ev.details["reason"] == "quote_reverts"

    def test_sim_not_run_is_not_a_revert(self):
        state = self._with_prev(reading(101, 1_000 * E18, 10**17, sell_reverted=None))
        assert self.det(ctx_of(state), reading(102, 1_000 * E18, 10**17, sell_reverted=None)) is None

    def test_position_size_change_compared_at_old_reserves(self):
        from dev_radar.sim.amm import get_amount_out

        prev_out = get_amount_out(1_000 * E18, *self.R)
        state = self._with_prev(reading(101, 1_000 * E18, prev_out, reserves=self.R))
        # We doubled our position; reserves unchanged → no real drop even though rate fell.
        cur_out = get_amount_out(2_000 * E18, *self.R)
        assert self.det(ctx_of(state), reading(102, 2_000 * E18, cur_out, reserves=self.R)) is None

    def test_reading_for_other_token_ignored(self):
        from dataclasses import replace

        state = self._with_prev(reading(101, 1_000 * E18, 10**17))
        other = replace(reading(102, 1_000 * E18, 10**15), token=RANDO)
        assert self.det(ctx_of(state), other) is None
