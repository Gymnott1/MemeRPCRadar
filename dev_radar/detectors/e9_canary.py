"""E9: canary. Our own simulated exit got worse, or stopped working, since the last block."""

from __future__ import annotations

from dataclasses import dataclass

from ..sim.amm import get_amount_out
from ..types import CanaryReading, Evidence, ObsKind
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    min_drop: float
    full_drop: float


def _baseline(prev: CanaryReading, cur: CanaryReading, fee_bps: int) -> float:
    """What last block would have paid for the *current* position size."""
    assert prev.quote_out is not None
    if cur.amount_in == prev.amount_in:
        return float(prev.quote_out)
    if prev.reserve_token and prev.reserve_quote:
        # Re-price at the old reserves, as a ratio so router fee quirks cancel out.
        old_at_cur = get_amount_out(cur.amount_in, prev.reserve_token, prev.reserve_quote, fee_bps)
        old_at_prev = get_amount_out(prev.amount_in, prev.reserve_token, prev.reserve_quote, fee_bps)
        if old_at_prev > 0:
            return prev.quote_out * old_at_cur / old_at_prev
    return prev.quote_out * cur.amount_in / prev.amount_in  # linear fallback


@register("E9", name="canary exit simulation", consumes={ObsKind.CANARY}, params=Params)
def detect(ctx: DetectorContext, r: CanaryReading, p: Params) -> Evidence | None:
    ts = ctx.token
    prev = ts.last_canary
    if r.token != ts.token or prev is None or r.disabled_reason is not None:
        return None  # disabled readings (e.g. allowance short) are never evidence

    if r.sell_reverted is True and prev.sell_reverted is False:
        return evidence("E9", ctx, r, 1.0, "simulated sell from our wallet now REVERTS (trap?)",
                        reason="sell_reverts", amount_in=r.amount_in)  # fmt: skip
    if r.quote_out is None:
        if prev.quote_out is not None:
            return evidence("E9", ctx, r, 1.0, "exit quote now reverts (pool drained/broken)",
                            reason="quote_reverts", amount_in=r.amount_in)  # fmt: skip
        return None
    if not prev.quote_out or not prev.amount_in or not r.amount_in:
        return None

    baseline = _baseline(prev, r, ctx.amm.fee_bps)
    if baseline <= 0:
        return None
    drop = 1.0 - r.quote_out / baseline
    if drop < p.min_drop:
        return None
    return evidence(
        "E9", ctx, r, drop / p.full_drop,
        f"exit value dropped {drop:.1%} since block {prev.block_number}",
        reason="exit_drop", drop=drop, quote_out=r.quote_out, baseline=baseline,
        prev_block=prev.block_number,
    )  # fmt: skip
