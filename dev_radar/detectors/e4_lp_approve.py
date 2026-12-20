"""E4: an LP holder approves (or permits) a spender on the LP token.

Removing UniV2 liquidity through the router needs an LP allowance, so this is
usually the step just before a pull. Pending txs are inspected too, when a
mempool is available. Blind spot: removeLiquidityWithPermit skips approve()
(E6 covers that path).
"""

from __future__ import annotations

from dataclasses import dataclass

from ..listener.decode import decode_approve_call, decode_permit_call
from ..types import ApprovalLog, Evidence, ObsKind, Tx
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    min_lp_share: float
    full_lp_share: float
    unlinked_factor: float


def _approvals(tx: Tx, pair: str) -> list[tuple[str, str, int]]:
    """(owner, spender, value) approvals on the LP token found in this tx."""
    if not tx.pending:
        return [
            (lg.owner, lg.spender, lg.value)
            for lg in tx.logs
            if isinstance(lg, ApprovalLog) and lg.address == pair
        ]
    if tx.to != pair:
        return []
    if (a := decode_approve_call(tx.input)) is not None:
        return [(tx.sender, a[0], a[1])]
    if (pm := decode_permit_call(tx.input)) is not None:
        return [pm]
    return []


@register("E4", name="LP-token approval by LP holder", consumes={ObsKind.TX, ObsKind.PENDING_TX}, params=Params)
def detect(ctx: DetectorContext, tx: Tx, p: Params) -> Evidence | None:
    ts = ctx.token
    best = None
    for owner, spender, value in _approvals(tx, ts.pair):
        if value == 0:
            continue  # revocation
        share = ts.lp_share(owner)
        if share < p.min_lp_share:
            continue
        linked = owner in ts.linked
        strength = min(1.0, share / p.full_lp_share) * (1.0 if linked else p.unlinked_factor)
        if best is None or strength > best[0]:
            best = (strength, owner, spender, value, share, linked)

    if best is None:
        return None
    strength, owner, spender, value, share, linked = best
    stage = "pending" if tx.pending else "confirmed"
    return evidence(
        "E4", ctx, tx, strength,
        f"{stage} LP approval by {'linked ' if linked else ''}holder {owner} ({share:.1%} of LP) to {spender}",
        owner=owner, spender=spender, value=value, lp_share=share, linked=linked,
        pending=tx.pending, spender_is_router=spender == ctx.chain.router,
    )  # fmt: skip
