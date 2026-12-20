"""E6: liquidity leaving the pool.

Confirmed tx, either:
  - LP tokens leave a known locker (withdrawal after unlock), or
  - LP tokens go from a holder into the pair and the pair emits Burn
    (removeLiquidity, via the router or directly).
Pending tx: a router removeLiquidity* call naming our token.

A liquidity ADD (Mint, LP minted from address zero) never matches: the holder's
LP flow is positive and a tx with a Mint is excluded. Pending and confirmed
versions of the same tx dedupe on tx hash in the engine.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..flows import token_flows
from ..listener.decode import decode_remove_liquidity_call
from ..types import ZERO_ADDRESS, BurnLog, Evidence, MintLog, ObsKind, Tx
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    severity: float
    min_lp_share: float


def _candidates(ctx: DetectorContext, tx: Tx) -> list[tuple[str, str, int]]:
    """(reason, holder, LP amount) for each way this tx moves liquidity out."""
    ts, chain = ctx.token, ctx.chain
    if tx.pending:
        if tx.to != chain.router:
            return []
        call = decode_remove_liquidity_call(tx.input)
        if call is None or ts.token not in call[0]:
            return []
        return [("pending_remove_liquidity", tx.sender, call[1])]

    pair_logs = [lg for lg in tx.logs if lg.address == ts.pair]
    if any(isinstance(lg, MintLog) for lg in pair_logs):
        return []
    burned = any(isinstance(lg, BurnLog) for lg in pair_logs)
    lockers = set(ts.watch.lockers) | chain.known_lockers
    out = []
    for holder, delta in token_flows(tx, ts.pair).items():
        if delta >= 0 or holder in (ts.pair, ZERO_ADDRESS):
            continue
        if holder in lockers:
            out.append(("lp_left_locker", holder, -delta))
        elif burned:
            out.append(("liquidity_removed", holder, -delta))
    return out


@register("E6", name="liquidity leaving", consumes={ObsKind.TX, ObsKind.PENDING_TX}, params=Params)
def detect(ctx: DetectorContext, tx: Tx, p: Params) -> Evidence | None:
    ts = ctx.token
    if ts.lp_total_supply <= 0:
        return None
    scored = [(amt / ts.lp_total_supply, reason, holder, amt) for reason, holder, amt in _candidates(ctx, tx)]
    scored = [c for c in scored if c[0] >= p.min_lp_share]
    if not scored:
        return None
    share, reason, holder, amount = max(scored)
    total = sum(c[0] for c in scored)
    label = {
        "lp_left_locker": "LP withdrawn from locker",
        "liquidity_removed": "liquidity removed (LP burned)",
        "pending_remove_liquidity": "PENDING removeLiquidity",
    }[reason]
    return evidence(
        "E6", ctx, tx, p.severity,
        f"{label}: {total:.1%} of LP by {holder}",
        reason=reason, holder=holder, lp_amount=amount, lp_share=total,
        linked=holder in ts.linked, pending=tx.pending,
    )  # fmt: skip
