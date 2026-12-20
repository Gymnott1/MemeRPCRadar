"""E1: an LP lock's unlock window opens (now ≥ unlock_time − window_s).

Locks come from LockSnapshot observations, read by per-locker adapters
(listener/locks.py). Lock times are never guessed: no adapter means no lock
and no E1. The detector fires once per lock: on the first block where the
window is open and it was not already open and known at the previous block.
That covers a lock that is already inside its window when monitoring starts.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..types import BlockHeader, Evidence, ObsKind
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    severity: float
    window_s: float
    min_lp_share: float


@register("E1", name="LP unlock window opening", consumes={ObsKind.BLOCK}, params=Params)
def detect(ctx: DetectorContext, hdr: BlockHeader, p: Params) -> Evidence | None:
    ts = ctx.token
    if ts.lp_total_supply <= 0:
        return None
    prev_ts, prev_block = ctx.chain.timestamp, ctx.chain.block_number
    opening = []
    for lk in ts.locks:
        share = lk.amount / ts.lp_total_supply
        start = lk.unlock_time - p.window_s
        if share < p.min_lp_share or hdr.timestamp < start:
            continue
        newly_open = prev_ts < start or lk.discovered_block >= prev_block
        if newly_open:
            opening.append((lk, share))
    if not opening:
        return None
    first = min(opening, key=lambda x: x[0].unlock_time)[0]
    total = sum(share for _, share in opening)
    hours = (first.unlock_time - hdr.timestamp) / 3600
    when = f"in {hours:.1f} h" if hours > 0 else f"{-hours:.1f} h AGO (withdrawable now)"
    return evidence(
        "E1", ctx, hdr, p.severity,
        f"LP unlock window open: {total:.1%} of LP ({first.provider} lock #{first.lock_id}) unlocks {when}",
        locks=[{"locker": lk.locker, "provider": lk.provider, "lock_id": lk.lock_id, "owner": lk.owner,
                "unlock_time": lk.unlock_time, "lp_share": share} for lk, share in opening],
        lp_share=total, unlock_time=first.unlock_time,
    )  # fmt: skip
