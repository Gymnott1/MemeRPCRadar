"""E3: distribution. ≥N fresh deployer-linked wallets together receive more
than min_supply_frac of supply within window_s.

"Linked" uses the same funding/transfer hop graph as E2, applied to this tx's
transfers as well (a deployer → new wallet transfer links that wallet). "Fresh"
means the wallet's first token Transfer falls inside the window. That comes
from the reconstructed token history when it is complete; otherwise freshness
is unproven and strength is scaled by unverified_factor. Fires once, on the tx
that makes the condition true.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

from ..flows import propagate_links, transfers_of
from ..types import Evidence, ObsKind, TransferLog, Tx
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    window_s: float
    min_wallets: int
    min_supply_frac: float
    depth_discount: float
    unverified_factor: float


@register("E3", name="distribution to fresh linked wallets", consumes={ObsKind.TX}, params=Params)
def detect(ctx: DetectorContext, tx: Tx, p: Params) -> Evidence | None:
    ts, chain = ctx.token, ctx.chain
    if ts.total_supply <= 0 or tx.block_number is None:
        return None
    infra = ts.infra(chain.router, chain.known_lockers)
    linked = {**ts.linked, **propagate_links(ts.linked, transfers_of(tx, ts.token), infra, chain.max_link_depth)}

    inflow: dict[str, int] = defaultdict(int)
    for lg in tx.logs:
        if isinstance(lg, TransferLog) and lg.address == ts.token and linked.get(lg.dst, 0) > 0 and lg.dst not in infra:
            inflow[lg.dst] += lg.value
    if not inflow:
        return None

    window_start = tx.timestamp - p.window_s
    before: dict[str, int] = defaultdict(int)
    for r in ts.receipts:
        if r.timestamp >= window_start:
            before[r.wallet] += r.amount
    after = dict(before)
    for w, v in inflow.items():
        after[w] = after.get(w, 0) + v

    def fresh(w: str) -> bool:
        first = ts.first_seen_ts.get(w)
        return first is None or first >= window_start

    def qualifying(totals: dict[str, int]) -> tuple[list[str], int]:
        wallets = [w for w, v in totals.items() if v > 0 and fresh(w)]
        return wallets, sum(totals[w] for w in wallets)

    def meets(wallets: list[str], amount: int) -> bool:
        return len(wallets) >= p.min_wallets and amount > p.min_supply_frac * ts.total_supply

    if meets(*qualifying(before)):
        return None  # already distributed: fired (or would have) earlier
    wallets, amount = qualifying(after)
    if not meets(wallets, amount):
        return None

    n = len(wallets)
    mean_depth = sum(linked[w] for w in wallets) / n
    strength = min(1.0, n / p.min_wallets) * p.depth_discount ** max(0.0, mean_depth - 1)
    if not ts.history_complete:
        strength *= p.unverified_factor
    frac = amount / ts.total_supply
    return evidence(
        "E3", ctx, tx, strength,
        f"distribution: {n} fresh linked wallets received {frac:.1%} of supply within {p.window_s / 3600:.0f} h",
        wallets=sorted(wallets), supply_frac=frac, mean_depth=mean_depth,
        freshness_verified=ts.history_complete,
    )  # fmt: skip
