"""E8: burst funding. One insider wallet (deployer or linked) gas-funds at least
min_wallets never-seen addresses within window_s seconds of chain time.

"Never-seen" means absent from the chain-wide SeenSet: seeded from the
reconstructed token history, then grown from every confirmed tx we process
(insert-only, FIFO-capped). A plain native transfer (no calldata) to a
never-seen address is treated as funding a fresh EOA. Fires once per burst,
on the funding that reaches the threshold.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..flows import is_plain_native_transfer
from ..types import Evidence, ObsKind, Tx
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    severity: float
    window_s: float
    min_wallets: int


@register("E8", name="burst funding of fresh wallets", consumes={ObsKind.TX}, params=Params)
def detect(ctx: DetectorContext, tx: Tx, p: Params) -> Evidence | None:
    ts, chain = ctx.token, ctx.chain
    if tx.block_number is None or not is_plain_native_transfer(tx):
        return None
    funder, wallet = tx.sender, tx.to
    if funder not in ts.linked or wallet in chain.seen or wallet in ts.infra(chain.router, chain.known_lockers):
        return None
    since = tx.timestamp - p.window_s
    prior = {f.wallet for f in ts.fundings if f.funder == funder and f.was_fresh and f.timestamp >= since}
    prior.discard(wallet)
    if len(prior) >= p.min_wallets or len(prior) + 1 < p.min_wallets:
        return None  # either already reported for this burst, or not there yet
    wallets = sorted(prior | {wallet})
    depth = ts.linked[funder]
    return evidence(
        "E8", ctx, tx, p.severity,
        f"burst funding: {'deployer' if depth == 0 else 'linked wallet'} {funder} gas-funded "
        f"{len(wallets)} never-seen wallets within {p.window_s:.0f} s",
        funder=funder, funder_depth=depth, wallets=wallets,
    )  # fmt: skip
