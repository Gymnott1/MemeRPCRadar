"""Pure transaction analysis shared by state.apply() and detectors."""

from __future__ import annotations

from collections import defaultdict

from .types import MintLog, SwapLog, TransferLog, Tx


def token_flows(tx: Tx, token: str) -> dict[str, int]:
    """Net change in `token` balance per address across all Transfer logs of the tx."""
    flows: dict[str, int] = defaultdict(int)
    for lg in tx.logs:
        if isinstance(lg, TransferLog) and lg.address == token:
            flows[lg.src] -= lg.value
            flows[lg.dst] += lg.value
    return dict(flows)


def is_sell(tx: Tx, pair: str, token_is_token0: bool) -> bool:
    """True if the tx swaps `token` INTO the pair (a sell) and is not an LP add."""
    sold = False
    for lg in tx.logs:
        if lg.address != pair:
            continue
        if isinstance(lg, MintLog):
            return False
        if isinstance(lg, SwapLog):
            amount_in = lg.amount0_in if token_is_token0 else lg.amount1_in
            sold = sold or amount_in > 0
    return sold


def is_plain_native_transfer(tx: Tx) -> bool:
    return tx.value > 0 and tx.to is not None and tx.input in ("0x", "")


def transfers_of(tx: Tx, token: str) -> list[tuple[str, str]]:
    """(src, dst) of every Transfer of `token` in the tx, in log order."""
    return [(lg.src, lg.dst) for lg in tx.logs if isinstance(lg, TransferLog) and lg.address == token]


def propagate_links(
    linked: dict[str, int],
    edges: list[tuple[str, str]],
    infra: frozenset[str],
    max_depth: int,
) -> dict[str, int]:
    """New or shortened link depths from applying `edges` (src → dst) in order.

    A dst becomes linked at src's depth + 1 if src is linked, dst is not infra,
    and the depth stays within max_depth. Pure: returns only the changes."""
    changes: dict[str, int] = {}
    for src, dst in edges:
        src_depth = changes.get(src, linked.get(src))
        if src_depth is None or dst is None or dst in infra:
            continue
        depth = src_depth + 1
        if depth <= max_depth and depth < changes.get(dst, linked.get(dst, max_depth + 1)):
            changes[dst] = depth
    return changes
