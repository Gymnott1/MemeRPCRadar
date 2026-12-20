"""UniswapV2-style constant-product math (integer, matches the on-chain router)."""

from __future__ import annotations


def get_amount_out(amount_in: int, reserve_in: int, reserve_out: int, fee_bps: int = 30) -> int:
    """Output for an exact-input swap: UniswapV2Library.getAmountOut with fee in bps."""
    if amount_in <= 0 or reserve_in <= 0 or reserve_out <= 0:
        return 0
    a = amount_in * (10_000 - fee_bps)
    return a * reserve_out // (reserve_in * 10_000 + a)
