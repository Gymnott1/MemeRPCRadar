"""E2 family: sells by deployer-linked wallets.

- E2: every linked-wallet sell of at least min_frac (0.5 %) of holdings. The
  first-ever sell gets first_severity (1.0) at any size. A later sell is
  log-scaled from min_severity (0.3) at min_frac to 1.0 at max_frac (20 %).
  A later sell above max_frac belongs to E2b. Strength = severity ×
  depth_discount ** hops.
- E2b: any single sell above 20 % of holdings.
- E2c: cumulative selling in a rolling window, even when each sell is small.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from ..flows import is_sell, token_flows
from ..types import Evidence, ObsKind, Tx
from .base import DetectorContext, evidence, register


@dataclass(frozen=True)
class Params:
    min_frac: float
    max_frac: float
    depth_discount: float
    first_severity: float
    min_severity: float


def repeat_severity(frac: float, p: Params) -> float:
    """Log-scaled: min_severity at min_frac → 1.0 at max_frac."""
    x = math.log(frac / p.min_frac) / math.log(p.max_frac / p.min_frac)
    return p.min_severity + (1.0 - p.min_severity) * min(1.0, max(0.0, x))


@register("E2", name="linked-wallet sell", consumes={ObsKind.TX}, params=Params)
def detect(ctx: DetectorContext, tx: Tx, p: Params) -> Evidence | None:
    ts = ctx.token
    if not is_sell(tx, ts.pair, ts.token_is_token0):
        return None

    best = None
    for addr, delta in token_flows(tx, ts.token).items():
        depth = ts.linked.get(addr)
        if delta >= 0 or depth is None:
            continue
        balance = ts.balances.get(addr, 0)
        if balance <= 0:
            continue  # unknown holdings: cannot judge the fraction
        frac = -delta / balance
        if frac < p.min_frac:
            continue
        first = addr not in ts.sold
        if not first and frac > p.max_frac:
            continue  # a repeat mass sell is E2b's
        severity = p.first_severity if first else repeat_severity(frac, p)
        strength = severity * p.depth_discount**depth
        if best is None or strength > best[0]:
            best = (strength, addr, depth, frac, -delta, balance, first, severity)

    if best is None:
        return None
    strength, addr, depth, frac, amount, balance, first, severity = best
    who = "deployer" if depth == 0 else f"linked wallet ({depth} hop{'s' if depth > 1 else ''})"
    return evidence(
        "E2", ctx, tx, strength,
        f"{'first' if first else 'repeat'} sell by {who} {addr}: {min(frac, 1):.2%} of holdings",
        seller=addr, depth=depth, fraction=frac, amount=amount, balance_before=balance, first_sell=first,
        severity=severity,
    )  # fmt: skip


# ------------------------------------------------------------------ E2b


@dataclass(frozen=True)
class MassSellParams:
    min_frac: float
    severity: float


@register("E2b", name="linked-wallet mass sell", consumes={ObsKind.TX}, params=MassSellParams)
def detect_mass_sell(ctx: DetectorContext, tx: Tx, p: MassSellParams) -> Evidence | None:
    """Any single sell of > min_frac of a linked wallet's holdings (not just the first)."""
    ts = ctx.token
    if not is_sell(tx, ts.pair, ts.token_is_token0):
        return None
    best = None
    for addr, delta in token_flows(tx, ts.token).items():
        depth = ts.linked.get(addr)
        balance = ts.balances.get(addr, 0)
        if delta >= 0 or depth is None or balance <= 0:
            continue
        frac = -delta / balance
        if frac > p.min_frac and (best is None or frac > best[2]):
            best = (addr, depth, frac, -delta, balance)
    if best is None:
        return None
    addr, depth, frac, amount, balance = best
    return evidence(
        "E2b", ctx, tx, p.severity,
        f"mass sell by linked wallet {addr} ({depth} hop{'s' if depth != 1 else ''}): {min(frac, 1):.1%} of holdings",
        seller=addr, depth=depth, fraction=frac, amount=amount, balance_before=balance,
    )  # fmt: skip


# ------------------------------------------------------------------ E2c


@dataclass(frozen=True)
class CumulativeParams:
    window_s: int
    min_cum_frac: float  # fire above this cumulative fraction
    full_cum_frac: float  # severity = min(1, cum / full_cum_frac)
    step_frac: float  # fire again each time cum climbs another step above min_cum_frac
    min_sells: int  # sells in the window, this one included (a single big sell is E2b's)


def _bucket(cum: float, p: CumulativeParams) -> int:
    return -1 if cum <= p.min_cum_frac else int((cum - p.min_cum_frac) // p.step_frac)


@register("E2c", name="linked-wallet cumulative selling", consumes={ObsKind.TX}, params=CumulativeParams)
def detect_cumulative(ctx: DetectorContext, tx: Tx, p: CumulativeParams) -> Evidence | None:
    """Rolling-window cumulative selling by one linked wallet.

    cum = sold in the window / holdings left after this sell, so 3 × 6 % sells
    (≈ 18 % of the starting balance) give ≈ 22 % of what is left. Fires when cum
    first exceeds min_cum_frac, then once more per step_frac."""
    ts = ctx.token
    if not is_sell(tx, ts.pair, ts.token_is_token0):
        return None
    best = None
    for addr, delta in token_flows(tx, ts.token).items():
        depth = ts.linked.get(addr)
        balance = ts.balances.get(addr, 0)
        if delta >= 0 or depth is None or balance <= 0:
            continue
        window = [s for s in ts.sells.get(addr, ()) if s.timestamp > tx.timestamp - p.window_s]
        if len(window) + 1 < p.min_sells:
            continue
        prev_sold = sum(s.amount for s in window)
        sold = prev_sold - delta
        left_now = max(0, balance + delta)
        left_before = balance
        cum = math.inf if left_now == 0 else sold / left_now
        cum_prev = prev_sold / left_before
        if _bucket(cum, p) <= _bucket(cum_prev, p):
            continue
        start = window[0].balance_before if window else balance
        if best is None or cum > best[0]:
            best = (cum, addr, depth, sold, len(window) + 1, start)
    if best is None:
        return None
    cum, addr, depth, sold, n, start = best
    of_start = sold / start if start > 0 else math.inf
    return evidence(
        "E2c", ctx, tx, min(1.0, cum / p.full_cum_frac),
        f"cumulative selling by linked wallet {addr}: {n} sells in {p.window_s // 3600}h, "
        f"{min(of_start, 9.99):.1%} of the starting balance ({min(cum, 9.99):.1%} of what is left)",
        seller=addr, depth=depth, sells=n, sold=sold, cum_frac_of_remaining=min(cum, 1e9),
        cum_frac_of_start=min(of_start, 1e9),
    )  # fmt: skip
