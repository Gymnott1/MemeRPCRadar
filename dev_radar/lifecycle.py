"""Watchlist rotation: when to stop watching a token, and the outcome label.

Per token, fed from the observation stream after the engine applied it:

  LP        the quote-side reserve (WETH in the pair), from Sync logs and canary
            readings. Sampled at most every `sample_interval_s`. We track the peak
            and the worst drop inside any `rug_window_s` (48 h) window.
  volume    chain time of the last Swap on the pair.
  insiders  cumulative tokens sold by linked wallets (deployer + linked), against
            the largest insider position seen (holdings + already sold).

Retire (checked every `check_interval_s` of chain time) when the first of:
  age          pair age > max_age_s (14 d)            needs pair_created_ts
  lp_drawdown      LP below (1 − lp_retire_drop) × peak (> 60 % down from peak)
  dead_volume  no Swap for dead_volume_s (24 h), counted from the later of
               monitoring start and the last Swap

Label at retirement:
  RUGGED    LP fell > rug_lp_drop (70 %) within some 48 h window, or insiders
            sold > rug_insider_sold (80 %) of their position
  SURVIVED  otherwise

Rug class (RUGGED only), from what drove EXIT_NOW and whether the LP survived:
  LP_PULL       the LP collapsed (> rug_lp_drop) and EXIT_NOW, if any, came from LP-side
                evidence (E1 unlock, E4 LP approval, E6 liquidity leaving) or a neutral
                detector (E9 canary)
  INSIDER_SELL  the LP survived (RUGGED by insider selling) and EXIT_NOW, if any, came from
                sell-side evidence (E2/E2b/E2c sells, E3 distribution, E8 funding) or E9
  MIXED         the driver's side disagrees with the outcome: insider sells drove EXIT_NOW
                and then the LP was pulled, or LP-side evidence drove it and the LP survived
Insider selling AFTER the collapse (the deployer dumping into the drained pool, seen on
every rug so far) does not change the class; `insiders_sold` is recorded alongside.
deployer_rug_count: RUGGED labels by the same deployer, this one included (from labels only).

The label is a calibration target, not an alert: it says what happened to a
token we watched, so stored evidence can be scored against outcomes later.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from .config import LifecycleConfig
from .flows import is_sell, token_flows
from .state import ChainState, TokenState
from .types import BlockHeader, CanaryReading, SwapLog, Tx

RUGGED, SURVIVED = "RUGGED", "SURVIVED"
LP_PULL, INSIDER_SELL, MIXED = "LP_PULL", "INSIDER_SELL", "MIXED"
LP_SIDE = frozenset({"E1", "E4", "E6"})
SELL_SIDE = frozenset({"E2", "E2b", "E2c", "E3", "E8"})


def rug_class(label: str, lp_pulled: bool, driver: str | None) -> str | None:
    """LP_PULL / INSIDER_SELL / MIXED for a RUGGED label (None otherwise), from whether the LP
    survived and `driver`, the detector of the evidence that drove EXIT_NOW (None: no EXIT_NOW;
    E9 and synthetic triggers are neutral)."""
    if label != RUGGED:
        return None
    side = "lp" if driver in LP_SIDE else "sell" if driver in SELL_SIDE else None
    if lp_pulled:
        return LP_PULL if side in ("lp", None) else MIXED
    return INSIDER_SELL if side in ("sell", None) else MIXED


@dataclass(frozen=True)
class Retirement:
    token: str
    symbol: str
    timestamp: int  # chain time of the decision
    block_number: int
    reason: str  # age | lp_drawdown | dead_volume
    label: str  # RUGGED | SURVIVED
    pair_age_s: int | None
    lp_peak: int
    lp_last: int
    max_drop_window: float  # worst LP drop within any rug_window_s
    insider_sold_frac: float
    detail: str
    # Measured timings (chain time): lead time = collapse_ts − exit_now_ts (or − first_evidence_ts).
    first_evidence_ts: int | None = None  # first evidence of any detector while watched
    exit_now_ts: int | None = None  # first transition into EXIT_NOW
    collapse_ts: int | None = None  # when the LP first stood > rug_lp_drop (70 %) below its window peak
    deployer: str | None = None
    lp_pulled: bool = False  # max_drop_window > rug_lp_drop
    insiders_sold: bool = False  # insider_sold_frac > rug_insider_sold
    exit_now_detector: str | None = None  # detector of the evidence that drove the first EXIT_NOW
    rug_class: str | None = None  # LP_PULL | INSIDER_SELL | MIXED (RUGGED only)
    deployer_rug_count: int | None = None  # RUGGED labels by this deployer, this one included

    def classified(self, exit_now_detector: str | None, prior_rugs: int) -> "Retirement":
        """With the EXIT_NOW driver and the deployer's prior RUGGED label count filled in."""
        from dataclasses import replace

        return replace(self, exit_now_detector=exit_now_detector,
                       rug_class=rug_class(self.label, self.lp_pulled, exit_now_detector),
                       deployer_rug_count=prior_rugs + (1 if self.label == RUGGED else 0))  # fmt: skip

    @property
    def exit_lead_s(self) -> int | None:
        return None if self.collapse_ts is None or self.exit_now_ts is None else self.collapse_ts - self.exit_now_ts

    @property
    def evidence_lead_s(self) -> int | None:
        return (None if self.collapse_ts is None or self.first_evidence_ts is None
                else self.collapse_ts - self.first_evidence_ts)  # fmt: skip

    def record(self) -> dict:
        return {
            "token": self.token, "symbol": self.symbol, "timestamp": self.timestamp, "block_number": self.block_number,
            "reason": self.reason, "label": self.label, "pair_age_s": self.pair_age_s, "lp_peak": self.lp_peak,
            "lp_last": self.lp_last, "max_drop_window": round(self.max_drop_window, 6),
            "insider_sold_frac": round(self.insider_sold_frac, 6), "detail": self.detail,
            "first_evidence_ts": self.first_evidence_ts, "exit_now_ts": self.exit_now_ts,
            "collapse_ts": self.collapse_ts, "exit_lead_s": self.exit_lead_s, "evidence_lead_s": self.evidence_lead_s,
            "deployer": self.deployer, "lp_pulled": self.lp_pulled, "insiders_sold": self.insiders_sold,
            "exit_now_detector": self.exit_now_detector, "rug_class": self.rug_class,
            "deployer_rug_count": self.deployer_rug_count,
        }  # fmt: skip


@dataclass
class TokenTrack:
    started_ts: int
    lp: deque[tuple[int, int]] = field(default_factory=deque)  # (ts, reserve) window maxima, decreasing
    lp_peak: int = 0
    lp_last: int = 0
    max_drop_window: float = 0.0
    last_swap_ts: int | None = None
    insider_sold: int = 0
    insider_position_peak: int = 0  # max of (insider holdings + insider_sold)
    collapse_ts: int | None = None  # first time the LP stood > rug_lp_drop below its window max

    @property
    def insider_sold_frac(self) -> float:
        return self.insider_sold / self.insider_position_peak if self.insider_position_peak > 0 else 0.0


class Lifecycle:
    def __init__(self, cfg: LifecycleConfig):
        self.cfg = cfg
        self.tracks: dict[str, TokenTrack] = {}
        self._last_check: int | None = None

    # ------------------------------------------------------------ feed

    def observe(self, state: ChainState, obs) -> None:
        """Call after `state.apply(obs)`."""
        if isinstance(obs, Tx):
            if obs.pending:
                return
            for ts in state.tokens.values():
                tr = self._track(ts, state.timestamp or obs.timestamp)
                if any(isinstance(lg, SwapLog) and lg.address == ts.pair for lg in obs.logs):
                    tr.last_swap_ts = obs.timestamp
                if is_sell(obs, ts.pair, ts.token_is_token0):
                    for addr, delta in token_flows(obs, ts.token).items():
                        if delta < 0 and addr in ts.linked:
                            tr.insider_sold += -delta
                self._insiders(ts, tr)
                self._lp(tr, obs.timestamp, ts.reserve_quote)
        elif isinstance(obs, CanaryReading):
            ts = state.tokens.get(obs.token)
            if ts is not None and obs.reserve_quote is not None:
                self._lp(self._track(ts, obs.timestamp), obs.timestamp, obs.reserve_quote)

    def _track(self, ts: TokenState, now: int) -> TokenTrack:
        tr = self.tracks.get(ts.token)
        if tr is None:
            tr = self.tracks[ts.token] = TokenTrack(started_ts=ts.monitoring_started_at_ts or now)
            self._insiders(ts, tr)
        return tr

    @staticmethod
    def _insiders(ts: TokenState, tr: TokenTrack) -> None:
        held = sum(max(0, ts.balances.get(a, 0)) for a in ts.linked if a not in (ts.pair, ts.token))
        tr.insider_position_peak = max(tr.insider_position_peak, held + tr.insider_sold)

    def _lp(self, tr: TokenTrack, now: int, reserve: int) -> None:
        if reserve <= 0:
            return
        tr.lp_last = reserve
        tr.lp_peak = max(tr.lp_peak, reserve)
        # Monotonic deque: reserves strictly decreasing front→back, so the front is the window max.
        # Lower values are only appended every sample_interval_s, which bounds its length.
        w = tr.lp
        while w and w[-1][1] <= reserve:
            w.pop()
        if not w or now - w[-1][0] >= self.cfg.sample_interval_s:
            w.append((now, reserve))
        while w[0][0] < now - self.cfg.rug_window_s:
            w.popleft()
            if not w:
                w.append((now, reserve))
        hi = w[0][1]
        tr.max_drop_window = max(tr.max_drop_window, 1 - reserve / hi)
        if tr.collapse_ts is None and 1 - reserve / hi > self.cfg.rug_lp_drop:
            tr.collapse_ts = now

    # ------------------------------------------------------------ decide

    def due(self, now: int) -> bool:
        return self._last_check is None or now - self._last_check >= self.cfg.check_interval_s

    def check(self, state: ChainState, header: BlockHeader) -> list[Retirement]:
        """Tokens to retire now (the caller removes them from the state)."""
        self._last_check = header.timestamp
        out = []
        for ts in list(state.tokens.values()):
            r = self.evaluate(ts, header)
            if r is not None:
                out.append(r)
        return out

    def evaluate(self, ts: TokenState, header: BlockHeader) -> Retirement | None:
        c, now = self.cfg, header.timestamp
        tr = self._track(ts, now)
        age = now - ts.pair_created_ts if ts.pair_created_ts else None
        reason, detail = None, ""
        if age is not None and age > c.max_age_s:
            reason, detail = "age", f"pair age {age / 86400:.1f} d > {c.max_age_s / 86400:.0f} d"
        elif tr.lp_peak > 0 and tr.lp_last < (1 - c.lp_retire_drop) * tr.lp_peak:
            reason, detail = "lp_drawdown", f"LP {1 - tr.lp_last / tr.lp_peak:.0%} below peak"
        elif now - max(tr.started_ts, tr.last_swap_ts or 0) > c.dead_volume_s:
            idle = now - max(tr.started_ts, tr.last_swap_ts or 0)
            reason, detail = "dead_volume", f"no swap for {idle / 3600:.1f} h"
        if reason is None:
            return None
        lp_pulled, insiders_sold = tr.max_drop_window > c.rug_lp_drop, tr.insider_sold_frac > c.rug_insider_sold
        rugged = lp_pulled or insiders_sold
        return Retirement(
            token=ts.token, symbol=ts.watch.symbol, timestamp=now, block_number=header.number, reason=reason,
            label=RUGGED if rugged else SURVIVED, pair_age_s=age, lp_peak=tr.lp_peak, lp_last=tr.lp_last,
            max_drop_window=tr.max_drop_window, insider_sold_frac=tr.insider_sold_frac, detail=detail,
            collapse_ts=tr.collapse_ts, deployer=ts.watch.deployer, lp_pulled=lp_pulled, insiders_sold=insiders_sold,
        )  # fmt: skip

    def forget(self, token: str) -> None:
        self.tracks.pop(token, None)


__all__ = ["Lifecycle", "Retirement", "TokenTrack", "RUGGED", "SURVIVED", "LP_PULL", "INSIDER_SELL", "MIXED",
           "rug_class"]
