"""Per-token risk score and state machine.

    S(t) = 1 − Π_i (1 − w_i · s_i · y_i · exp(−Δt_i / τ_i))

w_i (weight) and τ_i = half_life / ln 2 come from [detectors.Ex] in the config,
s_i is the evidence strength, and y_i is the young-watch discount
([scoring.youth]; 1.0 for detectors it does not list). Time is chain time
(block timestamps), so a replay scores exactly as live did.

States, with hysteresis:
    TRACKING ──S≥armed──▶ ARMED ──S≥exit_now──▶ EXIT_NOW
    EXIT_NOW ──S<armed──▶ ARMED (or TRACKING if S<clear)
    ARMED    ──S<clear──▶ TRACKING            ("cleared")
Every transition carries the evidence snapshot that produced the score.
"""

from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass
from enum import Enum
from typing import Any, Iterable

from ..config import Config, Thresholds
from ..state import ChainState
from ..types import Evidence, to_record


class RiskState(str, Enum):
    TRACKING = "TRACKING"
    ARMED = "ARMED"
    EXIT_NOW = "EXIT_NOW"


@dataclass(frozen=True)
class Contribution:
    """One evidence item's share of the score at evaluation time."""

    detector: str
    tx_hash: str | None
    block_number: int | None
    timestamp: int
    strength: float
    weight: float
    youth_factor: float
    decay: float
    value: float  # weight · strength · youth_factor · decay
    summary: str


@dataclass(frozen=True)
class Transition:
    token: str
    block_number: int
    timestamp: int
    from_state: RiskState
    to_state: RiskState
    score: float
    reason: str  # "evidence:E4", "decay", "cleared"
    trigger: Evidence | None
    snapshot: tuple[Contribution, ...]

    def to_record(self) -> dict[str, Any]:
        return {
            "token": self.token,
            "block_number": self.block_number,
            "timestamp": self.timestamp,
            "from_state": self.from_state.value,
            "to_state": self.to_state.value,
            "score": self.score,
            "reason": self.reason,
            "trigger": to_record(self.trigger) if self.trigger else None,
            "snapshot": [dataclasses.asdict(c) for c in self.snapshot],
        }


def noisy_or(values: Iterable[float]) -> float:
    p = 1.0
    for v in values:
        p *= 1.0 - v
    return 1.0 - p


def youth_factor(age_s: float, tau_s: float) -> float:
    """0 when monitoring has just started, approaching 1 as the watch matures (chain seconds)."""
    if tau_s <= 0:
        return 1.0
    return 1.0 - math.exp(-max(0.0, age_s) / tau_s)


def next_state(cur: RiskState, s: float, th: Thresholds) -> RiskState:
    if s >= th.exit_now:
        return RiskState.EXIT_NOW
    if cur == RiskState.EXIT_NOW and s >= th.armed:
        return RiskState.EXIT_NOW  # hysteresis: no flapping around exit_now
    if s >= th.armed:
        return RiskState.ARMED
    if cur in (RiskState.ARMED, RiskState.EXIT_NOW) and s >= th.clear:
        return RiskState.ARMED
    return RiskState.TRACKING


@dataclass
class _Item:
    ev: Evidence
    weight: float
    tau: float
    youth: float

    def decay(self, t: float) -> float:
        return math.exp(-max(0.0, t - self.ev.timestamp) / self.tau)

    def value(self, t: float) -> float:
        return self.weight * self.ev.strength * self.youth * self.decay(t)


class Scorer:
    def __init__(self, cfg: Config, state: ChainState):
        self.th = cfg.thresholds
        self.weights = cfg.evidence
        self.youth = cfg.scoring.youth
        self.prune_below = cfg.scoring.prune_below
        self.state = state
        self.now = state.timestamp
        self.block = state.block_number
        self._items: dict[str, list[_Item]] = {t: [] for t in state.tokens}
        self.states: dict[str, RiskState] = {t: RiskState.TRACKING for t in state.tokens}

    # ------------------------------------------------------------ queries

    def score(self, token: str, t: float | None = None) -> float:
        t = self.now if t is None else t
        return noisy_or(i.value(t) for i in self._items[token])

    def snapshot(self, token: str, t: float | None = None) -> tuple[Contribution, ...]:
        t = self.now if t is None else t
        out = [
            Contribution(
                detector=i.ev.detector,
                tx_hash=i.ev.tx_hash,
                block_number=i.ev.block_number,
                timestamp=i.ev.timestamp,
                strength=i.ev.strength,
                weight=i.weight,
                youth_factor=i.youth,
                decay=i.decay(t),
                value=i.value(t),
                summary=i.ev.summary,
            )
            for i in self._items[token]
        ]
        return tuple(sorted(out, key=lambda c: -c.value))

    # ------------------------------------------------------------ updates

    def add(self, ev: Evidence) -> list[Transition]:
        """Add evidence (scored at the current chain time) and re-evaluate its token."""
        ew = self.weights.get(ev.detector)
        if ew is None:
            raise KeyError(f"no [detectors.{ev.detector}] weights in config")
        if ev.token not in self._items:
            raise KeyError(f"evidence for unwatched token {ev.token}")
        y = 1.0
        if ev.detector in self.youth.detectors:
            started = self.state.tokens[ev.token].monitoring_started_at_ts
            at = ev.timestamp if ev.block_number is not None else max(self.now, ev.timestamp)
            y = youth_factor(at - started, self.youth.tau_s)
        self._items[ev.token].append(_Item(ev, ew.weight, ew.tau, y))
        return self._evaluate(ev.token, f"evidence:{ev.detector}", ev)

    def track(self, token: str) -> None:
        """Start scoring a token added at runtime (discovery promotion)."""
        self._items.setdefault(token, [])
        self.states.setdefault(token, RiskState.TRACKING)

    def forget(self, token: str) -> None:
        """Stop scoring a retired token."""
        self._items.pop(token, None)
        self.states.pop(token, None)

    def tick(self, timestamp: int, block_number: int) -> list[Transition]:
        """Advance chain time: decay every token, forget negligible evidence."""
        self.now = max(self.now, timestamp)
        self.block = max(self.block, block_number)
        out: list[Transition] = []
        for token, items in self._items.items():
            items[:] = [i for i in items if i.value(self.now) >= self.prune_below]
            out += self._evaluate(token, "decay", None)
        return out

    def _evaluate(self, token: str, reason: str, trigger: Evidence | None) -> list[Transition]:
        s = self.score(token)
        cur = self.states[token]
        nxt = next_state(cur, s, self.th)
        if nxt == cur:
            return []
        self.states[token] = nxt
        if reason == "decay" and nxt == RiskState.TRACKING:
            reason = "cleared"
        return [
            Transition(
                token=token,
                block_number=self.block,
                timestamp=self.now,
                from_state=cur,
                to_state=nxt,
                score=s,
                reason=reason,
                trigger=trigger,
                snapshot=self.snapshot(token),
            )
        ]
