"""One processing step: detectors → scoring → store. Shared by the CLI and the smoke test."""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from .engine import Engine
from .lifecycle import Lifecycle, Retirement
from .scoring import RiskState, Scorer, Transition
from .store import Store
from .types import BlockHeader, Evidence, Observation


@dataclass
class Step:
    obs: Observation
    evidence: list[Evidence] = field(default_factory=list)
    transitions: list[Transition] = field(default_factory=list)
    retirements: list[Retirement] = field(default_factory=list)


class Monitor:
    def __init__(self, engine: Engine, scorer: Scorer, store: Store | None = None, *,
                 header_store_interval_s: float = 0.0, lifecycle: Lifecycle | None = None):  # fmt: skip
        self.engine = engine
        self.lifecycle = lifecycle
        self.retired: list[Retirement] = []
        self.scorer = scorer
        self.store = store
        # At 5 headers/s, persisting every bare header would be ~430k rows/day. A header is stored
        # when it carries evidence/transitions or `header_store_interval_s` passed since the last one.
        self.header_store_interval_s = header_store_interval_s
        self._last_header_ts: int | None = None
        self.first_evidence_ts: dict[str, int] = {}  # label timings (lead time measurement)
        self.exit_now_ts: dict[str, int] = {}
        self.exit_now_detector: dict[str, str | None] = {}  # what drove the first EXIT_NOW (rug class)

    def rugged_by_deployer(self, deployer: str | None) -> list[dict]:
        """Prior RUGGED labels of this deployer (store first; this run's labels without a store)."""
        if not deployer:
            return []
        if self.store is not None:
            return self.store.rugged_labels_by_deployer(deployer)
        return [r.record() for r in self.retired if r.label == "RUGGED" and r.deployer == deployer]

    def process(self, obs: Observation) -> Step:
        step = Step(obs, self.engine.process(obs))
        if isinstance(obs, BlockHeader):  # advance chain time first: decay before new evidence
            step.transitions += self.scorer.tick(obs.timestamp, obs.number)
        for ev in step.evidence:
            step.transitions += self.scorer.add(ev)
            if ev.token not in self.first_evidence_ts or ev.timestamp < self.first_evidence_ts[ev.token]:
                self.first_evidence_ts[ev.token] = ev.timestamp
        for tr in step.transitions:
            if tr.to_state == RiskState.EXIT_NOW and tr.token not in self.exit_now_ts:
                self.exit_now_ts[tr.token] = tr.timestamp
                self.exit_now_detector[tr.token] = tr.trigger.detector if tr.trigger is not None else None
        if self.store is not None and self._should_store(obs, step):
            self.store.write(obs, step.evidence, step.transitions)
        if self.lifecycle is not None:
            self._lifecycle(obs, step)
        return step

    def _lifecycle(self, obs: Observation, step: Step) -> None:
        """Feed rotation tracking; on a due header, retire tokens: label row, then stop watching.
        The listeners pick up the smaller interest set (the event listener resubscribes)."""
        state = self.engine.state
        self.lifecycle.observe(state, obs)
        if not isinstance(obs, BlockHeader) or not self.lifecycle.due(obs.timestamp):
            return
        retired = self.lifecycle.check(state, obs)
        for r in retired:  # stop watching first: the listener resubscribes at once
            state.tokens.pop(r.token, None)
        if retired:
            state.watch_changed()
        for r in retired:
            r = replace(r, first_evidence_ts=self.first_evidence_ts.pop(r.token, None),
                        exit_now_ts=self.exit_now_ts.pop(r.token, None))  # fmt: skip
            r = r.classified(self.exit_now_detector.pop(r.token, None), len(self.rugged_by_deployer(r.deployer)))
            if self.store is not None:
                self.store.write_label(r)
            self.scorer.forget(r.token)
            self.lifecycle.forget(r.token)
            step.retirements.append(r)
            self.retired.append(r)

    def _should_store(self, obs: Observation, step: Step) -> bool:
        if not isinstance(obs, BlockHeader) or self.header_store_interval_s <= 0 or step.evidence or step.transitions:
            return True
        if self._last_header_ts is not None and obs.timestamp - self._last_header_ts < self.header_store_interval_s:
            return False
        self._last_header_ts = obs.timestamp
        return True
