"""Runs registered detectors on each observation, then applies it to state."""

from __future__ import annotations

import logging
from collections import OrderedDict

from .config import AmmConfig
from .detectors.base import BoundDetector, DetectorContext
from .state import ChainState
from .types import Evidence, Observation

log = logging.getLogger(__name__)


class Engine:
    def __init__(
        self,
        state: ChainState,
        detectors: list[BoundDetector],
        *,
        amm: AmmConfig,
        strict: bool = False,
        dedupe_size: int = 100_000,
    ):
        self.state = state
        self.detectors = detectors
        self.amm = amm
        self.strict = strict  # re-raise detector exceptions (tests); live mode logs and continues
        self._seen: OrderedDict[tuple, None] = OrderedDict()
        self._dedupe_size = dedupe_size

    def process(self, obs: Observation) -> list[Evidence]:
        dets = [d for d in self.detectors if obs.kind in d.spec.consumes]
        found: list[Evidence] = []
        for ts in self.state.tokens.values():
            ctx = DetectorContext(self.state, ts, self.amm)
            for d in dets:
                try:
                    ev = d(ctx, obs)
                except Exception:
                    if self.strict:
                        raise
                    log.exception("detector %s failed on %s", d.id, obs)
                    continue
                if ev is not None and self._first_time(ev):
                    found.append(ev)
        self.state.apply(obs)
        return found

    def _first_time(self, ev: Evidence) -> bool:
        key = ev.dedupe_key
        if key in self._seen:
            return False
        self._seen[key] = None
        if len(self._seen) > self._dedupe_size:
            self._seen.popitem(last=False)
        return True
