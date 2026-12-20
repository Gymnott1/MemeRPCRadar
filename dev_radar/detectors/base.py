"""Detector registry.

A detector is a pure function `detect(ctx, obs, params) -> Evidence | None`.
It reads state (before `obs` is applied) and never mutates or does I/O.
Register it with `@register`. The engine discovers detectors only through
REGISTRY, so adding one never touches the core.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

from ..config import AmmConfig, Config, ConfigError, build_section
from ..state import ChainState, TokenState
from ..types import BlockHeader, Evidence, ObsKind, Observation, Tx


@dataclass(frozen=True)
class DetectorContext:
    chain: ChainState
    token: TokenState
    amm: AmmConfig


DetectFn = Callable[[DetectorContext, Any, Any], "Evidence | None"]


@dataclass(frozen=True)
class DetectorSpec:
    id: str
    name: str
    consumes: frozenset[ObsKind]
    params_cls: type
    fn: DetectFn


@dataclass(frozen=True)
class BoundDetector:
    spec: DetectorSpec
    params: Any

    @property
    def id(self) -> str:
        return self.spec.id

    def __call__(self, ctx: DetectorContext, obs: Observation) -> Evidence | None:
        return self.spec.fn(ctx, obs, self.params)


REGISTRY: dict[str, DetectorSpec] = {}


def register(det_id: str, *, name: str, consumes: set[ObsKind], params: type):
    def deco(fn: DetectFn) -> DetectFn:
        if det_id in REGISTRY:
            raise ValueError(f"detector {det_id} registered twice")
        REGISTRY[det_id] = DetectorSpec(det_id, name, frozenset(consumes), params, fn)
        return fn

    return deco


def build_detectors(cfg: Config) -> list[BoundDetector]:
    """Bind every registered, enabled detector to its params from config."""
    out = []
    for det_id, spec in sorted(REGISTRY.items()):
        if det_id not in cfg.evidence:
            raise ConfigError(f"detector {det_id} has no [detectors.{det_id}] section")
        if not cfg.evidence[det_id].enabled:
            continue
        params = build_section(spec.params_cls, cfg.detector_params[det_id], f"detectors.{det_id}")
        out.append(BoundDetector(spec, params))
    return out


def evidence(
    det_id: str,
    ctx: DetectorContext,
    obs: Observation,
    strength: float,
    summary: str,
    **details: Any,
) -> Evidence:
    """Build Evidence, taking block/time/tx from the observation."""
    if isinstance(obs, BlockHeader):
        block, tx_hash = obs.number, None
    elif isinstance(obs, Tx):
        block, tx_hash = obs.block_number, obs.hash
    else:
        block, tx_hash = obs.block_number, None
    return Evidence(
        detector=det_id,
        token=ctx.token.token,
        strength=max(0.0, min(1.0, strength)),
        block_number=block,
        timestamp=obs.timestamp,
        tx_hash=tx_hash,
        summary=summary,
        details=details,
    )
