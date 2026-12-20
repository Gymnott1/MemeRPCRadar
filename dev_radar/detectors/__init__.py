"""Evidence detectors. Importing this package registers the built-ins.

To add one: create eN_xxx.py with a Params dataclass and an @register'd
detect(ctx, obs, params) function, import it below, and add a
[detectors.EN] section to config/default.toml.
"""

from . import (  # noqa: F401  (registration side effects)
    e1_unlock,
    e2_first_sell,
    e3_distribution,
    e4_lp_approve,
    e6_liquidity,
    e8_burst,
    e9_canary,
)
from .base import REGISTRY, BoundDetector, DetectorContext, build_detectors, register

__all__ = ["REGISTRY", "BoundDetector", "DetectorContext", "build_detectors", "register"]
