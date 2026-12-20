"""Wire the producers into one observation queue.

events mode (default): EventListener (logs + newHeads [+ tx feed]), CanaryScheduler
(cadence + Swap trigger) and Snapshotter (allowances, locks), plus the optional
mempool listener. blocks mode: the legacy per-block BlockListener.
"""

from __future__ import annotations

import asyncio

from ..config import Config
from ..state import ChainState
from .blocks import BlockListener
from .canary import CanaryProbe
from .events import CanaryScheduler, EventListener, Snapshotter
from .mempool import MempoolListener
from .rpc import RpcClient


def build_listeners(rpc: RpcClient, state: ChainState, cfg: Config, *, lock_monitor=None, gap_rpc=None) -> list:
    events_mode = cfg.chain.listener == "events"
    canary = None
    if cfg.canary.enabled:
        canary = CanaryProbe(
            rpc,
            router=cfg.chain.router,
            quote_token=cfg.chain.quote_token,
            our_wallet=cfg.canary.our_wallet,
            simulate_sell=cfg.canary.mode == "quote+swap",
            allowance_per_read=not events_mode,
        )
    start = state.block_number + 1 if state.block_number else None
    listeners: list = []
    if events_mode:
        targets = lambda: state.interest().canary_targets  # noqa: E731
        scheduler = CanaryScheduler(canary, targets, lambda: ev.latest, interval_s=cfg.canary.interval_s) if canary else None
        ev = EventListener(
            rpc, state.interest, start_block=start or 0, watchdog_s=cfg.chain.watchdog_s,
            failover_after=cfg.chain.failover_after, tx_subscription=cfg.chain.tx_subscription,
            on_swap=scheduler.on_swap if scheduler else None, gap_rpc=gap_rpc,
            sender_refresh_s=cfg.chain.interest_refresh_s,
            release_max_logs=cfg.chain.release_max_logs, release_step_s=cfg.chain.release_step_s,
            extra_senders=frozenset({cfg.canary.our_wallet}) if cfg.canary.our_wallet else frozenset(),
        )  # fmt: skip
        listeners.append(ev)
        state.watch_hooks.append(ev.refresh)  # promotion / retirement / tier-1 applied: re-check at once
        if scheduler is not None:
            listeners.append(scheduler)
        listeners.append(Snapshotter(interval_s=cfg.chain.snapshot_interval_s, clock=lambda: ev.latest,
                                     interest=state.interest, probe=canary, lock_monitor=lock_monitor))  # fmt: skip
    else:
        listeners.append(
            BlockListener(
                rpc, state.interest, canary=canary, hooks=[lock_monitor] if lock_monitor is not None else [],
                confirmations=cfg.chain.confirmations, start_block=start, stall_timeout_s=cfg.chain.watchdog_s,
                failover_after=cfg.chain.failover_after,
            )  # fmt: skip
        )
    if cfg.chain.mempool_enabled:
        listeners.append(MempoolListener(rpc, state.interest, full_tx=cfg.chain.mempool_full_tx))
    return listeners


def listener_stats(listeners: list) -> dict[str, int]:
    """Summed counters of all producers (for the HEALTH line)."""
    out: dict[str, int] = {}
    for lst in listeners:
        for k, v in getattr(lst, "stats", {}).items():
            out[k] = out.get(k, 0) + v
        probe = getattr(lst, "probe", None)
        if probe is not None and isinstance(lst, CanaryScheduler):
            for k, v in getattr(probe, "stats", {}).items():
                out[f"canary_{k}"] = out.get(f"canary_{k}", 0) + v
    return out


async def run_listeners(listeners: list, out: asyncio.Queue) -> None:
    await asyncio.gather(*(lst.run(out) for lst in listeners))
