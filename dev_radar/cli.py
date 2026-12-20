"""Command line entry point.

`dev-radar live --watchlist config/watchlist.toml` streams observations from
the chain through detectors → scoring → store, and prints evidence and state
transitions. Replay comes in a later milestone.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import sys
import time
from pathlib import Path

from .config import ConfigError, load_config, load_watchlist
from .detectors import build_detectors
from .engine import Engine
from .executor.executor import build_executor
from .executor.signer import address_of
from .discovery import build_discovery
from .lifecycle import Lifecycle
from .monitor import Monitor
from .scoring import Scorer
from .store import Store
from .envfile import load_env
from .listener.bootstrap import bootstrap
from .listener.httprpc import history_rpcs
from .listener.locks import LockMonitor, build_providers
from .listener.rpc import WebSocketRpc
from .listener.service import build_listeners, listener_stats, run_listeners
from .listener.tier1bg import Tier1Runner
from .listener.tier2 import run_tier2
from .ops import AlertLimiter, AlreadyRunning, Heartbeat, SingleInstance, active_canaries
from .types import BlockHeader, CanaryReading, Notice, to_record

log = logging.getLogger("dev_radar.cli")


async def _live(args: argparse.Namespace) -> None:
    cfg = load_config(args.config)
    wl = load_watchlist(args.watchlist)
    for w in wl.warnings:
        log.warning(w)
    watchlist = list(wl.tokens)
    if not watchlist and not cfg.discovery.enabled:
        sys.exit(f"no EVM tokens to monitor ({len(wl.solana)} Solana entries skipped) and discovery is off")
    if not cfg.chain.ws_url:
        sys.exit("no websocket RPC URL: set DEV_RADAR_WS_URL (see config/default.toml [chain])")
    try:
        history_rpcs()
    except ValueError as e:
        sys.exit(f"config error: {e}")
    try:
        args.executor_key = _executor_key(cfg, args.execute)
    except ConfigError as e:
        sys.exit(f"executor: {e}")
    detectors = build_detectors(cfg)
    lock_path = Path(args.lock or Path(args.db or cfg.store.path).with_name("dev_radar_live.lock"))
    try:
        instance = SingleInstance(lock_path).acquire()
    except AlreadyRunning as e:
        sys.exit(f"refusing to start: {e}")
    try:
        if not args.forever:
            await _run_live(args, cfg, watchlist, detectors)
            return
        await _supervise(args, cfg, watchlist, detectors)
    finally:
        instance.release()


async def _supervise(args: argparse.Namespace, cfg, watchlist, detectors, *, sleep=asyncio.sleep,
                     clock=time.monotonic, run=None, max_restarts: int | None = None) -> int:  # fmt: skip
    """--forever: restart the monitor after a crash, with capped exponential backoff and
    jitter. A run that lasted `_HEALTHY_RUN_S` resets the backoff. Returns the restart count."""
    run = run or _run_live
    delay, restarts = _BACKOFF[0], 0
    while True:
        started = clock()
        try:
            await run(args, cfg, watchlist, detectors)
            log.warning("monitor exited; restarting")
        except (KeyboardInterrupt, SystemExit, asyncio.CancelledError, ConfigError):
            raise
        except Exception as e:  # noqa: BLE001 - the supervisor's job is to survive anything else
            log.error("monitor crashed: %s: %s", type(e).__name__, e)
        if clock() - started >= _HEALTHY_RUN_S:
            delay = _BACKOFF[0]
        restarts += 1
        if max_restarts is not None and restarts >= max_restarts:
            return restarts
        wait = delay * (1 + random.uniform(-0.2, 0.2))
        log.warning("restart %d in %.0fs", restarts, wait)
        await sleep(wait)
        delay = min(delay * 2, _BACKOFF[1])


_BACKOFF = (5.0, 300.0)
_HEALTHY_RUN_S = 600.0
_HEALTH_ROW_S = 86400.0  # one HEALTH row per day in the store (plus one at the first window)


def _executor_key(cfg, execute: bool) -> int | None:
    """The position key, only for --execute. Read once from the environment, then removed from it; never printed."""
    if not execute:
        return None
    if not cfg.executor.enabled:
        raise ConfigError("--execute given but [executor] enabled = false")
    raw = os.environ.pop("DEV_RADAR_EXECUTOR_KEY", "").strip()
    if not raw:
        raise ConfigError("--execute needs DEV_RADAR_EXECUTOR_KEY (the position wallet's private key)")
    try:
        key = int(raw.removeprefix("0x"), 16)
    except ValueError:
        raise ConfigError("DEV_RADAR_EXECUTOR_KEY is not a hex private key") from None
    if not 0 < key < 2**256:
        raise ConfigError("DEV_RADAR_EXECUTOR_KEY is out of range")
    wallet = cfg.executor.wallet or cfg.canary.our_wallet or ""
    if address_of(key) != wallet.lower():
        raise ConfigError("DEV_RADAR_EXECUTOR_KEY does not belong to the position wallet ([executor] wallet / "
                          "[canary] our_wallet)")  # fmt: skip
    return key


async def _run_live(args: argparse.Namespace, cfg, watchlist, detectors) -> None:
    backups = (cfg.chain.ws_url_backup,) if cfg.chain.ws_url_backup else ()
    with Store(args.db or cfg.store.path, retention_days=cfg.store.retention_days) as labels_db:
        done = labels_db.labelled_tokens()  # rotation: a retired (labelled) token is not watched again
    for w in watchlist:
        if w.token in done:
            print(f"skip {w.symbol}: already retired and labelled in the store")
    watchlist = [w for w in watchlist if w.token not in done]
    if not watchlist and not cfg.discovery.enabled:
        print("every watchlist token is retired; add new tokens to the watchlist")
        if args.forever:  # idle instead of a restart loop; systemd restarts pick up a new watchlist
            await asyncio.Event().wait()
        return
    async with WebSocketRpc(cfg.chain.ws_url, backup_urls=backups) as rpc:
        lock_monitor = LockMonitor(rpc, build_providers(cfg.locks), cfg.locks)
        boot = await bootstrap(rpc, cfg, watchlist, lock_monitor=lock_monitor,
                               background_history=cfg.chain.listener == "events")  # fmt: skip
        state = boot.state
        for n in boot.notes:
            print(f"history: {n}")
        print(f"snapshot @ block {state.block_number}; detectors: {[d.id for d in detectors]}")
        scorer = Scorer(cfg, state)
        store = Store(args.db or cfg.store.path, retention_days=cfg.store.retention_days)
        for o in boot.observations:
            store.write(o)
        lifecycle = Lifecycle(cfg.lifecycle) if cfg.lifecycle.enabled else None
        monitor = Monitor(Engine(state, detectors, amm=cfg.amm), scorer, store, lifecycle=lifecycle,
                          header_store_interval_s=cfg.chain.header_store_interval_s)  # fmt: skip
        symbols = {w.token: w.symbol for w in watchlist}  # also for tokens retired mid-run

        def sym_of(t: str) -> str:
            if t in state.tokens:
                symbols[t] = state.tokens[t].watch.symbol  # promoted tokens too
            return symbols.get(t, t[:10])

        execute = getattr(args, "execute", False)
        executor = build_executor(rpc, cfg, store=store, live=execute, private_key=getattr(args, "executor_key", None),
                                  symbols=sym_of, emit=lambda s: print(s, flush=True),
                                  pair_of=lambda t: state.tokens[t].pair if t in state.tokens else None)  # fmt: skip
        if executor is not None:
            print(f"executor: ENABLED, {'LIVE: SELLS WILL BE SENT' if execute else 'DRY-RUN (logs the exact tx)'}; "
                  f"wallet {executor.wallet}; cooldown {cfg.executor.cooldown_s:.0f}s per token", flush=True)  # fmt: skip
        last_health_row: float | None = None
        queue: asyncio.Queue = asyncio.Queue()
        listeners = build_listeners(rpc, state, cfg, lock_monitor=lock_monitor)
        producer = asyncio.create_task(run_listeners(listeners, queue))
        tier2 = None
        if cfg.history.enabled and cfg.history.tier2_enabled:  # background, low priority
            tier2 = asyncio.create_task(run_tier2(state, cfg.history, rpc, queue, history_rpcs=history_rpcs(),
                                                  emit=lambda s: print(f"history: {s}", flush=True)))  # fmt: skip
        tier1 = None
        if cfg.history.enabled and cfg.chain.listener == "events" and (boot.pending or cfg.discovery.enabled):
            hist = history_rpcs()
            tier1 = Tier1Runner(rpc, cfg, state, queue, factory=boot.factory, history_rpc=hist[0] if hist else None,
                                emit=lambda s: print(f"history: {s}", flush=True))  # fmt: skip
            for ts in boot.pending:  # watched from the snapshot now; their logs are held until history lands
                tier1.submit(ts, state.block_number, boot.head_ts)
        disc = await build_discovery(rpc, cfg, state, scorer, queue, lock_monitor=lock_monitor,
                                     excluded=lambda: done | {r.token for r in monitor.retired},
                                     emit=lambda s: print(s, flush=True), tier1=tier1,
                                     rug_history=monitor.rugged_by_deployer)  # fmt: skip
        discovery_task = asyncio.create_task(disc.run()) if disc else None
        disabled: set[str] = set()
        limiter = AlertLimiter(cfg.chain.alert_cooldown_s)
        heartbeat = Heartbeat(interval_s=cfg.chain.health_interval_s, block_time_s=cfg.chain.block_time_s,
                              calls=lambda: rpc.stats["calls"], queue_size=queue.qsize,
                              transport=lambda: listener_stats(listeners), canaries=lambda: active_canaries(state),
                              suppressed=lambda: limiter.suppressed,
                              discovery=lambda: {**(disc.health() if disc else {}),
                                                 "retirements": len(monitor.retired)},
                              counters=lambda: {
                                  "skipped_no_value": executor.stats["skipped_no_value"] if executor else 0,
                                  "blacklisted_deployer": disc.stats["blacklisted_rugged_deployer"] if disc else 0,
                              })  # fmt: skip
        if executor is not None:
            executor.start_revival_watch()  # tokens kept by the value gate in earlier runs
        try:
            while True:
                obs = await queue.get()
                try:
                    step = monitor.process(obs)
                finally:
                    queue.task_done()
                if executor is not None:  # first: the sell decision must not wait behind printing
                    executor.observe(obs)
                    executor.on_transitions(step.transitions)
                health = heartbeat.observe(obs, step.evidence)
                for r in step.retirements:
                    if args.json:
                        print(json.dumps({"kind": "retirement", **r.record()}), flush=True)
                    else:
                        print(f"=== RETIRED {r.symbol}: {r.reason} ({r.detail}) → label {r.label} "
                              f"(LP max 48h drop {r.max_drop_window:.0%}, insiders sold "
                              f"{r.insider_sold_frac:.0%})", flush=True)  # fmt: skip
                for ev in step.evidence:
                    if not limiter.allow(ev):
                        continue
                    if args.json:
                        print(json.dumps(to_record(ev)), flush=True)
                    else:
                        sym = sym_of(ev.token)
                        print(f"[{ev.detector} s={ev.strength:.2f}] {sym}: {ev.summary} "
                              f"(S={scorer.score(ev.token):.3f})", flush=True)  # fmt: skip
                for tr in step.transitions:
                    if args.json:
                        print(json.dumps(tr.to_record()), flush=True)
                    else:
                        sym = sym_of(tr.token)
                        print(f">>> {sym}: {tr.from_state.value} → {tr.to_state.value} "
                              f"S={tr.score:.3f} ({tr.reason})", flush=True)  # fmt: skip
                if isinstance(obs, Notice):
                    if not limiter.allow(obs):
                        continue
                    sym = sym_of(obs.token)
                    print(f"[notice {obs.code}] {sym}: {obs.details}", flush=True)
                elif isinstance(obs, CanaryReading) and obs.disabled_reason:
                    if obs.token not in disabled:
                        disabled.add(obs.token)
                        print(f"!!! CANARY DISABLED for {sym_of(obs.token)}: "
                              f"{obs.disabled_reason}. E9 is OFF for this token until fixed.", flush=True)  # fmt: skip
                elif isinstance(obs, CanaryReading) and obs.token in disabled:
                    disabled.discard(obs.token)
                    print(f"canary re-enabled for {sym_of(obs.token)}", flush=True)
                if args.verbose and isinstance(obs, BlockHeader):
                    print(f"block {obs.number}", flush=True)
                if health:
                    print(health, flush=True)
                    now = time.time()
                    if heartbeat.windows and (last_health_row is None or now - last_health_row >= _HEALTH_ROW_S):
                        last_health_row = now
                        w = heartbeat.windows[-1]
                        store.write_health(state.timestamp, {
                            "line": health, **w, "watched": len(state.tokens), "labels": len(store.labels()),
                            "discovery": dict(disc.stats) if disc else {},
                        })  # fmt: skip
        finally:
            if executor is not None:  # let an in-flight sell finish recording (bounded)
                try:
                    await asyncio.wait_for(executor.close(), 30)
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    log.warning("executor: in-flight sell still pending at shutdown")
            producer.cancel()
            if tier1 is not None and tier1._worker is not None:
                tier1._worker.cancel()
            for t in (tier2, discovery_task):
                if t is not None:
                    t.cancel()
            store.close()


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="dev-radar")
    ap.add_argument("--config", default=None, help="config file (default: config/default.toml)")
    ap.add_argument("--log-level", default="INFO")
    sub = ap.add_subparsers(dest="cmd", required=True)
    live = sub.add_parser("live", help="subscribe to the chain and print evidence")
    live.add_argument("--watchlist", required=True)
    live.add_argument("--json", action="store_true", help="print evidence/transitions as JSON records")
    live.add_argument("--db", default=None, help="SQLite store path (default: [store] path)")
    live.add_argument("-v", "--verbose", action="store_true", help="also print each block")
    live.add_argument("--lock", default=None, help="single-instance lock file (default: next to the store)")
    live.add_argument("--forever", action="store_true",
                      help="supervise: restart after crashes with backoff (for systemd, see README)")
    live.add_argument("--execute", action="store_true",
                      help="executor: SEND sells (default dry-run). Needs [executor] enabled = true and "
                           "DEV_RADAR_EXECUTOR_KEY for the position wallet")
    sub.add_parser("replay", help="(not implemented yet)")
    args = ap.parse_args(argv)
    load_env()
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.cmd == "live":
        try:
            asyncio.run(_live(args))
        except KeyboardInterrupt:
            pass
        except ConfigError as e:
            sys.exit(f"config error: {e}")
    else:
        sys.exit("replay is not implemented yet (see DESIGN.md §5)")


if __name__ == "__main__":
    main()
