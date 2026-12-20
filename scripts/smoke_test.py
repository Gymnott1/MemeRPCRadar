#!/usr/bin/env python3
"""Live smoke test against a real node.

    export DEV_RADAR_WS_URL=wss://...
    python scripts/smoke_test.py --watchlist config/watchlist.toml [--blocks 60] [--quote-only]

1. Preflight: verify the router (factory(), WETH()), each pair (factory.getPair), and
   our wallet's router allowance (skipped with --quote-only). Exits 2 on any failure.
2. Snapshot the first --tokens tokens, then run listener → detectors → scoring → store
   for --blocks blocks, with the canary every block.
3. Print a summary of at most 30 lines (also on Ctrl-C).

Read-only: it only uses eth_call / eth_getCode / subscriptions. No transactions.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dev_radar.config import ConfigError, load_config, load_watchlist  # noqa: E402
from dev_radar.envfile import load_env  # noqa: E402
from dev_radar.listener.preflight import has_fatal, preflight  # noqa: E402
from dev_radar.listener.rpc import WebSocketRpc  # noqa: E402
from dev_radar.smoke import SmokeReport, format_summary, run_smoke  # noqa: E402
from dev_radar.store import Store  # noqa: E402


async def main(args: argparse.Namespace, report: SmokeReport) -> int:
    cfg = load_config(args.config)
    if args.quote_only:
        cfg = dataclasses.replace(cfg, canary=dataclasses.replace(cfg.canary, mode="quote"))
    if not cfg.canary.enabled:
        cfg = dataclasses.replace(cfg, canary=dataclasses.replace(cfg.canary, enabled=True))
    if args.no_history:
        cfg = dataclasses.replace(cfg, history=dataclasses.replace(cfg.history, enabled=False))
    if args.executor_dry_run:  # the smoke test never sends: dry-run regardless of anything else
        cfg = dataclasses.replace(cfg, executor=dataclasses.replace(cfg.executor, enabled=True))
    inject = parse_inject(args.inject_exit_now)
    wl = load_watchlist(args.watchlist)
    for w in wl.warnings:
        print(f"[WARN ] {w}")
    watchlist = list(wl.tokens[: args.tokens])
    if not watchlist:
        print(f"SKIPPED: no EVM tokens to monitor in {args.watchlist}"
              f" ({len(wl.solana)} Solana entr{'y' if len(wl.solana) == 1 else 'ies'} skipped).")  # fmt: skip
        return 0

    backups = (cfg.chain.ws_url_backup,) if cfg.chain.ws_url_backup else ()
    async with WebSocketRpc(cfg.chain.ws_url or os.environ["DEV_RADAR_WS_URL"], backup_urls=backups) as rpc:
        check_allowance = cfg.canary.mode == "quote+swap"
        report.checks = await preflight(rpc, cfg, watchlist, check_allowance=check_allowance)
        for c in report.checks:
            print(f"[{c.level.upper():5}] {c.message}")
        if has_fatal(report.checks):
            print("\npreflight failed; not starting the monitor.", file=sys.stderr)
            return 2
        with Store(args.db, retention_days=cfg.store.retention_days) as store:
            await run_smoke(rpc, cfg, watchlist, store, report, blocks=args.blocks, seconds=args.seconds,
                            inject=inject)
    return 0


def parse_inject(spec: str) -> list[tuple[str, float, frozenset]]:
    """"SYM@30,SYM@40!dup,SYM@60!fresh,SYM@90!reorg" → [(who, seconds, modifiers), …].

    !dup    deliver the same transition twice (dedupe)
    !fresh  arm at S, fire on the token's next real tx (fresh evidence: the reorg guard must wait);
            "*@S!fresh" fires on the next real tx of ANY watched token (promoted ones included)
    !reorg  TEST ONLY: the trigger names a tx that does not exist on chain (the guard must dismiss)"""
    out = []
    for part in filter(None, (p.strip() for p in spec.split(","))):
        head, *mods = part.split("!")
        who, _, at = head.partition("@")
        bad = set(mods) - {"dup", "fresh", "reorg"}
        if not who or not at or bad:
            raise SystemExit(f"--inject-exit-now: bad entry {part!r} (want SYM@seconds[!dup][!fresh][!reorg])")
        out.append((who, float(at), frozenset(mods)))
    return out


def cli() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--watchlist", default="config/watchlist.toml")
    ap.add_argument("--config", default=None)
    ap.add_argument("--blocks", type=int, default=60, help="blocks to monitor (default 60 ≈ 2 min on Base)")
    ap.add_argument("--seconds", type=float, default=None, help="run for N seconds instead of N blocks (soak/gate)")
    ap.add_argument("--tokens", type=int, default=3, help="first N watchlist tokens (default 3)")
    ap.add_argument("--db", default="data/smoke.sqlite")
    ap.add_argument("--quote-only", action="store_true", help="skip sell simulation and the allowance check")
    ap.add_argument("--no-history", action="store_true", help="skip the history backfill (quick checks)")
    ap.add_argument("--log-level", default="WARNING")
    ap.add_argument("--executor-dry-run", action="store_true",
                    help="enable the executor for this run, in dry-run (the smoke test never sends)")
    ap.add_argument("--inject-exit-now", default="", metavar="SYM@S[!dup],…",
                    help="synthetic EXIT_NOW for the executor only, S seconds after listening starts")
    args = ap.parse_args()
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    load_env()  # .env in the repo root; real environment variables win
    if not os.environ.get("DEV_RADAR_WS_URL"):
        print("SKIPPED: DEV_RADAR_WS_URL is not set. Fill ALCHEMY_API_KEY in .env (see .env.example) "
              "or export DEV_RADAR_WS_URL.")  # fmt: skip
        sys.exit(0)
    if not Path(args.watchlist).is_file():
        print(f"SKIPPED: watchlist {args.watchlist} not found. Copy config/watchlist.example.toml and fill it in.")
        sys.exit(0)

    try:  # fail fast on a bad address, before touching the node
        load_config(args.config)
        load_watchlist(args.watchlist)
    except ConfigError as e:
        print(f"config error: {e}", file=sys.stderr)
        sys.exit(2)

    report = SmokeReport()
    code = 1
    try:
        code = asyncio.run(main(args, report))
    except KeyboardInterrupt:
        report.error = "interrupted"
        code = 130
    except Exception as e:  # noqa: BLE001 - report whatever ended the run
        report.error = f"{type(e).__name__}: {e}"
    if report.snapshot_block is not None or report.error:
        print("\n" + "\n".join(format_summary(report)))
    sys.exit(code)


if __name__ == "__main__":
    cli()
