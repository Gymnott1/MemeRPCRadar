"""Live smoke run: bootstrap → listen N blocks → detectors + scoring + store → summary.

The entry point is scripts/smoke_test.py. This module holds the logic so tests
can drive it with a fake RPC.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Callable, Sequence

from .config import Config, WatchedToken
from .detectors import build_detectors
from .engine import Engine
from .executor.executor import build_executor
from .discovery import build_discovery
from .lifecycle import Lifecycle
from .listener.bootstrap import bootstrap
from .listener.locks import LockMonitor, build_providers
from .listener.preflight import Check
from .listener.rpc import RpcClient
from .listener.httprpc import history_rpcs
from .listener.service import build_listeners, listener_stats, run_listeners
from .listener.tier2 import run_tier2
from .monitor import Monitor
from .ops import AlertLimiter, Heartbeat, active_canaries
from .scoring import RiskState, Scorer, Transition
from .store import Store
from .listener.abi import keccak256
from .listener.tier1bg import Tier1Runner
from .types import BlockHeader, CanaryReading, Evidence, Notice, TokenMeta, Tx

SUMMARY_MAX_LINES = 30


@dataclass
class SmokeReport:
    chain: str = ""
    symbols: dict[str, str] = field(default_factory=dict)  # token -> symbol
    checks: list[Check] = field(default_factory=list)
    snapshot_block: int | None = None
    blocks: list[int] = field(default_factory=list)
    readings: dict[str, list[CanaryReading]] = field(default_factory=lambda: defaultdict(list))
    evidence: list[Evidence] = field(default_factory=list)
    transitions: list[Transition] = field(default_factory=list)
    final: dict[str, tuple[str, float]] = field(default_factory=dict)  # token -> (state, score)
    retirements: list = field(default_factory=list)  # lifecycle.Retirement
    tier2: list[str] = field(default_factory=list)  # per-token tier-2 stat lines
    discovery: dict = field(default_factory=dict)  # Discovery.stats at the end
    candidates: list = field(default_factory=list)  # Candidate objects left in the set
    promoted: list = field(default_factory=list)  # promoted Candidates
    discovery_lines: list[str] = field(default_factory=list)
    labels: list = field(default_factory=list)  # label rows written this run
    executor: dict | None = None  # Executor.stats (None = kill switch off, nothing constructed)
    executions: list[dict] = field(default_factory=list)  # executor records this run
    injected: list[str] = field(default_factory=list)  # synthetic EXIT_NOW injections performed
    store_path: str = ""
    store_before: dict[str, int] = field(default_factory=dict)
    store_after: dict[str, int] = field(default_factory=dict)
    notices: list[Notice] = field(default_factory=list)
    startup_notes: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)  # WARNING+ log lines from dev_radar.*
    health: list[str] = field(default_factory=list)  # HEALTH heartbeat lines
    transport: dict[str, int] = field(default_factory=dict)  # ws errors / stalls / reconnects / failovers
    suppressed: int = 0
    lags: list[float] = field(default_factory=list)  # wall − header time, per processed header
    calls: int = 0
    events: int = 0
    health_windows: list[dict] = field(default_factory=list)
    started: float = field(default_factory=time.time)
    ended: float | None = None
    error: str | None = None


class _LogCollector(logging.Handler):
    def __init__(self, sink: list[str]):
        super().__init__(logging.WARNING)
        self.sink = sink

    def emit(self, record: logging.LogRecord) -> None:
        msg = record.getMessage().strip().replace("\n", " ")
        self.sink.append(f"{record.levelname} {record.name}: {msg}")


async def run_smoke(
    rpc: RpcClient,
    cfg: Config,
    watchlist: list[WatchedToken],
    store: Store,
    report: SmokeReport,
    *,
    blocks: int,
    seconds: float | None = None,
    emit: Callable[[str], None] = print,
    inject: Sequence[tuple[str, float, bool]] = (),
) -> SmokeReport:
    """`inject`: (symbol or token, seconds after listening starts, duplicate) synthetic EXIT_NOW transitions,
    handed to the executor only (never scored or stored as transitions) to exercise its rails live."""
    report.chain = f"{cfg.chain.name} ({cfg.chain.chain_id})"
    report.symbols = {w.token: w.symbol for w in watchlist}
    report.store_path = store.path
    report.store_before = store.counts()
    collector = _LogCollector(report.errors)
    logging.getLogger("dev_radar").addHandler(collector)

    lock_monitor = LockMonitor(rpc, build_providers(cfg.locks), cfg.locks)
    try:
        boot = await bootstrap(rpc, cfg, watchlist, lock_monitor=lock_monitor,
                               background_history=cfg.chain.listener == "events")  # fmt: skip
    except BaseException:
        logging.getLogger("dev_radar").removeHandler(collector)
        raise
    state = boot.state
    report.snapshot_block = state.block_number
    report.startup_notes = boot.notes
    for o in boot.observations:
        store.write(o)
        if isinstance(o, Notice):
            report.notices.append(o)
    for n in boot.notes:
        emit(f"  history: {n}")
    for ts in state.tokens.values():
        for lk in ts.locks:
            emit(f"  lock: {ts.watch.symbol} {lk.provider} #{lk.lock_id} {lk.amount} LP until {lk.unlock_time}")
    scorer = Scorer(cfg, state)
    lifecycle = Lifecycle(cfg.lifecycle) if cfg.lifecycle.enabled else None
    monitor = Monitor(Engine(state, build_detectors(cfg), amm=cfg.amm), scorer, store, lifecycle=lifecycle,
                      header_store_interval_s=cfg.chain.header_store_interval_s)  # fmt: skip
    def nominal(token: str) -> int:  # dry-run without a position: the canary's own probe amount
        rs = report.readings.get(token)
        return rs[-1].amount_in if rs else 0

    executor = build_executor(rpc, cfg, store=store, live=False, symbols=lambda t: report.symbols.get(t, t[:10]),
                              pair_of=lambda t: state.tokens[t].pair if t in state.tokens else None,
                              emit=lambda s: emit(f"  {s}"), nominal_amount=nominal)  # fmt: skip
    if executor is not None:
        emit(f"executor: ENABLED, DRY-RUN (never sends from the smoke test); wallet "
             f"{executor.wallet or 'none (nominal amounts)'}; cooldown {cfg.executor.cooldown_s:.0f}s")  # fmt: skip
    pending = sorted(((w, at, _mods(m)) for w, at, m in inject), key=lambda x: x[1])
    armed: list[tuple[str, float, frozenset, float]] = []  # !fresh: fire on the token's next real tx
    last_tx: dict[str, Tx] = {}
    emit(f"snapshot @ block {state.block_number}; listening for "
         + (f"{seconds:.0f} s…" if seconds else f"{blocks} blocks…"))

    queue: asyncio.Queue = asyncio.Queue()
    listeners = build_listeners(rpc, state, cfg, lock_monitor=lock_monitor)
    limiter = AlertLimiter(cfg.chain.alert_cooldown_s)
    heartbeat = Heartbeat(interval_s=cfg.chain.health_interval_s, block_time_s=cfg.chain.block_time_s,
                          calls=lambda: getattr(rpc, "stats", {}).get("calls", 0), queue_size=queue.qsize,
                          transport=lambda: listener_stats(listeners), canaries=lambda: active_canaries(state),
                          suppressed=lambda: limiter.suppressed)  # fmt: skip
    producer = asyncio.create_task(run_listeners(listeners, queue))
    labelled = store.labelled_tokens()

    def tier1_line(s: str) -> None:
        report.startup_notes.append(s)
        emit(f"  history: {s}")

    tier1 = None
    if cfg.history.enabled and cfg.chain.listener == "events" and (boot.pending or cfg.discovery.enabled):
        hist = history_rpcs()
        tier1 = Tier1Runner(rpc, cfg, state, queue, factory=boot.factory, history_rpc=hist[0] if hist else None,
                            emit=tier1_line)  # fmt: skip
        for ts in boot.pending:  # watched from the snapshot now; their logs are held until history lands
            tier1.submit(ts, state.block_number, boot.head_ts)

    def disc_line(s: str) -> None:
        report.discovery_lines.append(s)
        emit(f"  {s}")

    disc = await build_discovery(rpc, cfg, state, scorer, queue, lock_monitor=lock_monitor, emit=disc_line,
                                 excluded=lambda: labelled | {r.token for r in monitor.retired}, tier1=tier1,
                                 rug_history=monitor.rugged_by_deployer)  # fmt: skip
    discovery_task = asyncio.create_task(disc.run()) if disc else None
    heartbeat.discovery = lambda: {**(disc.health() if disc else {}), "retirements": len(monitor.retired)}
    heartbeat.counters = lambda: {"skipped_no_value": executor.stats["skipped_no_value"] if executor else 0,
                                  "blacklisted_deployer": disc.stats["blacklisted_rugged_deployer"] if disc else 0}
    if executor is not None:
        executor.start_revival_watch()  # tokens kept by the value gate in earlier runs
    tier2 = None
    if cfg.history.enabled and cfg.history.tier2_enabled:

        def tier2_line(s: str) -> None:
            report.tier2.append(s)
            emit(f"  history: {s}")

        tier2 = asyncio.create_task(run_tier2(state, cfg.history, rpc, queue, history_rpcs=history_rpcs(),
                                              emit=tier2_line))  # fmt: skip
    try:
        # The block listener enqueues a whole block (header, txs, canary) before it
        # yields, so "N headers seen and queue empty" means block N is fully processed.
        t0 = time.monotonic()
        deadline = t0 + seconds if seconds else None

        def fire(token: str, at: float, mods: frozenset, trigger: Evidence | None) -> None:
            n = len(report.injected) + 1
            tr = Transition(token, state.block_number, state.timestamp, scorer.states[token], RiskState.EXIT_NOW,
                            scorer.score(token), f"synthetic:injected#{n}", trigger, scorer.snapshot(token))  # fmt: skip
            what = (f"trigger {trigger.detector} blk {trigger.block_number} tx {trigger.tx_hash[:12]}…"
                    if trigger else "no trigger")  # fmt: skip
            report.injected.append(f"{report.symbols[token]}@{at:g}s blk {tr.block_number} {what}"
                                   + (" ×2" if "dup" in mods else ""))  # fmt: skip
            emit(f"  INJECT synthetic EXIT_NOW {report.symbols[token]} @ blk {tr.block_number} ({what})"
                 + (" (delivered twice)" if "dup" in mods else ""))
            if executor is not None:
                for _ in range(2 if "dup" in mods else 1):
                    executor.submit(tr)

        def run_injections() -> None:
            now = time.monotonic() - t0
            while pending and now >= pending[0][1]:
                who, at, mods = pending.pop(0)
                if who == "*" and "fresh" in mods:  # the next real tx of ANY watched token (promoted ones too)
                    armed.append(("*", at, mods, now))
                    emit("  INJECT *: armed, fires on the next real tx of any watched token (fresh evidence)")
                    continue
                token = next((t for t, sym in report.symbols.items() if who.lower() in (t, sym.lower())), None)
                if token is None or token not in scorer.states:
                    report.injected.append(f"{who}@{at:g}s: not watched, skipped")
                    emit(f"  INJECT {who}: not a watched token, skipped")
                    continue
                if "fresh" in mods:  # wait for the token's next real tx: fresh evidence, guard must wait
                    armed.append((token, at, mods, now))
                    emit(f"  INJECT {report.symbols[token]}: armed, fires on its next real tx (fresh evidence)")
                    continue
                trigger = None
                if "reorg" in mods:  # TEST ONLY: a trigger whose tx does not exist on chain (as if reorged out)
                    fake = "0x" + keccak256(f"dev-radar test-only reorged trigger {token} {now}".encode()).hex()
                    trigger = Evidence("SYN", token, 1.0, state.block_number, state.timestamp, fake,
                                       "TEST-ONLY synthetic trigger (no such tx on chain)")  # fmt: skip
                fire(token, at, mods, trigger)
            for item in list(armed):
                token, at, mods, since = item
                if token == "*":
                    token = next((t for t in last_tx if t in scorer.states), "*")
                tx = last_tx.pop(token, None)
                if tx is not None:
                    armed.remove(item)
                    last_tx.clear()
                    fire(token, at, mods, Evidence("SYN", token, 1.0, tx.block_number, tx.timestamp, tx.hash,
                                                   "synthetic trigger on a real, fresh tx of this token"))  # fmt: skip
                elif now - since > 900:
                    armed.remove(item)
                    report.injected.append(f"{report.symbols.get(token, token)}@{at:g}s: no tx within 900 s, skipped")

        def more() -> bool:
            if deadline is not None:
                return time.monotonic() < deadline
            return len(report.blocks) < blocks or not queue.empty()

        while more():
            run_injections()
            if deadline is not None:  # never wait past the deadline (a quiet chain must not hang the run)
                wake = min([deadline] + [t0 + p[1] for p in pending[:1]])
                try:
                    obs = await asyncio.wait_for(queue.get(), max(0.05, wake - time.monotonic()))
                except asyncio.TimeoutError:
                    continue
            else:
                obs = await queue.get()
            try:
                step = monitor.process(obs)
            finally:
                queue.task_done()
            if executor is not None:
                executor.observe(obs)
                executor.on_transitions(step.transitions)
            health = heartbeat.observe(obs, step.evidence)
            for r in step.retirements:
                report.retirements.append(r)
                emit(f"  === RETIRED {r.symbol}: {r.reason} ({r.detail}) → label {r.label}")
            if health:
                report.health.append(health)
                emit(f"  {health}")
            if isinstance(obs, BlockHeader):
                report.blocks.append(obs.number)
                t = obs.timestamp_ms / 1000 if obs.timestamp_ms else obs.timestamp
                report.lags.append(time.time() - t)
            elif isinstance(obs, Tx) and armed and obs.block_number >= state.block_number - 1:  # live, not late
                for ts in state.tokens.values():
                    if any(lg.address in (ts.token, ts.pair) for lg in obs.logs):
                        last_tx[ts.token] = obs
            elif isinstance(obs, CanaryReading):
                report.readings[obs.token].append(obs)
            elif isinstance(obs, TokenMeta) and obs.token in state.tokens:  # a promoted token
                report.symbols.setdefault(obs.token, state.tokens[obs.token].watch.symbol)
            elif isinstance(obs, Notice):
                report.notices.append(obs)
                if limiter.allow(obs):
                    emit(f"  [notice {obs.code}] {report.symbols.get(obs.token, obs.token)}: {obs.details}")
            for ev in step.evidence:
                report.evidence.append(ev)
                if not limiter.allow(ev):
                    continue
                emit(f"  [{ev.detector} s={ev.strength:.2f}] {report.symbols.get(ev.token, ev.token[:10])} "
                     f"blk {ev.block_number}: {ev.summary}  (S={scorer.score(ev.token):.3f})")  # fmt: skip
            for tr in step.transitions:
                report.transitions.append(tr)
                emit(f"  >>> {report.symbols.get(tr.token, tr.token[:10])}: {tr.from_state.value} → {tr.to_state.value} "
                     f"S={tr.score:.3f} ({tr.reason})")  # fmt: skip
        run_injections()
    finally:
        if executor is not None:
            await executor.close()
            report.executor = dict(executor.stats)
            report.executions = list(executor.records)
        if tier1 is not None and tier1._worker is not None:
            tier1._worker.cancel()
        producer.cancel()
        extra = [t for t in (tier2, discovery_task) if t is not None]
        for t in extra:
            t.cancel()
        await asyncio.gather(producer, *extra, return_exceptions=True)
        if disc is not None:
            report.discovery = dict(disc.stats)
            report.candidates = list(disc.candidates.values())
            report.promoted = list(disc.promoted)
        report.labels = store.labels()
        report.final = {t: (scorer.states[t].value, scorer.score(t)) for t in state.tokens}
        report.transport = listener_stats(listeners)
        report.calls = getattr(rpc, "stats", {}).get("calls", 0)
        report.events = heartbeat.events
        report.health_windows = list(heartbeat.windows)
        report.suppressed = limiter.suppressed
        report.store_after = store.counts()
        report.ended = time.time()
        logging.getLogger("dev_radar").removeHandler(collector)
    return report


def _mods(m) -> frozenset:
    """Injection modifiers: a set of {"dup", "fresh", "reorg"} (a bare bool means dup)."""
    if isinstance(m, bool):
        return frozenset({"dup"}) if m else frozenset()
    return frozenset(m)


def _pct(a: int | None, b: int | None) -> str:
    if not a or b is None:
        return "n/a"
    return f"{(b - a) / a:+.2%}"


def format_summary(r: SmokeReport, max_lines: int = SUMMARY_MAX_LINES) -> list[str]:
    dur = (r.ended or time.time()) - r.started
    span = f"#{r.blocks[0]}–#{r.blocks[-1]}" if r.blocks else "none"
    lines = [
        "=" * 64,
        "Dev-Radar smoke test summary",
        "=" * 64,
        f"chain {r.chain}   snapshot block {r.snapshot_block}   duration {dur:.0f}s",
        f"blocks seen: {len(r.blocks)} ({span})",
    ]
    for n in [n for n in r.startup_notes if ": backfill " in n][:3]:
        lines.append(f"  {n}"[:160])
    warnings = [c for c in r.checks if c.level != "ok"]
    lines.append(f"preflight: {len(r.checks) - len(warnings)} ok, {len(warnings)} warning(s)")
    lines += [f"  ! {c.message}"[:160] for c in warnings[:2]]

    total = sum(len(v) for v in r.readings.values())
    lines.append(f"canary readings: {total}")
    shown = list(r.symbols.items())
    for token, sym in shown[:5]:
        rs = r.readings.get(token, [])
        if not rs:
            lines.append(f"  {sym:<10} no readings")
            continue
        live = [x for x in rs if x.disabled_reason is None]
        sim = [x.sell_reverted for x in live]
        quotes = [x.quote_out for x in live if x.quote_out is not None]
        disabled = len(rs) - len(live)
        lines.append(
            f"  {sym:<10} {len(rs):>4} readings  quote ok {len(quotes)}/{len(live)}  "
            f"sim ok {sim.count(False)} reverted {sim.count(True)} skipped {sim.count(None)}  "
            f"exit value {_pct(quotes[0] if quotes else None, quotes[-1] if quotes else None)}"
            + (f"  DISABLED {disabled}" if disabled else "")
        )
    if len(shown) > 5:
        lines.append(f"  … {len(shown) - 5} more tokens")

    by_type = Counter(ev.detector for ev in r.evidence)
    lines.append(f"evidence fired: {len(r.evidence)}" + (
        "  (" + ", ".join(f"{k}×{v}" for k, v in sorted(by_type.items())) + ")" if by_type else ""))  # fmt: skip
    for ev in r.evidence[:3]:
        lines.append(f"  [{ev.detector} s={ev.strength:.2f}] {r.symbols.get(ev.token, ev.token)} "
                     f"blk {ev.block_number}: {ev.summary}"[:160])  # fmt: skip
    if len(r.evidence) > 3:
        lines.append(f"  … {len(r.evidence) - 3} more in the store")
    if r.notices:
        codes = Counter(n.code for n in r.notices)
        lines.append("notices: " + ", ".join(f"{k}×{v}" for k, v in sorted(codes.items())))

    lines.append(f"state transitions: {len(r.transitions)}")
    for tr in r.transitions[:2]:
        lines.append(f"  {r.symbols.get(tr.token, tr.token)} blk {tr.block_number}: "
                     f"{tr.from_state.value} → {tr.to_state.value} S={tr.score:.3f} ({tr.reason})")  # fmt: skip

    if r.executor is not None:
        x = r.executor
        lines.append(f"executor (dry-run): {x['submitted']} EXIT_NOW submitted, {x['fired']} fired, "
                     f"{x['duplicates']} duplicate, {x['cooldown']} cooldown-suppressed, {x['refused']} refused; "
                     f"dry_run {x['dry_run']}, no_position {x['no_position']}, sim_reverted {x['sim_reverted']}, "
                     f"error {x['error']}, dismissed_reorg {x.get('dismissed_reorg', 0)}, "
                     f"skipped_no_value {x.get('skipped_no_value', 0)}, revival_candidates {x.get('revival_candidates', 0)}"
                     + (f"; injected {len(r.injected)}" if r.injected else ""))  # fmt: skip
        for e in r.executions[:3]:
            tx = e.get("tx") or {}
            ln = (f"  {e['symbol']} blk {e['block_number']} {e['status']}" + (" nominal" if e.get("nominal") else "")
                  + (f" gas {int(tx['gas'], 16)} maxFee {int(tx['maxFeePerGas'], 16) / 1e9:.4f}gwei "
                     f"data {tx['data'][:10]}…{len(tx['data']) // 2 - 1}B" if tx else f" {e['reason']}"))
            g = e.get("value_gate")
            if g:
                ln += (f" | gate Q {int(g['quote']) / 1e18:.6f} vs {g['margin']:g}×G {int(g['gas_cost_wei']) / 1e18:.8f} "
                       f"ETH → {'sell' if g['pass'] else 'KEEP'}")
            lines.append(ln[:200])
    if r.discovery:
        d = r.discovery
        lines.append(f"discovery: {d['pair_created']} PairCreated ({d['weth_pairs']} WETH), {d['candidates_added']} "
                     f"candidates added, {len(r.candidates)} in set, {d['evicted']} evicted, {d['promotions']} "
                     f"promoted, blacklisted {d['blacklisted_symbol']}+{d['blacklisted_deployer']}"
                     f"+{d.get('blacklisted_rugged_deployer', 0)} (symbol+deployer+RUGGED label), "
                     f"{d['polls']} polls")  # fmt: skip
        for c in sorted(r.candidates, key=lambda c: -c.reserve_weth)[:2]:
            held = f", above for {c.polls} polls" if c.above_since is not None else ""
            lines.append(f"  candidate {c.symbol[:12]} {c.token[:10]} WETH {c.reserve_weth / 1e18:.3f}{held}")
        for c in r.promoted[:3]:
            lines.append(f"  promoted {c.symbol[:12]} {c.token}")
    if r.labels:
        lines.append(f"labels written: {len(r.labels)} ({', '.join(x['symbol'] + ' ' + x['label'] for x in r.labels[:3])})")
    for x in r.tier2[:3]:
        lines.append(f"  {x}"[:200])
    for x in r.retirements[:3]:
        lines.append(f"retired: {x.symbol} {x.reason} ({x.detail}) → {x.label}")
    lines.append("final state:")
    for token, (st, s) in r.final.items():
        lines.append(f"  {r.symbols.get(token, token):<10} {st:<9} S={s:.3f}")

    added = {k: r.store_after.get(k, 0) - r.store_before.get(k, 0) for k in r.store_after}
    lines.append(f"store {r.store_path}: +{added.get('events', 0)} events, +{added.get('canary_readings', 0)} "
                 f"canary rows, +{added.get('score_transitions', 0)} transitions")  # fmt: skip
    t = r.transport
    if r.lags:
        from .ops import percentile

        lines.append(f"throughput: {r.events / max(dur, 1e-9):.1f} events/s, {r.calls / max(dur, 1e-9):.1f} calls/s; "
                     f"lag p50 {percentile(r.lags, 0.5):.2f}s p95 {percentile(r.lags, 0.95):.2f}s "
                     f"p99 {percentile(r.lags, 0.99):.2f}s max {max(r.lags):.2f}s; canary cadence "
                     f"{t.get('cadence_readings', 0)} swap {t.get('swap_readings', 0)}")  # fmt: skip
    lines.append(f"transport: ws errors {t.get('ws_errors', 0)}, stalls {t.get('stalls', 0)}, reconnects "
                 f"{t.get('reconnects', 0)}, failovers {t.get('failovers', 0)}; duplicate alerts suppressed "
                 f"{r.suppressed}")  # fmt: skip
    lines.append(f"errors/warnings logged: {len(r.errors)}")
    lines += [f"  {e}"[:160] for e in r.errors[-2:]]
    if r.error:
        lines.append(f"ended with error: {r.error}"[:160])

    if len(lines) > max_lines:
        lines = lines[: max_lines - 1] + [f"(summary truncated to {max_lines} lines)"]
    return lines
