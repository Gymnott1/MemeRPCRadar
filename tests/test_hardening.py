"""Execution hardening: never-stalling rebuilds, background tier 1, label timings."""

from __future__ import annotations

import asyncio
import dataclasses
import time

from helpers import (
    DEPLOYER,
    E18,
    PAIR,
    T0,
    TOKEN,
    FakeChain,
    FakeRpc,
    block_hash,
    hx,
    raw_transfer,
    raw_tx,
    run,
)

from dev_radar.config import LifecycleConfig, load_config
from dev_radar.lifecycle import Lifecycle
from dev_radar.listener.events import EventListener
from dev_radar.types import BlockHeader, CanaryTarget, Interest, Tier1Update, Tx, from_record, to_record

NEW, NEWPAIR = "0x" + "a1" * 20, "0x" + "a2" * 20


class ClockedRpc:
    """A chain that advances in wall time: `drive` produces block n every `dt` s, pushing its logs to
    every logs subscription whose address filter matches, then the head. Slow getLogs for `slow`."""

    def __init__(self, chain: FakeChain, start: int):
        self.chain, self.head = chain, start
        self.calls: list[tuple[str, list]] = []
        self.subs: list[tuple[str, dict | None, asyncio.Queue, float]] = []
        self.slow: set[str] = set()
        self.slow_s = 2.5
        self.fill_started: list[tuple[float, int, frozenset]] = []

    async def call(self, method, params=None):
        params = params or []
        self.calls.append((method, params))
        if method == "eth_getBlockByNumber":
            return self.chain.blocks[self.head] if params[0] == "latest" else self.chain.get_block(params)
        if method == "eth_getLogs":
            f = params[0]
            addrs = frozenset(a.lower() for a in (f["address"] if isinstance(f["address"], list) else [f["address"]]))
            if addrs & self.slow:
                self.fill_started.append((time.monotonic(), int(f["fromBlock"], 16), addrs))
                await asyncio.sleep(self.slow_s)
            hi = min(int(f["toBlock"], 16), self.head)
            return self.chain.get_logs([{**f, "toBlock": hex(hi)}])
        raise AssertionError(method)

    async def subscribe(self, kind, *params):
        q: asyncio.Queue = asyncio.Queue()
        entry = (kind, params[0] if params else None, q, time.monotonic())
        self.calls.append(("subscribe", [kind, *params]))
        self.subs.append(entry)
        try:
            while True:
                yield await q.get()
        finally:
            self.subs.remove(entry)

    async def drive(self, lo: int, hi: int, dt: float, on_block=None):
        for n in range(lo, hi + 1):
            self.head = n
            ts = self.chain.blocks[n]["timestamp"]
            for kind, flt, q, _ in list(self.subs):
                if kind == "logs":
                    for lg in self.chain.logs.get(block_hash(n), []):
                        if lg["address"].lower() in {a.lower() for a in flt["address"]}:
                            q.put_nowait({**lg, "blockTimestamp": ts})
            b = self.chain.blocks[n]
            for kind, _, q, _ in list(self.subs):
                if kind == "newHeads":
                    q.put_nowait({"number": b["number"], "hash": b["hash"], "parentHash": b["parentHash"],
                                  "timestamp": b["timestamp"], "timestampMs": hx(int(b["timestamp"], 16) * 1000)})
            if on_block:
                on_block(n)
            await asyncio.sleep(dt)


def _xfer_block(chain, n, token, h):
    chain.add_block(n, [(raw_tx(h, DEPLOYER, token), [raw_transfer(token, DEPLOYER, "0x" + "77" * 20, E18, h, 0)])])


def test_promotion_never_stalls_the_clock_and_new_logs_are_held_then_released_in_order():
    """Scripted promotion with a SLOW (2.5 s) rebuild-window fill and a held tier 1: the clock and the
    existing token keep flowing (header gaps < 2 s), the new token's logs come once, in block order,
    only after both the fill and the hold are done. Retirement resubscribes at once."""
    chain = FakeChain()
    old_txs = {105: "0x" + "b5" * 32, 115: "0x" + "c5" * 32, 140: "0x" + "d0" * 32}
    new_txs = {103: "0x" + "e3" * 32, 112: "0x" + "f2" * 32, 120: "0x" + "f0" * 32}
    for n in range(100, 161):
        if n in old_txs:
            _xfer_block(chain, n, TOKEN, old_txs[n])
        elif n in new_txs:
            _xfer_block(chain, n, NEW, new_txs[n])
        else:
            chain.add_block(n)
    watched = {TOKEN: (PAIR, 100, False)}

    def interest():
        addrs = frozenset(a for t, (p, _, _) in watched.items() for a in (t, p))
        starts = tuple((a, s) for t, (p, s, _) in watched.items() for a in (t, p))
        held = frozenset(a for t, (p, _, h) in watched.items() if h for a in (t, p))
        return Interest(addrs, frozenset(), frozenset(), tuple(CanaryTarget(t, p, True, None) for t, (p, _, _) in
                                                             watched.items()), (), starts, held)  # fmt: skip

    rpc = ClockedRpc(chain, 100)
    rpc.slow = {NEW, NEWPAIR}
    ev = EventListener(rpc, interest, start_block=101, watchdog_s=5, sender_refresh_s=1e9, fill_settle_blocks=2)
    marks: dict[str, float] = {}

    def on_block(n):
        if n == 104:  # promotion: snapshot at 102, tier 1 pending
            watched[NEW] = (NEWPAIR, 102, True)
            marks["promoted"] = time.monotonic()
            ev.refresh()
        elif n == 125:  # tier 1 applied → hold released (the fill is still running)
            watched[NEW] = (NEWPAIR, 102, False)
            ev.refresh()
        elif n == 150:  # retirement of the old token
            watched.pop(TOKEN)
            marks["retired"] = time.monotonic()
            ev.refresh()

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(ev.run(q))
        while not rpc.subs:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        drive = asyncio.create_task(rpc.drive(101, 160, 0.1, on_block))
        got: list[tuple[float, object]] = []
        while not (drive.done() and q.empty()):
            try:
                item = await asyncio.wait_for(q.get(), 0.5)
                got.append((time.monotonic(), item))  # stamped on arrival
            except asyncio.TimeoutError:
                pass
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return got

    got = run(go(), timeout=20)
    headers = [(t, o.number) for t, o in got if isinstance(o, BlockHeader)]
    nums = [n for _, n in headers]
    assert nums == sorted(nums) and nums[-1] >= 158
    gaps = [b[0] - a[0] for a, b in zip(headers, headers[1:], strict=False)]
    assert max(gaps) < 2.0, f"clock stalled {max(gaps):.2f}s"
    assert max(gaps) < 0.6  # in fact never more than a few block intervals

    def at(h):  # index in the output stream
        return next(i for i, (_, o) in enumerate(got) if isinstance(o, Tx) and o.hash == h)

    def header_idx(n):
        return next(i for i, (_, o) in enumerate(got) if isinstance(o, BlockHeader) and o.number == n)

    # the existing token is processed on time while the slow fill runs
    for b in (105, 115):
        assert at(old_txs[b]) < header_idx(b + 1)
    # the new token: every tx once, block order, after the fill completed and the hold ended
    new_seen = [o.hash for _, o in got if isinstance(o, Tx) and o.hash in new_txs.values()]
    assert new_seen == [new_txs[103], new_txs[112], new_txs[120]]
    (fill_t, fill_from, fill_addrs), = rpc.fill_started
    assert fill_from == 103 and fill_addrs == {NEW, NEWPAIR}
    first_new_t = got[at(new_txs[103])][0]
    assert first_new_t >= fill_t + rpc.slow_s - 0.05
    assert at(new_txs[103]) > header_idx(125)
    # resubscribed immediately (periodic checks are off): promotion and retirement
    subs = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "logs"]
    assert [set(p[1]["address"]) for p in subs] == [{TOKEN, PAIR}, {TOKEN, PAIR, NEW, NEWPAIR}, {NEW, NEWPAIR}]
    assert ev.stats["resubscribes"] == 2
    assert at(old_txs[140]) < header_idx(141)  # the old token flowed until it was retired


def test_background_tier1_merges_exactly_like_the_inline_rebuild():
    from test_history_locks import LOCKER, WATCH, history_chain
    from test_preflight_smoke import SmokeEvm

    from dev_radar.listener.bootstrap import bootstrap
    from dev_radar.listener.tier1bg import Tier1Runner

    def world():
        chain, evm = history_chain(), SmokeEvm()
        evm.reserves[6000] = (500_000 * E18, 50 * E18)
        evm.our_balance[6000] = 0
        evm.holder_balances = {(PAIR, DEPLOYER): 400 * E18, (PAIR, LOCKER): 600 * E18}
        rpc = FakeRpc().install(chain, evm)
        rpc.handlers["eth_getBlockByNumber"] = lambda p: {"number": hex(6000), "timestamp": hex(T0), "hash": "0x1"}
        return rpc

    cfg = load_config()
    cfg = dataclasses.replace(cfg, locks=dataclasses.replace(cfg.locks, providers=()))
    inline = run(bootstrap(world(), cfg, [WATCH])).state.tokens[TOKEN]

    async def background():
        rpc = world()
        res = await bootstrap(rpc, cfg, [WATCH], background_history=True)
        ts = res.state.tokens[TOKEN]
        assert ts.tier1_pending and not ts.history_complete and res.pending == [ts]
        assert res.state.interest().held == {TOKEN, PAIR}
        q: asyncio.Queue = asyncio.Queue()
        hooks = []
        res.state.watch_hooks.append(lambda: hooks.append(1))
        runner = Tier1Runner(rpc, cfg, res.state, q, factory=res.factory, history_rpc=rpc)
        runner.submit(ts, res.state.block_number, res.head_ts)
        upd = await asyncio.wait_for(q.get(), 5)
        assert isinstance(upd, Tier1Update) and from_record(to_record(upd)) == upd  # stored and replayable
        res.state.apply(upd)
        assert hooks == [1] and res.state.interest().held == frozenset()
        return ts, upd

    bg, upd = run(background())
    assert upd.complete and upd.snapshot_block == 6000 and upd.error is None
    for f in ("balances", "lp_balances", "linked", "sold", "first_seen_ts", "history_complete", "pair_created_block",
              "token_created_block", "history_from_block", "pair_created_ts"):
        assert getattr(bg, f) == getattr(inline, f), f
    assert list(bg.receipts) == list(inline.receipts)
    assert {a: list(q) for a, q in bg.sells.items()} == {a: list(q) for a, q in inline.sells.items()}
    assert not bg.tier1_pending


def test_failed_background_tier1_still_releases_the_hold():
    from test_history_locks import WATCH
    from test_preflight_smoke import SmokeEvm

    from dev_radar.listener.bootstrap import bootstrap_token
    from dev_radar.listener.rpc import RpcError
    from dev_radar.listener.tier1bg import Tier1Runner
    from dev_radar.state import ChainState

    evm = SmokeEvm()
    evm.reserves[6000] = (500_000 * E18, 50 * E18)
    rpc = FakeRpc().install(None, evm)
    cfg = load_config()

    async def go():
        ts = await bootstrap_token(rpc, WATCH, quote_token=cfg.chain.quote_token, tag=hex(6000), head_ts=T0)
        st = ChainState({ts.token: ts}, cfg.chain.router, 2, block_number=6000, timestamp=T0)
        q: asyncio.Queue = asyncio.Queue()
        broken = FakeRpc()
        broken.handlers["eth_getCode"] = lambda p: RpcError(-32000, "node down")
        broken.handlers["eth_getBlockByNumber"] = lambda p: RpcError(-32000, "node down")
        broken.handlers["eth_getLogs"] = lambda p: RpcError(-32000, "node down")
        broken.handlers["eth_call"] = lambda p: RpcError(-32000, "node down")
        runner = Tier1Runner(rpc, cfg, st, q, factory="0x" + "fa" * 20, history_rpc=broken)
        runner.submit(ts, 6000, T0)
        upd = await asyncio.wait_for(q.get(), 5)
        st.apply(upd)
        return st, upd

    st, upd = run(go())
    assert upd.error and not st.tokens[TOKEN].tier1_pending and st.interest().held == frozenset()


# ------------------------------------------------------------------ label timings


def test_label_rows_carry_first_evidence_exit_now_and_collapse_times(tmp_path):
    from dev_radar.lifecycle import Retirement
    from dev_radar.store import Store

    lc = Lifecycle(LifecycleConfig(sample_interval_s=1))
    from dev_radar.lifecycle import TokenTrack

    tr = TokenTrack(started_ts=0)
    for t, r in [(0, 100), (10, 100), (20, 50), (30, 31), (40, 29), (50, 5)]:
        lc._lp(tr, t, r)
    assert tr.collapse_ts == 40  # first sample more than 70 % below the window peak (29 < 30)
    r = Retirement(TOKEN, "MEME", 60, 1, "lp_drawdown", "RUGGED", 100, 100, 5, 0.95, 0.0, "x",
                   first_evidence_ts=12, exit_now_ts=25, collapse_ts=40)  # fmt: skip
    assert (r.exit_lead_s, r.evidence_lead_s) == (15, 28)
    with Store(tmp_path / "l.sqlite", retention_days=90) as st:
        st.write_label(r)
        (row,) = st.labels()
        assert (row["first_evidence_ts"], row["exit_now_ts"], row["collapse_ts"], row["exit_lead_s"]) == (12, 25, 40, 15)
        cols = st._db.execute("SELECT first_evidence_ts, exit_now_ts, collapse_ts FROM labels").fetchone()
        assert tuple(cols) == (12, 25, 40)


def test_label_timing_backfill_from_stored_events_is_append_only_and_overlaid(tmp_path):
    import sqlite3

    from dev_radar.labeltimings import compute_timings
    from dev_radar.lifecycle import Retirement
    from dev_radar.scoring import RiskState, Transition
    from dev_radar.store import Store
    from dev_radar.types import CanaryReading, Evidence

    path = tmp_path / "old.sqlite"
    with Store(path, retention_days=36500) as st:  # a label row without timings, as written before them
        st.write_label(Retirement(TOKEN, "MEME", 500, 9, "lp_drawdown", "RUGGED", 100, 100, 1, 1.0, 0.0, "x"))
        for i, (ts, rq) in enumerate([(100, 50 * E18), (200, 50 * E18), (310, 10 * E18), (320, E18)]):
            st.write(CanaryReading(TOKEN, i, ts, E18, 1, False, 10**24, rq))
        ev = Evidence("E4", TOKEN, 0.6, 2, 205, "0x" + "ab" * 32, "LP approval")
        st.write(None, [ev, dataclasses.replace(ev, detector="E6", timestamp=300, tx_hash="0x" + "cd" * 32)])
        st.write(None, (), [Transition(TOKEN, 3, 300, RiskState.ARMED, RiskState.EXIT_NOW, 0.9, "evidence:E6",
                                       None, ())])  # fmt: skip
        t = compute_timings(st, TOKEN, LifecycleConfig(sample_interval_s=1), "0x4200000000000000000000000000000000000006")
        assert (t["first_evidence_ts"], t["exit_now_ts"], t["collapse_ts"]) == (205, 300, 310)
        assert (t["exit_lead_s"], t["evidence_lead_s"]) == (10, 105)
        st.write_label_backfill(TOKEN, t)
        (row,) = st.labels()
        assert row["timings_source"] == "backfill" and row["collapse_ts"] == 310 and row["exit_lead_s"] == 10
        try:
            st._db.execute("UPDATE labels SET collapse_ts = 1")
            raise AssertionError("labels must stay append-only")
        except sqlite3.DatabaseError:
            pass


def test_promotion_watches_at_once_and_hands_history_to_the_background():
    from test_preflight_smoke import SmokeEvm
    from test_history_locks import WATCH

    from dev_radar.discovery import Candidate, Promoter
    from dev_radar.scoring import Scorer
    from dev_radar.state import ChainState

    evm = SmokeEvm()
    evm.reserves[6000] = (500_000 * E18, 50 * E18)
    rpc = FakeRpc().install(None, evm)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: {"number": hex(6000), "timestamp": hex(T0), "hash": "0x1"}
    cfg = load_config()
    cfg = dataclasses.replace(cfg, locks=dataclasses.replace(cfg.locks, providers=()))
    state = ChainState({}, cfg.chain.router, 2, block_number=6000, timestamp=T0)
    hooks: list[int] = []
    state.watch_hooks.append(lambda: hooks.append(len(state.tokens)))

    class Runner:
        jobs: list = []

        def submit(self, ts, number, head_ts, priority=1):
            ts.tier1_pending = True
            self.jobs.append((ts.token, number, priority))

    runner = Runner()
    q: asyncio.Queue = asyncio.Queue()
    promoter = Promoter(rpc, cfg, state, Scorer(cfg, state), q, factory="0x" + "fa" * 20, tier1=runner)
    c = Candidate(WATCH.token, WATCH.pair, False, 5990, "0x" + "ab" * 32, T0, symbol="MEME", deployer=WATCH.deployer)
    assert run(promoter(c))
    ts = state.tokens[TOKEN]
    assert ts.tier1_pending and runner.jobs == [(TOKEN, 6000, 0)]  # promotions jump the start-up queue
    assert hooks == [1]  # the listener was told right after the token joined
    assert state.interest().held == {TOKEN, PAIR}
    assert not [m for m, _ in rpc.calls if m == "eth_getLogs"]  # no history on the promotion path itself
