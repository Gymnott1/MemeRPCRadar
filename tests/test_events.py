"""Event-driven listener: ordered logs, newHeads as clock, gap fill, watchdog, tx feed,
canary cadence + Swap trigger, snapshot-cadence allowance, and an event-mode smoke run."""

from __future__ import annotations

import asyncio
import dataclasses


from dev_radar.config import load_config
from dev_radar.listener.canary import CanaryProbe
from dev_radar.listener.events import LOG_TOPICS, CanaryScheduler, EventListener, Snapshotter
from dev_radar.smoke import SmokeReport, run_smoke
from dev_radar.store import Store
from dev_radar.types import BlockHeader, CanaryTarget, Interest, Notice, Tx
from helpers import (
    DEPLOYER, E18, OURS, PAIR, ROUTER, T0, TOKEN, WETH, FakeChain, FakeEvm, FakeRpc, block_hash, drain_until,
    hx, raw_swap, raw_sync, raw_transfer, raw_tx, run,
)  # fmt: skip
from test_resilience import STALL, LiveRpc

FRESH = "0x" + "f1" * 20


def _interest(senders=frozenset({DEPLOYER})):
    return lambda: Interest(frozenset({TOKEN, PAIR}), frozenset({TOKEN, PAIR, ROUTER}), senders,
                            (CanaryTarget(TOKEN, PAIR, True, None),))  # fmt: skip


def _sell(chain: FakeChain, n: int, h: str, amount=1_000 * E18, out=E18 // 10, index=0):
    logs = [raw_transfer(TOKEN, DEPLOYER, PAIR, amount, h, 0), raw_sync(PAIR, 500_000 * E18, 50 * E18, h, 1),
            raw_swap(PAIR, ROUTER, DEPLOYER, amount, 0, 0, out, h, 2)]  # fmt: skip
    chain.add_block(n, [(raw_tx(h, DEPLOYER, ROUTER, index=index), logs)])


def _sub_logs(chain: FakeChain, n: int) -> list[dict]:
    """What the logs subscription would deliver for block n (Alchemy adds blockTimestamp)."""
    ts = chain.blocks[n]["timestamp"]
    return [{**lg, "blockTimestamp": ts} for lg in chain.logs[block_hash(n)]]


def _head(chain: FakeChain, n: int) -> dict:
    b = chain.blocks[n]
    return {"number": b["number"], "hash": b["hash"], "parentHash": b["parentHash"], "timestamp": b["timestamp"],
            "timestampMs": hx(int(b["timestamp"], 16) * 1000)}  # fmt: skip


async def _run(producer, until, timeout=5):
    q: asyncio.Queue = asyncio.Queue()
    task = asyncio.create_task(producer.run(q))
    try:
        return await asyncio.wait_for(drain_until(q, until), timeout)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def _kinds(items):
    return [("H", o.number) if isinstance(o, BlockHeader) else ("T", o.block_number, o.hash[-2:])
            for o in items if isinstance(o, (BlockHeader, Tx))]  # fmt: skip


def _headers(items):
    return [o.number for o in items if isinstance(o, BlockHeader)]


# ------------------------------------------------------------------ ordering + clock


def test_logs_released_in_order_before_the_next_header_without_block_fetches():
    chain = FakeChain()
    chain.add_block(100)
    _sell(chain, 101, "0x" + "a1" * 32)
    chain.add_block(102)
    _sell(chain, 103, "0x" + "a3" * 32)
    chain.add_block(104)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    chain.add_block(105)
    rpc.subscriptions["newHeads"] = [[_head(chain, n) for n in (101, 102, 103, 104, 105)] + [STALL]]
    # heads and logs interleave on the socket: logs of a block may land after the next head
    rpc.subscriptions["logs"] = [[tuple(_sub_logs(chain, 101)), tuple(_sub_logs(chain, 103)), STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5)

    items = run(_run(ev, lambda it: 104 in _headers(it)))

    kinds = _kinds(items)
    assert kinds == [("H", 100), ("H", 101), ("T", 101, "a1"), ("H", 102), ("H", 103), ("T", 103, "a3"), ("H", 104)]
    for i, k in enumerate(kinds):  # invariant: every tx comes after the header of the block before it
        if k[0] == "T":
            assert ("H", k[1] - 1) in kinds[:i] and all(h[1] <= k[1] for h in kinds[:i] if h[0] == "H")
    txs = [o for o in items if isinstance(o, Tx)]
    assert [len(t.logs) for t in txs] == [3, 3] and txs[0].timestamp == int(chain.blocks[101]["timestamp"], 16)
    assert txs[0].sender == "0x" + "0" * 40  # logs carry no sender; E2 reads token flows, not tx.sender
    fetched = [p[0] for m, p in rpc.calls if m == "eth_getBlockByNumber"]
    assert fetched == ["latest"]  # the start-up head only: no per-block fetches
    (flt,) = [p[1] for m, p in rpc.calls if m == "subscribe" and p[0] == "logs"]
    assert flt["topics"] == [LOG_TOPICS] and set(flt["address"]) == {TOKEN, PAIR}


def test_startup_gap_is_filled_with_ranged_getlogs():
    chain = FakeChain()
    for n in range(100, 131):
        chain.add_block(n)
    _sell(chain, 105, "0x" + "b5" * 32)
    _sell(chain, 120, "0x" + "c0" * 32)
    chain.max_span = 10
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[130] if p[0] == "latest" else chain.get_block(p)
    rpc.subscriptions["newHeads"] = [[STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5)
    items = run(_run(ev, lambda it: 130 in _headers(it)))
    assert _kinds(items) == [("T", 105, "b5"), ("T", 120, "c0"), ("H", 130)]
    assert ev.synced_to == 130 and ev.stats["gap_blocks"] == 30


def test_skipped_heads_trigger_a_gap_fill_and_duplicates_are_dropped():
    chain = FakeChain()
    for n in range(100, 106):
        chain.add_block(n)
    _sell(chain, 102, "0x" + "d2" * 32)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    # head 101, then 104 (102–103 skipped); the subscription ALSO delivers block 102's logs, late
    chain.add_block(106)
    rpc.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 104), _head(chain, 105), _head(chain, 106), STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5)
    items = run(_run(ev, lambda it: 105 in _headers(it)))
    assert [k for k in _kinds(items) if k[0] == "T"] == [("T", 102, "d2")]
    assert ev.stats["gaps"] == 1 and ev.stats["gap_blocks"] == 2  # heads 102–103 skipped: both fetched

    rpc2 = LiveRpc().install(chain)
    rpc2.handlers["eth_getBlockByNumber"] = rpc.handlers["eth_getBlockByNumber"]
    rpc2.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 104), _head(chain, 105), _head(chain, 106),
                                       STALL]]  # fmt: skip
    rpc2.subscriptions["logs"] = [[tuple(_sub_logs(chain, 102)), STALL]]  # the same logs again from the subscription
    ev2 = EventListener(rpc2, _interest(), start_block=101, watchdog_s=5)
    items2 = run(_run(ev2, lambda it: 105 in _headers(it)))
    assert [k for k in _kinds(items2) if k[0] == "T"] == [("T", 102, "d2")]  # emitted exactly once
    assert all(len(t.logs) == 3 for t in items2 if isinstance(t, Tx))


def _overlap_run(chain, logs_session):
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    heads = [_head(chain, 101), _head(chain, 104), _head(chain, 105), _head(chain, 106)]
    rpc.subscriptions["newHeads"] = [[0.01] + [x for h in heads for x in (h, 0.05)] + [STALL]]
    rpc.subscriptions["logs"] = [logs_session]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5)
    items = run(_run(ev, lambda it: 105 in _headers(it)))
    return ev, [t for t in items if isinstance(t, Tx)]


def test_a_log_seen_by_both_the_subscription_and_a_gap_fill_is_emitted_once():
    chain = FakeChain()
    for n in (100, 101, 103, 104, 105, 106):
        chain.add_block(n)
    _sell(chain, 102, "0x" + "d2" * 32)
    # (a) subscription first: block 102 is buffered (unreleased) when the skipped-heads fill fetches it again
    ev, txs = _overlap_run(chain, [tuple(_sub_logs(chain, 102)), STALL])
    assert [(t.block_number, len(t.logs)) for t in txs] == [(102, 3)]  # merged in the buffer, not doubled
    assert ev.stats["gap_blocks"] == 2 and ev.stats["late_logs"] == 0
    # (b) fill first: the subscription copy arrives after block 102 was released → counted as duplicates
    ev, txs = _overlap_run(chain, [0.1, tuple(_sub_logs(chain, 102)), STALL])  # heads at 10, 60, 110, 160 ms
    assert [(t.block_number, len(t.logs)) for t in txs] == [(102, 3)]
    assert ev.stats["dup_logs"] == 3 and ev.stats["late_logs"] == 0, ev.stats


def test_removed_logs_are_ignored():
    chain = FakeChain()
    chain.add_block(100)
    _sell(chain, 101, "0x" + "e1" * 32)
    chain.add_block(102)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    chain_logs = chain.logs.pop(block_hash(101))  # not served by getLogs: subscription only
    chain.add_block(103)
    rpc.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 102), _head(chain, 103), STALL]]
    rpc.subscriptions["logs"] = [[tuple({**lg, "removed": True, "blockTimestamp": hx(T0)} for lg in chain_logs), STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5)
    items = run(_run(ev, lambda it: 102 in _headers(it)))
    assert not [o for o in items if isinstance(o, Tx)] and ev.stats["removed_logs"] == 3


# ------------------------------------------------------------------ watchdog


def test_watchdog_stall_reconnects_resubscribes_and_gap_fills():
    chain = FakeChain()
    for n in range(100, 110):
        chain.add_block(n)
    _sell(chain, 104, "0x" + "f4" * 32)
    rpc = LiveRpc().install(chain)
    latest = iter([100, 106, 109])
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[next(latest)] if p[0] == "latest" else chain.get_block(p)
    rpc.subscriptions["newHeads"] = [[_head(chain, 101), STALL], [_head(chain, 107), _head(chain, 108),
                                                                   _head(chain, 109), STALL]]  # fmt: skip
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=0.05, backoff=(0.0, 0.0))
    items = run(_run(ev, lambda it: 108 in _headers(it)))
    assert ("T", 104, "f4") in _kinds(items)  # block 104 was only ever seen through the gap fill
    assert ev.stats["stalls"] >= 1 and rpc.reconnects >= 1
    assert sum(1 for m, p in rpc.calls if m == "subscribe" and p[0] == "newHeads") >= 2


def test_failover_after_failed_cycles():
    chain = FakeChain()
    chain.add_block(100)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: ConnectionError("down") if rpc.failovers == 0 else chain.blocks[100]
    rpc.subscriptions["newHeads"] = []
    ev = EventListener(rpc, _interest(), start_block=100, watchdog_s=5, backoff=(0.0, 0.0), failover_after=3)
    run(_run(ev, lambda it: 100 in _headers(it)))
    assert rpc.failovers == 1 and ev.stats["failovers"] == 1


# ------------------------------------------------------------------ tx feed


def test_tx_feed_adds_native_transfers_and_senders():
    chain = FakeChain()
    for n in range(100, 104):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    fund = raw_tx("0x" + "99" * 32, DEPLOYER, FRESH, value=E18, block=101)
    rpc.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 102), _head(chain, 103), STALL]]
    rpc.subscriptions["alchemy_minedTransactions"] = [[{"removed": False, "transaction": fund}, STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5, tx_subscription="alchemy_minedTransactions")
    items = run(_run(ev, lambda it: any(isinstance(o, Tx) for o in it) and 102 in _headers(it)))
    (t,) = [o for o in items if isinstance(o, Tx)]
    assert (t.sender, t.to, t.value, t.block_number) == (DEPLOYER, FRESH, E18, 101)
    (sub,) = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "alchemy_minedTransactions"]
    assert sub[1]["addresses"] == [{"from": DEPLOYER}] and sub[1]["hashesOnly"] is False


def test_tx_feed_refusal_is_a_notice_not_a_crash():
    chain = FakeChain()
    for n in range(100, 104):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    from dev_radar.listener.rpc import RpcError

    rpc.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 102), _head(chain, 103), STALL]]
    rpc.subscriptions["alchemy_minedTransactions"] = [[RpcError(-32601, "unsupported subscription")],
                                                      [RpcError(-32601, "unsupported subscription")]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5, tx_subscription="alchemy_minedTransactions")
    items = run(_run(ev, lambda it: 102 in _headers(it) and any(isinstance(o, Notice) for o in it)))
    (n,) = [o for o in items if isinstance(o, Notice)]
    assert n.code == "TX_FEED_UNAVAILABLE" and ev.stats["ws_errors"] == 0
    subs = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "alchemy_minedTransactions"]
    assert "addresses" in subs[0][1] and "addresses" not in subs[1][1]  # filtered, then unfiltered, then give up


W_A, W_B, W_C, STRANGER = ("0x" + c * 20 for c in ("a1", "a2", "a3", "5a"))


def _feed_world(feed_sessions, *, extra=frozenset()):
    chain = FakeChain()
    for n in range(100, 106):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    rpc.subscriptions["newHeads"] = [[x for n in range(101, 106) for x in (_head(chain, n), 0.02)] + [STALL]]
    rpc.subscriptions["alchemy_minedTransactions"] = feed_sessions
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5, tx_subscription="alchemy_minedTransactions",
                       extra_senders=extra)  # fmt: skip
    return rpc, ev


def _mined(h, frm, to, block, value=E18 // 100):
    return {"removed": False, "transaction": raw_tx(h, frm, to, value=value, block=block)}


def test_tx_feed_filter_includes_our_wallet_and_falls_back_to_unfiltered_with_local_filtering():
    from dev_radar.listener.rpc import RpcError

    fund = _mined("0x" + "91" * 32, DEPLOYER, FRESH, 102)
    noise = _mined("0x" + "92" * 32, STRANGER, FRESH, 102)  # the unfiltered feed carries everyone
    rpc, ev = _feed_world([[RpcError(-32602, "addresses filter not supported on this plan")],
                           [0.01, noise, fund, STALL]], extra=frozenset({OURS}))  # fmt: skip
    items = run(_run(ev, lambda it: 104 in _headers(it)))
    subs = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "alchemy_minedTransactions"]
    assert subs[0][1]["addresses"] == [{"from": a} for a in sorted({DEPLOYER, OURS})]  # insiders + our own wallet
    assert "addresses" not in subs[1][1] and ev._feed_global
    txs = [o for o in items if isinstance(o, Tx)]
    assert [(t.sender, t.to) for t in txs] == [(DEPLOYER, FRESH)]
    assert ev.stats["feed_dropped"] == 1 and not any(isinstance(o, Notice) for o in items)


def test_e8_fires_from_mined_tx_fixtures_end_to_end():
    from dev_radar.detectors import build_detectors
    from dev_radar.engine import Engine
    from helpers import make_state

    feed = [_mined("0x" + f"{i:064x}", DEPLOYER, w, 102 + i // 2) for i, w in enumerate((W_A, W_B, W_C))]
    rpc, ev = _feed_world([[0.01, *feed, STALL]])
    items = run(_run(ev, lambda it: 104 in _headers(it)))
    cfg = load_config()
    engine = Engine(make_state(), build_detectors(cfg), amm=cfg.amm, strict=True)
    fired = [e for o in items for e in engine.process(o)]
    e8 = [e for e in fired if e.detector == "E8"]
    assert len(e8) == 1 and e8[0].details["wallets"] == sorted([W_A, W_B, W_C])


def test_gap_fill_logs_that_mined_txs_are_not_refetched(caplog):
    chain = FakeChain()
    for n in range(100, 106):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    rpc.subscriptions["newHeads"] = [[_head(chain, 101), _head(chain, 104), _head(chain, 105), STALL]]
    rpc.subscriptions["alchemy_minedTransactions"] = [[STALL]]
    ev = EventListener(rpc, _interest(), start_block=101, watchdog_s=5, tx_subscription="alchemy_minedTransactions")
    with caplog.at_level("INFO", logger="dev_radar.listener.events"):
        run(_run(ev, lambda it: 104 in _headers(it)))
    assert ev.stats["feed_gap_blocks"] == 2 and "mined txs of tracked senders are not" in caplog.text


# ------------------------------------------------------------------ canary + snapshots


def _probe(evm_blocks, simulate=False, allowance=None):
    evm = FakeEvm()
    for n in evm_blocks:
        evm.reserves[n] = (500_000 * E18, 50 * E18)
        evm.our_balance[n] = 1_000 * E18
        if allowance is not None:
            evm.allowance[n] = allowance
    rpc = FakeRpc()
    rpc.handlers["eth_call"] = evm.eth_call
    return CanaryProbe(rpc, router=ROUTER, quote_token=WETH, our_wallet=OURS, simulate_sell=simulate,
                       allowance_per_read=False), evm  # fmt: skip


def test_canary_cadence_plus_swap_trigger_and_no_backwards_readings():
    probe, _ = _probe(range(100, 120))
    clock = [BlockHeader(110, "0x", "0x", T0 + 20)]
    targets = (CanaryTarget(TOKEN, PAIR, True, None),)
    sched = CanaryScheduler(probe, lambda: targets, lambda: clock[0], interval_s=0.05)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(sched.run(q))
        await asyncio.sleep(0.01)
        sched.on_swap(TOKEN, 111, T0 + 22)  # swap → immediate reading at its block
        sched.on_swap(TOKEN, 111, T0 + 22)  # same block: debounced
        sched.on_swap(TOKEN, 105, T0 + 10)  # older than what we already emitted: dropped
        await asyncio.sleep(0.02)
        clock[0] = BlockHeader(115, "0x", "0x", T0 + 30)
        await asyncio.sleep(0.08)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        out = []
        while not q.empty():
            out.append(q.get_nowait())
        return out

    readings = run(go())
    blocks = [r.block_number for r in readings]
    assert blocks[:2] == [110, 111] and 115 in blocks and blocks == sorted(set(blocks))
    assert sched.stats["swap_readings"] == 1 and sched.stats["cadence_readings"] >= 2
    assert sched.stats["stale_readings"] >= 1


def test_snapshot_cadence_allowance_disables_canary_and_node_error_keeps_verdict():
    probe, evm = _probe(range(100, 110), simulate=True, allowance=0)
    targets = (CanaryTarget(TOKEN, PAIR, True, None),)
    head = BlockHeader(101, "0x", "0x", T0)
    snap = Snapshotter(interval_s=30, clock=lambda: head, interest=lambda: Interest(
        frozenset(), frozenset(), frozenset(), targets), probe=probe)  # fmt: skip
    run(snap.tick(head, asyncio.Queue()))
    assert TOKEN in probe.allowance_short
    r = run(probe.read(targets[0], BlockHeader(102, "0x", "0x", T0)))
    assert r.disabled_reason == "allowance_short" and r.quote_out is None  # no allowance call per reading
    assert not [c for c in evm.calls if c[1] == "0xdd62ed3e" and c[2] == 102]
    evm.transient.add(103)  # node error at the next snapshot: no verdict change
    run(snap.tick(BlockHeader(103, "0x", "0x", T0), asyncio.Queue()))
    assert TOKEN in probe.allowance_short
    for n in range(100, 110):
        evm.allowance[n] = 2**256 - 1
    run(snap.tick(BlockHeader(104, "0x", "0x", T0), asyncio.Queue()))
    assert TOKEN not in probe.allowance_short


# ------------------------------------------------------------------ event-mode smoke


def test_event_mode_smoke_run_scores_logs_and_swap_canary():
    from test_preflight_smoke import SmokeEvm, WATCH

    chain, evm = FakeChain(), SmokeEvm()
    chain.synthetic_headers = True
    for n in range(100, 108):
        chain.add_block(n)
        evm.reserves[n] = (500_000 * E18, 50 * E18)
        evm.our_balance[n] = 1_000 * E18
    _sell(chain, 102, "0x" + "5e" * 32, amount=1_000 * E18)  # deployer sells 1 % of 100k? (balance via snapshot)
    rpc = LiveRpc().install(chain, evm)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    heads = [_head(chain, n) for n in range(101, 108)]
    rpc.subscriptions["newHeads"] = [[x for h in heads for x in (h, 0.02)] + [STALL]]  # 20 ms "blocks"
    rpc.subscriptions["logs"] = [[0.03, tuple(_sub_logs(chain, 102)), STALL]]
    cfg = load_config()
    cfg = dataclasses.replace(
        cfg, canary=dataclasses.replace(cfg.canary, our_wallet=OURS, mode="quote", interval_s=3600),
        chain=dataclasses.replace(cfg.chain, listener="events", tx_subscription=""),
        locks=dataclasses.replace(cfg.locks, providers=()),
        history=dataclasses.replace(cfg.history, enabled=False),
        discovery=dataclasses.replace(cfg.discovery, enabled=False),
    )  # fmt: skip
    report = SmokeReport()
    with Store(":memory:", retention_days=90, clock=lambda: T0) as st:
        run(run_smoke(rpc, cfg, WATCH, st, report, blocks=7, emit=lambda s: None))
    assert report.blocks == [100, 101, 102, 103, 104, 105, 106]  # start head, then the clock (one block behind tip)
    swap_readings = [r for r in report.readings[TOKEN] if r.block_number == 102]
    assert swap_readings, f"a Swap must trigger an immediate canary reading: {report.transport} {[r.block_number for r in report.readings[TOKEN]]}"
    assert report.transport.get("swap_readings", 0) >= 1
    assert report.lags and report.calls >= 0
