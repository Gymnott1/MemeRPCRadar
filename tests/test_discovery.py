"""Discovery: PairCreated → candidates → promotion; blacklists, eviction, the watched cap,
deployer resolution, subscription gap recovery, the listener's rebuild gap-fill for a
promoted token, HEALTH fields, and an end-to-end promotion inside the smoke runner."""

from __future__ import annotations

import asyncio
import dataclasses

import pytest

from dev_radar.config import ConfigError, DiscoveryConfig, load_config, parse_config
from dev_radar.discovery import Discovery, decode_symbol
from dev_radar.listener import abi
from dev_radar.listener.events import EventListener
from dev_radar.ops import Heartbeat
from dev_radar.types import BlockHeader, CanaryTarget, Interest, Tx
from helpers import (
    DEPLOYER, E18, PAIR, ROUTER, TOKEN, WETH, FakeChain, FakeRpc, hx, raw_log, raw_transfer, run, topic_addr, word_hex,
)  # fmt: skip
from test_events import _head
from test_resilience import STALL, LiveRpc

FACTORY = "0x" + "fa" * 20
DEV2 = "0x" + "de" * 20
MIN_WEI = int(500 / 3300 * E18)  # default threshold ≈ 0.1515 WETH


def _addr(i: int) -> str:
    return "0x" + f"{i:040x}"


def _pair_created(token: str, pair: str, block: int, *, weth_first=False, other=WETH, txh=None) -> dict:
    t0, t1 = (other, token) if weth_first else (token, other)
    data = "0x" + f"{int(pair, 16):064x}" + f"{1:064x}"
    return raw_log(FACTORY, [abi.TOPIC_PAIR_CREATED, topic_addr(t0), topic_addr(t1)], data,
                   txh or "0x" + f"{block:064x}", 0, block=block)  # fmt: skip


def _abi_string(s: str) -> str:
    b = s.encode()
    return "0x" + f"{32:064x}" + f"{len(b):064x}" + b.ljust(32 * ((len(b) + 31) // 32), b"\0").hex()


class World:
    """Scripted chain answers for discovery: symbols, creators, reserves (by pair)."""

    def __init__(self):
        self.symbols: dict[str, str] = {}
        self.creator: dict[str, str] = {}  # tx hash → from
        self.reserves: dict[str, tuple[int, int]] = {}
        self.chain = FakeChain()
        self.rpc = FakeRpc().install(self.chain)
        self.rpc.handlers["eth_call"] = self.eth_call
        self.rpc.handlers["eth_getTransactionByHash"] = lambda p: {"from": self.creator.get(p[0], DEPLOYER)}
        self.now = 1_000
        self.watched: set[str] = set()
        self.excluded: set[str] = set()
        self.promoted: list = []

    def eth_call(self, params):
        call = params[0]
        if call["data"] == abi.SEL_SYMBOL:
            return _abi_string(self.symbols.get(call["to"], "NEW"))
        if call["data"] == abi.SEL_GET_RESERVES:
            r0, r1 = self.reserves.get(call["to"], (0, 0))
            return word_hex(r0, r1, 0)
        raise AssertionError(call)

    def discovery(self, **cfg) -> Discovery:
        async def promote(c):
            self.promoted.append(c)
            self.watched.add(c.token)
            return True

        return Discovery(self.rpc, DiscoveryConfig(**cfg), factory=FACTORY, quote_token=WETH, router=ROUTER,
                         watched=lambda: self.watched, excluded=lambda: self.excluded, promote=promote,
                         clock=lambda: self.now)  # fmt: skip


# ------------------------------------------------------------------- promotion lifecycle


def test_promotion_needs_the_threshold_held_for_the_whole_window():
    w = World()
    d = w.discovery()
    tok, pair = _addr(1), _addr(101)
    c = run(d.on_pair_created(_pair_created(tok, pair, 500)))
    assert c is not None and c.symbol == "NEW" and c.deployer == DEPLOYER and not c.weth_is_token0

    w.reserves[pair] = (10**24, MIN_WEI // 2)  # below
    run(d.poll_once())
    assert c.above_since is None
    w.now, w.reserves[pair] = 1_030, (10**24, MIN_WEI + 1)  # above from t=1030
    run(d.poll_once())
    w.now = 1_300
    w.reserves[pair] = (10**24, MIN_WEI // 3)  # dips: the window restarts
    run(d.poll_once())
    assert c.above_since is None and not w.promoted
    for t in (1_330, 1_630, 1_929):
        w.now, w.reserves[pair] = t, (10**24, MIN_WEI + 1)
        run(d.poll_once())
    assert not w.promoted  # held 599 s
    w.now = 1_930
    assert run(d.poll_once()) == [c] and w.promoted == [c]  # held 600 s
    assert tok not in d.candidates and d.stats["promotions"] == 1


def test_reserve_exactly_at_the_threshold_does_not_count():
    w = World()
    d = w.discovery(promotion_window_s=0)
    tok, pair = _addr(2), _addr(102)
    run(d.on_pair_created(_pair_created(tok, pair, 500, weth_first=True)))
    w.reserves[pair] = (MIN_WEI, 10**24)  # WETH is token0 here
    run(d.poll_once())
    assert not w.promoted
    w.reserves[pair] = (MIN_WEI + 1, 10**24)
    run(d.poll_once())
    assert [c.token for c in w.promoted] == [tok]
    assert DiscoveryConfig().min_weth == pytest.approx(500 / 3300)  # USD threshold / ETH price


def test_watched_cap_fills_free_slots_only_and_never_evicts():
    w = World()
    d = w.discovery(promotion_window_s=0, watched_cap=2)
    w.watched = {TOKEN}
    for i in (3, 4):
        run(d.on_pair_created(_pair_created(_addr(i), _addr(100 + i), 500 + i)))
        w.reserves[_addr(100 + i)] = (10**24, E18)
    run(d.poll_once())
    assert [c.token for c in w.promoted] == [_addr(3)] and _addr(4) in d.candidates  # cap 2 reached
    w.watched.discard(TOKEN)  # a retirement frees a slot
    run(d.poll_once())
    assert [c.token for c in w.promoted] == [_addr(3), _addr(4)] and TOKEN not in w.watched


def test_a_failing_promotion_is_retried_then_dropped():
    w = World()
    d = w.discovery(promotion_window_s=0)
    calls = []

    async def failing(c):
        calls.append(c.token)
        return False

    d.promote = failing
    run(d.on_pair_created(_pair_created(_addr(5), _addr(105), 500)))
    w.reserves[_addr(105)] = (10**24, E18)
    for _ in range(4):
        run(d.poll_once())
    assert len(calls) == 3 and _addr(5) not in d.candidates and d.stats["dropped_failed"] == 1


# ------------------------------------------------------------------- filtering


def test_blacklists_non_weth_pairs_and_known_tokens_are_filtered():
    w = World()
    d = w.discovery(symbol_blacklist=("SCAM",), deployer_blacklist=(DEV2,))
    w.symbols[_addr(10)] = "scam"  # case-insensitive
    assert run(d.on_pair_created(_pair_created(_addr(10), _addr(110), 500))) is None
    w.creator["0x" + "ab" * 32] = DEV2
    assert run(d.on_pair_created(_pair_created(_addr(11), _addr(111), 501, txh="0x" + "ab" * 32))) is None
    usdc = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
    assert run(d.on_pair_created(_pair_created(_addr(12), _addr(112), 502, other=usdc))) is None  # not WETH
    w.watched, w.excluded = {_addr(13)}, {_addr(14)}  # already watched; retired (labelled)
    assert run(d.on_pair_created(_pair_created(_addr(13), _addr(113), 503))) is None
    assert run(d.on_pair_created(_pair_created(_addr(14), _addr(114), 504))) is None
    assert run(d.on_pair_created(_pair_created(_addr(15), _addr(115), 505))) is not None
    assert run(d.on_pair_created(_pair_created(_addr(15), _addr(115), 505))) is None  # same log twice
    s = d.stats
    assert (s["pair_created"], s["weth_pairs"], s["blacklisted_symbol"], s["blacklisted_deployer"],
            s["skipped_known"], s["candidates_added"]) == (6, 5, 1, 1, 2, 1)  # fmt: skip


def test_blacklists_are_normalised_by_config():
    raw = load_config().__class__  # noqa: F841 - only parse_config is exercised below
    import tomllib

    from dev_radar.config import DEFAULT_CONFIG_PATH

    base = tomllib.loads(open(DEFAULT_CONFIG_PATH).read())
    cfg = parse_config({**base, "discovery": {**base["discovery"], "symbol_blacklist": ["scam"],
                                              "deployer_blacklist": [DEV2.upper().replace("0X", "0x")]}})  # fmt: skip
    assert cfg.discovery.symbol_blacklist == ("SCAM",) and cfg.discovery.deployer_blacklist == (DEV2,)
    with pytest.raises(ConfigError, match="deployer_blacklist"):
        parse_config({**base, "discovery": {"deployer_blacklist": ["0x1234"]}})
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_config({**base, "discovery": {"min_usd": 500}})


def test_candidate_set_drops_the_oldest_unpromoted():
    w = World()
    d = w.discovery(max_candidates=3)
    for i in range(20, 25):
        run(d.on_pair_created(_pair_created(_addr(i), _addr(100 + i), 500 + i)))
    assert list(d.candidates) == [_addr(22), _addr(23), _addr(24)] and d.stats["evicted"] == 2


def test_deployer_falls_back_to_the_first_lp_mint_when_the_creator_is_infrastructure():
    w = World()
    d = w.discovery()
    tok, pair = _addr(30), _addr(130)
    w.creator["0x" + "cc" * 32] = ROUTER  # created through the router: not the deployer
    zero = "0x" + "0" * 40
    w.chain.history_logs = [
        {**raw_transfer(pair, zero, zero, 1000, "0x" + "cc" * 32, 1), "blockNumber": hx(600), "transactionIndex": "0x0"},
        {**raw_transfer(pair, zero, DEV2, 10 * E18, "0x" + "cc" * 32, 2), "blockNumber": hx(600),
         "transactionIndex": "0x0"},
    ]  # fmt: skip
    c = run(d.on_pair_created(_pair_created(tok, pair, 600, txh="0x" + "cc" * 32)))
    assert c.deployer == DEV2


def test_decode_symbol_handles_strings_bytes32_and_garbage():
    assert decode_symbol(_abi_string("PEPE")) == "PEPE"
    assert decode_symbol("0x" + b"MKR".ljust(32, b"\0").hex()) == "MKR"
    assert decode_symbol("0x") == "?" and decode_symbol(None) == "?"
    assert decode_symbol(_abi_string("A\x00\x07B")) == "AB"


# ------------------------------------------------------------------- subscription


def test_discovery_recovers_pair_created_logs_missed_while_resubscribing():
    w = World()
    rpc = LiveRpc().install(w.chain)
    rpc.handlers.update(w.rpc.handlers)
    rpc.handlers["eth_blockNumber"] = lambda p: hx(520)
    first = _pair_created(_addr(40), _addr(140), 500)
    missed = _pair_created(_addr(41), _addr(141), 510)
    w.chain.history_logs = [missed]
    rpc.subscriptions[("logs", FACTORY)] = [[first, ConnectionError("socket dropped")], [STALL]]
    d = w.discovery()
    d.rpc = rpc

    async def fast_sleep(_s):
        await asyncio.sleep(0)

    d._sleep = fast_sleep

    async def go():
        task = asyncio.create_task(d._subscription_loop())
        for _ in range(200):
            await asyncio.sleep(0.005)
            if len(d.candidates) == 2:
                break
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    run(go())
    assert list(d.candidates) == [_addr(40), _addr(41)]
    assert d.stats["resubscribes"] == 1 and d.stats["gap_logs"] == 1
    gl = [p[0] for m, p in rpc.calls if m == "eth_getLogs"]
    assert gl and int(gl[0]["fromBlock"], 16) == 501 and int(gl[-1]["toBlock"], 16) == 520


# ----------------------------------------------------------- listener rebuild gap-fill


def test_listener_rebuild_gap_fills_a_promoted_token_from_its_snapshot_block():
    chain = FakeChain()
    for n in range(100, 103):
        chain.add_block(n)
    new_tok, new_pair = _addr(50), _addr(150)
    h1, h2 = "0x" + "e1" * 32, "0x" + "e2" * 32
    chain.add_block(103, [({"hash": h1, "from": DEV2, "to": new_tok, "value": "0x0", "input": "0x"},
                           [raw_transfer(new_tok, DEV2, new_pair, 5 * E18, h1, 0)])])  # fmt: skip
    chain.add_block(104)
    chain.add_block(105, [({"hash": h2, "from": DEV2, "to": new_tok, "value": "0x0", "input": "0x"},
                           [raw_transfer(new_tok, DEV2, new_pair, 7 * E18, h2, 0)])])  # fmt: skip
    for n in range(106, 110):
        chain.add_block(n)
    watched = {TOKEN: (PAIR, 100)}

    def interest():
        addrs = frozenset(a for t, (p, _) in watched.items() for a in (t, p))
        starts = tuple((a, s) for t, (p, s) in watched.items() for a in (t, p))
        return Interest(addrs, frozenset(), frozenset(), tuple(CanaryTarget(t, p, True, None) for t, (p, _) in
                                                             watched.items()), (), starts)  # fmt: skip

    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    heads = [_head(chain, n) for n in range(101, 110)]
    rpc.subscriptions["newHeads"] = [[x for h in heads for x in (h, 0.03)] + [STALL]]
    rpc.subscriptions["logs"] = [[STALL], [0.08, tuple({**lg, "blockTimestamp": chain.blocks[105]["timestamp"]}
                                                       for lg in chain.logs[chain.blocks[105]["hash"]]), STALL]]
    ev = EventListener(rpc, interest, start_block=101, watchdog_s=5, sender_refresh_s=0.0, fill_settle_blocks=2)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(ev.run(q))
        items = []
        promoted = False
        while ev.latest is None or ev.latest.number < 108 or sum(isinstance(o, Tx) for o in items) < 2:
            items.append(await asyncio.wait_for(q.get(), 3))
            if not promoted and ev.latest is not None and ev.latest.number >= 103:
                watched[new_tok] = (new_pair, 102)  # promoted with its snapshot at block 102
                promoted = True
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return items

    items = run(go())
    txs = [(o.block_number, o.hash) for o in items if isinstance(o, Tx)]
    assert txs == [(103, h1), (105, h2)]  # both new-token txs once, in block order (105 also came via the new sub)
    assert ev.stats["resubscribes"] == 1 and ev.stats["added_fills"] == 1
    sub2 = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "logs"][-1]
    assert {new_tok, new_pair} <= set(sub2[1]["address"])
    fills = [p[0] for m, p in rpc.calls if m == "eth_getLogs"]
    assert any(set(f["address"]) == {new_tok, new_pair} and int(f["fromBlock"], 16) == 103 for f in fills)


def test_empty_watch_set_never_subscribes_to_all_logs():
    chain = FakeChain()
    for n in range(100, 104):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    rpc.subscriptions["newHeads"] = [[_head(chain, n) for n in range(101, 104)] + [STALL]]
    empty = lambda: Interest(frozenset(), frozenset(), frozenset())  # noqa: E731
    ev = EventListener(rpc, empty, start_block=101, watchdog_s=5)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(ev.run(q))
        while ev.latest is None or ev.latest.number < 102:
            await asyncio.wait_for(q.get(), 3)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    run(go())
    assert not [p for m, p in rpc.calls if m == "subscribe" and p[0] == "logs"]
    assert not [p for m, p in rpc.calls if m == "eth_getLogs"]


# ------------------------------------------------------------------------ HEALTH


def test_health_line_has_rss_current_and_p95_and_discovery_counts_and_stays_bounded():
    t, rss = [0.0], iter([40, 41, 60, 42] + [42] * 1000)
    hb = Heartbeat(interval_s=60, mono=lambda: t[0], wall=lambda: 1e9, rss=lambda: next(rss), rss_sample_s=1.0,
                   discovery=lambda: {"candidates": 7, "promotions": 2, "retirements": 1})  # fmt: skip
    lines = []
    for i in range(1, 200):
        t[0] = i * 0.9
        line = hb.observe(BlockHeader(i, "0x", "0x", int(1e9)))
        if line:
            lines.append(line)
    assert "rss=42MB p95=" in lines[0] and "cand=7 promo=2 retired=1" in lines[0]
    assert hb.windows[0]["rss_p95_mb"] >= 42 and hb.windows[0]["candidates"] == 7
    widths = [len(x) for x in lines]
    assert max(widths) - min(widths) <= 8  # bounded: only counter digits grow, never lists


# ------------------------------------------------------------- end to end (smoke runner)


def test_smoke_runner_promotes_a_discovered_pair_and_watches_it():
    from dev_radar.smoke import SmokeReport, run_smoke
    from dev_radar.store import Store
    from test_preflight_smoke import BASE_CFG, WATCH, SmokeEvm

    new_tok, new_pair = _addr(60), _addr(160)

    class Evm(SmokeEvm):
        def eth_call(self, params):
            call, tag = params
            to, data = call["to"], call["data"]
            if to == new_tok and data == abi.SEL_SYMBOL:
                return _abi_string("FRESH")
            if to == new_pair and data == abi.SEL_GET_RESERVES:
                return word_hex(5 * 10**23, E18, 0)
            if to == new_pair and data[:10] == abi.SEL_TOKEN0:
                return word_hex(int(new_tok, 16))
            if to == new_pair and data[:10] == abi.SEL_TOKEN1:
                return word_hex(int(WETH, 16))
            if data[:10] == abi.SEL_TOTAL_SUPPLY and to in (new_tok, new_pair):
                return word_hex(10**24)
            if data[:10] == abi.SEL_BALANCE_OF and to in (new_tok, new_pair):
                return word_hex(0)
            return super().eth_call(params)

    chain, evm = FakeChain(), Evm()
    chain.synthetic_headers = True
    for n in range(100, 140):
        chain.add_block(n)
        evm.reserves[n] = (500_000 * E18, 50 * E18)
        evm.our_balance[n] = 1_000 * E18
    rpc = LiveRpc().install(chain, evm)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    rpc.handlers["eth_getTransactionByHash"] = lambda p: {"from": DEV2}
    heads = [_head(chain, n) for n in range(101, 140)]
    rpc.subscriptions["newHeads"] = [[x for h in heads for x in (h, 0.02)] + [STALL]]
    rpc.subscriptions[("logs", FACTORY)] = [[0.05, _pair_created(new_tok, new_pair, 102), STALL]]
    rpc.subscriptions["logs"] = [[STALL], [STALL]]
    cfg = dataclasses.replace(
        BASE_CFG,
        chain=dataclasses.replace(BASE_CFG.chain, listener="events", tx_subscription="", interest_refresh_s=0.05),
        canary=dataclasses.replace(BASE_CFG.canary, mode="quote", interval_s=3600),
        history=dataclasses.replace(BASE_CFG.history, enabled=False),
        discovery=dataclasses.replace(BASE_CFG.discovery, enabled=True, factory=FACTORY, promotion_window_s=0,
                                      poll_interval_s=0.05),
    )  # fmt: skip
    report = SmokeReport()
    lines: list[str] = []
    with Store(":memory:", retention_days=90) as st:
        run(run_smoke(rpc, cfg, WATCH, st, report, blocks=0, seconds=0.9, emit=lines.append), timeout=10)
        metas = [r for r in st.iter_records(["token_meta"]) if r["token"] == new_tok]
    assert [c.token for c in report.promoted] == [new_tok] and report.promoted[0].deployer == DEV2
    assert new_tok in report.final and report.symbols[new_tok] == "FRESH"
    assert metas and metas[0]["monitoring_start_block"] == 100  # stored like a watchlist token
    subs = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "logs" and isinstance(p[1]["address"], list)]
    assert len(subs) == 2 and {new_tok, new_pair} <= set(subs[-1][1]["address"])  # listener resubscribed
    assert any("PROMOTED FRESH" in x for x in lines)
