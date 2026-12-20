"""Tier-2 background history: LP holders from pair logs, insider outflows via topic1
filters, own budget, unbroken coverage, HTTP history providers, state merge."""

from __future__ import annotations

import asyncio
import json
import urllib.error

import pytest

from dev_radar.config import load_config
from dev_radar.listener import abi
from dev_radar.listener.history import negotiator_for
from dev_radar.listener.httprpc import HttpRpc, history_rpcs, parse_urls
from dev_radar.listener.rpc import RpcError
from dev_radar.listener.tier2 import Paced, run_tier2, tier2_token
from dev_radar.types import ZERO_ADDRESS as ZERO, HistoryUpdate, from_record, to_record
from helpers import (
    DEPLOYER, E18, INSIDER, PAIR, RANDO, TOKEN, FakeChain, FakeEvm, FakeRpc, hx, make_state, raw_log,
    raw_transfer, run, topic_addr,
)  # fmt: skip

HIDDEN = "0x" + "4d" * 20  # got LP long ago; the snapshot never saw it
W1, W2, W3 = ("0x" + c * 20 for c in ("b1", "b2", "b3"))
CFG = load_config().history


def _hist_log(lg: dict, n: int) -> dict:
    return {**lg, "blockNumber": hx(n), "transactionIndex": "0x0"}


def _world(*, max_span=None):
    chain, evm = FakeChain(), FakeEvm()
    chain.synthetic_headers = True
    for n in (99, 100):
        chain.add_block(n)
    chain.max_span = max_span
    h = lambda i: "0x" + f"{i:064x}"  # noqa: E731
    mint_topic = [abi.TOPIC_MINT, topic_addr("0x" + "ee" * 20)]
    burn_topic = [abi.TOPIC_BURN, topic_addr("0x" + "ee" * 20), topic_addr(DEPLOYER)]
    chain.history_logs = [
        _hist_log(raw_transfer(PAIR, ZERO, DEPLOYER, 900 * E18, h(1), 0), 10),  # LP minted to the deployer
        _hist_log(raw_log(PAIR, mint_topic, "0x" + "00" * 64, h(1), 1), 10),
        _hist_log(raw_transfer(PAIR, DEPLOYER, HIDDEN, 50 * E18, h(2), 0), 20),  # LP moved to a hidden wallet
        _hist_log(raw_log(PAIR, burn_topic, "0x" + "00" * 64, h(3), 0), 25),
        _hist_log(raw_transfer(TOKEN, DEPLOYER, W1, 5_000 * E18, h(4), 0), 30),  # insider → W1 (depth 1)
        _hist_log(raw_transfer(TOKEN, DEPLOYER, PAIR, 1_000 * E18, h(5), 0), 35),  # insider sells
        _hist_log(raw_transfer(TOKEN, W1, W2, 2_000 * E18, h(6), 0), 40),  # W1 → W2 (depth 2, round 2)
        _hist_log(raw_transfer(TOKEN, W2, W3, 1_000 * E18, h(7), 0), 45),  # depth 3 > max_depth: not linked
        _hist_log(raw_transfer(TOKEN, RANDO, W3, 1 * E18, h(8), 0), 50),  # not an insider
        _hist_log(raw_transfer(TOKEN, INSIDER, W1, 1 * E18, h(9), 0), 95),  # tier-1 range: tier 2 must not re-read
    ]
    evm.holder_balances[(PAIR, HIDDEN)] = 50 * E18
    rpc = FakeRpc().install(chain, evm)
    state = make_state(pair_created_block=10, token_created_block=5, history_from_block=90)
    state.block_number = 100
    return chain, evm, rpc, state


def test_tier2_finds_hidden_lp_holders_and_insider_links_below_tier1():
    chain, evm, rpc, state = _world()
    ts = state.tokens[TOKEN]
    upd, st = run(tier2_token(rpc, rpc, state, ts, CFG))

    assert upd.lp_holders == ((HIDDEN, 50 * E18),)  # balance re-read at head; known holders not repeated
    assert (st.mints, st.burns) == (1, 1)
    assert upd.links == ((DEPLOYER, W1), (W1, W2))  # chain order; W2 is at max depth: its outflows not queried
    assert upd.sellers == (DEPLOYER,)
    assert (upd.lp_from_block, upd.insider_from_block, upd.to_block) == (10, 5, 89)
    assert upd.lp_complete and upd.insider_complete
    getlogs = [p[0] for m, p in rpc.calls if m == "eth_getLogs"]
    assert all(int(f["toBlock"], 16) <= 89 for f in getlogs)  # never re-reads tier-1 coverage
    insider_filters = [f for f in getlogs if f["address"] == TOKEN]
    assert insider_filters[0]["topics"][1] == sorted(topic_addr(a) for a in (DEPLOYER, INSIDER))  # topic1 OR-list
    assert insider_filters[-1]["topics"][1] == [topic_addr(W1)]  # round 2: newly linked depth-1 wallet

    balance_reads = [c for c in evm.calls if c[0] == PAIR and c[1] == abi.SEL_BALANCE_OF]
    assert len(balance_reads) == 1  # only the unknown candidate; live-tracked holders are not re-read

    state.apply(upd)  # merge through the normal pipeline
    assert ts.lp_balances[HIDDEN] == 50 * E18 and ts.linked[W1] == 1 and ts.linked[W2] == 2
    assert W3 not in ts.linked and DEPLOYER in ts.sold
    assert HIDDEN in state.interest().tracked_senders  # → lock checks + tx feed now cover it


def test_tier2_does_not_query_wallets_already_at_max_depth():
    _, _, rpc, state = _world()
    ts = state.tokens[TOKEN]
    ts.linked[W2] = state.max_link_depth  # its recipients could not be linked anyway
    upd, st = run(tier2_token(rpc, rpc, state, ts, CFG))
    queried = {t for m, p in rpc.calls if m == "eth_getLogs" and p[0]["address"] == TOKEN for t in p[0]["topics"][1]}
    assert topic_addr(W2) not in queried and (W2, W3) not in upd.links


def test_tier2_never_overwrites_live_tracked_lp_balances():
    _, _, rpc, state = _world()
    ts = state.tokens[TOKEN]
    upd = HistoryUpdate(TOKEN, 100, 0, ((DEPLOYER, 1), (HIDDEN, 7)), (), (), 10, 5, 89, True, True, 3)
    state.apply(upd)
    assert ts.lp_balances[DEPLOYER] == 900 * E18 and ts.lp_balances[HIDDEN] == 7


def test_tier2_budget_keeps_only_the_unbroken_stretch_next_to_tier1():
    _, _, rpc, state = _world(max_span=10)
    cfg = CFG.__class__(**{**CFG.__dict__, "tier2_max_calls": 6, "tier2_concurrency": 1})
    upd, st = run(tier2_token(rpc, rpc, state, state.tokens[TOKEN], cfg))
    assert not upd.lp_complete and upd.lp_from_block > 10
    assert upd.lp_from_block <= 89 and st.calls <= 6
    assert upd.lp_from_block > 20 and upd.lp_holders == ()  # the LP move at block 20 lies outside the stretch
    assert upd.insider_from_block <= 89 and not upd.insider_complete  # its half of the budget still scanned some
    lp_calls = [c for c in rpc.calls if c[0] == "eth_getLogs" and c[1][0]["address"] == PAIR]
    assert len(lp_calls) <= 3  # half of 6
    upd2 = HistoryUpdate(TOKEN, 100, 0, (), (), (), 90, 90, 89, False, False, 0)
    assert "LP none covered" in st.line(upd2) and "insiders none covered" in st.line(upd2)
    assert any("stopped: budget" in n for n in st.notes)


def test_tier2_skips_when_tier1_already_reached_creation_or_creation_unknown():
    _, _, rpc, state = _world()
    ts = state.tokens[TOKEN]
    ts.history_from_block = 5
    upd, st = run(tier2_token(rpc, rpc, state, ts, CFG))
    assert upd is None and "already reaches creation" in st.line(upd)
    ts.history_from_block, ts.pair_created_block, ts.token_created_block = 90, None, None
    upd, st = run(tier2_token(rpc, rpc, state, ts, CFG))
    assert upd is None and "creation block unknown" in st.line(upd)


def test_run_tier2_round_robins_history_providers_and_fails_over():
    chain, evm, live, state = _world()
    dead = FakeRpc()
    dead.provider_key = "https://dead.example/key"
    dead.handlers["eth_getLogs"] = lambda p: ConnectionError("refused")
    good = FakeRpc().install(chain, evm)
    good.provider_key = "https://good.example/key"
    q: asyncio.Queue = asyncio.Queue()
    lines: list[str] = []
    stats = run(run_tier2(state, CFG, live, q, history_rpcs=[dead, good], emit=lines.append))
    assert q.qsize() == 1 and isinstance(q.get_nowait(), HistoryUpdate)
    assert not [c for c in live.calls if c[0] == "eth_getLogs"]  # history never touches the live socket
    assert stats[0].provider == "https://good.example/…" and "key" not in lines[0]
    assert lines[0].startswith("tier 2 MEME: LP #10–#89 complete") and "+1 LP holders" in lines[0]


def test_paced_wrapper_spaces_calls_and_shares_the_provider_negotiation():
    chain, evm, live, state = _world()
    live.provider_key = "wss://live.example/k"
    sleeps: list[float] = []
    now = [0.0]

    async def fake_sleep(s):
        sleeps.append(s)
        now[0] += s

    p = Paced(live, 0.25, sleep=fake_sleep, clock=lambda: now[0])
    async def four():
        await asyncio.gather(*(p.call("eth_blockNumber", []) for _ in range(4)))

    run(four())
    assert sleeps == [0.25, 0.25, 0.25]
    assert negotiator_for(p) is negotiator_for(live)


def test_history_update_round_trips_through_the_store_record():
    upd = HistoryUpdate(TOKEN, 100, 5, ((HIDDEN, 2**200),), ((DEPLOYER, W1),), (DEPLOYER,), 10, 5, 89, True, False, 7)
    assert from_record(json.loads(json.dumps(to_record(upd)))) == upd


# ----------------------------------------------------------------- HTTP client


def test_http_rpc_parses_results_errors_and_rate_limits_without_leaking_urls():
    url = "https://base.example/v2/SECRETKEY"
    replies = iter([
        json.dumps({"jsonrpc": "2.0", "id": 1, "result": "0x10"}).encode(),
        json.dumps({"jsonrpc": "2.0", "id": 2, "error": {"code": -32600, "message": "up to a 10 block range"}}).encode(),
        urllib.error.HTTPError(url, 429, "Too Many Requests", None, None),
        urllib.error.URLError("connection refused"),
    ])  # fmt: skip
    sent: list[dict] = []

    def post(u, body, timeout):
        assert u == url
        sent.append(json.loads(body))
        r = next(replies)
        if isinstance(r, Exception):
            raise r
        return r

    rpc = HttpRpc(url, post=post)
    assert run(rpc.call("eth_blockNumber")) == "0x10"
    with pytest.raises(RpcError, match="10 block range"):
        run(rpc.call("eth_getLogs", [{}]))
    with pytest.raises(RpcError) as e:
        run(rpc.call("eth_getLogs", [{}]))
    assert e.value.is_rate_limit
    with pytest.raises(ConnectionError) as ce:
        run(rpc.call("eth_getLogs", [{}]))
    assert "SECRETKEY" not in str(ce.value) and "SECRETKEY" not in repr(rpc)
    assert [m["method"] for m in sent] == ["eth_blockNumber", "eth_getLogs", "eth_getLogs", "eth_getLogs"]
    assert rpc.stats == {"calls": 4, "rate_limited": 1, "errors": 1}
    assert negotiator_for(rpc) is negotiator_for(HttpRpc(url))  # per-provider negotiation, keyed by URL


def test_history_rpc_urls_from_env():
    env = {"DEV_RADAR_HISTORY_RPC_URLS": "https://a.example/k1, https://b.example/k2\nhttp://c.local:8545"}
    assert [r.url for r in history_rpcs(env)] == ["https://a.example/k1", "https://b.example/k2",
                                                  "http://c.local:8545"]  # fmt: skip
    assert history_rpcs({}) == []
    with pytest.raises(ValueError, match="not an http") as e:
        parse_urls("wss://x.example/SECRET")
    assert "SECRET" not in str(e.value)
