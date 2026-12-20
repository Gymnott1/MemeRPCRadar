"""24/7 machinery: watchdog / failover, single instance, alert limiting, heartbeat,
getLogs range negotiation, concurrent backfill, and backfill freshness verdicts."""

from __future__ import annotations

import asyncio
import dataclasses
import os
import subprocess
import sys

import pytest

from dev_radar import cli
from dev_radar.config import load_config
from dev_radar.detectors import build_detectors
from dev_radar.engine import Engine
from dev_radar.listener import history
from dev_radar.listener.blocks import BlockListener
from dev_radar.listener.history import (
    CallBudget, RangeNegotiator, backfill_logs, get_logs_adaptive, merge_history, negotiator_for, rebuild,
)  # fmt: skip
from dev_radar.listener.rpc import RpcError, redact_url
from dev_radar.ops import AlertLimiter, AlreadyRunning, Heartbeat, SingleInstance
from dev_radar.state import ChainState, SeenSet, TokenState
from dev_radar.types import BlockHeader, Evidence, Notice, TransferLog
from helpers import (
    AMM, DEPLOYER, E18, PAIR, ROUTER, T0, TOKEN, WETH, FakeChain, FakeRpc, drain_until, head, raw_transfer, run,
    tx,
)  # fmt: skip
from test_history_locks import FACTORY, HCFG, WATCH, history_chain, rpc_of
from test_listener import _headers, _interest

STALL = object()  # subscription item: hang forever (a silent, half-dead socket)


class LiveRpc(FakeRpc):
    """FakeRpc with STALL support plus reconnect/failover counters."""

    def __init__(self) -> None:
        super().__init__()
        self.reconnects = 0
        self.failovers = 0

    async def subscribe(self, kind, *params):
        self.calls.append(("subscribe", [kind, *params]))
        sessions = self.subscriptions.get(kind, [])
        addr = params[0].get("address") if params and isinstance(params[0], dict) else None
        if isinstance(addr, str) and (kind, addr) in self.subscriptions:  # route e.g. the factory's logs
            sessions = self.subscriptions[(kind, addr)]
        if not sessions:
            await asyncio.Event().wait()
        for item in sessions.pop(0):
            await asyncio.sleep(0)  # interleave with other subscriptions, like a real socket
            if item is STALL:
                await asyncio.Event().wait()
            if isinstance(item, float):  # a pause on the socket (lets other tasks finish their calls)
                await asyncio.sleep(item)
                continue
            if isinstance(item, tuple):  # a burst: delivered back to back (e.g. all logs of one block)
                for x in item:
                    yield x
                continue
            if isinstance(item, BaseException):
                raise item
            yield item

    async def reconnect(self) -> None:
        self.reconnects += 1

    def failover(self) -> bool:
        self.failovers += 1
        return True


async def _run(listener, until):
    q: asyncio.Queue = asyncio.Queue()
    task = asyncio.create_task(listener.run(q))
    try:
        return await asyncio.wait_for(drain_until(q, until), 5)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


# ------------------------------------------------------------------ watchdog


def test_watchdog_reconnects_resubscribes_and_gap_fills_after_a_stall():
    chain = FakeChain()
    for n in range(100, 106):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_blockNumber"] = lambda p: hex(103)  # node head when we come back
    rpc.subscriptions["newHeads"] = [[head(100), STALL], [head(105)]]  # the stream dies silently after 100
    listener = BlockListener(rpc, _interest(), backoff=(0.0, 0.0), stall_timeout_s=0.05)

    items = run(_run(listener, lambda it: 105 in _headers(it)))

    assert _headers(items) == [100, 101, 102, 103, 104, 105]  # 101–103 gap-filled, 104–105 from the new stream
    assert listener.stats["stalls"] == 1 and rpc.reconnects == 1
    assert sum(1 for m, _ in rpc.calls if m == "subscribe") == 2  # resubscribed


def test_failover_after_three_failed_reconnect_cycles():
    chain = FakeChain()
    chain.add_block(100)
    rpc = LiveRpc().install(chain)
    rpc.subscriptions["newHeads"] = [[ConnectionError("connect refused")], [head(100)]]
    # The primary is dead for every call until we fail over.
    rpc.handlers["eth_blockNumber"] = lambda p: ConnectionError("down") if rpc.failovers == 0 else hex(100)
    listener = BlockListener(rpc, _interest(), backoff=(0.0, 0.0), failover_after=3)

    run(_run(listener, lambda it: 100 in _headers(it)))

    assert rpc.failovers == 1 and listener.stats["failovers"] == 1
    assert listener.stats["ws_errors"] == 3


def test_a_cycle_that_saw_heads_is_not_a_failed_cycle():
    chain = FakeChain()
    for n in range(100, 104):
        chain.add_block(n)
    rpc = LiveRpc().install(chain)
    drop = ConnectionError("socket dropped")
    rpc.subscriptions["newHeads"] = [[head(100), drop], [head(101), drop], [head(102), drop], [head(103)]]
    listener = BlockListener(rpc, _interest(), backoff=(0.0, 0.0), failover_after=3)
    rpc.handlers["eth_blockNumber"] = lambda p: hex(listener.last_number)  # no gap: heads drive progress
    run(_run(listener, lambda it: 103 in _headers(it)))
    assert rpc.failovers == 0 and listener.stats["ws_errors"] == 3


def test_websocket_rpc_failover_rotates_urls_and_redacts():
    from dev_radar.listener.rpc import WebSocketRpc

    rpc = WebSocketRpc("wss://a.example/v2/SECRET", backup_urls=("wss://b.example/v2/OTHER",))
    assert rpc.failover() and rpc.url == "wss://b.example/v2/OTHER" and rpc.provider_key == rpc.url
    assert rpc.failover() and rpc.url.startswith("wss://a.example")
    assert not WebSocketRpc("wss://a.example/x").failover()  # no backup configured
    assert redact_url("wss://base-mainnet.g.alchemy.com/v2/SECRET") == "wss://base-mainnet.g.alchemy.com/…"


def test_websocket_rpc_retries_rate_limits():
    from dev_radar.listener.rpc import WebSocketRpc

    rpc = WebSocketRpc("wss://a.example/x", rate_limit_retries=3)
    answers = [RpcError(429, "Your app has exceeded its compute units per second capacity"), RpcError(429, "x"), 7]

    async def once(method, params):
        a = answers.pop(0)
        if isinstance(a, BaseException):
            raise a
        return a

    rpc._call_once = once  # type: ignore[method-assign]
    orig = asyncio.sleep
    asyncio.sleep = lambda s: orig(0)  # type: ignore[assignment]
    try:
        assert run(rpc.call("eth_blockNumber")) == 7
    finally:
        asyncio.sleep = orig  # type: ignore[assignment]
    rpc2 = WebSocketRpc("wss://a.example/x")

    async def revert(method, params):
        raise RpcError(3, "execution reverted")

    rpc2._call_once = revert  # type: ignore[method-assign]
    with pytest.raises(RpcError):
        run(rpc2.call("eth_call"))  # not a rate limit: no retry


# ------------------------------------------------------------------ single instance


def test_second_instance_refuses_and_lock_is_released(tmp_path):
    lock = tmp_path / "live.lock"
    with SingleInstance(lock):
        assert lock.read_text().strip() == str(os.getpid())
        with pytest.raises(AlreadyRunning, match=f"pid {os.getpid()}"):
            SingleInstance(lock).acquire()
    with SingleInstance(lock) as again:  # released on exit
        assert again.took_over_stale is None


def test_stale_lock_from_a_dead_process_is_taken_over(tmp_path):
    p = subprocess.run([sys.executable, "-c", "import os; print(os.getpid())"], capture_output=True, text=True)
    dead_pid = int(p.stdout)
    lock = tmp_path / "live.lock"
    lock.write_text(f"{dead_pid}\n")  # left behind by a crash: no flock held
    with SingleInstance(lock) as inst:
        assert inst.took_over_stale == dead_pid
        assert lock.read_text().strip() == str(os.getpid())


def test_duplicate_live_run_refuses_to_start(tmp_path, monkeypatch):
    monkeypatch.setenv("DEV_RADAR_WS_URL", "wss://example.invalid/never-dialled")
    wl = tmp_path / "watchlist.toml"
    wl.write_text(f'[[token]]\nchain = "base"\nsymbol = "M"\ntoken = "{TOKEN}"\npair = "{PAIR}"\n'
                  f'deployer = "{DEPLOYER}"\n')  # fmt: skip
    lock = tmp_path / "live.lock"
    with SingleInstance(lock):
        with pytest.raises(SystemExit, match="refusing to start: dev-radar live is already running"):
            cli.main(["live", "--watchlist", str(wl), "--lock", str(lock), "--db", str(tmp_path / "x.sqlite")])


# ------------------------------------------------------------------ alerts + heartbeat


def _ev(summary="first sell", tx_hash="0x01", detector="E2"):
    return Evidence(detector, TOKEN, 1.0, 101, T0, tx_hash, summary, {})


def test_identical_alerts_are_rate_limited_per_token_and_hash():
    now = [0.0]
    lim = AlertLimiter(600, clock=lambda: now[0])
    assert lim.allow(_ev()) and not lim.allow(_ev()) and not lim.allow(_ev())
    assert lim.allow(_ev(tx_hash="0x02"))  # different content → its own key
    assert lim.allow(_ev(detector="E2c"))
    n = Notice(TOKEN, 1, T0, "HOLDER_UNKNOWN", {"holder": PAIR})
    assert lim.allow(n) and not lim.allow(dataclasses.replace(n, block_number=2))  # same content, later block
    now[0] = 601
    assert lim.allow(_ev())  # cooldown over
    assert lim.suppressed == 3


def test_heartbeat_is_time_based_with_lag_percentiles():
    mono = [0.0]
    calls = [0]
    hb = Heartbeat(interval_s=60, block_time_s=0.2, transport=lambda: {"ws_errors": 2, "reconnects": 1},
                   canaries=lambda: (2, 3), suppressed=lambda: 4, calls=lambda: calls[0], queue_size=lambda: 7,
                   wall=lambda: T0 + 0.5 + mono[0], mono=lambda: mono[0], rss=lambda: 42.0)  # fmt: skip
    lines = []
    for i in range(600):  # 0.2 s blocks for 120 s of wall clock
        mono[0] = i * 0.2
        calls[0] += 2
        hdr = BlockHeader(1000 + i, "0x", "0x", T0 + int(i * 0.2), timestamp_ms=(T0 * 1000) + i * 200)
        lines.append(hb.observe(hdr, [_ev()] if i == 1 else []))
    out = [ln for ln in lines if ln]
    assert len(out) == 1  # one line per 60 s, not per N blocks (the 2nd window closes at 120 s)
    ln = out[0]
    assert ln.startswith("HEALTH up=60s blocks=301 head=#1300")
    assert "ev/s=5.0" in ln and "calls/s=10.0" in ln and "lag p50=0.50s p95=0.50s" in ln
    assert "interval=0.200s drift=+0.000s" in ln and "evidence=E2:1" in ln and "queue=7" in ln
    assert "canary=2/3" in ln and "rss=42MB" in ln and "suppressed=4" in ln
    assert hb.windows[0]["lag_p50"] == pytest.approx(0.5) and hb.windows[0]["events_per_s"] == pytest.approx(5.0, abs=0.05)

# ------------------------------------------------------------------ getLogs negotiation + backfill


def test_negotiated_span_is_cached_per_provider():
    chain = history_chain()
    chain.max_span = 10
    rpc = rpc_of(chain)
    run(get_logs_adaptive(rpc, {"address": TOKEN}, 5000, 5099, budget=CallBudget(100)))
    first_errors = sum(1 for m, p in rpc.calls if m == "eth_getLogs"
                       and int(p[0]["toBlock"], 16) - int(p[0]["fromBlock"], 16) + 1 > 10)  # fmt: skip
    assert first_errors >= 1 and negotiator_for(rpc).too_big == 11
    rpc.calls.clear()
    run(get_logs_adaptive(rpc, {"address": PAIR}, 5000, 5199, budget=CallBudget(100)))
    spans = [int(p[0]["toBlock"], 16) - int(p[0]["fromBlock"], 16) + 1 for m, p in rpc.calls if m == "eth_getLogs"]
    assert max(spans) == 10 and len(spans) == 20  # no probing: starts at the cached size


def test_negotiation_halves_without_a_hint():
    neg = RangeNegotiator()
    assert neg.failed("query timeout exceeded", 0, 999) == 500 and neg.too_big == 1000
    assert neg.span(5000) == 999


class SlowRpc:
    """Async getLogs with real interleaving, to measure concurrency."""

    def __init__(self, chain: FakeChain, rate_limit_first: int = 0):
        self.chain = chain
        self.inflight = 0
        self.max_inflight = 0
        self.calls = 0
        self.rate_limited = rate_limit_first

    async def call(self, method, params=None):
        self.calls += 1
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            await asyncio.sleep(0.001)
            if self.rate_limited:
                self.rate_limited -= 1
                raise RpcError(429, "Your app has exceeded its compute units per second capacity")
            res = self.chain.get_logs(params)
            if isinstance(res, BaseException):
                raise res
            return res
        finally:
            self.inflight -= 1


def test_backfill_concurrency_4_newest_first_and_complete(monkeypatch):
    monkeypatch.setattr(history, "_sleep", lambda s: asyncio.sleep(0))
    chain = history_chain(token_from=100)
    chain.max_span = 100
    rpc = SlowRpc(chain, rate_limit_first=2)
    res = run(backfill_logs(rpc, {"address": [TOKEN, PAIR]}, 100, 6000, budget=CallBudget(500), concurrency=4))
    assert res.complete and res.covered_from == 100 and res.stopped is None
    assert rpc.max_inflight == 4
    seq = run(get_logs_adaptive(rpc_of(history_chain(token_from=100)), {"address": [TOKEN, PAIR]}, 100, 6000,
                                budget=CallBudget(500)))  # fmt: skip
    key = lambda lg: (lg["blockNumber"], lg["transactionHash"], lg["logIndex"])  # noqa: E731
    assert sorted(res.logs, key=key) == sorted(seq, key=key)
    assert res.span == 100


def test_backfill_time_budget_keeps_contiguous_newest_range():
    chain = history_chain(token_from=100)
    chain.max_span = 100
    ticks = iter(range(0, 10_000))
    res = run(backfill_logs(rpc_of(chain), {"address": TOKEN}, 100, 6000, budget=CallBudget(10_000),
                            concurrency=1, max_seconds=5, clock=lambda: next(ticks)))  # fmt: skip
    assert res.stopped == "time" and not res.complete
    assert res.covered_from > 100 and (6000 - res.covered_from + 1) % 100 == 0  # whole newest chunks only


# ------------------------------------------------------------------ freshness verdicts from backfill

OLD, F1, F2, F3 = ("0x" + c * 20 for c in ("0a", "f1", "f2", "f3"))
HEAD = 120_000


def _fresh_chain() -> FakeChain:
    """Token at 100k, pair at 100.5k; the deployer paid OLD at 101k (far outside E3's 4 h window)."""
    c = FakeChain()
    c.synthetic_headers = True
    c.code_from = {TOKEN: 100_000, PAIR: 100_500, FACTORY: 1}
    from dev_radar.listener import abi
    from test_history_locks import _h
    from helpers import raw_log, topic_addr, word_hex

    t0, t1 = sorted((TOKEN, WETH), key=lambda a: int(a, 16))
    c.history_logs = [
        raw_log(FACTORY, [abi.TOPIC_PAIR_CREATED, topic_addr(t0), topic_addr(t1)], word_hex(int(PAIR, 16), 1),
                _h(1), 0, block=100_500),  # fmt: skip
        {**raw_transfer(TOKEN, "0x" + "0" * 40, DEPLOYER, 1_000_000 * E18, _h(2), 0), "blockNumber": hex(100_000)},
        {**raw_transfer(TOKEN, DEPLOYER, OLD, 1_000 * E18, _h(3), 0), "blockNumber": hex(101_000)},
    ]
    for lg in c.history_logs:
        lg.setdefault("transactionIndex", "0x0")
    return c


def _engine_after_backfill(cfg_history) -> tuple[Engine, TokenState]:
    hist = run(rebuild(
        rpc_of(_fresh_chain()), WATCH, token_is_token0=True, factory=FACTORY, quote=WETH, router=ROUTER, head=HEAD,
        head_ts=T0, cfg=cfg_history, max_depth=2, block_time_s=2, known_lockers=frozenset(), seen=SeenSet(100),
    ))  # fmt: skip
    ts = TokenState(WATCH, True, total_supply=1_000_000 * E18, balances={DEPLOYER: 999_000 * E18})
    merge_history(ts, hist)
    state = ChainState({TOKEN: ts}, ROUTER, 2, block_number=HEAD, timestamp=T0)
    e3 = [d for d in build_detectors(load_config()) if d.id == "E3"]
    return Engine(state, e3, amm=AMM, strict=True), ts


def _distribute(wallets, block=HEAD + 1):
    logs = [TransferLog(TOKEN, i, DEPLOYER, w, 80_000 * E18) for i, w in enumerate(wallets)]  # 8 % each
    return dataclasses.replace(tx(DEPLOYER, logs, block=block), timestamp=T0 + 2)


def test_backfill_freshness_old_wallet_is_not_fresh():
    eng, ts = _engine_after_backfill(dataclasses.replace(HCFG, max_log_calls=50))
    assert ts.history_complete and ts.first_seen_ts[OLD] == T0 - 2 * (HEAD - 101_000)
    assert eng.process(_distribute([OLD, F1, F2])) == []  # only 2 fresh wallets: OLD was seen at block 101k
    (ev,) = eng.process(_distribute([F3], block=HEAD + 2))  # 3rd fresh wallet arrives
    assert sorted(ev.details["wallets"]) == sorted([F1, F2, F3]) and ev.details["freshness_verified"]
    assert ev.strength == pytest.approx(1.0)


def test_partial_backfill_cannot_verify_freshness():
    c = _fresh_chain()  # provider limit 1000 blocks + a 3-call budget: OLD's block is not reached
    c.max_span = 1000
    hist = run(rebuild(
        rpc_of(c), WATCH, token_is_token0=True, factory=FACTORY, quote=WETH, router=ROUTER, head=HEAD, head_ts=T0,
        cfg=dataclasses.replace(HCFG, max_log_calls=3, concurrency=1), max_depth=2, block_time_s=2,
        known_lockers=frozenset(), seen=SeenSet(100),
    ))  # fmt: skip
    assert not hist.complete and hist.backfill.covered_from > 101_000  # OLD's receipt not covered
    ts = TokenState(WATCH, True, total_supply=1_000_000 * E18, balances={DEPLOYER: 999_000 * E18})
    merge_history(ts, hist)
    state = ChainState({TOKEN: ts}, ROUTER, 2, block_number=HEAD, timestamp=T0)
    e3 = [d for d in build_detectors(load_config()) if d.id == "E3"]
    (ev,) = Engine(state, e3, amm=AMM, strict=True).process(_distribute([OLD, F1, F2]))
    assert not ev.details["freshness_verified"] and ev.strength == pytest.approx(0.5)  # OLD counted, halved


def test_backfill_never_counts_coverage_across_a_hole():
    """A middle chunk fails (size error) while older chunks succeed, then the budget runs out:
    only the contiguous newest range counts, so freshness never rests on a hole."""
    chain = history_chain(token_from=100)
    chain.max_span = 100
    rpc = SlowRpc(chain)
    real = chain.get_logs

    def get_logs(params):
        lo, hi = int(params[0]["fromBlock"], 16), int(params[0]["toBlock"], 16)
        if lo <= 5750 <= hi and 50 < hi - lo + 1 <= 100:
            return RpcError(-32005, "query returned more than 10000 results")
        return real(params)

    chain.get_logs = get_logs
    negotiator_for(rpc).too_big = 101  # span already negotiated (100) earlier in the session
    res = run(backfill_logs(rpc, {"address": TOKEN}, 100, 6000, budget=CallBudget(5), concurrency=4))
    assert res.stopped == "budget"
    assert res.covered_from == 5801  # 5701–5800 is a hole; 5501–5700 were fetched but do not count
    assert all(int(lg["blockNumber"], 16) >= 5801 for lg in res.logs)
