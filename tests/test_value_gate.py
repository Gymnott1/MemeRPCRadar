"""Executor value gate + revival watch, deployer blacklist from labels, rug class / deployer rug
count on label rows, HEALTH counters, and the sliced release of held backfill logs."""

from __future__ import annotations

import asyncio
import dataclasses
import time

from helpers import DEPLOYER, ROUTER, FakeChain, raw_transfer, raw_tx, run
from test_discovery import World, _addr, _pair_created
from test_executor import (
    BALANCE, CFG, KEY, QUOTE, TOKEN, FakeChainRpc, decode_sell, fire, make, tr,
)  # fmt: skip
from test_hardening import ClockedRpc

from dev_radar.lifecycle import INSIDER_SELL, LP_PULL, MIXED, RUGGED, SURVIVED, Retirement, rug_class
from dev_radar.listener.events import EventListener
from dev_radar.monitor import Monitor
from dev_radar.ops import Heartbeat, percentile
from dev_radar.store import Store
from dev_radar.types import BlockHeader, CanaryTarget, Interest, Tx

GWEI = 10**9
# FakeChainRpc gas: estimate 200k × 1.3 = 260k gas at (0.005 base + 0.01 tip) gwei + 1e11 wei L1 fee
GAS_COST = 260_000 * (GWEI // 200 + GWEI // 100) + 10**11  # 4.0e12 wei
GATE = 2 * GAS_COST


async def _fire_close(ex, *trs):
    await fire(ex, *trs)
    await ex.close()  # same loop as the revival task


def _sent(rpc):
    return [p for m, p in rpc.calls if m == "eth_sendRawTransaction"]


# ------------------------------------------------------------------ value gate


def test_full_burn_skips_the_sell_keeps_the_tokens_and_starts_the_revival_watch(tmp_path):
    rpc = FakeChainRpc()
    rpc.quote_scale = 1e-9  # LP burned: the whole bag quotes ~2e8 wei, far below 2 × gas
    lines: list[str] = []
    with Store(tmp_path / "x.sqlite", retention_days=90) as st:
        ex = make(rpc, live=True, key=KEY, store=st, lines=lines)
        run(_fire_close(ex, tr()))
        (rec,) = ex.records
        assert rec["status"] == "skipped_no_value" and not _sent(rpc)  # no gas spent on dust
        g = rec["value_gate"]
        assert g["gas_cost_wei"] == GAS_COST and g["l1_fee_wei"] == 10**11 and g["threshold_wei"] == GATE
        assert g["quote"] == rec["quote"] < GATE and not g["pass"]
        assert rec["transition"]["snapshot"][0]["detector"] == "E6"  # the evidence is stored with it
        assert ex.stats["skipped_no_value"] == 1 and TOKEN in ex.revival
        assert any("SKIPPED_NO_VALUE" in s and "REVIVAL WATCH" in s for s in lines)
        assert st.executions()[0]["status"] == "skipped_no_value"


def test_partial_drain_at_40_percent_of_the_pre_drain_quote_still_sells():
    rpc = FakeChainRpc()
    rpc.quote_scale = 0.4  # 60 % drained: 0.08 WETH ≫ 2 × gas
    ex = make(rpc, live=True, key=KEY)
    run(_fire_close(ex, tr()))
    sent = ex.records[0]
    assert sent["status"] == "sent" and len(_sent(rpc)) == 1
    assert int(sent["quote"]) == QUOTE * 4 // 10 and sent["value_gate"]["pass"]
    assert decode_sell(sent["tx"]["data"])[0] == BALANCE  # the whole balance, never a blanket skip
    assert ex.records[-1]["status"] == "mined" and TOKEN not in ex.revival


def test_the_gate_is_exactly_quote_vs_gas_times_margin_and_counts_the_l1_fee():
    def status(quote, *, l1=10**11, margin=2.0):
        rpc = FakeChainRpc(l1_fee=l1)
        rpc.quote_scale = quote / QUOTE
        ex = make(rpc, cfg=dataclasses.replace(CFG, value_margin=margin))
        run(_fire_close(ex, tr()))
        return ex.records[0]["status"]

    assert status(GATE) == "dry_run"  # Q = G × margin: sells
    assert status(GATE - 10**6) == "skipped_no_value"  # just below: keeps the dust
    l2_only = 2 * (GAS_COST - 10**11)
    assert status(l2_only + 10**6, l1=None) == "dry_run"  # oracle unavailable: L2 fee only
    assert status(l2_only + 10**6) == "skipped_no_value"  # the same quote fails once the L1 fee counts
    assert status(1, margin=0) == "dry_run"  # value_margin = 0 turns the gate off


def test_revival_watch_alerts_loudly_on_crossing_never_trades_and_survives_a_restart(tmp_path):
    rpc = FakeChainRpc()
    rpc.quote_scale = 1e-9
    lines: list[str] = []

    async def go(st):
        ex = make(rpc, live=True, key=KEY, store=st, lines=lines)
        await fire(ex, tr())
        r1 = await ex.revival_check(TOKEN)  # still dust
        rpc.quote_scale = 1.0  # liquidity came back
        r2 = await ex.revival_check(TOKEN)
        r3 = await ex.revival_check(TOKEN)  # still above: no second alert
        rpc.quote_scale = 1e-9
        await ex.revival_check(TOKEN)
        rpc.quote_scale = 1.0
        await ex.revival_check(TOKEN)  # crossed again: alerts again
        await ex.close()
        return ex, r1, r2, r3

    with Store(tmp_path / "r.sqlite", retention_days=90) as st:
        ex, r1, r2, r3 = run(go(st))
        assert not r1["above"] and r2["above"] and r3["above"]
        alerts = [s for s in lines if "REVIVAL CANDIDATE" in s]
        assert len(alerts) == 2 and "NO automatic action" in alerts[0]
        assert ex.stats["revival_candidates"] == 2 and ex.stats["revival_quotes"] == 5
        assert not _sent(rpc)  # never buys, never sells on its own
        assert not [p for m, p in rpc.calls if m == "eth_call" and p[0]["data"][:10] == "0x095ea7b3"]  # no approve
        assert len(st.canary_rows(TOKEN)) >= 2  # the revival quotes are logged as canary rows
        assert [r["status"] for r in st.executions()] == ["skipped_no_value", "revival_candidate",
                                                          "revival_candidate"]  # fmt: skip
        ex2 = make(FakeChainRpc(), store=st)  # restart: the kept token is still watched
        assert TOKEN in ex2.revival and ex2.revival[TOKEN]["balance"] == BALANCE


def test_skipped_no_value_holds_the_cooldown_so_a_repeat_exit_now_does_not_requote():
    rpc = FakeChainRpc()
    rpc.quote_scale = 1e-9
    ex = make(rpc)
    run(_fire_close(ex, tr(block=100), tr(block=101)))
    assert sorted(r["status"] for r in ex.records) == ["skipped_no_value", "suppressed_cooldown"]


# ------------------------------------------------------------------ deployer blacklist + label rows


def _retirement(token, symbol, deployer, label=RUGGED, *, lp=True, sold=False, ts=1000):
    return Retirement(token, symbol, ts, ts // 2, "lp_drawdown", label, 600, 100, 1, 0.99 if lp else 0.1,
                      0.9 if sold else 0.0, "x", deployer=deployer, lp_pulled=lp, insiders_sold=sold)  # fmt: skip


def test_biden_redeploy_same_deployer_second_promotion_is_skipped(tmp_path):
    """The observed case: BIDEN (deployer D) was labelled RUGGED; D redeployed BIDEN; the second
    promotion must be skipped with BLACKLISTED_DEPLOYER and a reference to the first label."""
    biden1, biden2, d = _addr(0xB1D1), _addr(0xB1D2), "0x9d7171a129f31e2ed8e13eda718666c35d331dc6"
    with Store(tmp_path / "b.sqlite", retention_days=90) as st:
        st.write_label(_retirement(biden1, "BIDEN", d).classified("E6", 0))
        w = World()
        lines: list[str] = []
        disc = w.discovery(promotion_window_s=0)
        disc.rug_history, disc.emit = st.rugged_labels_by_deployer, lines.append
        w.symbols[_addr(0xB2)] = "BIDEN"
        w.creator["0x" + f"{600:064x}"] = d
        run(disc.on_pair_created(_pair_created(biden2, _addr(0xB2), 600)))
        w.reserves[_addr(0xB2)] = (10**24, 10**18)
        run(disc.poll_once())
        assert not w.promoted and biden2 not in disc.candidates
        assert disc.stats["blacklisted_rugged_deployer"] == 1
        (line,) = [s for s in lines if "BLACKLISTED_DEPLOYER" in s]
        assert biden1 in line and d in line and "label #1" in line and "BIDEN" in line

        # config gate off: the same candidate is promoted
        w2 = World()
        disc2 = w2.discovery(promotion_window_s=0, blacklist_rugged_deployers=False)
        disc2.rug_history = st.rugged_labels_by_deployer
        w2.creator["0x" + f"{600:064x}"] = d
        run(disc2.on_pair_created(_pair_created(biden2, _addr(0xB2), 600)))
        w2.reserves[_addr(0xB2)] = (10**24, 10**18)
        run(disc2.poll_once())
        assert [c.token for c in w2.promoted] == [biden2]

        # a clean deployer is never blocked
        w3 = World()
        disc3 = w3.discovery(promotion_window_s=0)
        disc3.rug_history = st.rugged_labels_by_deployer
        run(disc3.on_pair_created(_pair_created(_addr(0xC1), _addr(0xC2), 601)))
        w3.reserves[_addr(0xC2)] = (10**24, 10**18)
        run(disc3.poll_once())
        assert len(w3.promoted) == 1 and disc3.stats["blacklisted_rugged_deployer"] == 0


class _Stub:
    """Monitor collaborators: the lifecycle retires what `due` holds; engine and scorer are inert."""

    def __init__(self, state):
        self.state, self.retire = state, []

    def process(self, obs):
        return []

    def tick(self, ts, n):
        return []

    def add(self, ev):
        return []

    def forget(self, t):
        pass

    def observe(self, state, obs):
        pass

    def due(self, ts):
        return True

    def check(self, state, header):
        out, self.retire = self.retire, []
        return out


def test_label_rows_carry_deployer_rug_count_and_rug_class(tmp_path):
    from dev_radar.state import ChainState

    state = ChainState({}, ROUTER, 2)
    stub = _Stub(state)
    d, other = "0x" + "d1" * 20, "0x" + "d2" * 20
    with Store(tmp_path / "m.sqlite", retention_days=90) as st:
        mon = Monitor(stub, stub, st, lifecycle=stub)
        mon.exit_now_ts[_addr(1)], mon.exit_now_detector[_addr(1)] = 990, "E6"
        mon.exit_now_ts[_addr(2)], mon.exit_now_detector[_addr(2)] = 990, "E2b"
        stub.retire = [_retirement(_addr(1), "A", d), _retirement(_addr(2), "B", d, lp=False, sold=True),
                       _retirement(_addr(3), "C", d, SURVIVED, lp=False), _retirement(_addr(4), "D", other)]
        mon.process(BlockHeader(500, "0x", "0x", 1000))
        rows = {r["symbol"]: r for r in st.labels()}
        assert [rows[s]["deployer_rug_count"] for s in "ABCD"] == [1, 2, 2, 1]  # labels only, this one included
        assert [rows[s]["rug_class"] for s in "ABCD"] == [LP_PULL, INSIDER_SELL, None, LP_PULL]
        assert rows["A"]["exit_now_detector"] == "E6" and rows["D"]["exit_now_detector"] is None
        cols = st._db.execute("SELECT symbol, deployer, deployer_rug_count, rug_class FROM labels ORDER BY id").fetchall()
        assert cols[0] == ("A", d, 1, LP_PULL) and cols[2] == ("C", d, 2, None)
        assert [r["token"] for r in st.rugged_labels_by_deployer(d)] == [_addr(1), _addr(2)]


def test_rug_class_rules():
    assert rug_class(RUGGED, True, "E6") == LP_PULL  # incl. the deployer dumping into the drained pool after
    assert rug_class(RUGGED, True, "E4") == LP_PULL
    assert rug_class(RUGGED, True, None) == LP_PULL  # no EXIT_NOW: the outcome decides
    assert rug_class(RUGGED, True, "E9") == LP_PULL  # canary is neutral
    assert rug_class(RUGGED, False, "E2") == INSIDER_SELL
    assert rug_class(RUGGED, False, None) == INSIDER_SELL
    assert rug_class(RUGGED, True, "E2c") == MIXED  # insiders' sells drove it, then the LP went
    assert rug_class(RUGGED, False, "E6") == MIXED  # LP evidence drove it, the LP survived
    assert rug_class(SURVIVED, True, "E6") is None


# ------------------------------------------------------------------ HEALTH


def test_health_line_shows_canary_drop_rate_and_the_new_counters():
    t = {"now": 0.0}
    stats = {"canary_cycles": 0, "canary_no_reading": 0}
    counters = {"skipped_no_value": 0, "blacklisted_deployer": 0}
    hb = Heartbeat(interval_s=60, transport=lambda: dict(stats), counters=lambda: dict(counters),
                   mono=lambda: t["now"], wall=lambda: 1000.0, rss=lambda: 10.0)  # fmt: skip
    hb.observe(BlockHeader(1, "0x", "0x", 1000))
    stats.update(canary_cycles=12, canary_no_reading=3)
    counters.update(skipped_no_value=1, blacklisted_deployer=2)
    t["now"] = 61.0
    line = hb.observe(BlockHeader(2, "0x", "0x", 1000))
    assert "canary_drop_rate=0.25" in line and "skipped_no_value=1" in line and "blacklisted_deployer=2" in line
    w = hb.windows[-1]
    assert (w["canary_drop_rate"], w["skipped_no_value"], w["blacklisted_deployer"]) == (0.25, 1, 2)


# ------------------------------------------------------------------ sliced release of a large backfill

NEW, NEWPAIR, SINK = "0x" + "a1" * 20, "0x" + "a2" * 20, "0x" + "77" * 20
PER_LOG_S = 0.0005  # consumer cost per log: 8 000 logs = 4 s if released in one burst


def _big_backfill(*, release_max_logs, release_step_s):
    """A token promoted at block 104 with 8 000 logs in its rebuild window [103, 122] (20 blocks × 40 txs ×
    10 logs), released at block 126, plus one live log per block in [127, 150] (during the drain). The consumer pays PER_LOG_S per log (synchronously, like the engine).
    Returns header lags (wall at processing − wall when the block was produced) and the new-token logs."""
    chain = FakeChain()
    for n in range(100, 181):
        if 103 <= n <= 122:
            txs = []
            for i in range(40):
                h = "0x" + f"{n:030x}{i:034x}"
                txs.append((raw_tx(h, DEPLOYER, NEW), [raw_transfer(NEW, DEPLOYER, SINK, 1, h, 10 * i + j)
                                                         for j in range(10)]))  # fmt: skip
            chain.add_block(n, txs)
        elif 127 <= n <= 150:  # live logs of the token while its backlog drains: must come after it
            h = "0x" + f"{n:030x}{99:034x}"
            chain.add_block(n, [(raw_tx(h, DEPLOYER, NEW), [raw_transfer(NEW, DEPLOYER, SINK, 1, h, 0)])])
        else:
            chain.add_block(n)
    watched: dict[str, tuple[str, int, bool]] = {}

    def interest():
        addrs = frozenset(a for t, (p, _, _) in watched.items() for a in (t, p))
        starts = tuple((a, s) for t, (p, s, _) in watched.items() for a in (t, p))
        held = frozenset(a for t, (p, _, h) in watched.items() if h for a in (t, p))
        return Interest(addrs, frozenset(), frozenset(), tuple(CanaryTarget(t, p, True, None)
                                                             for t, (p, _, _) in watched.items()), (), starts, held)  # fmt: skip

    rpc = ClockedRpc(chain, 100)
    ev = EventListener(rpc, interest, start_block=101, watchdog_s=10, sender_refresh_s=1e9, fill_settle_blocks=2,
                       release_max_logs=release_max_logs, release_step_s=release_step_s)  # fmt: skip
    produced: dict[int, float] = {}

    def on_block(n):
        produced[n] = time.monotonic()
        if n == 104:
            watched[NEW] = (NEWPAIR, 102, True)
            ev.refresh()
        elif n == 126:  # tier 1 applied: the hold ends; the 8 000 captured logs are released
            watched[NEW] = (NEWPAIR, 102, False)
            ev.refresh()

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(ev.run(q))
        while not rpc.subs:
            await asyncio.sleep(0.01)
        drive = asyncio.create_task(rpc.drive(101, 180, 0.1, on_block))
        lags: list[tuple[float, float]] = []  # (processing wall time, lag)
        logs: list[tuple[int, int]] = []
        while not (drive.done() and q.empty()):
            try:
                item = await asyncio.wait_for(q.get(), 0.5)
            except asyncio.TimeoutError:
                continue
            if isinstance(item, BlockHeader):
                now = time.monotonic()
                if item.number in produced:  # the start-up head (#100) predates the drive
                    lags.append((now, now - produced[item.number]))
            elif isinstance(item, Tx):
                time.sleep(PER_LOG_S * len(item.logs))  # blocks the loop, like real processing
                logs += [(item.block_number, lg.log_index) for lg in item.logs if lg.address == NEW]
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return lags, logs

    lags, logs = run(go(), timeout=60)
    return lags, logs, ev


def _windows(lags, width=1.0):
    t0 = lags[0][0]
    by: dict[int, list[float]] = {}
    for t, lag in lags:
        by.setdefault(int((t - t0) // width), []).append(lag)
    return {k: percentile(v, 0.95) for k, v in by.items()}


def test_large_backfill_drains_in_slices_and_every_window_keeps_p95_under_2s():
    lags, logs, ev = _big_backfill(release_max_logs=2000, release_step_s=0.3)
    assert len(logs) == 8024 and logs == sorted(logs) and len(set(logs)) == 8024  # all, once, in order
    p95 = _windows(lags)
    assert max(p95.values()) < 2.0, p95
    assert max(lag for _, lag in lags) < 0.8  # one slice (≤ 0.3 s) + a block, never the backlog
    assert ev.stats["release_steps"] >= 4 and ev.stats["release_max_slice"] <= 2000


def test_control_one_burst_release_breaks_the_lag_budget():
    """Mutation check: the same backfill released in one step (no slicing) stalls the clock > 2 s,
    so the test above would catch a regression to burst release."""
    lags, logs, _ = _big_backfill(release_max_logs=10**9, release_step_s=10**9)
    assert len(logs) == 8024 and logs == sorted(logs)
    assert max(lag for _, lag in lags) > 2.0

