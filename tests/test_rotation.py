"""Watchlist rotation: retirement rules, RUGGED/SURVIVED labels, label rows, the
event listener's resubscribe on a smaller watch set, and the --forever supervisor."""

from __future__ import annotations

import asyncio
import dataclasses

import pytest

from dev_radar.cli import _supervise
from dev_radar.config import ConfigError, LifecycleConfig, load_config, parse_config
from dev_radar.lifecycle import RUGGED, SURVIVED, Lifecycle
from dev_radar.listener.events import EventListener
from dev_radar.monitor import Monitor
from dev_radar.scoring import Scorer
from dev_radar.store import Store
from dev_radar.types import BlockHeader, CanaryReading, CanaryTarget, Interest, SwapLog, SyncLog, TransferLog
from helpers import (
    DEPLOYER, E18, INSIDER, PAIR, ROUTER, T0, TOKEN, FakeChain, make_engine, make_state, run, sell_logs, tx,
)  # fmt: skip
from test_events import _head
from test_resilience import STALL, LiveRpc

H, D = 3600, 86400
LC = LifecycleConfig()


def _reading(t: int, reserve_quote: int, block: int = 0) -> CanaryReading:
    return CanaryReading(token=TOKEN, block_number=block or 100 + (t - T0), timestamp=t, amount_in=E18,
                         quote_out=E18 // 1000, sell_reverted=None, reserve_token=500_000 * E18,
                         reserve_quote=reserve_quote)  # fmt: skip


def _header(t: int) -> BlockHeader:
    return BlockHeader(100 + (t - T0), "0x", "0x", t)


def _monitor(store=None, **overrides):
    state = make_state(**overrides)
    state.tokens[TOKEN].monitoring_started_at_ts = T0
    cfg = load_config()
    mon = Monitor(make_engine(state), Scorer(cfg, state), store, lifecycle=Lifecycle(LC))
    return state, mon


def _swap_at(t: int, reserve_quote: int = 50 * E18):
    """A tiny swap by a non-insider: keeps volume alive; its Sync carries the current reserves."""
    who = "0x" + "ab" * 20
    logs = [TransferLog(TOKEN, 0, who, PAIR, 1), SyncLog(PAIR, 1, 500_000 * E18, reserve_quote),
            SwapLog(PAIR, 2, ROUTER, who, 1, 0, 0, 0)]  # fmt: skip
    return dataclasses.replace(tx(who, logs), timestamp=t, block_number=100 + (t - T0))


# ------------------------------------------------------------- synthetic retirements


def test_synthetic_rug_retires_with_a_rugged_label_row_and_stops_watching():
    with Store(":memory:", retention_days=90, clock=lambda: T0) as store:
        state, mon = _monitor(store)
        for i, r in enumerate([50, 52, 51, 50]):  # steady LP for a few hours
            mon.process(_reading(T0 + i * H, r * E18))
        mon.process(_swap_at(T0 + 4 * H, 50 * E18))
        assert not mon.process(_header(T0 + 4 * H)).retirements
        mon.process(_reading(T0 + 5 * H, 8 * E18))  # LP pulled: 52 → 8 ETH within the hour
        step = mon.process(_header(T0 + 5 * H + 60))

        assert [(r.reason, r.label) for r in step.retirements] == [("lp_drawdown", RUGGED)]
        r = step.retirements[0]
        assert r.lp_peak == 52 * E18 and r.lp_last == 8 * E18 and r.max_drop_window == pytest.approx(1 - 8 / 52)
        assert TOKEN not in state.tokens and TOKEN not in mon.scorer.states  # rotation: no longer watched
        assert state.interest().log_addresses == frozenset()  # → the event listener resubscribes
        rows = store.labels()
        assert len(rows) == 1 and rows[0]["label"] == RUGGED and rows[0]["reason"] == "lp_drawdown"
        assert store.labelled_tokens() == {TOKEN}  # → not re-monitored after a restart
        assert not mon.process(_header(T0 + 6 * H)).retirements  # retired once


def test_slow_bleed_retires_lp_drawdown_but_is_labelled_survived():
    state, mon = _monitor()
    reserve = 50.0
    for day in range(8):  # −15 %/day: > 60 % below peak by day 6, but never > 70 % within 48 h
        for h in range(0, 24, 2):
            t = T0 + day * D + h * H
            rq = int(reserve * (0.85 ** (h / 24)) * E18)
            mon.process(_reading(t, rq))
            mon.process(_swap_at(t, rq))
            step = mon.process(_header(t + 1))
            if step.retirements:
                r = step.retirements[0]
                assert (r.reason, r.label) == ("lp_drawdown", SURVIVED)
                assert r.max_drop_window == pytest.approx(1 - 0.85 ** 2, abs=0.02)  # ≈ 28 % per 48 h
                assert day >= 5
                return
        reserve *= 0.85
    raise AssertionError("slow bleed never retired")


def test_insider_dump_is_rugged_even_with_lp_intact_and_age_retires():
    state, mon = _monitor(pair_created_ts=T0 - 15 * D)  # pair older than 14 d → retired at the first check
    position = 100_000 + 40_000  # DEPLOYER + INSIDER (make_state)
    for who, amount in ((DEPLOYER, 90_000), (INSIDER, 30_000)):  # 120k of 140k = 86 % sold
        mon.process(dataclasses.replace(tx(who, sell_logs(who, amount * E18, E18)), timestamp=T0 + 60))
    mon.process(_reading(T0 + 120, 50 * E18))
    step = mon.process(_header(T0 + 180))
    assert [(r.reason, r.label) for r in step.retirements] == [("age", RUGGED)]
    assert step.retirements[0].insider_sold_frac == pytest.approx(120_000 / position)
    assert step.retirements[0].max_drop_window < 0.70


def test_dead_volume_retires_survived_and_a_swap_resets_the_clock():
    state, mon = _monitor()
    mon.process(_reading(T0, 50 * E18))
    assert not mon.process(_header(T0 + D - 60)).retirements
    mon.process(_swap_at(T0 + D - 30))
    assert not mon.process(_header(T0 + D + 60)).retirements  # a swap 90 s ago
    step = mon.process(_header(T0 + 2 * D))
    assert [(r.reason, r.label) for r in step.retirements] == [("dead_volume", SURVIVED)]


def test_healthy_young_token_is_not_retired():
    state, mon = _monitor(pair_created_ts=T0 - 2 * D)
    for i in range(0, 48):
        t = T0 + i * H
        mon.process(_reading(t, (50 + i % 3) * E18))
        mon.process(_swap_at(t, (50 + i % 3) * E18))
        assert not mon.process(_header(t + 1)).retirements
    assert TOKEN in state.tokens


def test_lp_window_only_counts_drops_inside_48h():
    lc = Lifecycle(LC)
    state = make_state()
    lc.observe(state, _reading(T0, 100 * E18))
    lc.observe(state, _reading(T0 + 49 * H, 50 * E18))  # the 100 peak is outside the window by now
    assert lc.tracks[TOKEN].max_drop_window == 0.0
    lc.observe(state, _reading(T0 + 50 * H, 20 * E18))  # 50 → 20 inside the window
    assert lc.tracks[TOKEN].max_drop_window == pytest.approx(0.6)
    assert lc.tracks[TOKEN].lp_peak == 100 * E18


def test_lp_window_memory_is_bounded():
    lc = Lifecycle(LC)
    state = make_state()
    for i in range(10_000):  # a reading every 5 s, falling slowly: one kept sample per minute at most
        lc.observe(state, _reading(T0 + 5 * i, (10**9 - i) * E18))
    assert len(lc.tracks[TOKEN].lp) <= 10_000 * 5 / LC.sample_interval_s + 2


# ------------------------------------------------------------------- persistence


def test_label_rows_survive_retention_pruning_and_are_idempotent():
    state, mon = _monitor()
    mon.process(_reading(T0, 50 * E18))
    (r,) = mon.process(_header(T0 + 2 * D)).retirements
    with Store(":memory:", retention_days=1, clock=lambda: T0 + 400 * D) as store:
        assert store.write_label(r) and not store.write_label(r)
        store.write_health(T0, {"line": "HEALTH up=1s"})
        store.prune()
        assert len(store.labels()) == 1 and store.health_rows() == [{"line": "HEALTH up=1s"}]


def test_lifecycle_config_defaults_and_validation():
    cfg = load_config()
    assert cfg.lifecycle.max_age_s == 14 * D and cfg.lifecycle.rug_window_s == 48 * H
    import tomllib

    from dev_radar.config import DEFAULT_CONFIG_PATH

    raw = tomllib.loads(open(DEFAULT_CONFIG_PATH).read())
    raw.pop("lifecycle")
    assert parse_config(raw).lifecycle == LifecycleConfig()  # the section is optional
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_config({**raw, "lifecycle": {"max_age_days": 14}})
    with pytest.raises(ConfigError, match="rug_lp_drop"):
        parse_config({**raw, "lifecycle": {"rug_lp_drop": 70}})


# -------------------------------------------------------------- listener + supervisor


def test_event_listener_resubscribes_logs_when_a_token_is_retired():
    chain = FakeChain()
    for n in range(100, 106):
        chain.add_block(n)
    other_token, other_pair = "0x" + "77" * 20, "0x" + "78" * 20
    watched = {TOKEN: PAIR, other_token: other_pair}

    def interest():
        return Interest(frozenset({*watched, *watched.values()}), frozenset(), frozenset(),
                        tuple(CanaryTarget(t, p, True, None) for t, p in watched.items()))  # fmt: skip

    rpc = LiveRpc().install(chain)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else chain.get_block(p)
    heads = [_head(chain, n) for n in range(101, 106)]
    rpc.subscriptions["newHeads"] = [[x for h in heads for x in (h, 0.02)] + [STALL]]
    rpc.subscriptions["logs"] = [[STALL], [STALL]]
    ev = EventListener(rpc, interest, start_block=101, watchdog_s=5, sender_refresh_s=0.0)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(ev.run(q))
        while (await q.get()).__class__ is not BlockHeader or ev.latest.number < 101:
            pass
        del watched[other_token]  # the monitor retired it
        while ev.latest is None or ev.latest.number < 104:
            await q.get()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    run(go())
    subs = [p for m, p in rpc.calls if m == "subscribe" and p[0] == "logs"]
    assert len(subs) == 2 and ev.stats["resubscribes"] == 1 and ev.stats["reconnects"] == 0
    assert set(subs[0][1]["address"]) == {TOKEN, PAIR, other_token, other_pair}
    assert set(subs[1][1]["address"]) == {TOKEN, PAIR}
    assert other_pair not in ev._pairs


def test_supervisor_restarts_with_backoff_and_resets_after_a_healthy_run():
    sleeps, now = [], [0.0]
    durations = iter([1, 1, 1, 700, 1])  # three quick crashes, one healthy run, one more crash

    async def crashing(*_a):
        now[0] += next(durations)
        raise ConnectionError("node gone")

    async def fake_sleep(s):
        sleeps.append(s)

    n = run(_supervise(None, None, [], [], sleep=fake_sleep, clock=lambda: now[0], run=crashing, max_restarts=5))
    assert n == 5 and len(sleeps) == 4
    assert [round(s / b) for s, b in zip(sleeps, (5, 10, 20, 5), strict=True)] == [1, 1, 1, 1]  # doubled, then reset

    async def bad_config(*_a):
        raise ConfigError("bad")

    with pytest.raises(ConfigError):  # configuration errors are not retried
        run(_supervise(None, None, [], [], sleep=fake_sleep, run=bad_config, max_restarts=3))
