"""History reconstruction, lock adapters, lock monitor, canary allowance, .env, token_meta."""

from __future__ import annotations

import dataclasses
import logging
import time

import pytest

from dev_radar.config import HistoryConfig, LocksConfig, WatchedToken, load_config
from dev_radar.envfile import load_env
from dev_radar.listener import abi
from dev_radar.listener.canary import CanaryProbe
from dev_radar.listener.history import (
    BudgetExceeded, CallBudget, find_creation_block, find_pair_created_block, get_logs_adaptive, merge_history,
    rebuild,
)  # fmt: skip
from dev_radar.listener.locks import (
    DecodeError,
    LockMonitor,
    PinkLockV2,
    UncxV2LegacyLocker,
    UncxV2Locker,
    resolve_unlock_time,
)
from dev_radar.listener.rpc import RpcError
from dev_radar.state import SeenSet, TokenState
from dev_radar.store import Store
from dev_radar.types import BlockHeader, CanaryTarget, LockSnapshot, LockTarget, Notice, TokenMeta, from_record
from helpers import (
    DEPLOYER, E18, INSIDER, LOCKER, OURS, PAIR, RANDO, ROUTER, T0, TOKEN, WETH, FakeChain, FakeEvm, FakeRpc,
    raw_log, raw_swap, raw_transfer, run, topic_addr, word_hex,
)  # fmt: skip

ZERO = "0x" + "0" * 40
FACTORY = "0x" + "fa" * 20
HCFG = HistoryConfig(enabled=True, max_log_calls=400, initial_span=0, lookback_s=20_000)
WATCH = WatchedToken("MEME", TOKEN, PAIR, DEPLOYER, lockers=(LOCKER,))


def _h(n: int) -> str:
    return "0x" + f"{n:064x}"


def history_chain(*, token_from=4900) -> FakeChain:
    """Token deployed at `token_from`, pair at 5000; mint, pre-launch insider
    transfer, LP add, LP lock, a deployer sell and a buy."""
    c = FakeChain()
    c.synthetic_headers = True
    c.code_from = {TOKEN: token_from, PAIR: 5000, FACTORY: 1}
    t0, t1 = sorted((TOKEN, WETH), key=lambda a: int(a, 16))
    c.history_logs = [
        raw_log(FACTORY, [abi.TOPIC_PAIR_CREATED, topic_addr(t0), topic_addr(t1)], word_hex(int(PAIR, 16), 1),
                _h(1), 0, block=5000),  # fmt: skip
        {**raw_transfer(TOKEN, ZERO, DEPLOYER, 1_000_000 * E18, _h(2), 0), "blockNumber": hex(token_from)},
        {**raw_transfer(TOKEN, DEPLOYER, INSIDER, 50_000 * E18, _h(3), 0), "blockNumber": hex(4950)},
        {**raw_transfer(TOKEN, DEPLOYER, PAIR, 500_000 * E18, _h(4), 0), "blockNumber": hex(5001)},
        {**raw_transfer(PAIR, ZERO, DEPLOYER, 1_000 * E18, _h(4), 1), "blockNumber": hex(5001)},
        {**raw_transfer(PAIR, DEPLOYER, LOCKER, 600 * E18, _h(5), 0), "blockNumber": hex(5100)},
        {**raw_transfer(TOKEN, DEPLOYER, PAIR, 1_000 * E18, _h(6), 0), "blockNumber": hex(5500)},
        {**raw_swap(PAIR, ROUTER, DEPLOYER, 1_000 * E18, 0, 0, E18, _h(6), 1), "blockNumber": hex(5500)},
        {**raw_transfer(TOKEN, PAIR, RANDO, 20_000 * E18, _h(7), 0), "blockNumber": hex(5600)},
    ]
    for lg in c.history_logs:
        lg.setdefault("transactionIndex", "0x0")
    return c


def rpc_of(chain: FakeChain) -> FakeRpc:
    return FakeRpc().install(chain)


def _rebuild(rpc, cfg=HCFG, seen=None):
    return run(rebuild(
        rpc, WATCH, token_is_token0=True, factory=FACTORY, quote=WETH, router=ROUTER, head=6000, head_ts=T0,
        cfg=cfg, max_depth=2, block_time_s=2, known_lockers=frozenset(), seen=seen if seen is not None else SeenSet(1000),
    ))  # fmt: skip


# ---------------------------------------------------------------- history


def test_find_creation_block_by_bisection():
    rpc = rpc_of(history_chain())
    assert run(find_creation_block(rpc, PAIR, 6000)) == 5000
    assert run(find_creation_block(rpc, RANDO, 6000)) is None
    assert sum(1 for m, _ in rpc.calls if m == "eth_getCode") < 20


def test_pair_created_confirmed_by_factory_log():
    rpc = rpc_of(history_chain())
    assert run(find_pair_created_block(rpc, factory=FACTORY, token=TOKEN, quote=WETH, pair=PAIR, head=6000,
                                       cfg=HCFG)) == 5000  # fmt: skip
    ranges = [(p[0]["fromBlock"], p[0]["toBlock"]) for m, p in rpc.calls if m == "eth_getLogs"]
    assert ranges == [(hex(5000), hex(5000))]  # one-block getLogs after bisection


def test_pair_created_falls_back_to_bounded_scan_without_archive():
    chain = history_chain()
    chain.archive = False
    chain.max_span = 2000
    rpc = rpc_of(chain)
    assert run(find_pair_created_block(rpc, factory=FACTORY, token=TOKEN, quote=WETH, pair=PAIR, head=6000,
                                       cfg=HCFG)) == 5000  # fmt: skip


def test_adaptive_getlogs_respects_range_limit_and_budget():
    chain = history_chain()
    chain.max_span = 500
    rpc = rpc_of(chain)
    logs = run(get_logs_adaptive(rpc, {"address": [TOKEN, PAIR]}, 4900, 6000, budget=CallBudget(50)))
    assert len(logs) == 8
    spans = [int(p[0]["toBlock"], 16) - int(p[0]["fromBlock"], 16) + 1 for m, p in rpc.calls if m == "eth_getLogs"]
    assert spans[0] == 1101 and max(spans[1:]) <= 500  # learned the limit from the error message
    errors = sum(1 for s in spans if s > 500)
    assert errors == 1  # no repeated probing into a known limit
    with pytest.raises(BudgetExceeded):
        run(get_logs_adaptive(rpc_of(chain), {"address": TOKEN}, 0, 6000, budget=CallBudget(3)))


def test_adaptive_getlogs_uses_alchemy_range_hint():
    calls = []

    def get_logs(p):
        lo, hi = int(p[0]["fromBlock"], 16), int(p[0]["toBlock"], 16)
        calls.append((lo, hi))
        if hi - lo + 1 > 100:
            return RpcError(-32602, f"Log response size exceeded. this block range should work: [{hex(lo)}, {hex(lo + 99)}]")
        return []

    rpc = FakeRpc()
    rpc.handlers["eth_getLogs"] = get_logs
    run(get_logs_adaptive(rpc, {"address": TOKEN}, 0, 299, budget=CallBudget(20)))
    assert calls[:2] == [(0, 299), (0, 99)]


def test_rebuild_full_history():
    seen = SeenSet(1000)
    hist = _rebuild(rpc_of(history_chain()), seen=seen)
    assert (hist.pair_created_block, hist.token_created_block, hist.complete) == (5000, 4900, True)
    h = hist.state
    assert h.lp_balances[DEPLOYER] == 400 * E18 and h.lp_balances[LOCKER] == 600 * E18
    assert h.lp_total_supply == 1_000 * E18
    assert h.balances[INSIDER] == 50_000 * E18 and h.balances[RANDO] == 20_000 * E18
    assert DEPLOYER in h.sold  # the pre-monitoring sell is history: E2 will not call a later sell "first"
    assert h.linked[INSIDER] == 1  # pre-launch token transfer from the deployer
    assert h.first_seen_ts[INSIDER] == T0 - 2 * 1050 and h.first_seen_ts[RANDO] == T0 - 2 * 400  # head 6000 @ T0
    assert INSIDER in seen and RANDO in seen


def test_merge_history_prefers_snapshot_values():
    hist = _rebuild(rpc_of(history_chain()))
    ts = TokenState(WATCH, True, total_supply=1_000_000 * E18, balances={DEPLOYER: 123}, lp_total_supply=1_000 * E18,
                    lp_balances={DEPLOYER: 400 * E18})  # fmt: skip
    merge_history(ts, hist)
    assert ts.balances[DEPLOYER] == 123  # balanceOf wins (reflection tokens, etc.)
    assert ts.balances[INSIDER] == 50_000 * E18
    assert ts.lp_balances == {DEPLOYER: 400 * E18, LOCKER: 600 * E18}
    assert ts.history_complete and ts.pair_created_block == 5000 and DEPLOYER in ts.sold


def test_rebuild_over_budget_keeps_newest_contiguous_coverage():
    chain = history_chain(token_from=100)  # long token history: 100 … 6000
    chain.max_span = 500
    hist = _rebuild(rpc_of(chain), cfg=dataclasses.replace(HCFG, max_log_calls=4, concurrency=1))
    bf = hist.backfill
    assert hist.complete is False and bf.stopped == "budget" and bf.target_start == 100
    assert bf.covered_from > 100 and bf.blocks_covered == 6000 - bf.covered_from + 1
    assert any("stopped: budget" in n and "getLogs calls" in n for n in hist.notes)
    ts = TokenState(WATCH, True, balances={DEPLOYER: 5})
    merge_history(ts, hist)
    assert not ts.history_complete and ts.balances == {DEPLOYER: 5}  # partial token history is not merged


def test_tier1_depth_is_seconds_found_by_timestamp_search():
    chain = history_chain(token_from=100)  # fake chain: 2 s blocks, block n at T0 + 2·(n − 100)
    head_ts = T0 + 2 * (6000 - 100)
    hist = run(rebuild(
        rpc_of(chain), WATCH, token_is_token0=True, factory=FACTORY, quote=WETH, router=ROUTER, head=6000,
        head_ts=head_ts, cfg=dataclasses.replace(HCFG, tier1_s=2000), max_depth=2, block_time_s=0.2,
        known_lockers=frozenset(), seen=SeenSet(1000),
    ))  # fmt: skip
    # 2000 s back is block 5000 on this chain, although block_time_s (0.2) would have guessed 10000 blocks back
    assert hist.backfill.target_start == 5000 and hist.complete

def test_bootstrap_with_history_persists_meta(tmp_path):
    from dev_radar.listener.bootstrap import bootstrap
    from test_preflight_smoke import SmokeEvm

    chain = history_chain()
    evm = SmokeEvm()
    evm.reserves[6000] = (500_000 * E18, 50 * E18)
    evm.our_balance[6000] = 0
    evm.holder_balances = {(PAIR, DEPLOYER): 400 * E18, (PAIR, LOCKER): 600 * E18}  # exact LP re-read
    rpc = FakeRpc().install(chain, evm)
    rpc.handlers["eth_getBlockByNumber"] = lambda p: {"number": hex(6000), "timestamp": hex(T0), "hash": "0x1"}
    cfg = load_config()
    cfg = dataclasses.replace(cfg, locks=dataclasses.replace(cfg.locks, providers=()))
    result = run(bootstrap(rpc, cfg, [WATCH]))
    (meta,) = [o for o in result.observations if isinstance(o, TokenMeta)]
    assert (meta.monitoring_start_block, meta.pair_created_block, meta.token_created_block) == (6000, 5000, 4900)
    assert meta.history_complete and dict(meta.lp_holders)[LOCKER] == 600 * E18
    ts = result.state.tokens[TOKEN]
    assert ts.monitoring_started_at_block == 6000 and ts.pair_created_block == 5000
    with Store(tmp_path / "s.sqlite", retention_days=90, clock=lambda: T0) as st:
        assert st.write(meta).token_meta == 1 and st.write(meta).token_meta == 0
        (row,) = st.token_meta(TOKEN)
        assert (row["monitoring_start_block"], row["pair_created_block"], row["history_complete"]) == (6000, 5000, 1)
        (rec,) = st.iter_records(["token_meta"])
        assert from_record(rec) == meta


# ----------------------------------------------------------- lock adapters

UNCX = "0x" + "c4" * 20
PINK = "0x" + "dd" * 20


def _uncx_rpc(locks: list[list[int]]):
    def eth_call(p):
        call = p[0]
        data = call["data"]
        if data.startswith(abi.SEL_UNCX_NUM_LOCKS):
            return word_hex(len(locks))
        if data.startswith(abi.SEL_UNCX_TOKEN_LOCKS):
            return word_hex(*locks[abi.words(data[10:])[1]])
        raise AssertionError(data[:10])

    rpc = FakeRpc()
    rpc.handlers["eth_call"] = eth_call
    return rpc


def test_uncx_legacy_adapter_decodes_both_layouts_and_skips_withdrawn():
    owner = int(DEPLOYER, 16)
    six = [[T0, 500 * E18, 600 * E18, T0 + 86400, 1, owner], [T0, 0, 100 * E18, T0 + 10, 2, owner]]
    locks = run(UncxV2LegacyLocker(UNCX).locks_for(_uncx_rpc(six), PAIR, "latest")).locks
    assert [(lk.lock_id, lk.amount, lk.unlock_time, lk.owner) for lk in locks] == [(1, 500 * E18, T0 + 86400, DEPLOYER)]
    five = [[T0, 500 * E18, T0 + 86400, 3, owner]]
    assert run(UncxV2LegacyLocker(UNCX).locks_for(_uncx_rpc(five), PAIR, "latest")).locks[0].lock_id == 3


def test_uncx_legacy_adapter_rejects_garbage():
    with pytest.raises(DecodeError):
        run(UncxV2LegacyLocker(UNCX).locks_for(_uncx_rpc([[T0, 1, 1, 5, 1, 2**200]]), PAIR, "latest"))  # bad owner
    read = run(UncxV2LegacyLocker(UNCX).locks_for(_uncx_rpc([[T0, 1, 1, 99, 1, 1]]), PAIR, "latest"))
    good, bad = read.resolved(T0)
    assert good == [] and "fits neither" in bad[0]["problem"]  # skipped, not guessed


def _uncx_current_rpc(records: dict[int, list[int]], lp=PAIR):
    """Current UNCX interface: TOKEN_LOCKS(lp, i) -> id, LOCKS(id) -> 8-word record."""
    ids = sorted(records)

    def eth_call(p):
        data = p[0]["data"]
        if data.startswith(abi.SEL_UNCX_NUM_LOCKS):
            return word_hex(len(ids))
        if data.startswith(abi.SEL_UNCX_TOKEN_LOCK_ID):
            return word_hex(ids[abi.words(data[10:])[1]])
        if data.startswith(abi.SEL_UNCX_LOCK):
            return word_hex(*records[abi.words(data[10:])[0]])
        if data.startswith(abi.SEL_UNCX_NUM_LOCKED_TOKENS):
            return word_hex(1)
        if data.startswith(abi.SEL_UNCX_LOCKED_TOKEN_AT):
            return word_hex(int(lp, 16))
        raise AssertionError(data[:10])

    rpc = FakeRpc()
    rpc.handlers["eth_call"] = eth_call
    return rpc


def test_uncx_current_adapter_matches_live_base_layout():
    owner, lp = int(DEPLOYER, 16), int(PAIR, 16)
    # (lpToken, lockDate, amount, initialAmount, unlockDate, lockID, owner, countryCode), as read on Base
    recs = {1539: [lp, T0, 500 * E18, 500 * E18, T0 + 86400, 1539, owner, 0],
            3: [lp, T0, 0, 98 * E18, T0 + 10, 3, owner, 0]}  # fmt: skip
    rpc = _uncx_current_rpc(recs)
    read = run(UncxV2Locker(UNCX).locks_for(rpc, PAIR, "latest"))
    assert [(lk.lock_id, lk.amount, lk.unlock_time, lk.owner) for lk in read.locks] == [(1539, 500 * E18, T0 + 86400, DEPLOYER)]
    run(UncxV2Locker(UNCX).verify(rpc, PAIR))  # decodes a real record end to end
    bad = _uncx_current_rpc({7: [int(RANDO, 16), T0, 1, 1, T0 + 5, 7, owner, 0]})
    with pytest.raises(DecodeError):
        run(UncxV2Locker(UNCX).locks_for(bad, PAIR, "latest"))  # record for another LP token


def _pink_return(locks: list[tuple]) -> str:
    """ABI-encode Lock[] (dynamic tuples with a trailing string)."""
    heads, bodies = [], []
    offset = 32 * len(locks)
    for lk in locks:
        lock_id, token, owner, amount, lock_date, tge, unlocked = lk
        desc = b"lp"
        body = [lock_id, int(token, 16), int(owner, 16), amount, lock_date, tge, 0, 0, 0, unlocked, 11 * 32,
                len(desc), int.from_bytes(desc.ljust(32, b"\0"), "big")]  # fmt: skip
        heads.append(offset)
        bodies.append(body)
        offset += 32 * len(body)
    words = [32, len(locks), *heads, *[w for b in bodies for w in b]]
    return word_hex(*words)


def test_pinklock_adapter_decodes_dynamic_array():
    def eth_call(p):
        data = p[0]["data"]
        if data.startswith(abi.SEL_PINK_LOCK_COUNT):
            return word_hex(2)
        if data.startswith(abi.SEL_PINK_LOCKS_FOR_TOKEN):
            assert abi.words(data[10:])[1:] == [0, 1]
            return _pink_return([(5, PAIR, DEPLOYER, 300 * E18, T0, T0 + 7200, 100 * E18),
                                 (6, PAIR, RANDO, 50 * E18, T0, T0 + 999, 50 * E18)])  # fmt: skip
        raise AssertionError

    rpc = FakeRpc()
    rpc.handlers["eth_call"] = eth_call
    read = run(PinkLockV2(PINK).locks_for(rpc, PAIR, "latest"))
    assert [(lk.lock_id, lk.owner, lk.amount, lk.unlock_time) for lk in read.locks] == [(5, DEPLOYER, 200 * E18, T0 + 7200)]


def test_resolve_unlock_time_two_candidates():
    now = 1797638157  # 2026-12-20
    t, unit = resolve_unlock_time(1829315160876, now)  # seen live on PinkLock V2 (Base)
    assert unit == "ms" and t == 1829315160
    assert time.strftime("%Y-%m-%d", time.gmtime(t)) == "2027-12-20"
    assert resolve_unlock_time(now + 86400, now) == (now + 86400, "s")
    assert resolve_unlock_time(now - 3 * 365 * 86400, now) is None  # too old in either unit
    assert resolve_unlock_time(12, now) is None
    assert resolve_unlock_time((now + 11 * 365 * 86400) * 1000, now) is None  # > now + 10 y


def test_pinklock_millisecond_tge_resolves_and_garbage_stays_unresolved():
    def eth_call(p):
        data = p[0]["data"]
        if data.startswith(abi.SEL_PINK_LOCK_COUNT):
            return word_hex(3)
        return _pink_return([(1055058, PAIR, DEPLOYER, 86 * E18, T0, (T0 + 600) * 1000, 0),
                             (9, PAIR, DEPLOYER, 10 * E18, T0, T0 + 600, 0),
                             (10, PAIR, DEPLOYER, 10 * E18, T0, 99, 0)])  # fmt: skip

    rpc = FakeRpc()
    rpc.handlers["eth_call"] = eth_call
    read = run(PinkLockV2(PINK).locks_for(rpc, PAIR, "latest"))
    good, bad = read.resolved(T0)
    assert [(lk.lock_id, lk.unlock_time) for lk in good] == [(1055058, T0 + 600), (9, T0 + 600)]
    assert [b["lock_id"] for b in bad] == [10] and bad[0]["raw_unlock_time"] == 99


# ----------------------------------------------------------- lock monitor

UNKNOWN = "0x" + "bc" * 20
DEAD = "0x000000000000000000000000000000000000dead"


def test_lock_monitor_snapshot_and_holder_unknown_once():
    rpc = _uncx_current_rpc({1: [int(PAIR, 16), T0, 550 * E18, 550 * E18, T0 + 86400, 1, int(DEPLOYER, 16), 0]})
    rpc.handlers["eth_getCode"] = lambda p: "0x6080" if p[0] == UNKNOWN else "0x"
    cfg = LocksConfig(refresh_s=200, min_holder_share=0.01, burn_addresses=(ZERO, DEAD), providers=())
    mon = LockMonitor(rpc, {UNCX: UncxV2Locker(UNCX)}, cfg)
    target = LockTarget(TOKEN, PAIR, 1_000 * E18, ((UNCX, 550 * E18), (DEAD, 300 * E18), (UNKNOWN, 100 * E18),
                                                    (DEPLOYER, 45 * E18), (RANDO, 5 * E18)))  # fmt: skip
    out = run(mon.snapshot(target, BlockHeader(500, "0x", "0x", T0)))
    snap = out[0]
    assert isinstance(snap, LockSnapshot) and snap.queried_lockers == (UNCX,)
    assert [(lk.lock_id, lk.discovered_block) for lk in snap.locks] == [(1, 500)]
    notices = [o for o in out if isinstance(o, Notice)]
    assert [(n.code, n.details["holder"]) for n in notices] == [("HOLDER_UNKNOWN", UNKNOWN)]
    again = run(mon.snapshot(target, BlockHeader(600, "0x", "0x", T0)))
    assert not [o for o in again if isinstance(o, Notice)]  # reported once
    assert not [c for c in rpc.calls if c[0] == "eth_getCode" and c[1][0] in (DEAD, RANDO)]  # burn / tiny skipped


def test_lock_monitor_decode_failure_is_a_notice_not_a_guess():
    rpc = _uncx_current_rpc({1: [int(RANDO, 16), T0, 550 * E18, 550 * E18, T0 + 9, 1, int(DEPLOYER, 16), 0]})
    cfg = LocksConfig(refresh_s=200, min_holder_share=0.01, burn_addresses=(), providers=())
    mon = LockMonitor(rpc, {UNCX: UncxV2Locker(UNCX)}, cfg)
    out = run(mon.snapshot(LockTarget(TOKEN, PAIR, 1_000 * E18, ((UNCX, 550 * E18),)), BlockHeader(1, "0x", "0x", T0)))
    assert out[0].locks == () and out[0].queried_lockers == ()
    assert out[1].code == "LOCKER_DECODE_FAILED"


def test_lock_monitor_unresolved_time_is_a_notice_and_other_locks_count():
    recs = {1: [int(PAIR, 16), T0, 300 * E18, 300 * E18, 7, 1, int(DEPLOYER, 16), 0],
            2: [int(PAIR, 16), T0, 250 * E18, 250 * E18, T0 + 3600, 2, int(DEPLOYER, 16), 0]}  # fmt: skip
    cfg = LocksConfig(refresh_s=200, min_holder_share=0.01, burn_addresses=(), providers=())
    mon = LockMonitor(_uncx_current_rpc(recs), {UNCX: UncxV2Locker(UNCX)}, cfg)
    out = run(mon.snapshot(LockTarget(TOKEN, PAIR, 1_000 * E18, ((UNCX, 550 * E18),)), BlockHeader(1, "0x", "0x", T0)))
    assert [lk.lock_id for lk in out[0].locks] == [2] and out[0].queried_lockers == (UNCX,)
    assert [(n.code, n.details["lock_id"]) for n in out[1:]] == [("LOCK_TIME_UNRESOLVED", 1)]


def test_lock_monitor_refresh_interval():
    rpc = _uncx_current_rpc({})
    cfg = LocksConfig(refresh_s=200, min_holder_share=0.01, burn_addresses=(), providers=())
    mon = LockMonitor(rpc, {UNCX: UncxV2Locker(UNCX)}, cfg)

    class I:
        lock_targets = (LockTarget(TOKEN, PAIR, 1_000 * E18, ((UNCX, 550 * E18),)),)

    assert run(mon.on_block(BlockHeader(1000, "0x", "0x", T0), I))  # first call snapshots
    assert run(mon.on_block(BlockHeader(9000, "0x", "0x", T0 + 100), I)) == []  # many blocks, but only 100 s
    assert run(mon.on_block(BlockHeader(9001, "0x", "0x", T0 + 200), I))  # refresh_s = 200 s of chain time


# ------------------------------------------------------- canary allowance


def test_canary_disables_on_short_allowance_and_recovers(caplog):
    evm = FakeEvm()
    for n in (100, 101):
        evm.reserves[n] = (500_000 * E18, 50 * E18)
        evm.our_balance[n] = 1_000 * E18
    evm.allowance[100] = 10 * E18
    probe = CanaryProbe(FakeRpc().install(evm=evm), router=ROUTER, quote_token=WETH, our_wallet=OURS, simulate_sell=True)
    t = CanaryTarget(TOKEN, PAIR, True)
    with caplog.at_level(logging.WARNING, logger="dev_radar"):
        r = run(probe.read(t, BlockHeader(100, "0x", "0x", T0)))
        assert r.disabled_reason == "allowance_short" and r.quote_out is None and r.sell_reverted is None
        assert "CANARY DISABLED" in caplog.text and TOKEN in probe.allowance_short
        assert abi.SEL_SWAP_FOT not in {sel for _, sel, _ in evm.calls}  # no simulation while short
        r2 = run(probe.read(t, BlockHeader(101, "0x", "0x", T0 + 2)))
    assert r2.disabled_reason is None and r2.sell_reverted is False
    assert "re-enabled" in caplog.text and not probe.allowance_short


def test_quote_only_canary_never_checks_allowance():
    evm = FakeEvm()
    evm.reserves[100] = (500_000 * E18, 50 * E18)
    evm.our_balance[100] = 1_000 * E18
    evm.allowance[100] = 0
    probe = CanaryProbe(FakeRpc().install(evm=evm), router=ROUTER, quote_token=WETH, our_wallet=OURS, simulate_sell=False)
    r = run(probe.read(CanaryTarget(TOKEN, PAIR, True), BlockHeader(100, "0x", "0x", T0)))
    assert r.disabled_reason is None and r.quote_out is not None
    assert abi.SEL_ALLOWANCE not in {sel for _, sel, _ in evm.calls}


# ------------------------------------------------------------------ .env


def test_env_file_expansion_and_precedence(tmp_path):
    f = tmp_path / ".env"
    f.write_text(
        "# comment\n"
        "export ALCHEMY_API_KEY='abc123'\n"
        "DEV_RADAR_WS_URL=wss://base-mainnet.g.alchemy.com/v2/${ALCHEMY_API_KEY}\n"
        "ALT=$ALCHEMY_API_KEY/x  # trailing comment\n"
        "KEEP=from-file\n"
    )
    env = {"KEEP": "from-env"}
    load_env(f, environ=env)
    assert env["DEV_RADAR_WS_URL"] == "wss://base-mainnet.g.alchemy.com/v2/abc123"
    assert env["ALT"] == "abc123/x" and env["KEEP"] == "from-env"


def test_env_file_leaves_url_unset_when_key_missing(tmp_path):
    f = tmp_path / ".env"
    f.write_text("ALCHEMY_API_KEY=\nDEV_RADAR_WS_URL=wss://base-mainnet.g.alchemy.com/v2/${ALCHEMY_API_KEY}\n")
    env: dict = {}
    load_env(f, environ=env)
    assert "DEV_RADAR_WS_URL" not in env and "ALCHEMY_API_KEY" not in env
    assert load_env(tmp_path / "missing.env", environ=env) == {}


def test_records_round_trip_new_kinds():
    from dev_radar.types import LockInfo, to_record

    lk = LockInfo(LOCKER, "uncx_v2", 1, DEPLOYER, 5, T0, 10)
    for obj in (
        LockSnapshot(TOKEN, 10, T0, (lk,), (LOCKER,)),
        Notice(TOKEN, 10, T0, "HOLDER_UNKNOWN", {"holder": RANDO}),
        TokenMeta(TOKEN, 10, T0, 10, 5, 4, True, 1000, ((DEPLOYER, 400), (LOCKER, 600))),
    ):
        assert from_record(to_record(obj)) == obj


def test_adaptive_getlogs_prefers_hard_limit_over_range_hint():
    """Alchemy free tier sends both; the stated limit must stick (no re-probing)."""
    calls = []

    def get_logs(p):
        lo, hi = int(p[0]["fromBlock"], 16), int(p[0]["toBlock"], 16)
        calls.append(hi - lo + 1)
        if hi - lo + 1 > 10:
            return RpcError(-32600, "Under the Free tier plan, you can make eth_getLogs requests with up to a 10 block "
                                    f"range. Based on your parameters, this block range should work: [{hex(lo)}, "
                                    f"{hex(lo + 9)}]. Upgrade to PAYG")  # fmt: skip
        return []

    rpc = FakeRpc()
    rpc.handlers["eth_getLogs"] = get_logs
    run(get_logs_adaptive(rpc, {"address": TOKEN}, 0, 99, budget=CallBudget(20)))
    assert calls == [100] + [10] * 10
