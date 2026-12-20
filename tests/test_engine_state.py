"""State bookkeeping, engine semantics, config loading, records, and an end-to-end run."""

from __future__ import annotations

import asyncio
import math
import tomllib

import re

import pytest

from dev_radar.config import DEFAULT_CONFIG_PATH, ConfigError, load_config, load_watchlist, parse_config, parse_watchlist
from dev_radar.detectors import REGISTRY, build_detectors
from dev_radar.engine import Engine
from dev_radar.listener import abi
from dev_radar.listener.blocks import BlockListener
from dev_radar.listener.canary import CanaryProbe
from dev_radar.types import BlockHeader, Evidence, TransferLog, from_record, to_record
from helpers import (
    AMM, DEPLOYER, E18, FRESH, FRESH2, INSIDER, LOCKER, OURS, PAIR, RANDO, ROUTER, T0, TOKEN, WETH,
    FakeChain, FakeEvm, FakeRpc, approval, drain_until, head, make_engine, make_state, raw_approval,
    raw_swap, raw_sync, raw_transfer, raw_tx, reading, run, sell_logs, tx,
)  # fmt: skip

ZERO = "0x" + "0" * 40

# ---------------------------------------------------------------- state


def test_transfers_update_balances_and_supply():
    state = make_state()
    ts = state.tokens[TOKEN]
    state.apply(tx(DEPLOYER, [TransferLog(TOKEN, 0, DEPLOYER, RANDO, 10 * E18)], to=TOKEN))
    assert ts.balances[DEPLOYER] == 99_990 * E18 and ts.balances[RANDO] == 50_010 * E18
    state.apply(tx(RANDO, [TransferLog(TOKEN, 0, RANDO, ZERO, E18)], to=TOKEN))  # burn
    assert ts.total_supply == 999_999 * E18


def test_lp_mint_and_burn_tracked():
    state = make_state()
    ts = state.tokens[TOKEN]
    state.apply(tx(RANDO, [TransferLog(PAIR, 0, ZERO, RANDO, 100 * E18)], to=ROUTER))
    assert ts.lp_total_supply == 1_100 * E18 and ts.lp_share(RANDO) == pytest.approx(110 / 1100)
    state.apply(tx(RANDO, [TransferLog(PAIR, 0, RANDO, PAIR, 110 * E18), TransferLog(PAIR, 1, PAIR, ZERO, 110 * E18)]))
    assert ts.lp_total_supply == 990 * E18 and ts.lp_balances[RANDO] == 0


def test_sync_updates_reserves():
    state = make_state()
    state.apply(tx(RANDO, sell_logs(RANDO, 1_000 * E18, E18)))
    ts = state.tokens[TOKEN]
    assert (ts.reserve_token, ts.reserve_quote) == (501_000 * E18, 49 * E18)


def test_linking_rules():
    state = make_state()
    ts = state.tokens[TOKEN]
    state.apply(tx(DEPLOYER, to=FRESH, value=E18))  # native gas funding → 1 hop
    state.apply(tx(FRESH, [TransferLog(TOKEN, 0, FRESH, FRESH2, E18)], to=TOKEN))  # token hop → 2
    third = "0x" + "f3" * 20
    state.apply(tx(FRESH2, to=third, value=1))  # would be 3 hops > max_depth
    assert ts.linked[FRESH] == 1 and ts.linked[FRESH2] == 2 and third not in ts.linked


def test_infra_and_contract_calls_never_linked():
    state = make_state()
    ts = state.tokens[TOKEN]
    state.apply(tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18)))  # tokens to pair
    state.apply(tx(DEPLOYER, [TransferLog(TOKEN, 0, DEPLOYER, LOCKER, E18)], to=TOKEN))
    state.apply(tx(DEPLOYER, to=RANDO, value=E18, input="0xdeadbeef"))  # contract call with value
    assert PAIR not in ts.linked and LOCKER not in ts.linked and RANDO not in ts.linked


def test_shorter_link_path_wins():
    state = make_state()
    ts = state.tokens[TOKEN]
    state.apply(tx(INSIDER, to=FRESH, value=1))  # INSIDER is 1 hop → FRESH 2
    state.apply(tx(DEPLOYER, to=FRESH, value=1))  # direct → 1
    assert ts.linked[FRESH] == 1


def test_pending_tx_never_mutates_state():
    state = make_state()
    before = dict(state.tokens[TOKEN].balances)
    state.apply(tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18), pending=True))
    assert state.tokens[TOKEN].balances == before and not state.tokens[TOKEN].sold


def test_interest_includes_linked_and_lp_holders():
    state = make_state()
    i = state.interest()
    assert i.log_addresses == {TOKEN, PAIR}
    assert ROUTER in i.call_targets
    assert {DEPLOYER, INSIDER, RANDO} <= i.tracked_senders
    assert i.canary_targets[0].token == TOKEN


# --------------------------------------------------------------- engine


def test_engine_detects_before_applying():
    engine = make_engine()
    evs = engine.process(tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18)))
    assert [e.detector for e in evs] == ["E2"]
    assert DEPLOYER in engine.state.tokens[TOKEN].sold  # applied after detection


def test_engine_dedupes_pending_then_confirmed():
    engine = make_engine()
    h = "0x" + "cc" * 32
    data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 2**256 - 1])
    first = engine.process(tx(DEPLOYER, to=PAIR, input=data, pending=True, hash=h))
    again = engine.process(tx(DEPLOYER, [approval(DEPLOYER, ROUTER, 2**256 - 1)], to=PAIR, hash=h))
    assert [e.detector for e in first] == ["E4"] and again == []


def test_engine_isolates_detector_failures_when_not_strict():
    from dev_radar.detectors import BoundDetector
    from dev_radar.detectors.base import DetectorSpec
    from dev_radar.types import ObsKind

    def boom(ctx, obs, p):
        raise RuntimeError("bug")

    bad = BoundDetector(DetectorSpec("EX", "broken", frozenset({ObsKind.BLOCK}), object, boom), None)
    engine = Engine(make_state(), [bad], amm=AMM)
    assert engine.process(BlockHeader(101, "0x1", "0x0", T0 + 2)) == []
    assert engine.state.block_number == 101  # state still advanced
    with pytest.raises(RuntimeError):
        Engine(make_state(), [bad], amm=AMM, strict=True).process(BlockHeader(102, "0x2", "0x1", T0))


# --------------------------------------------------------------- config


def _raw_default():
    with open(DEFAULT_CONFIG_PATH, "rb") as f:
        return tomllib.load(f)


def test_default_config_loads_and_binds_all_registered_detectors():
    cfg = load_config()
    assert (cfg.thresholds.clear, cfg.thresholds.armed, cfg.thresholds.exit_now) == (0.15, 0.45, 0.75)
    assert [d.id for d in build_detectors(cfg)] == sorted(REGISTRY)
    assert set(REGISTRY) <= set(cfg.evidence)
    assert cfg.evidence["E9"].tau == pytest.approx(900 / math.log(2))


def test_config_rejects_typos_and_bad_thresholds():
    raw = _raw_default()
    raw["detectors"]["E2"]["min_fraction"] = 0.1  # typo'd key
    with pytest.raises(ConfigError, match="unknown keys"):
        build_detectors(parse_config(raw))
    raw = _raw_default()
    raw["scoring"]["armed"] = 0.9
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _raw_default()
    raw["chain"]["extra"] = 1
    with pytest.raises(ConfigError, match="unknown keys"):
        parse_config(raw)


def test_config_disable_detector_and_env_expansion(monkeypatch):
    monkeypatch.setenv("DEV_RADAR_WS_URL", "wss://example.invalid/key")
    raw = _raw_default()
    raw["detectors"]["E4"]["enabled"] = False
    cfg = parse_config(raw)
    assert cfg.chain.ws_url == "wss://example.invalid/key"
    assert "E4" not in [d.id for d in build_detectors(cfg)]


def test_watchlist_parsing():
    wl = parse_watchlist({"token": [{"symbol": "M", "token": TOKEN.upper().replace("0X", "0x"),
                                     "pair": PAIR, "deployer": DEPLOYER, "lockers": [LOCKER]}]})  # fmt: skip
    assert wl.tokens[0].token == TOKEN and wl.tokens[0].lockers == (LOCKER,) and wl.tokens[0].chain == "base"
    with pytest.raises(ConfigError):
        parse_watchlist({"token": [{"symbol": "M", "token": TOKEN, "pair": PAIR}]})


SOL_POOL = "EpqFnqfWKbn2d3knHJAHSCi5do8t2pcYHXTHtjRXWGfw"
SOL_MINT = "9pxxZhzPLxn8ANm5oYd5zeMMBnW6K6uLWqHTTwGCpump"
WSOL = "So11111111111111111111111111111111111111112"


def _evm(**kw):
    return {"chain": "base", "symbol": "M", "token": TOKEN, "pair": PAIR, "deployer": DEPLOYER, **kw}


@pytest.mark.parametrize("field,value,expect", [
    ("token", SOL_MINT, "token looks like a Solana address ('9pxx"),
    ("token", SOL_MINT, "did you mean chain = 'solana' and field 'mint'?"),
    ("pair", SOL_POOL, "pair looks like a Solana address"),
    ("pair", SOL_POOL, "field 'pool'?"),
    ("deployer", WSOL, "deployer looks like a Solana address"),
    ("token", "0x…", "token is not an EVM address (0x + 40 hex)"),
    ("token", TOKEN[:-1], "token is not an EVM address"),
    ("token", TOKEN + "0", "token is not an EVM address"),
])  # fmt: skip
def test_evm_entry_rejects_bad_addresses_naming_the_field(field, value, expect):
    with pytest.raises(ConfigError, match=re.escape(expect)):
        parse_watchlist({"token": [_evm(**{field: value})]})


def test_evm_list_fields_and_mixed_case_checksums():
    with pytest.raises(ConfigError, match=re.escape("linked[1] looks like a Solana address")):
        parse_watchlist({"token": [_evm(linked=[DEPLOYER, SOL_MINT])]})
    checksummed = "0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24"  # EIP-55 mixed case is fine
    assert parse_watchlist({"token": [_evm(token=checksummed)]}).tokens[0].token == checksummed.lower()
    with pytest.raises(ConfigError, match="'mint' is a Solana field"):
        parse_watchlist({"token": [_evm(mint=SOL_MINT)]})


def test_solana_entries_are_parsed_and_skipped_with_a_warning():
    wl = parse_watchlist({"token": [
        _evm(),
        {"chain": "solana", "symbol": "PUMP", "mint": SOL_MINT, "pool": SOL_POOL, "quote_mint": WSOL},
    ]})  # fmt: skip
    assert [t.token for t in wl.tokens] == [TOKEN]  # only EVM entries are monitored
    assert wl.solana[0].mint == SOL_MINT and wl.solana[0].pool == SOL_POOL  # case kept
    assert parse_watchlist({"token": [{"chain": "solana", "mint": "1" * 32}]}).solana  # System Program: valid
    assert wl.warnings == (f"SOLANA_LISTENER_NOT_BUILT: PUMP (mint {SOL_MINT}) is parsed but not monitored",)


@pytest.mark.parametrize("entry,expect", [
    ({"mint": TOKEN}, "mint looks like an EVM address ('0x"),
    ({"mint": TOKEN}, "did you mean chain = 'base' and field 'token'?"),
    ({"mint": SOL_MINT, "pool": PAIR}, "field 'pair'?"),
    ({"mint": SOL_MINT, "pool": "…"}, "pool is not a Solana address"),
    ({"mint": SOL_MINT[:-1] + "0"}, "mint is not a Solana address"),  # '0' is not base58
    ({"mint": "z" * 44}, "mint is not a Solana address"),  # base58 chars but 33 bytes
    ({"mint": SOL_MINT, "token": TOKEN}, "'token' is an EVM field (Solana uses 'mint')"),
    ({"pool": SOL_POOL}, "missing 'mint'"),
])  # fmt: skip
def test_solana_entry_validation(entry, expect):
    with pytest.raises(ConfigError, match=re.escape(expect)):
        parse_watchlist({"token": [{"chain": "solana", **entry}]})


def test_unknown_chain_and_default_chain():
    with pytest.raises(ConfigError, match="unsupported chain 'ethereum'"):
        parse_watchlist({"token": [_evm(chain="ethereum")]})
    entry = _evm()
    del entry["chain"]
    assert parse_watchlist({"token": [entry]}).tokens[0].chain == "base"  # older files stay valid


def test_example_watchlist_loads():
    wl = load_watchlist(DEFAULT_CONFIG_PATH.parent / "watchlist.example.toml")
    assert wl.tokens[0].chain == "base" and wl.solana == ()


def test_config_addresses_name_the_field():
    raw = _raw_default()
    raw["chain"]["router"] = SOL_POOL
    with pytest.raises(ConfigError, match=re.escape("[chain] router looks like a Solana address")):
        parse_config(raw)


# -------------------------------------------------------------- records


def test_records_round_trip():
    t = tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18))
    for obj in (
        t,
        tx(DEPLOYER, to=PAIR, input="0x095ea7b3", pending=True),
        BlockHeader(1, "0xa", "0xb", T0),
        reading(101, E18, None, sell_reverted=True, reserves=(1, 2)),
        Evidence("E2", TOKEN, 0.5, 101, T0, t.hash, "x", {"a": 1}),
    ):
        assert from_record(to_record(obj)) == obj
    import json

    json.dumps(to_record(t))  # JSON-safe


def test_evidence_strength_bounds():
    with pytest.raises(ValueError):
        Evidence("E2", TOKEN, 1.5, 1, T0, None, "x")


# --------------------------------------------------- end to end (fake chain)


def test_end_to_end_exit_preparation_sequence():
    """Deployer approves LP (E4) → test-sells 1 % (E2) → dumps; canary sees exit drop (E9)."""
    chain, evm = FakeChain(), FakeEvm()
    r0 = (500_000 * E18, 50 * E18)
    for n in (100, 101):
        evm.reserves[n] = r0
    evm.reserves[102] = (501_000 * E18, 49_900 * 10**15)  # after test sell
    evm.reserves[103] = (600_000 * E18, 30 * E18)  # after a heavy dump
    for n in range(100, 104):
        evm.our_balance[n] = 2_000 * E18

    h_appr, h_test, h_dump = "0x" + "a0" * 32, "0x" + "b0" * 32, "0x" + "c0" * 32
    chain.add_block(100)
    chain.add_block(101, [(raw_tx(h_appr, DEPLOYER, PAIR), [raw_approval(PAIR, DEPLOYER, ROUTER, 2**256 - 1, h_appr, 0)])])
    chain.add_block(102, [(raw_tx(h_test, DEPLOYER, ROUTER), [
        raw_transfer(TOKEN, DEPLOYER, PAIR, 1_000 * E18, h_test, 0),
        raw_sync(PAIR, 501_000 * E18, 49_900 * 10**15, h_test, 1),
        raw_swap(PAIR, ROUTER, DEPLOYER, 1_000 * E18, 0, 0, 10**17, h_test, 2),
    ])])  # fmt: skip
    chain.add_block(103, [(raw_tx(h_dump, INSIDER, ROUTER), [
        raw_transfer(TOKEN, INSIDER, PAIR, 39_000 * E18, h_dump, 0),  # 97.5 %: out of E2 band
        raw_sync(PAIR, 600_000 * E18, 30 * E18, h_dump, 1),
        raw_swap(PAIR, ROUTER, INSIDER, 39_000 * E18, 0, 0, 19 * E18, h_dump, 2),
    ])])  # fmt: skip

    rpc = FakeRpc().install(chain, evm)
    rpc.subscriptions["newHeads"] = [[head(103)]]
    engine = make_engine()
    probe = CanaryProbe(rpc, router=ROUTER, quote_token=WETH, our_wallet=OURS, simulate_sell=True)
    listener = BlockListener(rpc, engine.state.interest, canary=probe, start_block=100)
    evidence: list = []

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(listener.run(q))
        try:
            await drain_until(
                q,
                lambda it: sum(1 for o in it if getattr(o, "kind", None) and o.kind.value == "canary") == 4,
                lambda o: evidence.extend(engine.process(o)),
            )
        finally:
            task.cancel()

    run(go())
    got = [(e.detector, e.block_number) for e in evidence]
    # The insider's 97.5 % dump is its first-ever sell: E2 at 1.0 (any size), next to E9.
    assert got == [("E4", 101), ("E2", 102), ("E2", 103), ("E9", 103)]
    assert evidence[2].details["seller"] == INSIDER and evidence[2].details["first_sell"]
    e9 = evidence[-1]
    assert e9.details["reason"] == "exit_drop" and e9.details["drop"] > 0.3
    assert engine.state.tokens[TOKEN].reserve_quote == 30 * E18
