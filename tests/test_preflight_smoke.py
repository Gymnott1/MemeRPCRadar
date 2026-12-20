"""Preflight checks and the smoke run, against a fake chain."""

from __future__ import annotations

import dataclasses

import pytest

from dev_radar.config import WatchedToken, load_config
from dev_radar.listener import abi
from dev_radar.listener.preflight import FATAL, OK, WARN, has_fatal, preflight
from dev_radar.listener.rpc import RpcError
from dev_radar.smoke import SmokeReport, format_summary, run_smoke
from dev_radar.store import Store
from helpers import (
    DEPLOYER, E18, OURS, PAIR, RANDO, ROUTER, T0, TOKEN, FakeChain, FakeEvm, FakeRpc, head, run, word_hex,
)  # fmt: skip

FACTORY = "0x" + "fa" * 20
_LOADED = load_config()
BASE_CFG = dataclasses.replace(_LOADED, locks=dataclasses.replace(_LOADED.locks, providers=()),  # lockers: separate
                               discovery=dataclasses.replace(_LOADED.discovery, enabled=False))  # test_discovery.py
CFG = dataclasses.replace(BASE_CFG, canary=dataclasses.replace(BASE_CFG.canary, our_wallet=OURS),
                          chain=dataclasses.replace(BASE_CFG.chain, listener="blocks"))  # per-block smoke; events: test_events.py
WATCH = [WatchedToken("MEME", TOKEN, PAIR, DEPLOYER)]


class SmokeEvm(FakeEvm):
    """FakeEvm plus router/factory/allowance/bootstrap answers."""

    def __init__(self) -> None:
        super().__init__()
        self.router_code = "0x6080"
        self.factory: str | None = FACTORY
        self.weth = CFG.chain.quote_token
        self.pair_for: dict[str, str] = {TOKEN: PAIR}
        self.allowance = 2**256 - 1
        self.latest_balance = 1_000 * E18

    def eth_call(self, params):
        call, tag = params
        to, data = call["to"], call["data"]
        sel = data[:10]
        if sel == abi.SEL_FACTORY and to == ROUTER:
            return word_hex(int(self.factory, 16)) if self.factory else RpcError(3, "execution reverted")
        if sel == abi.SEL_WETH and to == ROUTER:
            return word_hex(int(self.weth, 16))
        if sel == abi.SEL_GET_PAIR and to == FACTORY:
            token = abi.word_to_address(abi.words(data[10:])[0])
            return word_hex(int(self.pair_for.get(token, "0x0"), 16))
        if sel == abi.SEL_ALLOWANCE:
            return word_hex(self.allowance)
        if sel == abi.SEL_BALANCE_OF and tag == "latest":
            return word_hex(self.latest_balance)
        if sel == abi.SEL_TOKEN0:
            return word_hex(int(TOKEN, 16))
        if sel == abi.SEL_TOKEN1:
            return word_hex(int(CFG.chain.quote_token, 16))
        if sel == abi.SEL_TOTAL_SUPPLY:
            return word_hex(1_000_000 * E18 if to == TOKEN else 1_000 * E18)
        return super().eth_call(params)


def rpc_for(evm: SmokeEvm, chain: FakeChain | None = None) -> FakeRpc:
    rpc = FakeRpc().install(chain, evm)
    rpc.handlers["eth_getCode"] = lambda p: evm.router_code if p[0] == ROUTER else "0x"
    return rpc


def levels(checks):
    return [c.level for c in checks]


# --------------------------------------------------------------- preflight


def test_preflight_all_good():
    checks = run(preflight(rpc_for(SmokeEvm()), CFG, WATCH, check_allowance=True))
    assert levels(checks) == [OK, OK, OK, OK] and not has_fatal(checks)


def test_preflight_router_is_not_a_contract():
    evm = SmokeEvm()
    evm.router_code = "0x"
    (c,) = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    assert c.level == FATAL and "no contract at router" in c.message


def test_preflight_router_without_factory():
    evm = SmokeEvm()
    evm.factory = None
    (c,) = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    assert c.level == FATAL and "factory()" in c.message


def test_preflight_weth_mismatch_stops_early():
    evm = SmokeEvm()
    evm.weth = RANDO
    checks = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    assert levels(checks) == [OK, FATAL] and "WETH()" in checks[1].message


def test_preflight_pair_mismatch():
    evm = SmokeEvm()
    evm.pair_for = {TOKEN: RANDO}
    checks = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=False))
    assert checks[-1].level == FATAL and "different pool" in checks[-1].message


def test_preflight_zero_allowance_is_fatal_with_exact_remedy():
    evm = SmokeEvm()
    evm.allowance = 0
    checks = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    msg = checks[-1].message
    assert checks[-1].level == FATAL and "ZERO allowance" in msg
    assert f"cast send {TOKEN} 'approve(address,uint256)' {ROUTER}" in msg
    assert abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 2**256 - 1]) in msg
    assert "--quote-only" in msg


def test_preflight_allowance_below_balance_is_fatal():
    evm = SmokeEvm()
    evm.allowance = 10 * E18
    checks = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    assert checks[-1].level == FATAL and "allowance" in checks[-1].message


def test_preflight_no_position_is_a_warning():
    evm = SmokeEvm()
    evm.latest_balance = 0
    checks = run(preflight(rpc_for(evm), CFG, WATCH, check_allowance=True))
    assert checks[-1].level == WARN and not has_fatal(checks)


def test_preflight_requires_wallet_for_allowance_check():
    checks = run(preflight(rpc_for(SmokeEvm()), BASE_CFG, WATCH, check_allowance=True))
    assert checks[-1].level == FATAL and "our_wallet" in checks[-1].message
    assert not has_fatal(run(preflight(rpc_for(SmokeEvm()), BASE_CFG, WATCH, check_allowance=False)))


# -------------------------------------------------------------- smoke run


def _smoke_world():
    chain, evm = FakeChain(), SmokeEvm()
    chain.synthetic_headers = True  # history's timestamp search reads arbitrary headers
    for n in range(100, 105):
        chain.add_block(n)
        evm.reserves[n] = (500_000 * E18, 50 * E18)
        evm.our_balance[n] = 1_000 * E18
    evm.reserves[103] = (500_000 * E18, 35 * E18)  # exit value −30 % at block 103
    evm.reserves[104] = (500_000 * E18, 35 * E18)
    rpc = rpc_for(evm, chain)
    get_block = rpc.handlers["eth_getBlockByNumber"]
    rpc.handlers["eth_getBlockByNumber"] = lambda p: chain.blocks[100] if p[0] == "latest" else get_block(p)
    rpc.subscriptions["newHeads"] = [[head(104)]]
    return rpc


def test_smoke_run_end_to_end():
    rpc = _smoke_world()
    lines: list[str] = []
    report = SmokeReport()
    with Store(":memory:", retention_days=90, clock=lambda: T0) as st:
        run(run_smoke(rpc, CFG, WATCH, st, report, blocks=4, emit=lines.append))
        counts = st.counts()

    assert report.snapshot_block == 100 and report.blocks == [101, 102, 103, 104]
    assert len(report.readings[TOKEN]) == 4
    assert all(r.sell_reverted is False for r in report.readings[TOKEN])
    assert [(e.detector, e.block_number) for e in report.evidence] == [("E9", 103)]
    assert [t.to_state.value for t in report.transitions] == ["ARMED"]
    assert report.final[TOKEN][0] == "ARMED"
    assert counts["canary_readings"] == 4 and counts["score_transitions"] == 1
    assert counts["token_meta"] == 1
    # start-up (token_meta, locks) + 1 bare header (header_store_interval_s = 10 s; these are 2 s apart)
    # + canary + evidence
    assert counts["events"] == 2 + 1 + 4 + 1
    assert any("ARMED" in ln for ln in lines)

    summary = format_summary(report)
    assert len(summary) <= 30
    text = "\n".join(summary)
    assert "blocks seen: 4 (#101–#104)" in text
    assert "canary readings: 4" in text
    assert "evidence fired: 1" in text
    assert "exit value -30" in text or "exit value −30" in text or "-30.0" in text


def test_summary_is_capped_at_30_lines():
    from dev_radar.types import Evidence

    r = SmokeReport(symbols={TOKEN: "MEME"}, blocks=[1, 2])
    r.evidence = [Evidence("E9", TOKEN, 0.5, i, T0, None, "drop") for i in range(50)]
    r.checks = []
    assert len(format_summary(r)) <= 30


@pytest.mark.parametrize("n", [1, 3])
def test_smoke_uses_requested_number_of_blocks(n):
    rpc = _smoke_world()
    report = SmokeReport()
    with Store(":memory:", retention_days=90, clock=lambda: T0) as st:
        run(run_smoke(rpc, CFG, WATCH, st, report, blocks=n, emit=lambda s: None))
    assert len(report.blocks) == n


# ---------------------------------------------------------------- lockers


def test_preflight_reports_locker_interface():
    from dev_radar.config import LockProviderConfig

    uncx, pink = "0x" + "c4" * 20, "0x" + "dd" * 20
    cfg = dataclasses.replace(CFG, locks=dataclasses.replace(CFG.locks, providers=(
        LockProviderConfig("uncx_v2", uncx), LockProviderConfig("pinklock_v2", pink))))  # fmt: skip
    evm = SmokeEvm()
    rpc = rpc_for(evm)
    rpc.handlers["eth_getCode"] = lambda p: "0x6080" if p[0] in (ROUTER, uncx) else "0x"
    base = evm.eth_call

    def eth_call(params):
        if params[0]["to"] == uncx and params[0]["data"][:10] in (abi.SEL_UNCX_NUM_LOCKS, abi.SEL_UNCX_NUM_LOCKED_TOKENS):
            return word_hex(0)
        return base(params)

    rpc.handlers["eth_call"] = eth_call
    checks = run(preflight(rpc, cfg, WATCH, check_allowance=False))
    lockers = [c for c in checks if "locker" in c.message]
    assert [c.level for c in lockers] == [OK, WARN]  # PinkLock address has no code in this fake
    assert not has_fatal(checks)
