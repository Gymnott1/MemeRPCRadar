"""Executor (position protection): calldata, rails, kill switch, dedupe, signing."""

from __future__ import annotations

import asyncio
import dataclasses

import pytest

from dev_radar.config import ConfigError, ExecutorConfig, load_config
from dev_radar.executor.executor import GAS_ORACLE, SEL_GET_L1_FEE, Executor, build_executor, sell_calldata
from dev_radar.executor.signer import address_of, recover, rlp, sign_eip1559, sign_legacy_eip155
from dev_radar.listener import abi
from dev_radar.listener.abi import keccak256
from dev_radar.listener.rpc import RpcError
from dev_radar.scoring import RiskState, Transition
from dev_radar.scoring.scorer import Contribution
from dev_radar.store import Store
from dev_radar.types import BlockHeader

ROUTER = "0x4752ba5dbc23f44d87826276bf6fd6b1c372ad24"
WETH = "0x4200000000000000000000000000000000000006"
TOKEN = "0x" + "ab" * 20
TOKEN2 = "0x" + "cd" * 20
PAIR = "0x" + "ef" * 20
KEY = int("46" * 32, 16)
WALLET = address_of(KEY)  # 0x9d8a62f656a8d1615c1294fd71e9cfb3e4855a4f
GWEI = 10**9
BALANCE = 1_000_000 * 10**18
QUOTE = 2 * 10**17  # 0.2 WETH for the whole bag
CFG = ExecutorConfig(enabled=True)
OUTBOUND = {"eth_call", "eth_estimateGas", "eth_getTransactionCount", "eth_maxPriorityFeePerGas",
            "eth_sendRawTransaction", "eth_getBlockByNumber"}  # fmt: skip


class FakeChainRpc:
    """Token + router as seen from the position wallet."""

    def __init__(self, *, balance=BALANCE, allowance=2**256 - 1, sim_revert=False, estimate=200_000,
                 tip=GWEI // 100, nonce=7, send_error=None, quote_error=False, head=10**9, l1_fee=10**11):  # fmt: skip
        self.balance, self.allowance, self.sim_revert = balance, allowance, sim_revert
        self.estimate, self.tip, self.nonce, self.send_error, self.quote_error = (
            estimate, tip, nonce, send_error, quote_error)  # fmt: skip
        self.head = head
        self.l1_fee = l1_fee  # OP-stack L1 data fee (GasPriceOracle.getL1Fee); None = oracle errors
        self.quote_scale = 1.0  # pool drained: quotes shrink by this factor
        self.receipts: dict[str, dict] = {}  # tx hash → receipt (trigger txs)
        self.mine: list = []  # per sent tx, in order: ("mined", polls) | ("reverted", polls) | ("never", 0)
        self._sent: dict[str, tuple] = {}
        self._polls: dict[str, int] = {}
        self.calls: list[tuple[str, list]] = []

    async def call(self, method, params=None):
        params = params or []
        self.calls.append((method, params))
        if method == "eth_call":
            tx = params[0]
            sel = tx["data"][:10]
            if sel == abi.SEL_BALANCE_OF:
                return f"0x{self.balance:064x}"
            if sel == abi.SEL_ALLOWANCE:
                return f"0x{self.allowance:064x}"
            if sel == abi.SEL_GET_AMOUNTS_OUT:
                if self.quote_error:
                    raise RpcError(-32000, "header not found")
                amt = abi.words(tx["data"][10:])[0]
                return "0x" + abi.encode_call("", ["uint256"] * 4, [32, 2, amt, int(QUOTE * amt // BALANCE
                                                                                    * self.quote_scale)])
            if sel == abi.SEL_SWAP_FOT:
                assert tx.get("from") == WALLET
                if self.sim_revert:
                    raise RpcError(3, "execution reverted: UniswapV2: K")
                return "0x"
            if sel == SEL_GET_L1_FEE:
                assert tx["to"] == GAS_ORACLE
                if self.l1_fee is None:
                    raise RpcError(-32000, "execution reverted")
                return f"0x{self.l1_fee:064x}"
            raise AssertionError(sel)
        if method == "eth_estimateGas":
            return hex(self.estimate)
        if method == "eth_maxPriorityFeePerGas":
            return hex(self.tip)
        if method == "eth_getTransactionCount":
            assert params == [WALLET, "pending"]
            return hex(self.nonce)
        if method == "eth_getBlockByNumber":
            return {"baseFeePerGas": hex(GWEI // 200)}
        if method == "eth_blockNumber":
            return hex(self.head)
        if method == "eth_getTransactionReceipt":
            h = params[0]
            if h in self._sent:
                mode, after = self._sent[h]
                self._polls[h] = self._polls.get(h, 0) + 1
                if mode == "never" or self._polls[h] < after:
                    return None
                out = QUOTE * 9 // 10  # 10 % below the quote at decision
                me = "0x" + "0" * 24 + WALLET[2:]
                logs = [{"address": WETH, "topics": [abi.TOPIC_TRANSFER, "0x" + "0" * 24 + "11" * 20, me],
                         "data": hex(out)}] if mode == "mined" else []  # fmt: skip
                return {"status": "0x1" if mode == "mined" else "0x0", "blockNumber": hex(500), "gasUsed": hex(150_000),
                        "effectiveGasPrice": hex(GWEI // 50), "logs": logs}  # fmt: skip
            return self.receipts.get(h)
        if method == "eth_sendRawTransaction":
            if self.send_error:
                raise self.send_error
            h = "0x" + keccak256(bytes.fromhex(params[0][2:])).hex()
            self._sent[h] = self.mine.pop(0) if self.mine else ("mined", 1)
            self.nonce += 1  # the "pending" count includes the tx in flight, like a real node
            return h
        raise AssertionError(method)

    def outbound(self):
        return [m for m, _ in self.calls if m in OUTBOUND]


def tr(token=TOKEN, block=100, ts=1_700_000_000, reason="evidence:E6", trigger=None) -> Transition:
    snap = (Contribution("E6", "0x" + "11" * 32, block, ts, 1.0, 0.95, 1.0, 1.0, 0.95, "LP burned"),)
    return Transition(token, block, ts, RiskState.TRACKING, RiskState.EXIT_NOW, 0.95, reason, trigger, snap)


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


async def _nosleep(s):
    await asyncio.sleep(0)


def make(rpc, *, cfg=CFG, store=None, live=False, key=None, clock=None, lines=None, sleep=_nosleep):
    return Executor(rpc, cfg, router=ROUTER, quote_token=WETH, chain_id=8453, wallet=WALLET, store=store,
                    live=live, private_key=key, clock=clock or Clock(), pair_of=lambda t: PAIR,
                    emit=(lines.append if lines is not None else lambda s: None), sleep=sleep)  # fmt: skip


async def fire(ex, *trs):
    out = [ex.submit(t) for t in trs]
    await ex.drain()
    return out


def decode_sell(data: str):
    assert data[:10] == abi.SEL_SWAP_FOT
    w = abi.words(data[10:])
    amount, min_out, off, to, deadline = w[:5]
    n = w[off // 32]
    path = ["0x" + f"{x:064x}"[-40:] for x in w[off // 32 + 1: off // 32 + 1 + n]]
    return amount, min_out, path, "0x" + f"{to:064x}"[-40:], deadline


# ----------------------------------------------------------------- calldata


def test_dry_run_builds_exact_sell_and_sends_nothing(tmp_path):
    rpc, lines = FakeChainRpc(), []
    store = Store(str(tmp_path / "x.sqlite"), retention_days=30)
    ex = make(rpc, store=store, lines=lines)
    ex.observe(BlockHeader(99, "0x", "0x", 1_699_999_999, base_fee=GWEI // 100))
    assert asyncio.run(fire(ex, tr())) == ["accepted"]
    (rec,) = ex.records
    assert rec["status"] == "dry_run" and rec["live"] is False
    tx = rec["tx"]
    amount, min_out, path, to, deadline = decode_sell(tx["data"])
    assert amount == BALANCE
    assert min_out == QUOTE * 8500 // 10_000  # 15 % slippage off the fresh quote
    assert path == [TOKEN, WETH]
    assert to == WALLET
    assert deadline == 1_700_000_000 + 120
    assert tx["data"] == sell_calldata(BALANCE, min_out, [TOKEN, WETH], WALLET, deadline)
    assert int(tx["gas"], 16) == int(200_000 * 1.3)
    assert int(tx["maxPriorityFeePerGas"], 16) == GWEI // 100
    assert int(tx["maxFeePerGas"], 16) == (GWEI // 100) * 2 + GWEI // 100  # base × 2 + tip
    assert int(tx["nonce"], 16) == 7 and tx["to"] == ROUTER and tx["value"] == "0x0"
    assert "eth_sendRawTransaction" not in [m for m, _ in rpc.calls]
    assert any("DRY-RUN would send" in s for s in lines)
    # stored with the evidence snapshot
    (row,) = store.executions(TOKEN)
    assert row["status"] == "dry_run" and row["tx"]["data"] == tx["data"]
    assert row["transition"]["snapshot"][0]["detector"] == "E6"
    assert row["transition"]["to_state"] == "EXIT_NOW"


def test_simulation_revert_and_allowance_short_are_not_sent():
    for rpc, status in ((FakeChainRpc(sim_revert=True), "sim_reverted"),
                        (FakeChainRpc(allowance=BALANCE - 1), "allowance_short"),
                        (FakeChainRpc(balance=0), "no_position")):  # fmt: skip
        ex = make(rpc)
        asyncio.run(fire(ex, tr()))
        assert [r["status"] for r in ex.records] == [status]
        assert "eth_sendRawTransaction" not in [m for m, _ in rpc.calls]
        assert "eth_getTransactionCount" not in [m for m, _ in rpc.calls]


def test_fee_cap_and_fallbacks():
    rpc = FakeChainRpc()
    ex = make(rpc, cfg=dataclasses.replace(CFG, max_fee_cap_gwei=0.001))
    ex.observe(BlockHeader(99, "0x", "0x", 1, base_fee=GWEI))  # 1 gwei base → 2.01 gwei wanted
    asyncio.run(fire(ex, tr()))
    tx = ex.records[0]["tx"]
    assert int(tx["maxFeePerGas"], 16) == GWEI // 1000
    assert int(tx["maxPriorityFeePerGas"], 16) <= int(tx["maxFeePerGas"], 16)
    # no heads seen yet → latest block's base fee; estimate failure → fallback gas
    rpc2 = FakeChainRpc()

    async def boom(params):
        raise RpcError(-32000, "gas required exceeds allowance")

    orig = rpc2.call

    async def call(method, params=None):
        if method == "eth_estimateGas":
            rpc2.calls.append((method, params))
            raise RpcError(-32000, "nope")
        return await orig(method, params)

    rpc2.call = call
    ex2 = make(rpc2)
    asyncio.run(fire(ex2, tr()))
    tx2 = ex2.records[0]["tx"]
    assert int(tx2["gas"], 16) == CFG.fallback_gas
    assert int(tx2["maxFeePerGas"], 16) == (GWEI // 200) * 2 + GWEI // 100


def test_never_sells_the_quote_token():
    rpc = FakeChainRpc()
    ex = make(rpc)
    assert asyncio.run(fire(ex, tr(token=WETH))) == ["refused_quote"]
    assert rpc.outbound() == []
    assert ex.records[0]["status"] == "refused_quote"


# ----------------------------------------------------------------- rails


def test_rate_limit_one_sell_per_token_per_cooldown(tmp_path):
    rpc, clock, lines = FakeChainRpc(), Clock(1000.0), []
    store = Store(str(tmp_path / "x.sqlite"), retention_days=30)
    ex = make(rpc, store=store, clock=clock, lines=lines)
    assert asyncio.run(fire(ex, tr(block=100))) == ["accepted"]
    n = len(rpc.calls)
    clock.t += 599  # a NEW EXIT_NOW (different transition) for the same token inside 10 min
    assert asyncio.run(fire(ex, tr(block=200, ts=1_700_000_100))) == ["cooldown"]
    assert len(rpc.calls) == n  # suppressed before any outbound call
    assert any("suppressed" in s for s in lines)
    assert asyncio.run(fire(ex, tr(token=TOKEN2, block=201))) == ["accepted"]  # other tokens unaffected
    clock.t += 2  # 601 s after the first fire
    assert asyncio.run(fire(ex, tr(block=300, ts=1_700_000_200))) == ["accepted"]
    assert [r["status"] for r in ex.records] == ["dry_run", "suppressed_cooldown", "dry_run", "dry_run"]
    # the cooldown survives a restart (rebuilt from the store)
    clock.t += 10
    ex2 = make(FakeChainRpc(), store=Store(str(tmp_path / "x.sqlite"), retention_days=30), clock=clock)
    assert asyncio.run(fire(ex2, tr(block=400, ts=1_700_000_300))) == ["cooldown"]


def test_failure_before_sending_releases_the_cooldown():
    rpc, clock = FakeChainRpc(quote_error=True), Clock()
    ex = make(rpc, clock=clock)
    asyncio.run(fire(ex, tr(block=100)))
    assert ex.records[0]["status"] == "error"
    rpc.quote_error = False
    clock.t += 5
    assert asyncio.run(fire(ex, tr(block=101))) == ["accepted"]
    assert ex.records[-1]["status"] == "dry_run"


def test_duplicate_fire_is_dropped():
    """The same transition delivered twice (e.g. a replayed queue item) fires once, even when both arrive
    before the first sell task has run (the claim is synchronous)."""
    rpc = FakeChainRpc()
    ex = make(rpc, cfg=dataclasses.replace(CFG, cooldown_s=0))  # cooldown off: only the dedupe can stop it
    t = tr()
    assert asyncio.run(fire(ex, t, t)) == ["accepted", "duplicate"]
    assert [r["status"] for r in ex.records] == ["dry_run"]
    assert ex.stats["duplicates"] == 1
    assert sum(m == "eth_getTransactionCount" for m, _ in rpc.calls) == 1
    # a distinct transition for the same token is not a duplicate
    assert asyncio.run(fire(ex, tr(block=101))) == ["accepted"]


def test_only_exit_now_transitions_are_submitted():
    ex = make(FakeChainRpc())
    armed = dataclasses.replace(tr(), to_state=RiskState.ARMED)

    async def go():
        ex.on_transitions([armed, tr()])
        await ex.drain()

    asyncio.run(go())
    assert ex.stats["submitted"] == 1


# ----------------------------------------------------------------- kill switch


def test_kill_switch_off_means_no_executor_and_zero_outbound():
    cfg = load_config()
    assert cfg.executor.enabled is False  # shipped default: OFF
    assert build_executor(FakeChainRpc(), cfg) is None
    with pytest.raises(ConfigError):
        build_executor(FakeChainRpc(), cfg, live=True)
    with pytest.raises(ConfigError):
        Executor(FakeChainRpc(), ExecutorConfig(), router=ROUTER, quote_token=WETH, chain_id=8453, wallet=WALLET)


EXECUTOR_RPC = {"eth_estimateGas", "eth_getTransactionCount", "eth_sendRawTransaction", "eth_maxPriorityFeePerGas"}


def _smoke(cfg, inject):
    from test_preflight_smoke import WATCH, _smoke_world

    from dev_radar.smoke import SmokeReport, format_summary, run_smoke

    rpc, lines, report = _smoke_world(), [], SmokeReport()
    evm_call = rpc.handlers["eth_call"]
    rpc.handlers["eth_call"] = lambda p: evm_call([p[0], hex(104) if p[1] == "latest" else p[1]])
    rpc.handlers["eth_estimateGas"] = lambda p: hex(180_000)
    rpc.handlers["eth_getTransactionCount"] = lambda p: "0x3"
    rpc.handlers["eth_maxPriorityFeePerGas"] = lambda p: hex(GWEI // 1000)
    rpc.handlers["eth_blockNumber"] = lambda p: hex(10**6)
    with Store(":memory:", retention_days=90, clock=lambda: 1_700_000_000) as st:
        asyncio.run(asyncio.wait_for(run_smoke(rpc, cfg, WATCH, st, report, blocks=4, emit=lines.append,
                                               inject=inject), 20))  # fmt: skip
        rows = st.executions()
    return rpc, report, rows, lines, format_summary(report)


def test_smoke_injection_with_kill_switch_off_sends_nothing():
    from test_preflight_smoke import CFG as SMOKE_CFG

    assert SMOKE_CFG.executor.enabled is False
    rpc, report, rows, lines, _ = _smoke(SMOKE_CFG, [("MEME", 0.0, False)])
    assert report.executor is None and rows == [] and report.injected
    assert not {m for m, _ in rpc.calls} & EXECUTOR_RPC
    assert not any("EXECUTOR" in ln for ln in lines)


def test_smoke_injection_fires_once_then_dedupes_then_cools_down():
    from test_preflight_smoke import CFG as SMOKE_CFG

    cfg = dataclasses.replace(SMOKE_CFG, executor=dataclasses.replace(SMOKE_CFG.executor, enabled=True))
    rpc, report, rows, lines, summary = _smoke(cfg, [("MEME", 0.0, True), ("meme", 0.0, False), ("NOPE", 0.0, False)])
    by = {r["status"]: r for r in rows}  # the suppression is recorded synchronously, before the sell completes
    assert sorted(by) == ["dry_run", "suppressed_cooldown"] and len(rows) == 2
    assert report.executor["duplicates"] == 1 and report.executor["fired"] == 1
    assert by["dry_run"]["transition"]["reason"] == "synthetic:injected#1" and by["dry_run"]["nominal"] is False
    assert by["suppressed_cooldown"]["transition"]["reason"] == "synthetic:injected#2"
    assert by["dry_run"]["tx"]["data"][:10] == abi.SEL_SWAP_FOT
    assert "eth_sendRawTransaction" not in {m for m, _ in rpc.calls}
    assert any("not a watched token" in ln for ln in lines)
    assert any(ln.startswith("executor (dry-run): 3 EXIT_NOW submitted, 1 fired, 1 duplicate") for ln in summary)


# ----------------------------------------------------------------- live mode + signing


def _rlp_decode(b: bytes):
    def item(i):
        p = b[i]
        if p < 0x80:
            return b[i:i + 1], i + 1
        if p < 0xB8:
            n = p - 0x80
            return b[i + 1:i + 1 + n], i + 1 + n
        if p < 0xC0:
            ln = p - 0xB7
            n = int.from_bytes(b[i + 1:i + 1 + ln], "big")
            return b[i + 1 + ln:i + 1 + ln + n], i + 1 + ln + n
        if p < 0xF8:
            n, s = p - 0xC0, i + 1
        else:
            ln = p - 0xF7
            n, s = int.from_bytes(b[i + 1:i + 1 + ln], "big"), i + 1 + ln
        out, j = [], s
        while j < s + n:
            x, j = item(j)
            out.append(x)
        return out, s + n

    return item(0)[0]


def test_live_signs_and_sends_a_type2_tx_from_the_position_wallet():
    rpc, lines = FakeChainRpc(), []
    ex = make(rpc, live=True, key=KEY, lines=lines)
    ex.observe(BlockHeader(99, "0x", "0x", 1, base_fee=GWEI // 100))
    asyncio.run(fire(ex, tr()))
    rec, mined = ex.records
    assert rec["status"] == "sent" and mined["status"] == "mined" and mined["tx_hash"] == rec["tx_hash"]
    (raw,) = [p[0] for m, p in rpc.calls if m == "eth_sendRawTransaction"]
    assert rec["tx_hash"] == "0x" + keccak256(bytes.fromhex(raw[2:])).hex()
    body = bytes.fromhex(raw[2:])
    assert body[0] == 2
    f = _rlp_decode(body[1:])
    assert int.from_bytes(f[0], "big") == 8453 and int.from_bytes(f[1], "big") == 7
    assert "0x" + f[5].hex() == ROUTER and "0x" + f[7].hex() == rec["tx"]["data"]
    y, r, s = (int.from_bytes(x, "big") for x in f[9:12])
    assert s <= 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141 // 2  # low-s
    from dev_radar.executor.signer import pubkey_to_address

    h = keccak256(b"\x02" + rlp(f[:9]))
    assert pubkey_to_address(recover(h, r, s, y)) == WALLET
    assert any("SENT" in s for s in lines)
    assert not any(f"{KEY:x}" in s for s in lines)


def test_live_refuses_a_key_that_is_not_the_position_wallet_and_a_missing_key():
    with pytest.raises(ConfigError, match="does not belong"):
        make(FakeChainRpc(), live=True, key=KEY + 1)
    with pytest.raises(ConfigError, match="DEV_RADAR_EXECUTOR_KEY"):
        make(FakeChainRpc(), live=True, key=None)


def test_send_failure_keeps_the_cooldown():
    rpc, clock = FakeChainRpc(send_error=RpcError(-32000, "nonce too low")), Clock()
    ex = make(rpc, live=True, key=KEY, clock=clock)
    asyncio.run(fire(ex, tr(block=100)))
    assert ex.records[0]["status"] == "send_failed" and ex.records[0]["tx_hash"]
    clock.t += 5
    assert asyncio.run(fire(ex, tr(block=101))) == ["cooldown"]


def test_signer_eip155_reference_vector():
    """EIP-155's worked example (chain 1, nonce 9, key 0x4646…46)."""
    tx = {"nonce": 9, "gasPrice": 20 * GWEI, "gas": 21000, "to": "0x3535353535353535353535353535353535353535",
          "value": 10**18, "data": "0x", "chainId": 1}  # fmt: skip
    assert sign_legacy_eip155(tx, KEY) == (
        "0xf86c098504a817c800825208943535353535353535353535353535353535353535880de0b6b3a76400008025a028ef61340bd939"
        "bc2195fe537567866003e1a15d3c71ff63e1590620aa636276a067cbe9d8997f761aecb703304b3800ccf555c9f3dc64214b297fb1"
        "966a3b6d83"
    )
    assert WALLET == "0x9d8a62f656a8d1615c1294fd71e9cfb3e4855a4f"


def test_signer_eip1559_roundtrip():
    tx = {"chainId": 8453, "nonce": 0, "maxPriorityFeePerGas": 1, "maxFeePerGas": 2, "gas": 21000,
          "to": WETH, "value": 0, "data": "0x"}  # fmt: skip
    raw, h = sign_eip1559(tx, KEY)
    f = _rlp_decode(bytes.fromhex(raw[4:]))
    y, r, s = (int.from_bytes(x, "big") for x in f[9:12])
    from dev_radar.executor.signer import pubkey_to_address

    assert pubkey_to_address(recover(keccak256(b"\x02" + rlp(f[:9])), r, s, y)) == WALLET
    assert sign_eip1559(tx, KEY) == (raw, h)  # RFC 6979: deterministic


def test_execute_key_handling(monkeypatch):
    from dev_radar.cli import _executor_key

    cfg = load_config()
    on = dataclasses.replace(cfg, executor=dataclasses.replace(cfg.executor, enabled=True, wallet=WALLET))
    monkeypatch.setenv("DEV_RADAR_EXECUTOR_KEY", "0x" + "46" * 32)
    assert _executor_key(on, execute=False) is None  # dry-run never reads the key
    assert "DEV_RADAR_EXECUTOR_KEY" in __import__("os").environ
    with pytest.raises(ConfigError, match="enabled = false"):
        _executor_key(cfg, execute=True)
    assert _executor_key(on, execute=True) == KEY
    assert "DEV_RADAR_EXECUTOR_KEY" not in __import__("os").environ  # removed once read
    with pytest.raises(ConfigError, match="needs DEV_RADAR_EXECUTOR_KEY"):
        _executor_key(on, execute=True)
    monkeypatch.setenv("DEV_RADAR_EXECUTOR_KEY", "0x" + "47" * 32)
    with pytest.raises(ConfigError, match="does not belong") as e:
        _executor_key(on, execute=True)
    assert "47" * 8 not in str(e.value)
    monkeypatch.setenv("DEV_RADAR_EXECUTOR_KEY", "not-hex")
    with pytest.raises(ConfigError, match="not a hex"):
        _executor_key(on, execute=True)


# ----------------------------------------------------------------- reorg guard

from dev_radar.types import Evidence  # noqa: E402

TRIG = "0x" + "77" * 32


def trig(detector="E6", block=200, h=TRIG):
    return Evidence(detector, TOKEN, 1.0, block, 1_700_000_000, h, "trigger")


def receipt(block=200, addr=PAIR):
    return {"status": "0x1", "blockNumber": hex(block), "logs": [{"address": addr, "topics": []}]}


class Watch(FakeChainRpc):
    """Records the executor's head at each call (proves the receipt is read only once deep enough)."""

    ex = None

    async def call(self, method, params=None):
        if self.ex is not None:
            self.calls.append(("@head", [self.ex._head]))
        return await super().call(method, params)


async def fire_with_heads(ex, t, heads, dt=0.05):
    out = ex.submit(t)

    async def feed():
        for n in heads:
            await asyncio.sleep(dt)
            ex.observe(BlockHeader(n, "0x", "0x", 1_700_000_000 + n, base_fee=GWEI // 100))

    await asyncio.gather(feed(), ex.drain())
    await ex.drain()
    return out


def _head_at(rpc, method):
    out, head = [], None
    for m, p in rpc.calls:
        if m == "@head":
            head = p[0]
        elif m == method:
            out.append(head)
    return out


def test_fresh_evidence_waits_until_it_is_deep_enough_then_confirms():
    rpc = Watch(head=200)
    rpc.receipts[TRIG] = receipt()
    ex = make(rpc)
    rpc.ex = ex
    assert asyncio.run(fire_with_heads(ex, tr(block=200, trigger=trig()), range(201, 209))) == "accepted"
    (rec,) = ex.records
    g = rec["reorg"]
    assert rec["status"] == "dry_run" and g["guard"] == "confirmed"
    assert g["evidence_block"] == 200 and g["confirmed_at_head"] == 205 and g["waited_blocks"] == 5
    assert g["waited_s"] >= 0.2  # five 0.05 s heads
    assert _head_at(rpc, "eth_getTransactionReceipt") == [205]  # canonical check only at depth
    assert min(_head_at(rpc, "eth_getTransactionCount")) >= 205  # the sell is built after it


def test_vanished_trigger_is_dismissed_with_its_snapshot_and_frees_the_rail(tmp_path):
    rpc, lines = FakeChainRpc(), []
    store = Store(str(tmp_path / "x.sqlite"), retention_days=30)
    ex = make(rpc, store=store, lines=lines)
    assert asyncio.run(fire(ex, tr(trigger=trig()))) == ["accepted"]
    (rec,) = ex.records
    assert rec["status"] == "dismissed_reorg" and "not found" in rec["reason"]
    assert sum(m == "eth_getTransactionReceipt" for m, _ in rpc.calls) == 3  # a lagging node gets 3 chances
    assert not {m for m, _ in rpc.calls} & {"eth_getTransactionCount", "eth_estimateGas", "eth_sendRawTransaction"}
    assert not any(p and p[0].get("data", "")[:10] == abi.SEL_BALANCE_OF for m, p in rpc.calls if m == "eth_call")
    (row,) = store.executions(TOKEN)
    assert row["status"] == "dismissed_reorg" and row["transition"]["snapshot"][0]["detector"] == "E6"
    assert row["reorg"]["tx_hash"] == TRIG and any("DISMISSED" in s for s in lines)
    assert ex.stats["dismissed_reorg"] == 1
    rpc.receipts[TRIG] = receipt()
    assert asyncio.run(fire(ex, tr(block=101, trigger=trig()))) == ["accepted"]  # no cooldown was consumed
    assert ex.records[-1]["status"] == "dry_run"


def test_canonical_trigger_without_a_token_or_pair_log_is_dismissed():
    rpc = FakeChainRpc()
    rpc.receipts[TRIG] = receipt(addr="0x" + "99" * 20)  # same hash, different content: reorged and replaced
    ex = make(rpc)
    asyncio.run(fire(ex, tr(trigger=trig("E4"))))
    assert [r["status"] for r in ex.records] == ["dismissed_reorg"]
    assert "no longer holds a log" in ex.records[0]["reason"]


def test_e9_is_exempt_and_e8_needs_the_receipt_only():
    rpc = FakeChainRpc(head=0)  # far behind: anything but E9 would wait
    ex = make(rpc)
    asyncio.run(fire(ex, tr(trigger=Evidence("E9", TOKEN, 1.0, 10**9, 1, None, "exit value dropped"))))
    assert ex.records[0]["status"] == "dry_run" and ex.records[0]["reorg"]["guard"] == "exempt (state read)"
    assert not {m for m, _ in rpc.calls} & {"eth_blockNumber", "eth_getTransactionReceipt"}
    rpc2 = FakeChainRpc()
    rpc2.receipts[TRIG] = {"status": "0x1", "blockNumber": hex(200), "logs": []}  # a native transfer: no logs
    ex2 = make(rpc2)
    asyncio.run(fire(ex2, tr(trigger=trig("E8"))))
    assert ex2.records[0]["status"] == "dry_run" and ex2.records[0]["reorg"]["guard"] == "confirmed"


def test_reincluded_trigger_must_be_deep_at_its_new_block_too():
    rpc = Watch(head=205)
    rpc.receipts[TRIG] = receipt(block=203)  # reorged out of 200, mined again in 203
    ex = make(rpc)
    rpc.ex = ex
    asyncio.run(fire_with_heads(ex, tr(block=200, trigger=trig()), range(206, 212)))
    g = ex.records[0]["reorg"]
    assert g["reincluded_at"] == 203 and g["confirmed_at_head"] == 208
    assert min(_head_at(rpc, "eth_getTransactionCount")) >= 208


def test_unconfirmable_depth_is_an_error_and_sends_nothing():
    rpc = FakeChainRpc(head=100)  # the chain never advances
    ex = make(rpc, cfg=dataclasses.replace(CFG, reorg_max_wait_s=0.3))
    asyncio.run(fire(ex, tr(block=100, trigger=trig(block=100))))
    assert ex.records[0]["status"] == "error" and "reorg guard" in ex.records[0]["reason"]
    assert not {m for m, _ in rpc.calls} & {"eth_getTransactionCount", "eth_sendRawTransaction"}
    assert ex._last_fire == {}


# ----------------------------------------------------------------- sent-sell lifecycle


def _live(rpc, cfg=CFG, lines=None):
    ex = make(rpc, live=True, key=KEY, cfg=cfg, lines=lines)
    ex.observe(BlockHeader(99, "0x", "0x", 1_700_000_000, base_fee=GWEI // 100))
    return ex


def _sent_txs(rpc):
    return [p[0] for m, p in rpc.calls if m == "eth_sendRawTransaction"]


def test_sent_sell_is_polled_until_mined_and_stores_gas_and_realized_slippage():
    rpc = FakeChainRpc()
    rpc.mine = [("mined", 3)]
    ex = _live(rpc)
    asyncio.run(fire(ex, tr()))
    sent, mined = ex.records
    assert (sent["status"], mined["status"]) == ("sent", "mined")
    assert mined["polls"] == 3 and mined["mined_block"] == 500
    assert mined["gas_paid_wei"] == 150_000 * (GWEI // 50) and mined["amount_out"] == str(QUOTE * 9 // 10)
    assert mined["quote_at_decision"] == str(QUOTE) and mined["realized_slippage_bps"] == 1000.0
    assert ex.stats["mined"] == 1 and len(_sent_txs(rpc)) == 1


def test_reverted_sell_alerts_and_rebroadcasts_once_with_fresh_nonce_quote_and_deadline():
    rpc, lines = FakeChainRpc(), []
    rpc.mine = [("reverted", 1), ("mined", 1)]
    ex = _live(rpc, lines=lines)
    asyncio.run(fire(ex, tr()))
    assert [r["status"] for r in ex.records] == ["sent", "reverted", "sent", "mined"]
    t1, t2 = (r["tx"] for r in ex.records[::2])
    assert int(t1["nonce"], 16) == 7 and int(t2["nonce"], 16) == 8  # the reverted tx used its nonce
    assert decode_sell(t2["data"])[4] >= decode_sell(t1["data"])[4]  # new deadline
    assert sum(1 for m, p in rpc.calls if m == "eth_call" and p[0]["data"][:10] == abi.SEL_GET_AMOUNTS_OUT) == 2
    assert any("SELL REVERTED" in s for s in lines) and any("REBROADCASTING" in s for s in lines)
    assert ex.records[2]["attempt"] == 2 and ex.stats["rebroadcasts"] == 1


def test_expired_sell_is_replaced_at_the_same_nonce_with_bumped_fees():
    rpc, lines = FakeChainRpc(), []
    rpc.mine = [("never", 0), ("mined", 1)]
    ex = _live(rpc, lines=lines)
    ex.observe(BlockHeader(100, "0x", "0x", 1_700_000_000 + 1_000, base_fee=GWEI // 100))  # chain past the deadline
    asyncio.run(fire(ex, tr()))
    assert [r["status"] for r in ex.records] == ["sent", "expired", "sent", "mined"]
    assert ex.records[1]["polls"] == 1  # decided on chain time, not by the wall-clock backstop
    t1, t2 = (r["tx"] for r in ex.records[::2])
    assert t1["nonce"] == t2["nonce"] == "0x7"  # a replacement (pending count is 8 now): never both land
    for k in ("maxPriorityFeePerGas", "maxFeePerGas"):
        assert int(t2[k], 16) >= int(int(t1[k], 16) * 1.125)
    assert any("NOT MINED" in s for s in lines)


def test_second_failure_gives_up_loudly_and_rebroadcast_can_be_turned_off():
    rpc, lines = FakeChainRpc(), []
    rpc.mine = [("reverted", 1), ("reverted", 1)]
    ex = _live(rpc, lines=lines)
    asyncio.run(fire(ex, tr()))
    assert [r["status"] for r in ex.records] == ["sent", "reverted", "sent", "reverted"] and len(_sent_txs(rpc)) == 2
    assert any("GIVING UP" in s for s in lines)
    rpc2, lines2 = FakeChainRpc(), []
    rpc2.mine = [("reverted", 1)]
    ex2 = _live(rpc2, cfg=dataclasses.replace(CFG, rebroadcast=False), lines=lines2)
    asyncio.run(fire(ex2, tr()))
    assert [r["status"] for r in ex2.records] == ["sent", "reverted"] and len(_sent_txs(rpc2)) == 1
    assert any("rebroadcast is off" in s for s in lines2)


def test_executor_rpc_url_knob():
    from dev_radar.executor.executor import executor_rpc
    from dev_radar.listener.httprpc import HttpRpc

    cfg = load_config()
    live = object()
    assert executor_rpc(cfg, live) is live  # default: the live RPC
    on = dataclasses.replace(cfg, executor=dataclasses.replace(cfg.executor, rpc_url="https://protect.example/rpc"))
    assert isinstance(executor_rpc(on, live), HttpRpc)
    bad = dataclasses.replace(cfg, executor=dataclasses.replace(cfg.executor, rpc_url="wss://x"))
    with pytest.raises(ConfigError):
        executor_rpc(bad, live)
