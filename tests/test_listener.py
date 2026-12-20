"""Listener tests against a fake RPC: decoding, block stream, mempool, canary, transport."""

from __future__ import annotations

import asyncio
import json

import pytest

from dev_radar.listener import abi
from dev_radar.listener.blocks import BlockListener
from dev_radar.listener.canary import CanaryProbe
from dev_radar.listener.decode import decode_approve_call, decode_log, decode_permit_call
from dev_radar.listener.mempool import MempoolListener
from dev_radar.listener.rpc import RpcError, WebSocketRpc
from dev_radar.types import (
    ApprovalLog, BlockHeader, CanaryReading, CanaryTarget, Interest, SwapLog, SyncLog, TransferLog, Tx,
)  # fmt: skip
from helpers import (
    DEPLOYER, E18, FRESH, FRESH2, OURS, PAIR, RANDO, ROUTER, T0, TOKEN, WETH, FakeChain, FakeEvm,
    FakeRpc, block_hash, drain_until, head, make_engine, raw_approval, raw_log, raw_swap, raw_sync,
    raw_transfer, raw_tx, run, topic_addr, word_hex,
)  # fmt: skip

# ---------------------------------------------------------------- abi


def test_keccak_known_vectors():
    assert abi.keccak256(b"").hex() == "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470"
    assert abi.TOPIC_TRANSFER == "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    assert abi.SEL_APPROVE == "0x095ea7b3"
    assert abi.SEL_GET_AMOUNTS_OUT == "0xd06ca61f"


def test_encode_get_amounts_out_layout():
    data = abi.encode_call(abi.SEL_GET_AMOUNTS_OUT, ["uint256", "address[]"], [5, [TOKEN, WETH]])
    w = abi.words(data[10:])
    assert w == [5, 64, 2, int(TOKEN, 16), int(WETH, 16)]
    assert abi.decode_uint_array(word_hex(32, 2, 5, 7)) == [5, 7]


# ------------------------------------------------------------- decode


def test_decode_logs():
    h = "0x" + "ab" * 32
    assert decode_log(raw_transfer(TOKEN, DEPLOYER, PAIR, 7, h, 3)) == TransferLog(TOKEN, 3, DEPLOYER, PAIR, 7)
    assert decode_log(raw_approval(PAIR, DEPLOYER, ROUTER, 9, h, 1)) == ApprovalLog(PAIR, 1, DEPLOYER, ROUTER, 9)
    assert decode_log(raw_swap(PAIR, ROUTER, DEPLOYER, 1, 0, 0, 2, h, 4)) == SwapLog(PAIR, 4, ROUTER, DEPLOYER, 1, 0, 0, 2)
    assert decode_log(raw_sync(PAIR, 10, 20, h, 5)) == SyncLog(PAIR, 5, 10, 20)


def test_decode_ignores_nft_transfer_removed_and_unknown():
    h = "0x" + "ab" * 32
    nft = raw_log(TOKEN, [abi.TOPIC_TRANSFER, topic_addr(DEPLOYER), topic_addr(PAIR), word_hex(1)], "0x", h, 0)
    assert decode_log(nft) is None
    removed = raw_transfer(TOKEN, DEPLOYER, PAIR, 7, h, 0) | {"removed": True}
    assert decode_log(removed) is None
    assert decode_log(raw_log(TOKEN, ["0x" + "00" * 32], "0x", h, 0)) is None
    malformed = raw_log(TOKEN, [abi.TOPIC_TRANSFER, topic_addr(DEPLOYER), topic_addr(PAIR)], "0x12", h, 0)
    assert decode_log(malformed) is None


def test_decode_calldata():
    data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 123])
    assert decode_approve_call(data) == (ROUTER, 123)
    assert decode_approve_call("0xa9059cbb" + "00" * 64) is None
    body = b"".join(v.to_bytes(32, "big") for v in (int(DEPLOYER, 16), int(ROUTER, 16), 55, 1, 27, 0, 0))
    assert decode_permit_call(abi.SEL_PERMIT + body.hex()) == (DEPLOYER, ROUTER, 55)


# ------------------------------------------------------- block listener


def _interest(senders=frozenset({DEPLOYER}), targets=()):
    return lambda: Interest(frozenset({TOKEN, PAIR}), frozenset({TOKEN, PAIR, ROUTER}), senders, targets)


def _sell_block(chain: FakeChain, n: int, seller=DEPLOYER, amount=1_000 * E18, out=E18 // 10):
    h = "0x" + f"{n:02x}" * 32
    chain.add_block(n, [(
        raw_tx(h, seller, ROUTER),
        [
            raw_transfer(TOKEN, seller, PAIR, amount, h, 0),
            raw_transfer(WETH, PAIR, seller, out, h, 1),  # WETH log: filtered out by getLogs address filter
            raw_sync(PAIR, 500_000 * E18 + amount, 50 * E18 - out, h, 2),
            raw_swap(PAIR, ROUTER, seller, amount, 0, 0, out, h, 3),
        ],
    )])  # fmt: skip


async def _run_listener(listener, until, consumer=None):
    q: asyncio.Queue = asyncio.Queue()
    task = asyncio.create_task(listener.run(q))
    try:
        return await drain_until(q, until, consumer)
    finally:
        task.cancel()


def _headers(items):
    return [o.number for o in items if isinstance(o, BlockHeader)]


def test_block_listener_emits_ordered_and_fills_gaps():
    chain = FakeChain()
    _sell_block(chain, 100)
    noise = "0x" + "ee" * 32
    fund = "0x" + "fd" * 32
    chain.add_block(101, [(raw_tx(noise, RANDO, A_OTHER), []), (raw_tx(fund, DEPLOYER, FRESH, value=E18), [])])
    chain.add_block(102)
    rpc = FakeRpc().install(chain)
    rpc.subscriptions["newHeads"] = [[head(100), head(102)]]  # 101 is never announced

    items = run(_run_listener(BlockListener(rpc, _interest()), lambda it: 102 in _headers(it)))

    assert _headers(items) == [100, 101, 102]
    txs = [o for o in items if isinstance(o, Tx)]
    assert [t.hash for t in txs] == ["0x" + "64" * 32, fund]  # noise tx dropped; funding kept (tracked sender)
    sell = txs[0]
    assert [type(lg).__name__ for lg in sell.logs] == ["TransferLog", "SyncLog", "SwapLog"]
    assert sell.timestamp == T0 and sell.block_number == 100


A_OTHER = "0x" + "99" * 20


def test_block_listener_confirmations():
    chain = FakeChain()
    for n in (103, 104):
        chain.add_block(n)
    rpc = FakeRpc().install(chain)
    rpc.subscriptions["newHeads"] = [[head(105), head(106)]]
    items = run(_run_listener(BlockListener(rpc, _interest(), confirmations=2), lambda it: 104 in _headers(it)))
    assert _headers(items) == [103, 104]


def test_block_listener_reconnects_and_backfills():
    chain = FakeChain()
    for n in range(100, 104):
        chain.add_block(n)
    rpc = FakeRpc().install(chain)
    rpc.subscriptions["newHeads"] = [[head(100), ConnectionError("socket dropped")], [head(103)]]
    listener = BlockListener(rpc, _interest(), backoff=(0.0, 0.0))
    items = run(_run_listener(listener, lambda it: 103 in _headers(it)))
    assert _headers(items) == [100, 101, 102, 103]  # gap-filled to the node head right after the drop
    assert listener.stats["ws_errors"] == 1
    assert ("eth_blockNumber", []) in rpc.calls  # gap-fill target came from the node, not the next head


def test_block_listener_waits_for_engine_so_new_links_are_tracked():
    """Block 100 links FRESH (deployer funds it). Block 101's tx from FRESH has no
    watched logs, so it is only kept if block 100 was applied before 101 was filtered."""
    chain = FakeChain()
    chain.add_block(100, [(raw_tx("0x" + "a1" * 32, DEPLOYER, FRESH, value=E18), [])])
    chain.add_block(101, [(raw_tx("0x" + "a2" * 32, FRESH, FRESH2, value=E18 // 2), [])])
    rpc = FakeRpc().install(chain)
    rpc.subscriptions["newHeads"] = [[head(100), head(101)]]
    engine = make_engine()
    listener = BlockListener(rpc, engine.state.interest)

    items = run(_run_listener(listener, lambda it: 101 in _headers(it) and len(it) >= 4, engine.process))

    assert [o.hash for o in items if isinstance(o, Tx)] == ["0x" + "a1" * 32, "0x" + "a2" * 32]
    assert engine.state.tokens[TOKEN].linked[FRESH2] == 2  # deployer → FRESH → FRESH2


def test_block_listener_emits_canary_after_txs():
    chain = FakeChain()
    _sell_block(chain, 100)
    evm = FakeEvm()
    evm.reserves[100] = (500_000 * E18, 50 * E18)
    evm.our_balance[100] = 1_000 * E18
    rpc = FakeRpc().install(chain, evm)
    rpc.subscriptions["newHeads"] = [[head(100)]]
    probe = CanaryProbe(rpc, router=ROUTER, quote_token=WETH, our_wallet=OURS, simulate_sell=True)
    target = CanaryTarget(TOKEN, PAIR, True)
    items = run(_run_listener(
        BlockListener(rpc, _interest(targets=(target,)), canary=probe),
        lambda it: any(isinstance(o, CanaryReading) for o in it),
    ))  # fmt: skip
    assert [type(o).__name__ for o in items] == ["BlockHeader", "Tx", "CanaryReading"]


# -------------------------------------------------------------- canary


def _probe(evm, *, wallet=OURS, simulate=True):
    rpc = FakeRpc().install(evm=evm)
    return CanaryProbe(rpc, router=ROUTER, quote_token=WETH, our_wallet=wallet, simulate_sell=simulate)


def _hdr(n):
    return BlockHeader(n, block_hash(n), block_hash(n - 1), T0 + 2 * (n - 100))


def _evm(block=100, balance=1_000 * E18):
    evm = FakeEvm()
    evm.reserves[block] = (500_000 * E18, 50 * E18)
    evm.our_balance[block] = balance
    return evm


def test_canary_reads_quote_and_simulation():
    from dev_radar.sim.amm import get_amount_out

    evm = _evm()
    r = run(_probe(evm).read(CanaryTarget(TOKEN, PAIR, True), _hdr(100)))
    assert r.amount_in == 1_000 * E18
    assert r.quote_out == get_amount_out(1_000 * E18, 500_000 * E18, 50 * E18)
    assert r.sell_reverted is False
    assert (r.reserve_token, r.reserve_quote) == (500_000 * E18, 50 * E18)
    assert all(tag == 100 for _, _, tag in evm.calls)  # pinned to the block, not "latest"


def test_canary_reserves_mapped_when_token_is_token1():
    evm = _evm()
    r = run(_probe(evm).read(CanaryTarget(TOKEN, PAIR, False), _hdr(100)))
    assert (r.reserve_token, r.reserve_quote) == (50 * E18, 500_000 * E18)


def test_canary_reverts_are_recorded():
    evm = _evm()
    evm.sell_reverts.add(100)
    evm.quote_reverts.add(100)
    r = run(_probe(evm).read(CanaryTarget(TOKEN, PAIR, True), _hdr(100)))
    assert r.sell_reverted is True and r.quote_out is None


def test_canary_transient_error_yields_no_reading():
    evm = _evm()
    evm.transient.add(100)
    assert run(_probe(evm).read(CanaryTarget(TOKEN, PAIR, True), _hdr(100))) is None


def test_canary_without_position_uses_fallback_and_skips_simulation():
    evm = _evm(balance=0)
    r = run(_probe(evm).read(CanaryTarget(TOKEN, PAIR, True, fallback_amount=5 * E18), _hdr(100)))
    assert r.amount_in == 5 * E18 and r.sell_reverted is None
    assert abi.SEL_SWAP_FOT not in {sel for _, sel, _ in evm.calls}


def test_canary_quote_only_mode_without_wallet():
    evm = _evm()
    r = run(_probe(evm, wallet=None).read(CanaryTarget(TOKEN, PAIR, True), _hdr(100)))
    assert r.amount_in == 500_000 * E18 // 1000 and r.sell_reverted is None


# -------------------------------------------------------------- mempool


def _pending(h, sender, to, input="0x"):
    return raw_tx(h, sender, to, input=input)


def test_mempool_full_tx_filters_and_dedupes():
    approve = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [ROUTER, 1])
    rel = _pending("0x" + "01" * 32, DEPLOYER, PAIR, approve)
    irrelevant = _pending("0x" + "02" * 32, RANDO, A_OTHER)
    rpc = FakeRpc()
    rpc.subscriptions["newPendingTransactions"] = [[irrelevant, rel, rel]]
    listener = MempoolListener(rpc, _interest(), clock=lambda: T0 + 1)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(listener.run(q))
        tx = await q.get()
        await asyncio.sleep(0.01)
        task.cancel()
        return tx, q.qsize()

    tx, remaining = run(go())
    assert tx.pending and tx.hash == "0x" + "01" * 32 and tx.timestamp == T0 + 1 and tx.block_number is None
    assert remaining == 0  # duplicate and irrelevant dropped
    assert rpc.calls[0] == ("subscribe", ["newPendingTransactions", True])


def test_mempool_hash_mode_fetches_and_skips_mined():
    pend = _pending("0x" + "03" * 32, RANDO, ROUTER)
    mined = raw_tx("0x" + "04" * 32, RANDO, ROUTER, block=99)
    rpc = FakeRpc()
    rpc.handlers["eth_getTransactionByHash"] = lambda p: {pend["hash"]: pend, mined["hash"]: mined}[p[0]]
    rpc.subscriptions["newPendingTransactions"] = [[mined["hash"], pend["hash"]]]
    listener = MempoolListener(rpc, _interest(), full_tx=False)

    async def go():
        q: asyncio.Queue = asyncio.Queue()
        task = asyncio.create_task(listener.run(q))
        tx = await q.get()
        task.cancel()
        return tx

    assert run(go()).hash == pend["hash"]


# ------------------------------------------------------------ transport


class FakeSocket:
    """Minimal websocket: replies via a responder; tests can push notifications."""

    def __init__(self, responder):
        self.responder = responder
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.sent: list[dict] = []

    async def send(self, payload):
        msg = json.loads(payload)
        self.sent.append(msg)
        for reply in self.responder(msg):
            self.inbox.put_nowait(json.dumps(reply))

    def push(self, obj):
        self.inbox.put_nowait(json.dumps(obj))

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self.inbox.get()
        if item is None:
            raise StopAsyncIteration
        return item

    async def close(self):
        self.inbox.put_nowait(None)


def _note(sub, result):
    return {"jsonrpc": "2.0", "method": "eth_subscription", "params": {"subscription": sub, "result": result}}


def test_websocket_rpc_calls_errors_and_subscriptions():
    def responder(msg):
        rid, method = msg["id"], msg["method"]
        if method == "eth_blockNumber":
            return [{"jsonrpc": "2.0", "id": rid, "result": "0x10"}]
        if method == "eth_call":
            return [{"jsonrpc": "2.0", "id": rid, "error": {"code": 3, "message": "execution reverted"}}]
        if method == "eth_subscribe":
            # a notification that arrives before the subscribe response must not be lost
            return [_note("0xs1", {"number": "0x1"}), {"jsonrpc": "2.0", "id": rid, "result": "0xs1"}]
        if method == "eth_unsubscribe":
            return [{"jsonrpc": "2.0", "id": rid, "result": True}]
        return []

    sock = FakeSocket(responder)

    async def connect(url):
        return sock

    async def go():
        rpc = WebSocketRpc("ws://fake", connect=connect)
        assert await rpc.call("eth_blockNumber") == "0x10"
        with pytest.raises(RpcError) as ei:
            await rpc.call("eth_call", [{}, "latest"])
        assert ei.value.is_revert
        heads = []
        sub = rpc.subscribe("newHeads")
        heads.append(await sub.__anext__())
        sock.push(_note("0xs1", {"number": "0x2"}))
        heads.append(await sub.__anext__())
        await sub.aclose()
        assert heads == [{"number": "0x1"}, {"number": "0x2"}]

        # socket drop → subscription raises ConnectionError
        sub = rpc.subscribe("newHeads")
        await sub.__anext__()
        await sock.close()
        with pytest.raises(ConnectionError):
            await sub.__anext__()
        await rpc.close()

    run(go())


def test_rpc_error_revert_classification():
    assert RpcError(3, "execution reverted").is_revert
    assert RpcError(-32000, "execution reverted: TRANSFER_FAILED").is_revert
    assert not RpcError(-32000, "header not found").is_revert
    assert not RpcError(-32005, "rate limited").is_revert


# ------------------------------------------------------------ bootstrap


def test_bootstrap_snapshots_state_at_one_block():
    from dev_radar.config import load_config
    from dev_radar.config import WatchedToken
    from dev_radar.listener.bootstrap import bootstrap

    import dataclasses

    cfg = load_config()
    cfg = dataclasses.replace(cfg, history=dataclasses.replace(cfg.history, enabled=False))
    token_bal = {DEPLOYER: 100 * E18, PAIR: 500 * E18}
    lp_bal = {DEPLOYER: 9 * E18}
    tags = set()

    def eth_call(params):
        call, tag = params
        tags.add(tag)
        to, sel = call["to"], call["data"][:10]
        if sel == abi.SEL_TOKEN0:
            return word_hex(int(cfg.chain.quote_token, 16))  # token is token1 here
        if sel == abi.SEL_TOKEN1:
            return word_hex(int(TOKEN, 16))
        if sel == abi.SEL_TOTAL_SUPPLY:
            return word_hex(1_000 * E18 if to == TOKEN else 10 * E18)
        if sel == abi.SEL_GET_RESERVES:
            return word_hex(5 * E18, 500 * E18, T0)
        if sel == abi.SEL_BALANCE_OF:
            holder = abi.word_to_address(abi.words(call["data"][10:])[0])
            return word_hex((token_bal if to == TOKEN else lp_bal).get(holder, 0))
        raise AssertionError(sel)

    rpc = FakeRpc()
    rpc.handlers["eth_call"] = eth_call
    rpc.handlers["eth_getBlockByNumber"] = lambda p: {"number": "0x64", "timestamp": hex(T0)}
    watch = WatchedToken("M", TOKEN, PAIR, DEPLOYER)
    result = run(bootstrap(rpc, cfg, [watch]))
    state = result.state
    ts = state.tokens[TOKEN]
    assert state.block_number == 100 and tags == {"0x64"}
    assert ts.token_is_token0 is False
    assert (ts.reserve_token, ts.reserve_quote) == (500 * E18, 5 * E18)
    assert ts.balances == token_bal and ts.lp_balances == lp_bal
    assert ts.total_supply == 1_000 * E18 and ts.lp_total_supply == 10 * E18
    assert ts.linked == {DEPLOYER: 0}
    assert ts.monitoring_started_at_block == 100
    (meta,) = result.observations
    assert meta.monitoring_start_block == 100 and meta.pair_created_block is None
    assert dict(meta.lp_holders) == lp_bal


def test_bootstrap_rejects_pair_without_quote_token():
    from dev_radar.config import ConfigError, WatchedToken, load_config
    from dev_radar.listener.bootstrap import bootstrap

    rpc = FakeRpc()
    rpc.handlers["eth_getBlockByNumber"] = lambda p: {"number": "0x64", "timestamp": hex(T0)}
    rpc.handlers["eth_call"] = lambda p: word_hex(int(RANDO, 16), 0, 0)
    with pytest.raises(ConfigError, match="expected token/"):
        run(bootstrap(rpc, load_config(), [WatchedToken("M", TOKEN, PAIR, DEPLOYER)]))
