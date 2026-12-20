"""Deterministic fixtures: addresses, typed builders, a fake RPC and a fake EVM.

Nothing here touches the network.
"""

from __future__ import annotations

import asyncio
import itertools
from typing import Any, Callable

from dev_radar.config import AmmConfig, WatchedToken
from dev_radar.detectors import REGISTRY, BoundDetector
from dev_radar.detectors import e2_first_sell, e4_lp_approve, e9_canary
from dev_radar.engine import Engine
from dev_radar.listener import abi
from dev_radar.listener.rpc import RpcError
from dev_radar.sim.amm import get_amount_out
from dev_radar.state import ChainState, TokenState
from dev_radar.types import (
    ApprovalLog,
    CanaryReading,
    MintLog,
    SwapLog,
    SyncLog,
    TransferLog,
    Tx,
)

E18 = 10**18


def A(byte: str) -> str:
    return "0x" + byte * 20


TOKEN = A("11")
PAIR = A("22")
WETH = "0x4200000000000000000000000000000000000006"
ROUTER = "0x4752ba5dbc23f44d87826276bf6fd6b1c372ad24"
DEPLOYER = A("d0")
INSIDER = A("d1")
FRESH = A("f1")
FRESH2 = A("f2")
OURS = A("0e")
RANDO = A("aa")
LOCKER = A("1c")
AGG = A("a9")

T0 = 1_700_000_000
AMM = AmmConfig(fee_bps=30)

E2_PARAMS = e2_first_sell.Params(min_frac=0.005, max_frac=0.20, depth_discount=0.8, first_severity=1.0,
                                 min_severity=0.3)  # fmt: skip
E4_PARAMS = e4_lp_approve.Params(min_lp_share=0.02, full_lp_share=0.25, unlinked_factor=0.5)
E9_PARAMS = e9_canary.Params(min_drop=0.03, full_drop=0.5)


def bound(det_id: str, params: Any) -> BoundDetector:
    return BoundDetector(REGISTRY[det_id], params)


def all_detectors() -> list[BoundDetector]:
    return [bound("E2", E2_PARAMS), bound("E4", E4_PARAMS), bound("E9", E9_PARAMS)]


def make_state(**token_overrides: Any) -> ChainState:
    watch = WatchedToken("MEME", TOKEN, PAIR, DEPLOYER, linked=(INSIDER,), lockers=(LOCKER,))
    fields = dict(
        token_is_token0=True,
        total_supply=1_000_000 * E18,
        balances={DEPLOYER: 100_000 * E18, INSIDER: 40_000 * E18, PAIR: 500_000 * E18, RANDO: 50_000 * E18},
        lp_total_supply=1_000 * E18,
        lp_balances={DEPLOYER: 900 * E18, RANDO: 10 * E18},
        reserve_token=500_000 * E18,
        reserve_quote=50 * E18,
    )
    fields.update(token_overrides)
    ts = TokenState(watch=watch, **fields)
    return ChainState({TOKEN: ts}, router=ROUTER, max_link_depth=2, block_number=100, timestamp=T0)


def make_engine(state: ChainState | None = None) -> Engine:
    return Engine(state or make_state(), all_detectors(), amm=AMM, strict=True)


# ------------------------------------------------------------ typed builders

_hashes = itertools.count(1)


def tx_hash() -> str:
    return "0x" + f"{next(_hashes):064x}"


def tx(sender: str, logs=(), *, to: str | None = ROUTER, value: int = 0, input: str = "0x",
       pending: bool = False, block: int = 101, hash: str | None = None) -> Tx:  # fmt: skip
    return Tx(
        hash=hash or tx_hash(),
        block_number=None if pending else block,
        tx_index=None if pending else 0,
        timestamp=T0 + 2 * (block - 100),
        sender=sender,
        to=to,
        value=value,
        input=input,
        logs=tuple(logs),
        pending=pending,
    )


def sell_logs(seller: str, amount: int, quote_out: int, *, via: str | None = None) -> list:
    """UniV2 sell of TOKEN (token0) for WETH. `via` routes through an aggregator."""
    logs = []
    if via:
        logs += [TransferLog(TOKEN, 0, seller, via, amount), TransferLog(TOKEN, 1, via, PAIR, amount)]
    else:
        logs += [TransferLog(TOKEN, 0, seller, PAIR, amount)]
    logs += [
        TransferLog(WETH, 2, PAIR, seller, quote_out),
        SyncLog(PAIR, 3, 500_000 * E18 + amount, 50 * E18 - quote_out),
        SwapLog(PAIR, 4, ROUTER, seller, amount, 0, 0, quote_out),
    ]
    return logs


def add_liquidity_logs(provider: str, amount: int, quote: int, lp: int) -> list:
    return [
        TransferLog(TOKEN, 0, provider, PAIR, amount),
        TransferLog(WETH, 1, provider, PAIR, quote),
        TransferLog(PAIR, 2, "0x" + "0" * 40, provider, lp),
        SyncLog(PAIR, 3, 1, 1),
        MintLog(PAIR, 4, ROUTER, amount, quote),
    ]


def approval(owner: str, spender: str, value: int, *, address: str = PAIR) -> ApprovalLog:
    return ApprovalLog(address, 0, owner, spender, value)


def reading(block: int, amount_in: int, quote_out: int | None, *, sell_reverted: bool | None = False,
            reserves: tuple[int, int] | None = None) -> CanaryReading:  # fmt: skip
    return CanaryReading(
        token=TOKEN,
        block_number=block,
        timestamp=T0 + 2 * (block - 100),
        amount_in=amount_in,
        quote_out=quote_out,
        sell_reverted=sell_reverted,
        reserve_token=reserves[0] if reserves else None,
        reserve_quote=reserves[1] if reserves else None,
    )


# --------------------------------------------------------------- raw RPC data


def hx(v: int) -> str:
    return hex(v)


def word_hex(*vals: int) -> str:
    return "0x" + "".join(v.to_bytes(32, "big").hex() for v in vals)


def topic_addr(a: str) -> str:
    return "0x" + "0" * 24 + a[2:]


def raw_log(address: str, topics: list[str], data: str, txh: str, log_index: int, *, removed=False,
            block: int | None = None) -> dict:  # fmt: skip
    d = {
        "address": address,
        "topics": topics,
        "data": data,
        "transactionHash": txh,
        "logIndex": hx(log_index),
        "removed": removed,
    }
    if block is not None:
        d["blockNumber"] = hx(block)
        d["transactionIndex"] = "0x0"
    return d


def raw_transfer(token: str, src: str, dst: str, value: int, txh: str, i: int) -> dict:
    return raw_log(token, [abi.TOPIC_TRANSFER, topic_addr(src), topic_addr(dst)], word_hex(value), txh, i)


def raw_approval(token: str, owner: str, spender: str, value: int, txh: str, i: int) -> dict:
    return raw_log(token, [abi.TOPIC_APPROVAL, topic_addr(owner), topic_addr(spender)], word_hex(value), txh, i)


def raw_swap(pair: str, sender: str, to: str, a0i: int, a1i: int, a0o: int, a1o: int, txh: str, i: int) -> dict:
    return raw_log(pair, [abi.TOPIC_SWAP, topic_addr(sender), topic_addr(to)], word_hex(a0i, a1i, a0o, a1o), txh, i)


def raw_sync(pair: str, r0: int, r1: int, txh: str, i: int) -> dict:
    return raw_log(pair, [abi.TOPIC_SYNC], word_hex(r0, r1), txh, i)


def raw_tx(txh: str, sender: str, to: str | None, *, value: int = 0, input: str = "0x",
           index: int = 0, block: int | None = None) -> dict:  # fmt: skip
    d = {"hash": txh, "from": sender, "to": to, "value": hx(value), "input": input,
         "transactionIndex": hx(index)}  # fmt: skip
    if block is not None:
        d["blockNumber"] = hx(block)
    return d


def block_hash(n: int) -> str:
    return "0x" + f"{n:064x}"


class FakeChain:
    """Scripted blocks + logs, served through FakeRpc handlers."""

    def __init__(self) -> None:
        self.blocks: dict[int, dict] = {}
        self.logs: dict[str, list[dict]] = {}
        self.history_logs: list[dict] = []  # logs served only to ranged eth_getLogs (no block object)
        self.code_from: dict[str, int] = {}  # address -> first block with code
        self.max_span: int | None = None  # simulate a provider range limit
        self.archive = True
        self.synthetic_headers = False  # answer any block number with a header (ts = T0 + 2·(n − 100))

    def add_block(self, n: int, txs: list[tuple[dict, list[dict]]] = ()) -> None:
        raw_txs = []
        logs = []
        for i, (rt, rlogs) in enumerate(txs):
            rt = {**rt, "blockNumber": hx(n), "transactionIndex": hx(i)}
            raw_txs.append(rt)
            logs += [{**lg, "blockNumber": hx(n), "transactionIndex": hx(i)} for lg in rlogs]
        self.blocks[n] = {
            "number": hx(n),
            "hash": block_hash(n),
            "parentHash": block_hash(n - 1),
            "timestamp": hx(T0 + 2 * (n - 100)),
            "transactions": raw_txs,
        }
        self.logs[block_hash(n)] = logs

    def get_block(self, params: list) -> dict | None:
        n = max(self.blocks) if params[0] == "latest" and self.blocks else params[0]
        n = n if isinstance(n, int) else int(n, 16) if n != "latest" else 0
        if n in self.blocks:
            return self.blocks[n]
        if self.synthetic_headers:
            return {"number": hx(n), "hash": block_hash(n), "parentHash": block_hash(n - 1),
                    "timestamp": hx(T0 + 2 * (n - 100)), "transactions": []}  # fmt: skip
        return None

    def get_logs(self, params: list) -> list[dict] | RpcError:
        f = params[0]
        addrs = f["address"] if isinstance(f["address"], list) else [f["address"]]
        wanted = {a.lower() for a in addrs}
        if "blockHash" in f:
            pool = self.logs.get(f["blockHash"], [])
        else:
            lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
            if self.max_span is not None and hi - lo + 1 > self.max_span:
                return RpcError(-32600, f"Under the Free tier plan, you can make eth_getLogs requests with up to a "
                                        f"{self.max_span} block range.")  # fmt: skip
            pool = [lg for lg in self.history_logs + [x for v in self.logs.values() for x in v]
                    if lo <= int(lg["blockNumber"], 16) <= hi]  # fmt: skip
        topics = f.get("topics") or []
        out = []
        for lg in pool:
            if lg["address"].lower() not in wanted:
                continue
            def topic_ok(i, t, lg=lg):
                if t is None:
                    return True
                if i >= len(lg["topics"]):
                    return False
                alts = t if isinstance(t, list) else [t]
                return lg["topics"][i].lower() in {a.lower() for a in alts}

            if not all(topic_ok(i, t) for i, t in enumerate(topics)):
                continue
            out.append(lg)
        return out

    def get_code(self, params: list) -> str | RpcError:
        addr, tag = params[0].lower(), params[1]
        if tag != "latest" and not self.archive:
            return RpcError(-32000, "missing trie node")
        block = 10**12 if tag == "latest" else int(tag, 16)
        start = self.code_from.get(addr)
        return "0x6080" if start is not None and block >= start else "0x"


class FakeEvm:
    """eth_call responder for the pair, token balanceOf and router, per block."""

    def __init__(self) -> None:
        self.reserves: dict[int, tuple[int, int]] = {}  # block -> (reserve_token, reserve_quote); TOKEN is token0
        self.our_balance: dict[int, int] = {}
        self.sell_reverts: set[int] = set()
        self.quote_reverts: set[int] = set()
        self.transient: set[int] = set()
        self.allowance: dict[int, int] = {}  # block -> our router allowance (default: unlimited)
        self.holder_balances: dict[tuple[str, str], int] = {}  # (contract, holder) -> balanceOf, any block
        self.calls: list[tuple[str, str, int]] = []
        self.l1_fee = 10**11  # wei

    def eth_call(self, params: list) -> Any:
        call, tag = params
        block = int(tag, 16)
        data = call["data"]
        sel = data[:10]
        self.calls.append((call["to"], sel, block))
        if block in self.transient:
            return RpcError(-32000, "header not found")
        if sel == abi.SEL_GET_RESERVES:
            r0, r1 = self.reserves[block]
            return word_hex(r0, r1, T0)
        if sel == abi.SEL_BALANCE_OF:
            holder = abi.word_to_address(abi.words(data[10:])[0])
            if (call["to"], holder) in self.holder_balances:
                return word_hex(self.holder_balances[(call["to"], holder)])
            return word_hex(self.our_balance.get(block, 0))
        if sel == abi.SEL_GET_AMOUNTS_OUT:
            if block in self.quote_reverts:
                return RpcError(3, "execution reverted: UniswapV2Library: INSUFFICIENT_LIQUIDITY")
            amount = abi.words(data[10:])[0]
            out = get_amount_out(amount, *self.reserves[block])
            return word_hex(32, 2, amount, out)
        if sel == abi.SEL_ALLOWANCE:
            return word_hex(self.allowance.get(block, 2**256 - 1))
        if sel == abi.SEL_SWAP_FOT:
            if block in self.sell_reverts:
                return RpcError(3, "execution reverted: TransferHelper: TRANSFER_FROM_FAILED")
            return "0x"
        if sel == abi.selector("getL1Fee(bytes)"):  # OP-stack GasPriceOracle: L1 data fee of a tx
            return word_hex(self.l1_fee)
        raise AssertionError(f"unexpected eth_call {sel} to {call['to']}")


class FakeRpc:
    """RpcClient fake. `subscriptions[kind]` is a list of sessions; each session
    is a list of items to yield. An exception item is raised instead. When the
    sessions run out, the subscription blocks forever."""

    def __init__(self) -> None:
        self.handlers: dict[str, Callable[[list], Any]] = {}
        self.subscriptions: dict[str, list[list[Any]]] = {}
        self.calls: list[tuple[str, list]] = []

    def install(self, chain: FakeChain | None = None, evm: FakeEvm | None = None) -> "FakeRpc":
        if chain:
            self.handlers["eth_getBlockByNumber"] = chain.get_block
            self.handlers["eth_getLogs"] = chain.get_logs
            self.handlers["eth_getCode"] = chain.get_code
            self.handlers["eth_blockNumber"] = lambda p: hex(max(chain.blocks)) if chain.blocks else "0x0"
        if evm:
            self.handlers["eth_call"] = evm.eth_call
        return self

    async def call(self, method: str, params: list | None = None) -> Any:
        params = params or []
        self.calls.append((method, params))
        res = self.handlers[method](params)
        if isinstance(res, BaseException):
            raise res
        return res

    async def subscribe(self, kind: str, *params: Any):
        self.calls.append(("subscribe", [kind, *params]))
        sessions = self.subscriptions.get(kind, [])
        if not sessions:
            await asyncio.Event().wait()
        for item in sessions.pop(0):
            if isinstance(item, BaseException):
                raise item
            yield item


def head(n: int) -> dict:
    return {"number": hx(n), "hash": block_hash(n)}


def run(coro, timeout: float = 5.0):
    return asyncio.run(asyncio.wait_for(coro, timeout))


async def drain_until(queue: asyncio.Queue, done: Callable[[list], bool], on_item=None) -> list:
    """Consume a listener queue (acking each item) until `done(items)`."""
    items: list = []
    while not done(items):
        item = await queue.get()
        if on_item:
            on_item(item)
        items.append(item)
        queue.task_done()
    return items
