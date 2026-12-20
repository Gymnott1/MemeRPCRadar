"""Raw JSON-RPC objects (hex strings) → normalized typed observations."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable, Mapping

from ..types import (
    ApprovalLog,
    BlockHeader,
    BurnLog,
    Log,
    MintLog,
    SwapLog,
    SyncLog,
    TransferLog,
    Tx,
)
from . import abi


def hex_int(v: str | int | None) -> int:
    if v is None:
        return 0
    return v if isinstance(v, int) else int(v, 16)


def norm_addr(a: str | None) -> str | None:
    return a.lower() if a else None


def _topic_addr(t: str) -> str:
    return "0x" + t[-40:].lower()


def decode_log(raw: Mapping[str, Any]) -> Log | None:
    """Decode a raw log we understand; None for anything else (incl. removed logs)."""
    if raw.get("removed"):
        return None
    topics = [t.lower() for t in raw.get("topics", [])]
    if not topics:
        return None
    t0 = topics[0]
    addr = raw["address"].lower()
    idx = hex_int(raw.get("logIndex"))
    data = raw.get("data", "0x")
    try:
        if t0 == abi.TOPIC_TRANSFER and len(topics) == 3:  # 4 topics = ERC-721
            return TransferLog(addr, idx, _topic_addr(topics[1]), _topic_addr(topics[2]), abi.decode_uint(data))
        if t0 == abi.TOPIC_APPROVAL and len(topics) == 3:
            return ApprovalLog(addr, idx, _topic_addr(topics[1]), _topic_addr(topics[2]), abi.decode_uint(data))
        if t0 == abi.TOPIC_SWAP and len(topics) == 3:
            a0i, a1i, a0o, a1o = abi.words(data)[:4]
            return SwapLog(addr, idx, _topic_addr(topics[1]), _topic_addr(topics[2]), a0i, a1i, a0o, a1o)
        if t0 == abi.TOPIC_SYNC:
            r0, r1 = abi.words(data)[:2]
            return SyncLog(addr, idx, r0, r1)
        if t0 == abi.TOPIC_MINT and len(topics) == 2:
            a0, a1 = abi.words(data)[:2]
            return MintLog(addr, idx, _topic_addr(topics[1]), a0, a1)
        if t0 == abi.TOPIC_BURN and len(topics) == 3:
            a0, a1 = abi.words(data)[:2]
            return BurnLog(addr, idx, _topic_addr(topics[1]), a0, a1, _topic_addr(topics[2]))
    except (ValueError, IndexError):
        return None  # malformed data from a non-standard contract
    return None


def decode_block_header(raw: Mapping[str, Any]) -> BlockHeader:
    return BlockHeader(
        number=hex_int(raw["number"]),
        hash=raw["hash"].lower(),
        parent_hash=raw["parentHash"].lower(),
        timestamp=hex_int(raw["timestamp"]),
        timestamp_ms=hex_int(raw["timestampMs"]) if raw.get("timestampMs") else None,
        base_fee=hex_int(raw["baseFeePerGas"]) if raw.get("baseFeePerGas") else None,
    )


def decode_tx(
    raw: Mapping[str, Any],
    *,
    timestamp: int,
    logs: Iterable[Log] = (),
    pending: bool = False,
) -> Tx:
    return Tx(
        hash=raw["hash"].lower(),
        block_number=None if pending else hex_int(raw.get("blockNumber")),
        tx_index=None if pending else hex_int(raw.get("transactionIndex")),
        timestamp=timestamp,
        sender=raw["from"].lower(),
        to=norm_addr(raw.get("to")),
        value=hex_int(raw.get("value")),
        input=(raw.get("input") or raw.get("data") or "0x").lower(),
        logs=tuple(logs),
        pending=pending,
    )


def build_block_txs(
    raw_block: Mapping[str, Any],
    raw_logs: Iterable[Mapping[str, Any]],
    tracked_senders: frozenset[str],
) -> list[Tx]:
    """Txs of a block worth keeping: those with decoded logs from watched
    addresses, or sent by a tracked address. Ordered by tx index."""
    ts = hex_int(raw_block["timestamp"])
    by_tx: dict[str, list[Log]] = defaultdict(list)
    for rl in sorted(raw_logs, key=lambda r: hex_int(r.get("logIndex"))):
        lg = decode_log(rl)
        if lg is not None:
            by_tx[rl["transactionHash"].lower()].append(lg)

    out = []
    for raw_tx in raw_block.get("transactions", []):
        if isinstance(raw_tx, str):
            raise ValueError("block must be fetched with full transactions")
        h = raw_tx["hash"].lower()
        logs = by_tx.get(h)
        if logs or raw_tx["from"].lower() in tracked_senders:
            out.append(decode_tx(raw_tx, timestamp=ts, logs=logs or ()))
    out.sort(key=lambda t: t.tx_index or 0)
    return out


# --------------------------------------------------------- calldata


def decode_approve_call(data: str) -> tuple[str, int] | None:
    """approve(spender, value) calldata → (spender, value)."""
    if not data.lower().startswith(abi.SEL_APPROVE):
        return None
    try:
        w = abi.words(data[10:])
        return abi.word_to_address(w[0]), w[1]
    except (ValueError, IndexError):
        return None


def decode_permit_call(data: str) -> tuple[str, str, int] | None:
    """permit(owner, spender, value, deadline, v, r, s) → (owner, spender, value)."""
    if not data.lower().startswith(abi.SEL_PERMIT):
        return None
    try:
        w = abi.words(data[10:])
        return abi.word_to_address(w[0]), abi.word_to_address(w[1]), w[2]
    except (ValueError, IndexError):
        return None


# removeLiquidity* on a UniswapV2Router02 → (token argument positions, liquidity position)
_REMOVE_LIQ = {
    abi.selector("removeLiquidity(address,address,uint256,uint256,uint256,address,uint256)"): ((0, 1), 2),
    abi.selector("removeLiquidityWithPermit(address,address,uint256,uint256,uint256,address,uint256,bool,uint8,bytes32,bytes32)"): ((0, 1), 2),
    abi.selector("removeLiquidityETH(address,uint256,uint256,uint256,address,uint256)"): ((0,), 1),
    abi.selector("removeLiquidityETHWithPermit(address,uint256,uint256,uint256,address,uint256,bool,uint8,bytes32,bytes32)"): ((0,), 1),
    abi.selector("removeLiquidityETHSupportingFeeOnTransferTokens(address,uint256,uint256,uint256,address,uint256)"): ((0,), 1),
    abi.selector(
        "removeLiquidityETHWithPermitSupportingFeeOnTransferTokens(address,uint256,uint256,uint256,address,uint256,bool,uint8,bytes32,bytes32)"
    ): ((0,), 1),
}


def decode_remove_liquidity_call(data: str) -> tuple[tuple[str, ...], int] | None:
    """Router removeLiquidity* calldata → (token addresses, LP liquidity amount)."""
    spec = _REMOVE_LIQ.get(data[:10].lower())
    if spec is None:
        return None
    try:
        w = abi.words(data[10:])
        token_pos, liq_pos = spec
        return tuple(abi.word_to_address(w[i]) for i in token_pos), w[liq_pos]
    except (ValueError, IndexError):
        return None
