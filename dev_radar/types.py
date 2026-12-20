"""Normalized observation and evidence types (see DESIGN.md §3).

Addresses are lowercase 0x-prefixed hex strings; amounts are raw ints;
timestamps are unix seconds. This module imports nothing from the package.
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Union

ZERO_ADDRESS = "0x" + "0" * 40


class ObsKind(str, Enum):
    BLOCK = "block"
    TX = "tx"
    PENDING_TX = "pending_tx"
    CANARY = "canary"
    LOCKS = "locks"
    NOTICE = "notice"
    TOKEN_META = "token_meta"
    HISTORY = "history"
    TIER1 = "tier1"


# --------------------------------------------------------------------- logs


@dataclass(frozen=True, slots=True)
class TransferLog:
    address: str
    log_index: int
    src: str
    dst: str
    value: int


@dataclass(frozen=True, slots=True)
class ApprovalLog:
    address: str
    log_index: int
    owner: str
    spender: str
    value: int


@dataclass(frozen=True, slots=True)
class SwapLog:
    address: str
    log_index: int
    sender: str
    to: str
    amount0_in: int
    amount1_in: int
    amount0_out: int
    amount1_out: int


@dataclass(frozen=True, slots=True)
class SyncLog:
    address: str
    log_index: int
    reserve0: int
    reserve1: int


@dataclass(frozen=True, slots=True)
class MintLog:
    address: str
    log_index: int
    sender: str
    amount0: int
    amount1: int


@dataclass(frozen=True, slots=True)
class BurnLog:
    address: str
    log_index: int
    sender: str
    amount0: int
    amount1: int
    to: str


Log = Union[TransferLog, ApprovalLog, SwapLog, SyncLog, MintLog, BurnLog]

_LOG_TYPES: dict[str, type] = {
    "transfer": TransferLog,
    "approval": ApprovalLog,
    "swap": SwapLog,
    "sync": SyncLog,
    "mint": MintLog,
    "burn": BurnLog,
}
_LOG_NAMES = {cls: name for name, cls in _LOG_TYPES.items()}


# ------------------------------------------------------------- observations


@dataclass(frozen=True, slots=True)
class BlockHeader:
    number: int
    hash: str
    parent_hash: str
    timestamp: int
    timestamp_ms: int | None = None  # newHeads' timestampMs where the node sends it (lag measurement)
    base_fee: int | None = None  # baseFeePerGas (executor gas pricing)

    @property
    def kind(self) -> ObsKind:
        return ObsKind.BLOCK


@dataclass(frozen=True, slots=True)
class Tx:
    hash: str
    block_number: int | None  # None while pending
    tx_index: int | None
    timestamp: int  # block time, or wall-clock seen-at for pending
    sender: str
    to: str | None  # None for contract creation
    value: int
    input: str  # hex calldata, "0x" for plain transfers
    logs: tuple[Log, ...] = ()
    pending: bool = False

    @property
    def kind(self) -> ObsKind:
        return ObsKind.PENDING_TX if self.pending else ObsKind.TX

    @property
    def selector(self) -> str | None:
        return self.input[:10].lower() if len(self.input) >= 10 else None


@dataclass(frozen=True, slots=True)
class CanaryReading:
    token: str
    block_number: int
    timestamp: int
    amount_in: int
    quote_out: int | None  # None = getAmountsOut reverted
    sell_reverted: bool | None  # None = swap simulation not run
    reserve_token: int | None = None
    reserve_quote: int | None = None
    # Set when the canary is deliberately off for this token (e.g. "allowance_short").
    # Such a reading is logged but never scored, and it resets E9's baseline.
    disabled_reason: str | None = None

    @property
    def kind(self) -> ObsKind:
        return ObsKind.CANARY


@dataclass(frozen=True, slots=True)
class LockInfo:
    locker: str  # locker contract
    provider: str  # adapter name, e.g. "uncx_v2"
    lock_id: int
    owner: str
    amount: int  # LP tokens still locked
    unlock_time: int  # unix seconds
    discovered_block: int  # first block we knew of this lock


@dataclass(frozen=True, slots=True)
class LockSnapshot:
    """LP locks for one token, read from the locker contracts at `block_number`.
    Replaces known locks for `queried_lockers` only (a failed locker keeps its old data)."""

    token: str
    block_number: int
    timestamp: int
    locks: tuple[LockInfo, ...]
    queried_lockers: tuple[str, ...]

    @property
    def kind(self) -> ObsKind:
        return ObsKind.LOCKS


@dataclass(frozen=True, slots=True)
class Notice:
    """Informational event: stored and printed, never scored (e.g. HOLDER_UNKNOWN)."""

    token: str
    block_number: int
    timestamp: int
    code: str
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def kind(self) -> ObsKind:
        return ObsKind.NOTICE


@dataclass(frozen=True, slots=True)
class TokenMeta:
    """Per-token facts established at start-up (persisted for replay/calibration)."""

    token: str
    block_number: int  # snapshot block
    timestamp: int
    monitoring_start_block: int
    pair_created_block: int | None
    token_created_block: int | None
    history_complete: bool  # token Transfer history reconstructed from creation
    lp_total_supply: int
    lp_holders: tuple[tuple[str, int], ...]  # full reconstructed LP holder map
    pair_created_ts: int | None = None  # chain time of the pair-creation block (lifecycle age rule)

    @property
    def kind(self) -> ObsKind:
        return ObsKind.TOKEN_META


@dataclass(frozen=True)
class HistoryUpdate:
    """Tier-2 background history result for one token (listener/tier2.py).

    Covers [from_block, to_block], the unbroken stretch just below tier-1 coverage.
    Applying it only ADDS knowledge: LP holders the snapshot never saw (balances
    read at `block_number`), link edges from insider outbound transfers, insider
    wallets seen selling to the pair."""

    token: str
    block_number: int  # head when the balances were read
    timestamp: int
    lp_holders: tuple[tuple[str, int], ...]  # new LP holders only
    links: tuple[tuple[str, str], ...]  # (insider, recipient) in chain order
    sellers: tuple[str, ...]  # insiders that sent tokens to the pair
    lp_from_block: int | None  # pair-log coverage (None: not attempted)
    insider_from_block: int | None
    to_block: int
    lp_complete: bool  # covered back to pair creation
    insider_complete: bool  # covered back to token/pair creation
    calls: int

    @property
    def kind(self) -> ObsKind:
        return ObsKind.HISTORY


@dataclass(frozen=True)
class Tier1Update:
    """Tier-1 history for one token, rebuilt in the background (listener/tier1bg.py).

    Covers [from_block, snapshot_block]: the token's state as of its snapshot block,
    replayed from its own Transfer/LP logs. The event listener holds the token's live
    logs until this has been applied, so it always merges into the pure snapshot (the
    on-chain snapshot reads win where both exist), exactly like the old inline rebuild.
    Balances/flows are only used when `complete` (covered back to creation)."""

    token: str
    block_number: int  # head when the rebuild finished
    timestamp: int
    snapshot_block: int
    from_block: int | None  # unbroken coverage starts here (None: nothing fetched)
    complete: bool
    pair_created_block: int | None
    pair_created_ts: int | None
    token_created_block: int | None
    lp_holders: tuple[tuple[str, int], ...]  # exact LP balances at the snapshot block (re-read)
    lp_replayed: tuple[tuple[str, int], ...]  # replayed LP balances (> 0) of the rest
    balances: tuple[tuple[str, int], ...]  # replayed token balances (> 0)
    first_seen: tuple[tuple[str, int], ...]
    linked: tuple[tuple[str, int], ...]  # address → hops
    sold: tuple[str, ...]
    receipts: tuple[tuple[int, int, str, int], ...]  # (ts, block, wallet, amount)
    sells: tuple[tuple[str, int, int, int, int], ...]  # (wallet, ts, block, amount, balance_before)
    calls: int
    error: str | None = None  # the rebuild failed: nothing to merge, the hold is released anyway

    @property
    def kind(self) -> ObsKind:
        return ObsKind.TIER1


Observation = Union[BlockHeader, Tx, CanaryReading, LockSnapshot, Notice, TokenMeta, HistoryUpdate, Tier1Update]


# ----------------------------------------------------------------- evidence


@dataclass(frozen=True, slots=True)
class Evidence:
    detector: str
    token: str
    strength: float
    block_number: int | None
    timestamp: int
    tx_hash: str | None
    summary: str
    details: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not 0.0 <= self.strength <= 1.0:
            raise ValueError(f"strength must be in [0,1], got {self.strength}")

    @property
    def dedupe_key(self) -> tuple[str, str, str]:
        ref = self.tx_hash or f"block:{self.block_number}"
        return (self.detector, self.token, ref)


# ------------------------------------------------------------ interest set


@dataclass(frozen=True, slots=True)
class CanaryTarget:
    token: str
    pair: str
    token_is_token0: bool
    fallback_amount: int | None = None


@dataclass(frozen=True, slots=True)
class Interest:
    """What the listener should keep, derived from current state."""

    log_addresses: frozenset[str]  # eth_getLogs filter: tokens + pairs
    call_targets: frozenset[str]  # pending txs to these are relevant: tokens, pairs, router
    tracked_senders: frozenset[str]  # txs from these are relevant: linked wallets, LP holders
    canary_targets: tuple[CanaryTarget, ...] = ()
    lock_targets: tuple["LockTarget", ...] = ()
    starts: tuple[tuple[str, int], ...] = ()  # (token or pair, snapshot block): where a new watch begins
    held: frozenset[str] = frozenset()  # tokens/pairs whose tier-1 history is pending: capture, do not release


@dataclass(frozen=True, slots=True)
class LockTarget:
    token: str
    pair: str
    lp_total_supply: int
    lp_holders: tuple[tuple[str, int], ...]  # (holder, LP balance), balance > 0


# ------------------------------------------------------------- records

_OBS_TYPES: dict[str, type] = {
    "block": BlockHeader,
    "tx": Tx,
    "pending_tx": Tx,
    "canary": CanaryReading,
    "locks": LockSnapshot,
    "notice": Notice,
    "token_meta": TokenMeta,
    "history": HistoryUpdate,
    "tier1": Tier1Update,
}
_TIER1_PAIRS = ("lp_holders", "lp_replayed", "balances", "first_seen", "linked")


def to_record(obj: Observation | Evidence) -> dict[str, Any]:
    """JSON-safe dict tagged with `kind` (Python ints stay ints)."""
    if isinstance(obj, Evidence):
        rec = dataclasses.asdict(obj)
        rec["kind"] = "evidence"
        return rec
    rec = {f.name: getattr(obj, f.name) for f in dataclasses.fields(obj)}
    rec["kind"] = obj.kind.value
    if isinstance(obj, Tx):
        rec["logs"] = [{"type": _LOG_NAMES[type(lg)], **dataclasses.asdict(lg)} for lg in obj.logs]
    elif isinstance(obj, LockSnapshot):
        rec["locks"] = [dataclasses.asdict(lk) for lk in obj.locks]
        rec["queried_lockers"] = list(obj.queried_lockers)
    elif isinstance(obj, TokenMeta):
        rec["lp_holders"] = [list(h) for h in obj.lp_holders]
    elif isinstance(obj, HistoryUpdate):
        rec["lp_holders"] = [list(h) for h in obj.lp_holders]
        rec["links"] = [list(e) for e in obj.links]
        rec["sellers"] = list(obj.sellers)
    elif isinstance(obj, Tier1Update):
        for k in _TIER1_PAIRS:
            rec[k] = [list(x) for x in rec[k]]
        rec["sold"] = list(obj.sold)
        rec["receipts"] = [list(x) for x in obj.receipts]
        rec["sells"] = [list(x) for x in obj.sells]
    return rec


def from_record(rec: dict[str, Any]) -> Observation | Evidence:
    rec = dict(rec)
    kind = rec.pop("kind")
    if kind == "evidence":
        return Evidence(**rec)
    cls = _OBS_TYPES[kind]
    if cls is Tx:
        logs = []
        for lg in rec.pop("logs", []):
            lg = dict(lg)
            logs.append(_LOG_TYPES[lg.pop("type")](**lg))
        rec["logs"] = tuple(logs)
    elif cls is LockSnapshot:
        rec["locks"] = tuple(LockInfo(**lk) for lk in rec["locks"])
        rec["queried_lockers"] = tuple(rec["queried_lockers"])
    elif cls is TokenMeta:
        rec["lp_holders"] = tuple((a, int(b)) for a, b in rec["lp_holders"])
    elif cls is HistoryUpdate:
        rec["lp_holders"] = tuple((a, int(b)) for a, b in rec["lp_holders"])
        rec["links"] = tuple((a, b) for a, b in rec["links"])
        rec["sellers"] = tuple(rec["sellers"])
    elif cls is Tier1Update:
        for k in _TIER1_PAIRS:
            rec[k] = tuple((a, int(b)) for a, b in rec[k])
        rec["sold"] = tuple(rec["sold"])
        rec["receipts"] = tuple(tuple(x) for x in rec["receipts"])
        rec["sells"] = tuple(tuple(x) for x in rec["sells"])
    return cls(**rec)
