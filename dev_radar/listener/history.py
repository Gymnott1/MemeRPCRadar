"""Start-up history reconstruction with eth_getLogs (and eth_getCode bisection).

- Creation blocks: binary search on eth_getCode (~log2(head) ≈ 26 calls; needs an
  archive node, which Alchemy is). The pair's creation block is then confirmed
  by the factory's PairCreated log in that one block. Without archive access,
  fall back to a bounded backward PairCreated scan (`lookback_blocks`).
- Range negotiation: on a range or size error the getLogs window shrinks,
  halving unless the provider states its limit or suggests a range. The size
  that works is cached per provider for the session (`negotiator_for`), so
  every later scan starts at it instead of probing again. Rate-limit errors
  back off and retry the same window.
- Backfill (`backfill_logs`; tier 1 at start-up, tier 2 in listener/tier2.py): watched
  token + pair logs from max(creation block, block_at_time(head_ts − tier1_s)) to head. It fetches newest first,
  4 requests at a time, under a call budget and a time budget. Only the
  contiguous covered range ending at head is kept, so freshness never rests on
  a hole.
- `rebuild` replays those logs through the normal TokenState.apply_tx, so live
  and historical bookkeeping cannot drift apart.
  Historical txs have no sender/value (getLogs doesn't give them), so native
  funding links are not reconstructed.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
import weakref
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable

from ..config import HistoryConfig, WatchedToken
from ..state import SeenSet, TokenState, tx_addresses
from ..types import ZERO_ADDRESS, Tx
from . import abi
from .decode import decode_log, hex_int
from .rpc import RpcClient, RpcError

log = logging.getLogger(__name__)

_RANGE_HINT = re.compile(r"\[\s*(0x[0-9a-fA-F]+)\s*,\s*(0x[0-9a-fA-F]+)\s*\]")
_SPAN_HINT = re.compile(r"up to an? ([\d,]+)[ -]block range", re.IGNORECASE)


class BudgetExceeded(Exception):
    pass


@dataclass
class CallBudget:
    max_calls: int
    used: int = 0

    def spend(self) -> None:
        if self.used >= self.max_calls:
            raise BudgetExceeded(f"eth_getLogs budget of {self.max_calls} calls exhausted")
        self.used += 1


def _topic_addr(a: str) -> str:
    return "0x" + "0" * 24 + a[2:]


async def has_code(rpc: RpcClient, address: str, block: int) -> bool:
    code = await rpc.call("eth_getCode", [address, hex(block)])
    return bool(code) and code not in ("0x", "0x0")


async def find_creation_block(rpc: RpcClient, address: str, head: int) -> int | None:
    """First block at which `address` has code; None if it has none at `head`."""
    if not await has_code(rpc, address, head):
        return None
    lo, hi = 0, head
    while lo < hi:
        mid = (lo + hi) // 2
        if await has_code(rpc, address, mid):
            hi = mid
        else:
            lo = mid + 1
    return lo


class RangeNegotiator:
    """eth_getLogs block span for one provider, negotiated once per session."""

    def __init__(self) -> None:
        self.too_big: int | None = None  # smallest span known to fail
        self.good = 0  # largest span seen to work

    def span(self, total: int, initial: int = 0) -> int:
        s = initial if initial > 0 else total
        if self.too_big is not None:
            s = min(s, self.too_big - 1)
        return max(1, min(s, total))

    def failed(self, message: str, lo: int, hi: int) -> int:
        """Record a range/size failure of [lo, hi]; return the span to try next."""
        nxt, limit = _shrink(message, lo, hi)
        bad = limit + 1 if limit else hi - lo + 1
        self.too_big = bad if self.too_big is None else min(self.too_big, bad)
        return nxt

    def worked(self, span: int) -> None:
        self.good = max(self.good, span)


_BY_URL: dict[str, RangeNegotiator] = {}
_BY_OBJ: "weakref.WeakKeyDictionary[Any, RangeNegotiator]" = weakref.WeakKeyDictionary()
_sleep = asyncio.sleep  # patched in tests


def negotiator_for(rpc: RpcClient) -> RangeNegotiator:
    """The session-wide negotiated span for this provider (keyed by URL when known)."""
    key = getattr(rpc, "provider_key", None)
    if key:
        return _BY_URL.setdefault(key, RangeNegotiator())
    neg = _BY_OBJ.get(rpc)
    if neg is None:
        neg = _BY_OBJ[rpc] = RangeNegotiator()
    return neg


async def get_logs_adaptive(
    rpc: RpcClient,
    flt: dict[str, Any],
    start: int,
    end: int,
    *,
    budget: CallBudget,
    initial_span: int = 0,
    negotiator: RangeNegotiator | None = None,
) -> list[dict]:
    """All logs matching `flt` in [start, end], chunked to fit provider limits."""
    neg = negotiator or negotiator_for(rpc)
    out: list[dict] = []
    total = end - start + 1
    span = neg.span(total, initial_span)
    lo = start
    backoff = 0.5
    while lo <= end:
        hi = min(end, lo + span - 1)
        budget.spend()
        try:
            logs = await rpc.call("eth_getLogs", [{**flt, "fromBlock": hex(lo), "toBlock": hex(hi)}])
        except RpcError as e:
            if e.is_rate_limit:
                await _sleep(backoff)
                backoff = min(backoff * 2, 8.0)
                continue
            if e.is_revert or hi == lo:
                raise
            span = neg.failed(e.message, lo, hi)
            continue
        neg.worked(hi - lo + 1)
        out.extend(logs or [])
        lo = hi + 1
        span = neg.span(total, max(1, span * 2))  # grow back, but never into a known failure
    return out


@dataclass
class BackfillResult:
    logs: list[dict]
    target_start: int
    end: int
    covered_from: int  # lowest block of the contiguous covered range ending at `end` (end + 1: none)
    calls: int
    elapsed_s: float
    span: int  # negotiated span at the end
    stopped: str | None = None  # "budget" | "time" when cut short

    @property
    def complete(self) -> bool:
        return self.covered_from <= self.target_start

    @property
    def blocks_covered(self) -> int:
        return self.end - self.covered_from + 1


async def backfill_logs(
    rpc: RpcClient,
    flt: dict[str, Any],
    start: int,
    end: int,
    *,
    budget: CallBudget,
    concurrency: int = 4,
    max_seconds: float | None = None,
    negotiator: RangeNegotiator | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> BackfillResult:
    """Logs in [start, end], newest first, `concurrency` requests at a time.

    Stops early on the call budget or `max_seconds`. The result keeps only the
    contiguous range ending at `end`."""
    neg = negotiator or negotiator_for(rpc)
    t0 = clock()
    used0 = budget.used
    pending: deque[tuple[int, int]] = deque()
    done: list[tuple[int, int, list]] = []
    cursor = end
    stop: str | None = None

    def next_chunk() -> tuple[int, int] | None:
        nonlocal cursor
        if pending:
            return pending.popleft()
        if cursor < start:
            return None
        lo = max(start, cursor - neg.span(cursor - start + 1) + 1)
        chunk, cursor = (lo, cursor), lo - 1
        return chunk

    async def worker(until_first_success: bool = False) -> None:
        nonlocal stop
        backoff = 0.5
        while stop is None:
            chunk = next_chunk()
            if chunk is None:
                return
            if max_seconds is not None and clock() - t0 > max_seconds:
                stop = "time"
                return
            try:
                budget.spend()
            except BudgetExceeded:
                stop = "budget"
                return
            lo, hi = chunk
            try:
                logs = await rpc.call("eth_getLogs", [{**flt, "fromBlock": hex(lo), "toBlock": hex(hi)}])
            except RpcError as e:
                if e.is_rate_limit:
                    pending.appendleft(chunk)
                    await _sleep(backoff)
                    backoff = min(backoff * 2, 8.0)
                    continue
                if e.is_revert or hi == lo:
                    raise
                nxt = neg.failed(e.message, lo, hi)
                pieces = []
                h = hi
                while h >= lo:
                    piece_lo = max(lo, h - nxt + 1)
                    pieces.append((piece_lo, h))
                    h = piece_lo - 1
                pending.extendleft(reversed(pieces))  # newest piece first
                continue
            backoff = 0.5
            neg.worked(hi - lo + 1)
            done.append((lo, hi, logs or []))
            if until_first_success:
                return

    await worker(until_first_success=True)  # negotiate the span before fanning out
    if stop is None:
        await asyncio.gather(*(worker() for _ in range(max(1, concurrency))))

    covered_from = end + 1
    for lo, hi, _ in sorted(done, key=lambda d: -d[1]):
        if hi != covered_from - 1:
            break
        covered_from = lo
    logs = [lg for lo, _, chunk_logs in done if lo >= covered_from for lg in chunk_logs]
    return BackfillResult(logs, start, end, covered_from, budget.used - used0, clock() - t0,
                          neg.span(max(1, end - start + 1)), stop)  # fmt: skip


def _shrink(message: str, lo: int, hi: int) -> tuple[int, int | None]:
    """(next span, provider's stated limit if the message gives one).

    A stated hard limit ("up to a 10 block range") wins over a range hint ("this
    block range should work: [a, b]"): the hint alone would let the span grow back
    into the limit on every call."""
    m = _SPAN_HINT.search(message)
    if m:
        n = int(m.group(1).replace(",", ""))
        if 0 < n < hi - lo + 1:
            return n, n
    m = _RANGE_HINT.search(message)
    if m:
        a, b = int(m.group(1), 16), int(m.group(2), 16)
        if a == lo and lo <= b < hi:
            return b - a + 1, None  # a size-based hint: valid here, not a hard range limit
    return max(1, (hi - lo + 1) // 2), None


async def find_pair_created_block(
    rpc: RpcClient,
    *,
    factory: str,
    token: str,
    quote: str,
    pair: str,
    head: int,
    cfg: HistoryConfig,
    block_time_s: float = 2.0,
) -> int | None:
    """Block of the factory's PairCreated(token0, token1, pair) event for this pair."""
    t0, t1 = sorted((token, quote), key=lambda a: int(a, 16))
    flt = {"address": factory, "topics": [abi.TOPIC_PAIR_CREATED, _topic_addr(t0), _topic_addr(t1)]}
    try:
        created = await find_creation_block(rpc, pair, head)
        if created is None:
            return None  # no contract at the pair address
        lo, hi = created, created
    except RpcError as e:  # no archive access: bounded scan instead
        lookback = int(cfg.lookback_s / block_time_s)  # estimate: only bounds a fallback scan
        log.warning("eth_getCode bisection unavailable (%s); scanning PairCreated over ~%d blocks",
                    e.message, lookback)  # fmt: skip
        lo, hi = max(0, head - lookback), head
    logs = await get_logs_adaptive(rpc, flt, lo, hi, budget=CallBudget(cfg.max_log_calls))
    for lg in logs:
        try:
            if abi.word_to_address(abi.words(lg["data"])[0]) == pair:
                return hex_int(lg["blockNumber"])
        except (ValueError, IndexError, KeyError):
            continue
    return None


async def block_at_time(rpc: RpcClient, ts: float, *, head: int, head_ts: int, block_time_s: float) -> int:
    """First block with timestamp ≥ ts. Binary search on block timestamps, seeded by
    an estimate from block_time_s (~17 header reads for a 6 h window)."""
    if ts >= head_ts:
        return head

    async def stamp(n: int) -> int:
        blk = await rpc.call("eth_getBlockByNumber", [hex(n), False])
        if blk is None:
            raise RpcError(-32000, f"block {n} unavailable")
        return hex_int(blk["timestamp"])

    span = max(1, int((head_ts - ts) / max(block_time_s, 1e-3)))
    lo = max(0, head - 2 * span)
    while lo > 0 and await stamp(lo) > ts:  # estimate too shallow (block time was longer back then)
        lo = max(0, head - 2 * (head - lo))
    hi = head
    while lo < hi:
        mid = (lo + hi) // 2
        if await stamp(mid) >= ts:
            hi = mid
        else:
            lo = mid + 1
    return lo


def logs_to_txs(raw_logs: list[dict], *, head: int, head_ts: int, block_time_s: float) -> list[Tx]:
    """Group raw logs into sender-less Tx objects, in chain order. Timestamps come
    from the log's blockTimestamp when the provider sends it (Alchemy does), else
    they are estimated from block numbers."""
    by_tx: dict[tuple[int, int, str], list] = defaultdict(list)
    stamps: dict[int, int] = {}
    for rl in raw_logs:
        if rl.get("blockTimestamp"):
            stamps[hex_int(rl["blockNumber"])] = hex_int(rl["blockTimestamp"])
        lg = decode_log(rl)
        if lg is None:
            continue
        key = (hex_int(rl["blockNumber"]), hex_int(rl.get("transactionIndex")), rl["transactionHash"].lower())
        by_tx[key].append(lg)
    txs = []
    for (block, index, h), logs in sorted(by_tx.items()):
        logs.sort(key=lambda lg: lg.log_index)
        ts = stamps.get(block) or int(head_ts - (head - block) * block_time_s)
        txs.append(Tx(h, block, index, ts, ZERO_ADDRESS, None, 0, "0x", tuple(logs)))
    return txs


@dataclass
class History:
    pair_created_block: int | None
    token_created_block: int | None
    complete: bool  # every block from the backfill target to head replayed
    state: TokenState | None  # replayed state (None if nothing could be fetched)
    log_calls: int = 0
    notes: list[str] = field(default_factory=list)
    backfill: BackfillResult | None = None
    lp_candidates: tuple[str, ...] = ()  # addresses seen in LP Transfers (re-read with balanceOf)
    pair_created_ts: int | None = None


async def rebuild(
    rpc: RpcClient,
    watch: WatchedToken,
    *,
    token_is_token0: bool,
    factory: str,
    quote: str,
    router: str,
    head: int,
    head_ts: int,
    cfg: HistoryConfig,
    max_depth: int,
    block_time_s: float,
    known_lockers: frozenset[str],
    seen: SeenSet,
) -> History:
    pair_created = await find_pair_created_block(
        rpc, factory=factory, token=watch.token, quote=quote, pair=watch.pair, head=head, cfg=cfg,
        block_time_s=block_time_s,
    )
    try:
        token_created = await find_creation_block(rpc, watch.token, head)
    except RpcError:
        token_created = None
    hist = History(pair_created, token_created, False, None)
    if pair_created is not None:
        try:
            blk = await rpc.call("eth_getBlockByNumber", [hex(pair_created), False])
            hist.pair_created_ts = int(blk["timestamp"], 16) if blk else None
        except (RpcError, KeyError, TypeError, ValueError):
            hist.pair_created_ts = None
    created = [b for b in (token_created, pair_created) if b is not None]
    tier1_start = await block_at_time(rpc, head_ts - cfg.tier1_s, head=head, head_ts=head_ts,
                                      block_time_s=block_time_s)  # fmt: skip
    target = max(min(created) if created else 0, tier1_start)

    neg = negotiator_for(rpc)
    if cfg.initial_span > 0 and neg.too_big is None:
        neg.too_big = cfg.initial_span + 1  # operator-supplied provider limit: skip the probing
    bf = await backfill_logs(rpc, {"address": [watch.token, watch.pair]}, target, head,
                             budget=CallBudget(cfg.max_log_calls), concurrency=cfg.concurrency,
                             max_seconds=cfg.max_seconds or None)  # fmt: skip
    hist.backfill, hist.log_calls = bf, bf.calls
    # Complete = everything since the target. Freshness then means "not seen within that depth".
    hist.complete = bf.complete and bool(created)
    stat = (f"backfill {bf.blocks_covered} of {head - target + 1} blocks (#{bf.covered_from}–#{head}, "
            f"target #{target}{' = creation' if created and target == min(created) else ''}), "
            f"{bf.calls} getLogs calls, {bf.elapsed_s:.1f}s, span {bf.span}"
            + (f", stopped: {bf.stopped}" if bf.stopped else ""))  # fmt: skip
    hist.notes.append(stat)
    log.info("%s: %s", watch.symbol, stat)

    replay = TokenState(watch=watch, token_is_token0=token_is_token0)
    for tx in logs_to_txs(bf.logs, head=head, head_ts=head_ts, block_time_s=block_time_s):
        replay.apply_tx(tx, router=router, max_depth=max_depth, known_lockers=known_lockers, seen=None,
                        retention_s=float("inf"))  # fmt: skip
        for a in tx_addresses(tx):
            seen.add(a)
    hist.state = replay
    hist.lp_candidates = tuple(sorted(replay.lp_balances))
    return hist


def merge_history(ts: TokenState, hist: History) -> None:
    """Fold a rebuilt history into a snapshot TokenState. On-chain snapshot values
    (balanceOf, totalSupply) win where both exist."""
    ts.pair_created_block = hist.pair_created_block
    ts.pair_created_ts = hist.pair_created_ts
    if hist.backfill is not None:
        ts.history_from_block = hist.backfill.covered_from
    ts.token_created_block = hist.token_created_block
    h = hist.state
    if h is None:
        return
    snap_lp = dict(ts.lp_balances)
    ts.lp_balances = {a: b for a, b in h.lp_balances.items() if b > 0}
    ts.lp_balances.update(snap_lp)
    if not hist.complete:
        return
    snap = dict(ts.balances)
    ts.balances = {a: b for a, b in h.balances.items() if b > 0}
    ts.balances.update(snap)
    ts.first_seen_ts = dict(h.first_seen_ts)
    ts.sold |= h.sold
    for a, d in h.linked.items():
        if d < ts.linked.get(a, d + 1):
            ts.linked[a] = d
    ts.receipts = h.receipts
    ts.sells = h.sells
    ts.history_complete = True
