"""Discovery: new UniV2/WETH pairs → candidates → promotion into the watch set.

  factory PairCreated (own logs subscription)
      │ WETH-side pairs only; symbol + deployer blacklists
      ▼
  candidate set (max_candidates, oldest unpromoted dropped first)
      │ getReserves every poll_interval_s
      ▼
  promotion: WETH reserve > usd_threshold / eth_usd_approx, held for
             promotion_window_s of chain time, and a free slot under watched_cap
      │ deployer blacklist (blacklist_rugged_deployers): a deployer with any prior
      │ RUGGED label in the store → BLACKLISTED_DEPLOYER, candidate dropped
      │
      ▼
  Promoter: snapshot + tier-1 history + locks (bootstrap.prepare_token), token
            added to the state and the scorer, TokenMeta/LockSnapshot through
            the normal queue. The event listener sees the larger interest set,
            resubscribes, and gap-fills the new addresses from their snapshot
            block (EventListener._fill_added).

Read-only. The deployer is the sender of the pair-creation tx, or, if that is
infrastructure (router, factory), the first LP mint recipient. Candidates are not
persisted: a restart starts with an empty set (watched and labelled tokens are
never re-added). The USD threshold uses a fixed ETH price (`eth_usd_approx`):
the rule is a liveness floor, not a valuation.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from .config import Config, DiscoveryConfig, WatchedToken
from .listener import abi
from .listener.bootstrap import prepare_token, token_meta
from .listener.decode import hex_int
from .listener.history import BudgetExceeded, CallBudget, get_logs_adaptive
from .listener.rpc import TRANSIENT_ERRORS, RpcClient, RpcError
from .types import ZERO_ADDRESS, BlockHeader

log = logging.getLogger(__name__)

DEAD = "0x000000000000000000000000000000000000dead"
_MAX_PROMOTE_FAILURES = 3


@dataclass
class Candidate:
    token: str
    pair: str
    weth_is_token0: bool
    created_block: int
    tx_hash: str
    entered_ts: int  # chain time it entered the set
    symbol: str = "?"
    deployer: str | None = None
    above_since: int | None = None  # chain time the WETH reserve last went above the threshold
    reserve_weth: int = 0
    polls: int = 0
    failures: int = 0


def decode_symbol(data: str | None) -> str:
    """ERC-20 symbol(): ABI string, or bytes32 for old tokens. Printable, ≤ 32 chars."""
    if not data or data == "0x":
        return "?"
    b = bytes.fromhex(data[2:])
    raw = b""
    if len(b) >= 64:
        off = int.from_bytes(b[:32], "big")
        if off + 32 <= len(b):
            n = int.from_bytes(b[off : off + 32], "big")
            raw = b[off + 32 : off + 32 + min(n, 64)]
    if not raw and len(b) >= 32:
        raw = b[:32].rstrip(b"\0")
    text = "".join(ch for ch in raw.decode("utf-8", "replace") if ch.isprintable()).strip()
    return text[:32] or "?"


def _addr_of_topic(t: str) -> str:
    return "0x" + t[-40:].lower()


class Discovery:
    def __init__(
        self,
        rpc: RpcClient,
        cfg: DiscoveryConfig,
        *,
        factory: str,
        quote_token: str,
        router: str,
        watched: Callable[[], set[str]],
        excluded: Callable[[], set[str]],
        promote: Callable[[Candidate], Awaitable[bool]],
        clock: Callable[[], int | None],
        rug_history: Callable[[str], list[dict]] | None = None,
        sleep=asyncio.sleep,
        emit: Callable[[str], None] = lambda s: log.info("%s", s),
    ):
        self.rpc = rpc
        self.cfg = cfg
        self.factory = factory.lower()
        self.quote = quote_token.lower()
        self.infra = frozenset({ZERO_ADDRESS, DEAD, self.factory, router.lower(), self.quote})
        self.watched = watched
        self.excluded = excluded
        self.promote = promote
        self.clock = clock
        self.rug_history = rug_history  # deployer → its prior RUGGED labels (store), for the promotion blacklist
        self._sleep = sleep
        self.emit = emit
        self.min_weth_wei = int(cfg.min_weth * 10**18)
        self.candidates: OrderedDict[str, Candidate] = OrderedDict()  # token → candidate, oldest first
        self._seen_pairs: OrderedDict[str, None] = OrderedDict()
        self.last_block: int | None = None
        self.promoted: list[Candidate] = []
        self.stats = {k: 0 for k in ("pair_created", "weth_pairs", "candidates_added", "evicted", "skipped_known",
                                     "blacklisted_symbol", "blacklisted_deployer", "polls", "poll_errors",
                                     "promotions", "promotion_failures", "dropped_failed", "resubscribes",
                                     "gap_logs", "blacklisted_rugged_deployer")}  # fmt: skip

    # ------------------------------------------------------------ run

    async def run(self, out: asyncio.Queue | None = None) -> None:
        await asyncio.gather(self._subscription_loop(), self._poll_loop())

    async def _subscription_loop(self) -> None:
        delay = 1.0
        while True:
            try:
                sub = self.rpc.subscribe("logs", {"address": self.factory, "topics": [abi.TOPIC_PAIR_CREATED]})
                await self._recover_gap()
                async for raw in sub:
                    delay = 1.0
                    await self.on_pair_created(raw)
                raise ConnectionError("PairCreated subscription ended")
            except (*TRANSIENT_ERRORS, RpcError) as e:
                self.stats["resubscribes"] += 1
                log.warning("discovery: %s; resubscribing in %.0fs", e, delay)
                await self._sleep(delay)
                delay = min(delay * 2, 30.0)

    async def _recover_gap(self) -> None:
        """PairCreated logs emitted while we were not subscribed (after the first subscription)."""
        if self.last_block is None:
            return
        head = hex_int(await self.rpc.call("eth_blockNumber", []))
        if head <= self.last_block:
            return
        flt = {"address": self.factory, "topics": [abi.TOPIC_PAIR_CREATED]}
        try:
            logs = await get_logs_adaptive(self.rpc, flt, self.last_block + 1, head,
                                           budget=CallBudget(self.cfg.gap_max_calls))  # fmt: skip
        except BudgetExceeded:
            log.warning("discovery: PairCreated gap [%d, %d] exceeds the budget; skipped", self.last_block + 1, head)
            self.last_block = head
            return
        self.stats["gap_logs"] += len(logs)
        for raw in sorted(logs, key=lambda lg: (hex_int(lg["blockNumber"]), hex_int(lg.get("logIndex")))):
            await self.on_pair_created(raw)

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self.poll_once()
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("discovery poll failed: %s", e)
            await self._sleep(self.cfg.poll_interval_s)

    # ------------------------------------------------------------ candidates

    async def on_pair_created(self, raw: dict) -> Candidate | None:
        topics = raw.get("topics") or []
        if raw.get("removed") or len(topics) < 3 or topics[0] != abi.TOPIC_PAIR_CREATED:
            return None
        pair = "0x" + raw["data"][26:66].lower()
        if pair in self._seen_pairs:
            return None
        self._seen_pairs[pair] = None
        while len(self._seen_pairs) > 10_000:
            self._seen_pairs.popitem(last=False)
        self.stats["pair_created"] += 1
        block = hex_int(raw["blockNumber"])
        self.last_block = max(self.last_block or 0, block)
        t0, t1 = _addr_of_topic(topics[1]), _addr_of_topic(topics[2])
        if self.quote not in (t0, t1) or t0 == t1:
            return None
        self.stats["weth_pairs"] += 1
        token = t1 if t0 == self.quote else t0
        if token in self.candidates or token in self.watched() or token in self.excluded():
            self.stats["skipped_known"] += 1
            return None
        symbol = await self._symbol(token)
        if symbol.upper() in self.cfg.symbol_blacklist:
            self.stats["blacklisted_symbol"] += 1
            self.emit(f"discovery: skip {symbol} {token}: symbol blacklisted")
            return None
        deployer = await self.resolve_deployer(raw["transactionHash"], pair, block)
        if deployer is not None and deployer in self.cfg.deployer_blacklist:
            self.stats["blacklisted_deployer"] += 1
            self.emit(f"discovery: skip {symbol} {token}: deployer {deployer} blacklisted")
            return None
        while len(self.candidates) >= self.cfg.max_candidates:
            old_token, old = self.candidates.popitem(last=False)
            self.stats["evicted"] += 1
            log.info("discovery: evicted oldest candidate %s %s", old.symbol, old_token)
        now = self.clock()
        ts = int(now) if now is not None else 0
        cand = Candidate(token, pair, t0 == self.quote, block, raw["transactionHash"], ts, symbol, deployer)
        self.candidates[token] = cand
        self.stats["candidates_added"] += 1
        self.emit(f"discovery: candidate {symbol} token {token} pair {pair} deployer {deployer or '?'} "
                  f"(block {block}; {len(self.candidates)}/{self.cfg.max_candidates})")  # fmt: skip
        return cand

    async def _symbol(self, token: str) -> str:
        try:
            return decode_symbol(await self.rpc.call("eth_call", [{"to": token, "data": abi.SEL_SYMBOL}, "latest"]))
        except (*TRANSIENT_ERRORS, RpcError, ValueError):
            return "?"

    async def resolve_deployer(self, tx_hash: str, pair: str, created_block: int) -> str | None:
        """Sender of the pair-creation tx; if that is infrastructure, the first LP mint recipient."""
        try:
            tx = await self.rpc.call("eth_getTransactionByHash", [tx_hash])
            frm = str((tx or {}).get("from", "")).lower()
            if frm and frm not in self.infra:
                return frm
        except (*TRANSIENT_ERRORS, RpcError):
            pass
        flt = {"address": pair, "topics": [abi.TOPIC_TRANSFER, "0x" + "0" * 64]}
        try:
            logs = await get_logs_adaptive(self.rpc, flt, created_block, created_block + 50, budget=CallBudget(20))
        except (*TRANSIENT_ERRORS, RpcError, BudgetExceeded):
            return None
        for lg in sorted(logs, key=lambda x: (hex_int(x["blockNumber"]), hex_int(x.get("logIndex")))):
            dst = _addr_of_topic(lg["topics"][2]) if len(lg.get("topics") or []) >= 3 else None
            if dst and dst not in self.infra and dst != pair:
                return dst
        return None

    # ------------------------------------------------------------ poll + promote

    async def poll_once(self) -> list[Candidate]:
        """Refresh reserves; promote every candidate that qualifies, while slots are free."""
        now = self.clock()
        if now is None or not self.candidates:
            return []
        self.stats["polls"] += 1
        sem = asyncio.Semaphore(8)

        async def read(c: Candidate) -> None:
            async with sem:
                try:
                    raw = await self.rpc.call("eth_call", [{"to": c.pair, "data": abi.SEL_GET_RESERVES}, "latest"])
                    w = abi.words(raw)
                except (*TRANSIENT_ERRORS, RpcError, ValueError, IndexError):
                    self.stats["poll_errors"] += 1
                    return  # no reading: state unchanged
            c.polls += 1
            c.reserve_weth = w[0] if c.weth_is_token0 else w[1]
            if c.reserve_weth > self.min_weth_wei:
                if c.above_since is None:
                    c.above_since = int(now)
            else:
                c.above_since = None

        await asyncio.gather(*(read(c) for c in list(self.candidates.values())))
        eligible = sorted((c for c in self.candidates.values()
                           if c.above_since is not None and now - c.above_since >= self.cfg.promotion_window_s),
                          key=lambda c: c.above_since)  # fmt: skip
        promoted = []
        for c in eligible:
            if len(self.watched()) >= self.cfg.watched_cap:
                break  # fill free slots only
            if c.token in self.watched() or c.token in self.excluded():
                self.candidates.pop(c.token, None)
                continue
            if c.deployer is None:
                c.deployer = await self.resolve_deployer(c.tx_hash, c.pair, c.created_block)
            if self._rugged_deployer(c):
                continue
            ok = c.deployer is not None and await self.promote(c)
            if ok:
                self.candidates.pop(c.token, None)
                self.stats["promotions"] += 1
                self.promoted.append(c)
                promoted.append(c)
                self.emit(f"discovery: PROMOTED {c.symbol} {c.token} (WETH reserve "
                          f"{c.reserve_weth / 1e18:.3f} > {self.cfg.min_weth:.3f} for "
                          f"{now - c.above_since:.0f}s)")  # fmt: skip
            else:
                self.stats["promotion_failures"] += 1
                c.failures += 1
                if c.failures >= _MAX_PROMOTE_FAILURES:
                    self.candidates.pop(c.token, None)
                    self.stats["dropped_failed"] += 1
                    log.warning("discovery: dropped %s %s after %d failed promotions", c.symbol, c.token, c.failures)
        return promoted

    def _rugged_deployer(self, c: Candidate) -> bool:
        """Deployer blacklist from labels: any prior RUGGED label of this deployer skips the promotion."""
        if not self.cfg.blacklist_rugged_deployers or self.rug_history is None or c.deployer is None:
            return False
        prior = self.rug_history(c.deployer)
        if not prior:
            return False
        self.candidates.pop(c.token, None)
        self.stats["blacklisted_rugged_deployer"] += 1
        ref = prior[-1]
        self.emit(f"discovery: BLACKLISTED_DEPLOYER: promotion of {c.symbol} {c.token} skipped: deployer {c.deployer} "
                  f"has {len(prior)} prior RUGGED label(s), latest {ref.get('symbol')} {ref.get('token')} "
                  f"(label #{ref.get('label_id', '?')}, block {ref.get('block_number')})")  # fmt: skip
        return True

    def health(self) -> dict[str, int]:
        return {"candidates": len(self.candidates), "promotions": self.stats["promotions"]}


class Promoter:
    """Adds a promoted candidate to the running monitor: snapshot + tier-1 history +
    locks, then the state, the scorer and the queue (TokenMeta, LockSnapshot)."""

    def __init__(self, rpc: RpcClient, cfg: Config, state, scorer, queue: asyncio.Queue, *, factory: str,
                 lock_monitor=None, emit: Callable[[str], None] = lambda s: log.info("%s", s), tier1=None):  # fmt: skip
        self.rpc, self.cfg, self.state, self.scorer, self.queue = rpc, cfg, state, scorer, queue
        self.factory = factory
        self.tier1 = tier1  # Tier1Runner (event mode): history in the background, the token is watched at once
        self.lock_monitor = lock_monitor
        self.emit = emit

    async def __call__(self, c: Candidate) -> bool:
        w = WatchedToken(c.symbol if c.symbol != "?" else c.token[:8], c.token, c.pair, c.deployer)
        try:
            head = await self.rpc.call("eth_getBlockByNumber", ["latest", False])
            number, head_ts = hex_int(head["number"]), hex_int(head["timestamp"])
            known = self.lock_monitor.known_lockers if self.lock_monitor else frozenset()
            ts, notes = await prepare_token(self.rpc, self.cfg, w, number=number, head_ts=head_ts,
                                            factory=self.factory, known_lockers=known, seen=self.state.seen,
                                            history=self.tier1 is None)  # fmt: skip
        except (*TRANSIENT_ERRORS, RpcError, ValueError, KeyError, TypeError) as e:
            log.warning("promotion of %s %s failed: %s", c.symbol, c.token, e)
            return False
        if ts.token in self.state.tokens:
            return True
        if self.tier1 is not None:
            self.tier1.submit(ts, number, head_ts, priority=0)  # sets tier1_pending: logs captured until merged
        self.state.tokens[ts.token] = ts
        self.scorer.track(ts.token)
        self.state.watch_changed()  # the event listener resubscribes now, not at its next periodic check
        obs: list[Any] = [token_meta(ts, number, head_ts)]
        if self.lock_monitor is not None:
            header = BlockHeader(number, head.get("hash", "0x"), head.get("parentHash", "0x"), head_ts)
            targets = tuple(t for t in self.state.interest().lock_targets if t.token == ts.token)
            try:
                obs += await self.lock_monitor.snapshot_all(targets, header)
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("promotion of %s: lock snapshot failed: %s", c.symbol, e)
        for o in obs:
            await self.queue.put(o)
        for n in notes:
            self.emit(f"history: {n}")
        return True


async def build_discovery(rpc: RpcClient, cfg: Config, state, scorer, queue: asyncio.Queue, *,
                          excluded: Callable[[], set[str]], lock_monitor=None,
                          emit: Callable[[str], None] = lambda s: log.info("%s", s),
                          tier1=None, rug_history: Callable[[str], list[dict]] | None = None,
                          ) -> Discovery | None:  # fmt: skip
    """Discovery wired to a running monitor (None when disabled). Chain time = the engine's clock."""
    if not cfg.discovery.enabled:
        return None
    from .listener.bootstrap import _router_factory

    factory = cfg.discovery.factory or await _router_factory(rpc, cfg.chain.router)
    promoter = Promoter(rpc, cfg, state, scorer, queue, factory=factory, lock_monitor=lock_monitor, emit=emit,
                        tier1=tier1)
    return Discovery(rpc, cfg.discovery, factory=factory, quote_token=cfg.chain.quote_token, router=cfg.chain.router,
                     watched=lambda: set(state.tokens), excluded=excluded, promote=promoter,
                     clock=lambda: state.timestamp or None, emit=emit, rug_history=rug_history)  # fmt: skip


__all__ = ["Candidate", "Discovery", "Promoter", "build_discovery", "decode_symbol"]
