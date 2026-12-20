"""Event-driven listener (the default at 0.2 s blocks).

Subscriptions on the live websocket:
- ONE `logs` subscription for every watched token and pair, with topic0 limited
  to Transfer / Approval / Swap / Mint / Burn / Sync. Logs are buffered per
  block and released in (blockNumber, transactionIndex, logIndex) order,
  grouped into one sender-less Tx per transaction hash.
- ONE `newHeads` subscription, used only as the clock and for gap detection.
  No per-block state is fetched. Logs and heads are separate streams, so the
  logs of block N can arrive just after head N + 1. The clock therefore runs one
  block behind: head H releases every buffered block ≤ H − 2 and then emits the
  BlockHeader of H − 1. The engine always sees all logs of blocks < N before
  the clock reaches N, at a cost of ≈ 0.2 s latency. Within the logs stream
  order is preserved, so a log of block b releases every block < b at once.
- Optionally ONE `alchemy_minedTransactions` subscription filtered to tracked
  senders (deployer, linked wallets, LP holders). It carries the sender, value
  and calldata that logs cannot: plain native transfers for E8 and funding
  links. If the provider refuses it, a TX_FEED_UNAVAILABLE notice is emitted
  once and E8 stays inert.

Watch-set changes (promotion, retirement) never stall the clock. `refresh()` (or the
periodic interest check) opens the new logs subscription at once and drops the old
one. A newly watched address is CAPTURED: its logs, from the new subscription and
from a background ranged fill of the rebuild window [snapshot + 1, head], go to a
side buffer instead of the release path. They are released, in (block, logIndex)
order (late logs for blocks the clock already passed), when the fill is done AND
the token's tier-1 history has been applied (`Interest.held`; the background
rebuild's Tier1Update goes through the consumer queue first). So the new token is
processed exactly as if it had been rebuilt inline at its snapshot block, while
the clock and every other token keep flowing.

The release itself is SLICED so a large backfill never becomes one burst ahead of the
clock: the addresses stay captured while their logs drain, one slice per step, a step
only once the consumer queue is empty (live events in between), each slice at most
`release_max_logs` logs and sized from the measured consumer cost per log to take
≤ `release_step_s`, and at least one header is emitted between two slices (a header
never queues behind more than one slice). Slices end on transaction boundaries. When the remaining captured
logs are all newer than the clock, they join the normal buffer and the capture ends.

Gaps: logs below `synced_to` are known to be complete. After a (re)connect, or
when newHeads skips numbers, [synced_to + 1, head] is fetched with ranged
eth_getLogs through the per-provider range negotiation. Duplicates are dropped
by (block, logIndex). The watchdog: no head for `watchdog_s` → drop the
socket, resubscribe and gap-fill. It fails over to the backup URL after
`failover_after` reconnect cycles that saw no head.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable

from ..types import ZERO_ADDRESS, BlockHeader, Interest, Notice, SwapLog, Tx
from . import abi
from .decode import decode_block_header, decode_log, decode_tx, hex_int
from .history import BudgetExceeded, CallBudget, get_logs_adaptive
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError

log = logging.getLogger(__name__)

LOG_TOPICS = [abi.TOPIC_TRANSFER, abi.TOPIC_APPROVAL, abi.TOPIC_SWAP, abi.TOPIC_MINT, abi.TOPIC_BURN, abi.TOPIC_SYNC]


class StallError(ConnectionError):
    """No new head within the watchdog timeout."""


@dataclass
class _TxBuf:
    index: int
    timestamp: int | None
    logs: list = field(default_factory=list)
    raw_tx: dict | None = None  # from the tx feed: sender, to, value, input


class EventListener:
    def __init__(
        self,
        rpc: RpcClient,
        interest: Callable[[], Interest],
        *,
        start_block: int,
        watchdog_s: float = 30.0,
        failover_after: int = 3,
        backoff: tuple[float, float] = (1.0, 30.0),
        tx_subscription: str = "",
        on_swap: Callable[[str, int, int], None] | None = None,
        gap_rpc: RpcClient | None = None,
        gap_max_calls: int = 5000,
        sender_refresh_s: float = 5.0,
        monotonic: Callable[[], float] = time.monotonic,
        extra_senders: frozenset[str] = frozenset(),
        fill_settle_blocks: int = 5,
        fill_settle_s: float = 2.0,
        release_max_logs: int = 2000,
        release_step_s: float = 0.3,
    ):
        self.rpc = rpc
        self.gap_rpc = gap_rpc or rpc
        self.interest = interest
        self.synced_to = start_block - 1  # every watched log ≤ this block has been emitted
        self.watchdog_s = watchdog_s
        self.failover_after = failover_after
        self._backoff = backoff
        self.tx_subscription = tx_subscription
        self.on_swap = on_swap
        self.gap_max_calls = gap_max_calls
        self.sender_refresh_s = sender_refresh_s
        self._mono = monotonic
        self.latest: BlockHeader | None = None  # last emitted header: the clock for other producers
        self.last_head: int | None = None
        self._held: BlockHeader | None = None  # newest head, emitted once the next head arrives
        self._buf: dict[int, dict[str, _TxBuf]] = defaultdict(dict)
        self._done: dict[int, set[int]] = {}  # block → emitted logIndexes (dedupe window)
        self._pairs: dict[str, str] = {}  # pair → token (Swap triggers)
        self._tx_feed_failed = False
        self._feed_global = False  # provider refused the address filter: whole feed, filtered here
        self.extra_senders = frozenset(a.lower() for a in extra_senders)  # e.g. our own wallet
        self._senders: frozenset[str] = frozenset()  # current feed filter (also applied locally)
        self._events: asyncio.Queue | None = None  # the running cycle's event queue (refresh / fill results)
        self._held_now: frozenset[str] = frozenset()  # Interest.held: tier-1 pending, capture their logs
        self._filling: dict[str, int] = {}  # address → snapshot block, while its rebuild-window fill runs
        self._side: dict[str, dict[tuple[int, int], dict]] = {}  # captured raw logs per address
        self.fill_settle_blocks = fill_settle_blocks  # let the new subscription go live before the fill's upper end
        self.fill_settle_s = fill_settle_s
        self.release_max_logs = max(1, release_max_logs)
        self.release_step_s = release_step_s
        self._draining: set[str] = set()  # released addresses whose captured logs are still draining (captured)
        self._jobs: deque[dict] = deque()  # release jobs: {"addrs", "items": [(block, txi, idx, raw)]}
        self._drain_task: asyncio.Task | None = None
        self._slice = min(250, self.release_max_logs)  # next slice size (adapted to the consumer's cost)
        self._last_slice = 0  # logs emitted by the previous step
        self._out: asyncio.Queue | None = None
        self.stats = {k: 0 for k in ("ws_errors", "stalls", "reconnects", "failovers", "heads", "logs", "txs",
                                     "feed_txs", "gaps", "gap_blocks", "gap_calls", "gap_unfilled", "late_logs",
                                     "removed_logs", "dup_logs", "resubscribes", "feed_dropped", "feed_gap_blocks", "added_fills",
                                     "captured_logs", "released_logs", "fill_errors", "release_steps",
                                     "release_max_slice")}  # fmt: skip

    def refresh(self) -> None:
        """The watch set or a hold changed: re-check the interest now (resubscribe / release)."""
        if self._events is not None:
            self._events.put_nowait(("refresh", None))

    # ------------------------------------------------------------ main loop

    async def run(self, out: asyncio.Queue) -> None:
        delay = self._backoff[0]
        failed_cycles = 0
        while True:
            got_head = False
            events: asyncio.Queue = asyncio.Queue()
            pumps: list[asyncio.Task] = []
            self._events = events
            self._out = out
            try:
                it = self.interest()
                self._pairs = {p: t for t, p in _pairs_of(it)}
                self._held_now = it.held
                pumps.append(asyncio.create_task(self._pump("head", self.rpc.subscribe("newHeads"), events)))
                addresses = it.log_addresses
                log_pump = self._start_logs(addresses, events)
                pumps.append(log_pump)
                senders = it.tracked_senders | self.extra_senders
                feed = self._start_feed(senders, events)
                if feed is not None:
                    pumps.append(feed)
                await self._fill_to_head(out)
                by_lo: dict[int, set[str]] = defaultdict(set)  # fills interrupted by a reconnect: run again
                for a, lo in self._filling.items():
                    by_lo[lo].add(a)
                for lo, group in by_lo.items():
                    pumps.append(self._start_fill(frozenset(group), lo, events))
                self._schedule_drain()  # release jobs interrupted by a reconnect continue
                last_head_at = self._mono()
                last_sender_check = self._mono()

                async def check_interest(events: asyncio.Queue = events, pumps: list = pumps) -> None:
                    nonlocal it, addresses, log_pump, senders, feed
                    it = self.interest()
                    if it.log_addresses != addresses:  # a token was retired or added
                        # new subscription first, then drop the old one: overlap is deduped
                        added = it.log_addresses - addresses
                        addresses, old = it.log_addresses, log_pump
                        self._pairs = {p: t for t, p in _pairs_of(it)}
                        log_pump = self._start_logs(addresses, events)
                        pumps.append(log_pump)
                        old.cancel()
                        pumps.remove(old)
                        self.stats["resubscribes"] += 1
                        log.info("event listener: watch set changed; logs resubscribed (%d addresses)", len(addresses))
                        starts = dict(it.starts)
                        groups: dict[int, set[str]] = defaultdict(set)
                        for a in added:
                            if a in starts:
                                groups[starts[a]].add(a)
                        for lo, group in groups.items():  # the rebuild window, in the background
                            for a in group:
                                self._filling[a] = lo
                            pumps.append(self._start_fill(frozenset(group), lo, events))
                    ended = self._held_now - it.held
                    self._held_now = it.held
                    if ended:
                        self._begin_release(ended)
                    new = it.tracked_senders | self.extra_senders
                    if self.tx_subscription and new != senders and not self._tx_feed_failed:  # tx feed
                        senders = new
                        if self._feed_global:  # unfiltered feed: only the local filter changes
                            self._senders = senders
                            return
                        if feed is not None:
                            feed.cancel()
                            pumps.remove(feed)
                        feed = self._start_feed(senders, events)
                        if feed is not None:
                            pumps.append(feed)

                while True:
                    timeout = self.watchdog_s - (self._mono() - last_head_at)
                    try:
                        kind, item = await asyncio.wait_for(events.get(), max(0.0, timeout))
                    except asyncio.TimeoutError:
                        self.stats["stalls"] += 1
                        raise StallError(f"no new head for {self.watchdog_s:.0f}s") from None
                    if kind == "error":
                        raise item
                    if kind == "feed_error":
                        if feed is not None and feed in pumps:
                            pumps.remove(feed)
                        feed = None
                        if not self._feed_global and not self._tx_feed_failed:
                            # The tier may not support address filtering: take the whole feed, filter locally.
                            log.warning("tx feed %s refused the address filter (%s); subscribing unfiltered and "
                                        "filtering locally", self.tx_subscription, item)  # fmt: skip
                            self._feed_global = True
                            feed = self._start_feed(senders, events)
                            if feed is not None:
                                pumps.append(feed)
                        else:
                            await self._feed_unavailable(item, out)
                        continue
                    if kind == "head":
                        got_head = True
                        failed_cycles = 0
                        delay = self._backoff[0]
                        last_head_at = self._mono()
                        await self._on_head(item, out)
                        if self._mono() - last_sender_check >= self.sender_refresh_s:
                            last_sender_check = self._mono()
                            await check_interest()
                    elif kind == "refresh":
                        last_sender_check = self._mono()
                        await check_interest()
                    elif kind == "filled":
                        task, group, raw, err = item
                        if task in pumps:
                            pumps.remove(task)
                        await self._on_filled(group, raw, err, out)
                    elif kind == "drain":
                        self._drain_task = None
                        await self._drain_step(item, out)
                        self._schedule_drain()
                    elif kind == "log":
                        await self._on_log(item, out)
                    elif kind == "tx":
                        await self._on_feed_tx(item, out)
            except (*TRANSIENT_ERRORS, RpcError) as e:
                self.stats["ws_errors"] += 1
                failed_cycles = 0 if got_head else failed_cycles + 1
                level = logging.ERROR if isinstance(e, StallError) else logging.WARNING
                log.log(level, "event listener: %s; reconnecting in %.0fs (failed cycles: %d)", e, delay, failed_cycles)
                for t in pumps:
                    t.cancel()
                await asyncio.gather(*pumps, return_exceptions=True)
                pumps = []
                reconnect = getattr(self.rpc, "reconnect", None)
                if reconnect is not None:
                    await reconnect()
                    self.stats["reconnects"] += 1
                failover = getattr(self.rpc, "failover", None)
                if failed_cycles >= self.failover_after and failover is not None and failover():
                    self.stats["failovers"] += 1
                    failed_cycles = 0
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._backoff[1])
            finally:
                self._events = None
                for t in pumps:
                    t.cancel()
                if self._drain_task is not None:
                    self._drain_task.cancel()
                    self._drain_task = None

    async def _pump(self, kind: str, sub, events: asyncio.Queue) -> None:
        try:
            async for item in sub:
                events.put_nowait((kind, item))
            events.put_nowait(("error", ConnectionError(f"{kind} subscription ended")))
        except asyncio.CancelledError:
            aclose = getattr(sub, "aclose", None)
            if aclose is not None:
                try:
                    await asyncio.wait_for(aclose(), 2.0)
                except BaseException:  # noqa: BLE001
                    pass
            raise
        except RpcError as e:
            events.put_nowait(("feed_error" if kind == "tx" else "error", e))
        except BaseException as e:  # noqa: BLE001 - surfaced to the main loop
            events.put_nowait(("error", e))

    def _start_logs(self, addresses: frozenset[str], events: asyncio.Queue) -> asyncio.Task:
        if not addresses:  # an empty address filter means ALL logs on the chain: never subscribe that
            return asyncio.create_task(asyncio.Event().wait())
        flt = {"address": sorted(addresses), "topics": [LOG_TOPICS]}
        return asyncio.create_task(self._pump("log", self.rpc.subscribe("logs", flt), events))

    def _start_feed(self, senders: frozenset[str], events: asyncio.Queue) -> asyncio.Task | None:
        self._senders = senders
        if not self.tx_subscription or self._tx_feed_failed or not senders:
            return None
        params: dict[str, Any] = {"includeRemoved": False, "hashesOnly": False}
        if not self._feed_global:
            params["addresses"] = [{"from": a} for a in sorted(senders)[:1000]]
        return asyncio.create_task(self._pump("tx", self.rpc.subscribe(self.tx_subscription, params), events))

    async def _feed_unavailable(self, e: Exception, out: asyncio.Queue) -> None:
        if self._tx_feed_failed:
            return
        self._tx_feed_failed = True
        log.warning("tx feed %s unavailable (%s): E8 and native-transfer links are inert", self.tx_subscription, e)
        token = next(iter(sorted(self._pairs.values())), ZERO_ADDRESS)
        n, ts = (self.latest.number, self.latest.timestamp) if self.latest else (self.synced_to, 0)
        await out.put(Notice(token, n, ts, "TX_FEED_UNAVAILABLE", {"subscription": self.tx_subscription,
                                                                    "error": str(e)[:200]}))  # fmt: skip

    # ------------------------------------------------------------ events

    async def _on_head(self, raw: dict, out: asyncio.Queue) -> None:
        header = decode_block_header(raw)
        self.stats["heads"] += 1
        if self.last_head is not None and header.number <= self.last_head:
            return  # old or repeated head
        if self.last_head is not None and header.number > self.last_head + 1:
            await self._fill(max(self.synced_to + 1, self.last_head + 1), header.number - 1, out)  # skipped heads
        self.last_head = header.number
        await self._release_below(header.number - 1, out)  # blocks ≤ H − 2 are complete
        held, self._held = self._held, header
        if held is not None and held.number < header.number:
            await self._emit_header(held, out)

    async def _emit_header(self, header: BlockHeader, out: asyncio.Queue) -> None:
        if self.latest is None or header.number > self.latest.number:
            self.latest = header
            await out.put(header)

    async def _on_log(self, raw: dict, out: asyncio.Queue) -> None:
        if raw.get("removed"):
            self.stats["removed_logs"] += 1  # reorged out: not rolled back (DESIGN.md §9)
            return
        b, idx = hex_int(raw["blockNumber"]), hex_int(raw.get("logIndex"))
        if self._captured(raw):
            self._capture(raw, b, idx)
            return
        if b <= self.synced_to:
            if idx in self._done.get(b, ()):
                self.stats["dup_logs"] += 1
                return
            self.stats["late_logs"] += 1  # its block was already released: emit on its own
            self._add_log(raw)
            await self._release_block(b, out)
            return
        self._add_log(raw)
        await self._release_below(b, out)  # a log of block b means blocks < b are complete

    def _add_log(self, raw: dict) -> None:
        lg = decode_log(raw)
        if lg is None:
            return
        b = hex_int(raw["blockNumber"])
        h = raw["transactionHash"].lower()
        buf = self._buf[b].get(h)
        if buf is None:
            ts = hex_int(raw["blockTimestamp"]) if raw.get("blockTimestamp") else None
            buf = self._buf[b][h] = _TxBuf(hex_int(raw.get("transactionIndex")), ts)
        if all(x.log_index != lg.log_index for x in buf.logs):
            buf.logs.append(lg)

    async def _on_feed_tx(self, item: Any, out: asyncio.Queue) -> None:
        raw = item.get("transaction", item) if isinstance(item, dict) else None
        if not raw or item.get("removed") or raw.get("blockNumber") is None:
            return
        if str(raw.get("from", "")).lower() not in self._senders:  # unfiltered feed (or a stale filter)
            self.stats["feed_dropped"] += 1
            return
        self.stats["feed_txs"] += 1
        b, h = hex_int(raw["blockNumber"]), raw["hash"].lower()
        if b <= self.synced_to:  # its block was already released: emit on its own (native transfer data only)
            self.stats["late_feed_txs"] = self.stats.get("late_feed_txs", 0) + 1
            await out.put(decode_tx(raw, timestamp=self._stamp(b)))
            return
        buf = self._buf[b].get(h)
        if buf is None:
            buf = self._buf[b][h] = _TxBuf(hex_int(raw.get("transactionIndex")), None)
        buf.raw_tx = raw

    # ------------------------------------------------------------ release

    async def _release_below(self, block: int, out: asyncio.Queue) -> None:
        for b in sorted(x for x in self._buf if x < block):
            await self._release_block(b, out)
        if block - 1 > self.synced_to:
            self.synced_to = block - 1
        cutoff = self.synced_to - 2000
        for b in [x for x in self._done if x < cutoff]:
            del self._done[b]

    async def _release_block(self, b: int, out: asyncio.Queue) -> None:
        txs = self._buf.pop(b, {})
        done = self._done.setdefault(b, set())
        for h, buf in sorted(txs.items(), key=lambda kv: kv[1].index):
            logs = tuple(sorted((lg for lg in buf.logs if lg.log_index not in done), key=lambda lg: lg.log_index))
            if not logs and buf.raw_tx is None:
                continue
            done.update(lg.log_index for lg in logs)
            ts = buf.timestamp or self._stamp(b)
            if buf.raw_tx is not None:
                tx = decode_tx(buf.raw_tx, timestamp=ts, logs=logs)
            else:
                tx = Tx(h, b, buf.index, ts, ZERO_ADDRESS, None, 0, "0x", logs)
            self.stats["txs"] += 1
            self.stats["logs"] += len(logs)
            await out.put(tx)
            if self.on_swap is not None:
                for lg in logs:
                    if isinstance(lg, SwapLog) and lg.address in self._pairs:
                        self.on_swap(self._pairs[lg.address], b, ts)

    def _stamp(self, b: int) -> int:
        if self.latest is None:
            return 0
        return int(self.latest.timestamp - max(0, self.latest.number - b) * 0.2)

    # ------------------------------------------------------------ gaps

    async def _fill_to_head(self, out: asyncio.Queue) -> None:
        """After (re)subscribing: fetch every watched log since synced_to, then the head header."""
        head_raw = await self.rpc.call("eth_getBlockByNumber", ["latest", False])
        if head_raw is None:
            raise ConnectionError("node returned no head")
        header = decode_block_header(head_raw)
        await self._fill(self.synced_to + 1, header.number, out)
        await self._release_below(header.number + 1, out)
        await self._emit_header(header, out)
        self.last_head = max(self.last_head or 0, header.number)
        self._held = None

    async def _fetch(self, addresses: frozenset[str], lo: int, hi: int) -> list[dict]:
        """Watched logs in [lo, hi] for `addresses` via ranged eth_getLogs (negotiated span, gap budget)."""
        if not addresses:  # an empty filter would return every log on the chain
            return []
        self.stats["gaps"] += 1
        flt = {"address": sorted(addresses), "topics": [LOG_TOPICS]}
        budget = CallBudget(self.gap_max_calls)
        try:
            raw = await get_logs_adaptive(self.gap_rpc, flt, lo, hi, budget=budget)
        except BudgetExceeded:
            self.stats["gap_unfilled"] += hi - lo + 1
            log.error("gap [%d, %d] exceeds the gap budget (%d calls): those blocks are not replayed",
                      lo, hi, self.gap_max_calls)  # fmt: skip
            raw = []
        finally:
            self.stats["gap_calls"] += budget.used
        self.stats["gap_blocks"] += hi - lo + 1
        if self.tx_subscription and not self._tx_feed_failed:  # mined txs are NOT refetched for a gap
            self.stats["feed_gap_blocks"] += hi - lo + 1
            log.info("gap [%d, %d]: logs refetched; mined txs of tracked senders are not (E8 and native "
                     "transfer links blind for %d blocks)", lo, hi, hi - lo + 1)  # fmt: skip
        return raw

    def _buffer_new(self, raw: list[dict]) -> None:
        for r in raw:
            if r.get("removed"):
                continue
            b, idx = hex_int(r["blockNumber"]), hex_int(r.get("logIndex"))
            if self._captured(r):
                self._capture(r, b, idx)
                continue
            if idx in self._done.get(b, ()):
                self.stats["dup_logs"] += 1
                continue
            self._add_log(r)

    async def _fill(self, lo: int, hi: int, out: asyncio.Queue) -> None:
        if hi < lo:
            return
        self._buffer_new(await self._fetch(self.interest().log_addresses, lo, hi))
        for b in sorted(x for x in self._buf if x <= hi):
            await self._release_block(b, out)
        if hi > self.synced_to:
            self.synced_to = hi

    # ------------------------------------------------------------ capture (new / held addresses)

    def _captured(self, raw: dict) -> bool:
        a = str(raw.get("address", "")).lower()
        return a in self._held_now or a in self._filling or a in self._draining

    def _capture(self, raw: dict, b: int, idx: int) -> None:
        a = str(raw.get("address", "")).lower()
        side = self._side.setdefault(a, {})
        if (b, idx) not in side:
            side[(b, idx)] = raw
            self.stats["captured_logs"] += 1

    def _start_fill(self, group: frozenset[str], lo: int, events: asyncio.Queue) -> asyncio.Task:
        """Background fill of [lo + 1, head] for newly watched addresses. The upper end is taken once
        the new subscription has had `fill_settle_blocks` heads to go live; overlap is deduped."""
        self.stats["added_fills"] += 1

        async def go() -> None:
            loop = asyncio.get_running_loop()
            start, t0 = self.last_head or self.synced_to, loop.time()
            while (self.last_head or 0) < start + self.fill_settle_blocks and loop.time() - t0 < self.fill_settle_s:
                await asyncio.sleep(0.05)
            hi = self.last_head if self.last_head is not None else self.synced_to
            raw, err = [], None
            try:
                if hi >= lo + 1:
                    raw = await self._fetch(group, lo + 1, hi)
            except (*TRANSIENT_ERRORS, RpcError) as e:
                err = e
            events.put_nowait(("filled", (asyncio.current_task(), group, raw, err)))

        return asyncio.create_task(go())

    async def _on_filled(self, group: frozenset[str], raw: list[dict], err: Exception | None,
                         out: asyncio.Queue) -> None:  # fmt: skip
        if err is not None:
            self.stats["fill_errors"] += 1
            log.error("rebuild-window fill for %d new address(es) failed (%s): their logs since the snapshot "
                      "are not replayed", len(group), err)  # fmt: skip
        self._buffer_new(raw)  # still captured: lands in the side buffer, deduped against the subscription
        for a in group:
            self._filling.pop(a, None)
        self._begin_release(group)

    def _begin_release(self, addrs: frozenset[str]) -> None:
        """Addresses no longer held or filling: queue their captured logs for the sliced release.
        They stay captured (new logs keep landing in the side buffer) until the job is done."""
        ready = frozenset(a for a in addrs if a not in self._held_now and a not in self._filling
                          and a not in self._draining)  # fmt: skip
        if not ready:
            return
        self._draining |= ready
        self._jobs.append({"addrs": ready, "items": []})
        self._schedule_drain()

    def _schedule_drain(self) -> None:
        """One release step as soon as the consumer has caught up (its queue is empty)."""
        if not self._jobs or self._drain_task is not None or self._events is None or self._out is None:
            return
        events, out = self._events, self._out
        loop = asyncio.get_running_loop()
        t0 = loop.time()  # now, not when the task first runs: the consumer may chew the slice before that
        n0 = self.latest.number if self.latest is not None else None

        async def wait_idle() -> None:
            while out.qsize() > 0:  # the consumer is still on the previous slice
                await asyncio.sleep(0.005)
            cost = loop.time() - t0
            # at least one clock tick between two slices: a header never waits behind more than one
            while n0 is not None and self.latest is not None and self.latest.number <= n0:
                await asyncio.sleep(0.005)
            events.put_nowait(("drain", cost))

        self._drain_task = asyncio.create_task(wait_idle())

    async def _drain_step(self, waited: float, out: asyncio.Queue) -> None:
        """Release one slice of the oldest job: logs of blocks the clock passed, in (block, txIndex,
        logIndex) order, whole transactions only. Ends the job once the rest is newer than the clock."""
        if self._last_slice and waited > 0:  # the consumer's cost per log, from the previous slice
            per_log = waited / self._last_slice
            self._slice = int(min(self.release_max_logs, max(10, self.release_step_s / per_log)))
        self._last_slice = 0
        if not self._jobs:
            return
        job = self._jobs[0]
        fresh = []
        for a in job["addrs"]:
            fresh.extend((self._side.pop(a, None) or {}).values())
        if fresh:
            job["items"].extend((hex_int(r["blockNumber"]), hex_int(r.get("transactionIndex")),
                                 hex_int(r.get("logIndex")), r) for r in fresh)  # fmt: skip
            job["items"].sort(key=lambda x: x[:3])
        items = job["items"]
        k = 0
        while k < len(items) and items[k][0] <= self.synced_to:
            k += 1
            if k >= self._slice and (k == len(items) or items[k][:2] != items[k - 1][:2]):
                break  # slice full, at a transaction boundary
        batch, job["items"] = items[:k], items[k:]
        self.stats["release_steps"] += 1
        self.stats["release_max_slice"] = max(self.stats["release_max_slice"], k)
        self.stats["released_logs"] += len(batch)
        for b, _, idx, r in batch:
            if idx in self._done.get(b, ()):
                self.stats["dup_logs"] += 1
                continue
            self.stats["late_logs"] += 1
            self._add_log(r)
            self._last_slice += 1
        for b in sorted(x for x in self._buf if x <= self.synced_to):
            await self._release_block(b, out)
        rest = job["items"]
        if not rest or rest[0][0] > self.synced_to:  # caught up with the clock: back to the live path
            for _, _, _, r in rest:
                self._add_log(r)
            self.stats["released_logs"] += len(rest)
            self._draining -= job["addrs"]
            self._jobs.popleft()


def _pairs_of(it: Interest) -> list[tuple[str, str]]:
    return [(t.token, t.pair) for t in it.canary_targets]


# ---------------------------------------------------------------- canary + snapshots


class CanaryScheduler:
    """E9 readings on a time cadence (`interval_s`) plus one immediate reading per
    Swap on a watched pair (at most one per token and block). Readings older than
    the last one emitted for a token are dropped, so E9 never compares backwards."""

    def __init__(self, probe, targets: Callable[[], tuple], clock: Callable[[], BlockHeader | None], *,
                 interval_s: float = 5.0):  # fmt: skip
        self.probe = probe
        self.targets = targets
        self.clock = clock
        self.interval_s = interval_s
        self._triggers: asyncio.Queue = asyncio.Queue()
        self._last_block: dict[str, int] = {}
        self._pending: set[tuple[str, int]] = set()
        self.stats = {"cadence_readings": 0, "swap_readings": 0, "stale_readings": 0, "canary_cycles": 0}

    def on_swap(self, token: str, block: int, timestamp: int) -> None:
        if (token, block) not in self._pending:
            self._pending.add((token, block))
            self._triggers.put_nowait((token, block, timestamp))

    async def run(self, out: asyncio.Queue) -> None:
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        while True:
            try:
                token, block, ts = await asyncio.wait_for(self._triggers.get(), max(0.0, next_at - loop.time()))
            except asyncio.TimeoutError:
                next_at = loop.time() + self.interval_s
                head = self.clock()
                if head is not None:
                    self.stats["canary_cycles"] += 1  # HEALTH canary_drop_rate = no-reading drops per cadence cycle
                    for r in await self.probe.read_all(self.targets(), head):
                        await self._emit(r, out, "cadence_readings")
                continue
            self._pending.discard((token, block))
            target = next((t for t in self.targets() if t.token == token), None)
            if target is None:
                continue
            r = await self.probe.read(target, BlockHeader(block, "0x", "0x", ts))
            if r is not None:
                await self._emit(r, out, "swap_readings")

    async def _emit(self, r, out: asyncio.Queue, counter: str) -> None:
        if r.block_number <= self._last_block.get(r.token, -1):
            self.stats["stale_readings"] += 1
            return
        self._last_block[r.token] = r.block_number
        self.stats[counter] += 1
        await out.put(r)


class Snapshotter:
    """Every `interval_s`: router-allowance re-check (canary) and lock-monitor tick."""

    def __init__(self, *, interval_s: float, clock: Callable[[], BlockHeader | None], interest: Callable[[], Interest],
                 probe=None, lock_monitor=None):  # fmt: skip
        self.interval_s = interval_s
        self.clock = clock
        self.interest = interest
        self.probe = probe
        self.lock_monitor = lock_monitor
        self.stats = {"snapshots": 0}

    async def run(self, out: asyncio.Queue) -> None:
        while True:
            head = self.clock()
            if head is not None:
                try:
                    await self.tick(head, out)
                except (*TRANSIENT_ERRORS, RpcError) as e:
                    log.warning("snapshot @%d failed: %s", head.number, e)
            await asyncio.sleep(self.interval_s)

    async def tick(self, head: BlockHeader, out: asyncio.Queue) -> None:
        it = self.interest()
        if self.probe is not None:
            await self.probe.refresh_allowances(it.canary_targets, head)
        if self.lock_monitor is not None:
            for o in await self.lock_monitor.on_block(head, it):
                await out.put(o)
        self.stats["snapshots"] += 1
