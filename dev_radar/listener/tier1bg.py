"""Background tier-1 history (event mode): start-up tokens and promotions.

The token joins the watch set as a bare snapshot at block N (`tier1_pending`), so
the event listener subscribes to it at once and CAPTURES its logs. This runner
then rebuilds its history up to N (history.rebuild: creation search, the last
`tier1_s` of token + pair logs, unbroken coverage newest-first, own call budget),
re-reads the exact LP balances at N, and queues one Tier1Update. The consumer
applies it (merge into the pure snapshot, the same rules as the old inline
merge), which clears the hold. The listener then releases the captured logs in
order. Neither the clock nor any other token waits for it.

One worker, priority order: promotions before start-up tokens. On the live
websocket every call is paced (`history.bg_min_interval_s`) so the history never
competes with the live path for the provider's rate limit. A failure still
queues a Tier1Update (with `error`), so a hold is always released.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import time
from typing import Callable

from ..config import Config
from ..state import ChainState, TokenState
from ..types import ZERO_ADDRESS, Tier1Update
from .bootstrap import _MAX_LP_CANDIDATES, _balances
from .history import rebuild
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError
from .tier2 import Paced

log = logging.getLogger(__name__)

PROMOTION, STARTUP = 0, 1


class Tier1Runner:
    def __init__(self, rpc: RpcClient, cfg: Config, state: ChainState, out: asyncio.Queue, *, factory: str,
                 history_rpc: RpcClient | None = None,
                 emit: Callable[[str], None] = lambda s: log.info("%s", s)):  # fmt: skip
        self.rpc, self.cfg, self.state, self.out = rpc, cfg, state, out
        self.factory = factory
        self.hist_rpc = history_rpc or Paced(rpc, cfg.history.bg_min_interval_s)
        self.emit = emit
        self._jobs: asyncio.PriorityQueue = asyncio.PriorityQueue()
        self._seq = itertools.count()
        self._worker: asyncio.Task | None = None
        self.stats = {"queued": 0, "done": 0, "failed": 0, "calls": 0}
        self.durations: list[float] = []

    def submit(self, ts: TokenState, number: int, head_ts: int, *, priority: int = STARTUP) -> None:
        ts.tier1_pending = True
        self.stats["queued"] += 1
        self._jobs.put_nowait((priority, next(self._seq), ts, number, head_ts))
        if self._worker is None or self._worker.done():
            self._worker = asyncio.get_running_loop().create_task(self._work())

    @property
    def pending(self) -> int:
        return self._jobs.qsize() + (1 if self._worker is not None and not self._worker.done() else 0)

    async def _work(self) -> None:
        while not self._jobs.empty():
            _, _, ts, number, head_ts = self._jobs.get_nowait()
            if self.state.tokens.get(ts.token) is not ts:  # retired (or replaced) meanwhile
                continue
            await self.out.put(await self.run_one(ts, number, head_ts))

    async def run_one(self, ts: TokenState, number: int, head_ts: int) -> Tier1Update:
        t0 = time.monotonic()
        limit = (self.cfg.history.max_seconds or 600) + 120  # rebuild has its own budget; this is a backstop
        try:
            upd = await asyncio.wait_for(self._rebuild(ts, number, head_ts), limit)
            self.stats["done"] += 1
        except (*TRANSIENT_ERRORS, RpcError, ValueError, KeyError, TypeError, asyncio.TimeoutError) as e:
            self.stats["failed"] += 1
            log.warning("tier 1 %s: background rebuild failed (%s); releasing its logs without history",
                        ts.watch.symbol, e)  # fmt: skip
            self.emit(f"{ts.watch.symbol}: tier-1 history FAILED ({e}); watching from the snapshot only")
            upd = Tier1Update(ts.token, self.state.block_number, self.state.timestamp, number, None, False, None, None,
                              None, (), (), (), (), (), (), (), (), 0, error=str(e)[:200])  # fmt: skip
        self.durations.append(time.monotonic() - t0)
        return upd

    async def _rebuild(self, ts: TokenState, number: int, head_ts: int) -> Tier1Update:
        cfg, st = self.cfg, self.state
        hist = await rebuild(
            self.hist_rpc, ts.watch, token_is_token0=ts.token_is_token0, factory=self.factory,
            quote=cfg.chain.quote_token, router=cfg.chain.router, head=number, head_ts=head_ts, cfg=cfg.history,
            max_depth=cfg.linking.max_depth, block_time_s=cfg.chain.block_time_s, known_lockers=st.known_lockers,
            seen=st.seen,
        )  # fmt: skip
        self.stats["calls"] += hist.log_calls
        cands = [a for a in hist.lp_candidates if a not in (ZERO_ADDRESS, ts.pair)][:_MAX_LP_CANDIDATES]
        exact = await _balances(self.rpc, ts.pair, cands, hex(number)) if cands else {}
        h, full = hist.state, hist.complete
        lp_replayed = tuple(sorted((a, b) for a, b in (h.lp_balances.items() if h else ()) if b > 0 and a not in cands))
        upd = Tier1Update(
            token=ts.token, block_number=st.block_number, timestamp=st.timestamp, snapshot_block=number,
            from_block=hist.backfill.covered_from if hist.backfill else None, complete=full and h is not None,
            pair_created_block=hist.pair_created_block, pair_created_ts=hist.pair_created_ts,
            token_created_block=hist.token_created_block, lp_holders=tuple(sorted(exact.items())),
            lp_replayed=lp_replayed,
            balances=tuple(sorted((a, b) for a, b in h.balances.items() if b > 0)) if full and h else (),
            first_seen=tuple(sorted(h.first_seen_ts.items())) if full and h else (),
            linked=tuple(sorted(h.linked.items())) if full and h else (),
            sold=tuple(sorted(h.sold)) if full and h else (),
            receipts=tuple((r.timestamp, r.block, r.wallet, r.amount) for r in h.receipts) if full and h else (),
            sells=tuple((w, s.timestamp, s.block, s.amount, s.balance_before) for w, q in sorted(h.sells.items())
                        for s in q) if full and h else (),
            calls=hist.log_calls,
        )  # fmt: skip
        sym = ts.watch.symbol
        for n in hist.notes:
            self.emit(f"{sym}: {n}")
        self.emit(f"{sym}: pair created @ {hist.pair_created_block}, token created @ {hist.token_created_block}, "
                  f"history {'complete' if upd.complete else 'partial'} ({hist.log_calls} getLogs calls, "
                  f"background)")  # fmt: skip
        return upd


__all__ = ["PROMOTION", "STARTUP", "Tier1Runner"]
