"""Pending-transaction subscriber.

Note: on Base / OP-stack chains the sequencer mempool is private, so this
stream is nearly empty there. On L1 it misses private order flow.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import OrderedDict
from typing import Any, Callable, Mapping

from ..types import Interest, Tx
from .decode import decode_tx
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError

log = logging.getLogger(__name__)


class MempoolListener:
    def __init__(
        self,
        rpc: RpcClient,
        interest: Callable[[], Interest],
        *,
        full_tx: bool = True,
        clock: Callable[[], float] = time.time,
        seen_size: int = 50_000,
        backoff: tuple[float, float] = (1.0, 30.0),
    ):
        self.rpc = rpc
        self.interest = interest
        self.full_tx = full_tx
        self.clock = clock
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._seen_size = seen_size
        self._backoff = backoff

    async def run(self, out: asyncio.Queue) -> None:
        delay = self._backoff[0]
        params = (True,) if self.full_tx else ()
        while True:
            try:
                async for item in self.rpc.subscribe("newPendingTransactions", *params):
                    raw = item if isinstance(item, dict) else await self._fetch(item)
                    tx = self.accept(raw) if raw else None
                    if tx is not None:
                        await out.put(tx)
                    delay = self._backoff[0]
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("mempool listener: %s; retrying in %.0fs", e, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._backoff[1])

    async def _fetch(self, tx_hash: str) -> dict | None:
        try:
            return await self.rpc.call("eth_getTransactionByHash", [tx_hash])
        except RpcError:
            return None

    def accept(self, raw: Mapping[str, Any]) -> Tx | None:
        """Normalize a pending tx if it is relevant and not seen before."""
        if raw.get("blockNumber"):  # already mined by the time we fetched it
            return None
        h = raw["hash"].lower()
        if h in self._seen:
            return None
        interest = self.interest()
        to = (raw.get("to") or "").lower()
        if to not in interest.call_targets and raw["from"].lower() not in interest.tracked_senders:
            return None
        self._seen[h] = None
        if len(self._seen) > self._seen_size:
            self._seen.popitem(last=False)
        return decode_tx(raw, timestamp=int(self.clock()), pending=True)
