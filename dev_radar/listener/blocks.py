"""New-head subscriber: emits BlockHeader, relevant Txs and canary readings per block.

Watchdog: if no head arrives for `stall_timeout_s`, the listener forces a
reconnect, resubscribes and gap-fills from the last processed block to the
node's head. A reconnect cycle that ends without a single head counts as
failed. After `failover_after` failed cycles in a row it switches the RPC to
the backup URL, if one is configured.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable

from ..types import Interest, Observation
from .canary import CanaryProbe
from .decode import build_block_txs, decode_block_header, hex_int
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError

log = logging.getLogger(__name__)


class StallError(ConnectionError):
    """No new head within the watchdog timeout."""


class BlockListener:
    def __init__(
        self,
        rpc: RpcClient,
        interest: Callable[[], Interest],
        *,
        canary: CanaryProbe | None = None,
        hooks: list | None = None,
        confirmations: int = 0,
        start_block: int | None = None,
        backoff: tuple[float, float] = (1.0, 30.0),
        stall_timeout_s: float = 90.0,
        failover_after: int = 3,
    ):
        self.rpc = rpc
        self.interest = interest
        self.canary = canary
        self.hooks = hooks or []  # objects with `async on_block(header, interest) -> list[Observation]`
        self.confirmations = confirmations
        self.last_number: int | None = None if start_block is None else start_block - 1
        self.last_hash: str | None = None
        self._backoff = backoff
        self.stall_timeout_s = stall_timeout_s
        self.failover_after = failover_after
        self.stats = {"ws_errors": 0, "stalls": 0, "reconnects": 0, "failovers": 0, "gap_filled": 0}

    async def run(self, out: asyncio.Queue) -> None:
        delay = self._backoff[0]
        failed_cycles = 0
        recovering = False
        while True:
            got_head = False
            heads = self.rpc.subscribe("newHeads")
            try:
                if recovering:  # gap-fill to the node's head without waiting for the next newHeads
                    before = self.last_number
                    await self.catch_up(hex_int(await self.rpc.call("eth_blockNumber", [])) - self.confirmations, out)
                    if before is not None and self.last_number is not None:
                        self.stats["gap_filled"] += self.last_number - before
                    recovering = False
                while True:
                    try:
                        head = await asyncio.wait_for(heads.__anext__(), self.stall_timeout_s)
                    except StopAsyncIteration:
                        raise ConnectionError("newHeads subscription ended") from None
                    except asyncio.TimeoutError:
                        self.stats["stalls"] += 1
                        raise StallError(f"no new block for {self.stall_timeout_s:.0f}s") from None
                    got_head = True
                    failed_cycles = 0
                    await self.catch_up(hex_int(head["number"]) - self.confirmations, out)
                    delay = self._backoff[0]
            except (*TRANSIENT_ERRORS, RpcError) as e:
                self.stats["ws_errors"] += 1
                failed_cycles = 0 if got_head else failed_cycles + 1
                level = logging.ERROR if isinstance(e, StallError) else logging.WARNING
                log.log(level, "block listener: %s; reconnecting in %.0fs (failed cycles: %d)", e, delay, failed_cycles)
                await self._aclose(heads)
                reconnect = getattr(self.rpc, "reconnect", None)
                if reconnect is not None:
                    await reconnect()
                    self.stats["reconnects"] += 1
                failover = getattr(self.rpc, "failover", None)
                if failed_cycles >= self.failover_after and failover is not None and failover():
                    self.stats["failovers"] += 1
                    failed_cycles = 0
                recovering = True
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._backoff[1])

    @staticmethod
    async def _aclose(gen) -> None:
        aclose = getattr(gen, "aclose", None)
        if aclose is not None:
            try:
                await asyncio.wait_for(aclose(), 3.0)
            except BaseException:  # noqa: BLE001 - the socket is being dropped anyway
                pass

    async def catch_up(self, target: int, out: asyncio.Queue) -> None:
        """Process every block up to `target`, filling gaps left by missed heads."""
        if self.last_number is None:
            self.last_number = target - 1
        while self.last_number < target:
            n = self.last_number + 1
            for obs in await self.fetch_block(n):
                await out.put(obs)
            # Wait for the engine to apply block n so block n+1 is filtered with
            # the interest set it produced (e.g. a wallet linked in block n).
            await out.join()
            self.last_number = n

    async def fetch_block(self, number: int) -> list[Observation]:
        raw = await self.rpc.call("eth_getBlockByNumber", [hex(number), True])
        if raw is None:
            raise ConnectionError(f"block {number} not yet available from node")
        header = decode_block_header(raw)
        if self.last_hash is not None and header.parent_hash != self.last_hash:
            log.warning("reorg detected at block %d (parent hash mismatch); not rolled back", number)

        interest = self.interest()
        raw_logs = []
        if interest.log_addresses:
            raw_logs = await self.rpc.call(
                "eth_getLogs",
                [{"blockHash": header.hash, "address": sorted(interest.log_addresses)}],
            )
        txs = build_block_txs(raw, raw_logs or [], interest.tracked_senders)
        readings = (
            await self.canary.read_all(interest.canary_targets, header) if self.canary else []
        )
        extra = []
        for hook in self.hooks:
            extra += await hook.on_block(header, interest)
        self.last_hash = header.hash
        return [header, *txs, *readings, *extra]
