"""E9 canary probe: read-only simulation of OUR exit, once per block per token.

Transport problems (timeouts, node behind, missing state) produce no reading at
all. Only EVM reverts count as reverts, so a flaky node can never fake a trap.

With the sell simulation on, our router allowance is re-checked every block. If
it no longer covers our balance, every simulated sell would revert for the wrong
reason. The canary is then disabled for that token: the reading is emitted with
disabled_reason="allowance_short" (logged, never scored, resets E9's baseline),
with a loud log line on each change between short and restored.
"""

from __future__ import annotations

import asyncio
import logging

from ..types import BlockHeader, CanaryReading, CanaryTarget
from . import abi
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError

log = logging.getLogger(__name__)


class _Reverted(Exception):
    pass


class CanaryProbe:
    def __init__(
        self,
        rpc: RpcClient,
        *,
        router: str,
        quote_token: str,
        our_wallet: str | None,
        simulate_sell: bool,
        allowance_per_read: bool = True,
    ):
        self.rpc = rpc
        self.router = router
        self.quote_token = quote_token
        self.our_wallet = our_wallet
        self.simulate_sell = simulate_sell and our_wallet is not None
        self._warned_baseline: set[str] = set()
        self.allowance_short: set[str] = set()
        # True: re-check the allowance on every reading (block mode). False: refresh_allowances() on the
        # snapshot cadence decides, and readings use that verdict (event mode).
        self.allowance_per_read = allowance_per_read
        self.stats = {"readings": 0, "no_reading": 0, "disabled": 0}

    async def read_all(self, targets: tuple[CanaryTarget, ...], header: BlockHeader) -> list[CanaryReading]:
        results = await asyncio.gather(*(self.read(t, header) for t in targets))
        return [r for r in results if r is not None]

    async def read(self, t: CanaryTarget, header: BlockHeader) -> CanaryReading | None:
        tag = hex(header.number)
        try:
            balance, reserves = await asyncio.gather(self._our_balance(t.token, tag), self._reserves(t, tag))
            amount_in = balance or t.fallback_amount or (reserves[0] // 1000 if reserves else 0)
            if amount_in <= 0:
                return None
            short = t.token in self.allowance_short
            if self.simulate_sell and balance and self.allowance_per_read:
                allowance = await self._allowance(t.token, tag)
                short = allowance < balance
                self._set_short(t.token, short, allowance, balance)
            if self.simulate_sell and balance and short:
                self.stats["disabled"] += 1
                return CanaryReading(
                        token=t.token, block_number=header.number, timestamp=header.timestamp,
                        amount_in=balance, quote_out=None, sell_reverted=None,
                        reserve_token=reserves[0] if reserves else None,
                        reserve_quote=reserves[1] if reserves else None,
                        disabled_reason="allowance_short",
                    )  # fmt: skip
            path = [t.token, self.quote_token]
            calls = [self._quote(amount_in, path, tag)]
            if self.simulate_sell and balance:  # can only simulate selling what we hold
                calls.append(self._sell_reverts(amount_in, path, header, tag))
            results = await asyncio.gather(*calls)
            quote_out = results[0]
            sell_reverted = results[1] if len(results) > 1 else None
        except (*TRANSIENT_ERRORS, RpcError) as e:
            self.stats["no_reading"] += 1
            log.warning("canary %s @%d: no reading (%s)", t.token, header.number, e)
            return None
        self.stats["readings"] += 1

        if sell_reverted and t.token not in self._warned_baseline:
            self._warned_baseline.add(t.token)
            log.warning(
                "canary %s: simulated sell reverts. Expected on the first block if our wallet "
                "has not approved the router; otherwise a possible trap.",
                t.token,
            )
        return CanaryReading(
            token=t.token,
            block_number=header.number,
            timestamp=header.timestamp,
            amount_in=amount_in,
            quote_out=quote_out,
            sell_reverted=sell_reverted,
            reserve_token=reserves[0] if reserves else None,
            reserve_quote=reserves[1] if reserves else None,
        )

    async def refresh_allowances(self, targets: tuple[CanaryTarget, ...], header: BlockHeader) -> None:
        """Snapshot-cadence allowance re-check (event mode). A node error leaves the verdict unchanged."""
        if not self.simulate_sell:
            return
        tag = hex(header.number)
        for t in targets:
            try:
                balance = await self._our_balance(t.token, tag)
                if not balance:
                    continue
                allowance = await self._allowance(t.token, tag)
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("allowance re-check %s @%d failed: %s", t.token, header.number, e)
                continue
            self._set_short(t.token, allowance < balance, allowance, balance)

    async def _eth_call(self, to: str, data: str, tag: str, sender: str | None = None) -> str:
        tx = {"to": to, "data": data}
        if sender:
            tx["from"] = sender
        try:
            return await self.rpc.call("eth_call", [tx, tag])
        except RpcError as e:
            if e.is_revert:
                raise _Reverted(e.message) from e
            raise

    async def _our_balance(self, token: str, tag: str) -> int:
        if not self.our_wallet:
            return 0
        data = abi.encode_call(abi.SEL_BALANCE_OF, ["address"], [self.our_wallet])
        try:
            return abi.decode_uint(await self._eth_call(token, data, tag))
        except _Reverted:
            return 0

    async def _allowance(self, token: str, tag: str) -> int:
        data = abi.encode_call(abi.SEL_ALLOWANCE, ["address", "address"], [self.our_wallet, self.router])
        try:
            return abi.decode_uint(await self._eth_call(token, data, tag))
        except _Reverted:
            return 0

    def _set_short(self, token: str, short: bool, allowance: int, balance: int) -> None:
        if short and token not in self.allowance_short:
            self.allowance_short.add(token)
            log.error(
                "\n%s\n!!! CANARY DISABLED for %s: router allowance %d < our balance %d.\n"
                "!!! E9 is OFF for this token until the allowance is restored (approve the router again).\n%s",
                "!" * 78, token, allowance, balance, "!" * 78,
            )
        elif not short and token in self.allowance_short:
            self.allowance_short.discard(token)
            log.warning("canary re-enabled for %s: allowance %d covers balance %d", token, allowance, balance)

    async def _reserves(self, t: CanaryTarget, tag: str) -> tuple[int, int] | None:
        try:
            r0, r1 = abi.words(await self._eth_call(t.pair, abi.SEL_GET_RESERVES, tag))[:2]
        except _Reverted:
            return None
        return (r0, r1) if t.token_is_token0 else (r1, r0)

    async def _quote(self, amount_in: int, path: list[str], tag: str) -> int | None:
        data = abi.encode_call(abi.SEL_GET_AMOUNTS_OUT, ["uint256", "address[]"], [amount_in, path])
        try:
            return abi.decode_uint_array(await self._eth_call(self.router, data, tag))[-1]
        except _Reverted:
            return None

    async def _sell_reverts(self, amount_in: int, path: list[str], header: BlockHeader, tag: str) -> bool:
        data = abi.encode_call(
            abi.SEL_SWAP_FOT,
            ["uint256", "uint256", "address[]", "address", "uint256"],
            [amount_in, 0, path, self.our_wallet, header.timestamp + 3600],
        )
        try:
            await self._eth_call(self.router, data, tag, sender=self.our_wallet)
        except _Reverted:
            return True
        return False
