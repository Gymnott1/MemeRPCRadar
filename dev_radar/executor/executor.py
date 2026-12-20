"""Position protection: on EXIT_NOW, sell our whole balance of that token.

Flow for an EXIT_NOW transition (`submit` decides synchronously, `_execute` runs as a task):

  rails (synchronous, before any await, so two submits can never both pass):
    never the quote token · one fire per transition (duplicate → dropped) ·
    at most one sell per token per `cooldown_s` (wall clock; rebuilt from the store)
  reorg guard (before anything is built): the trigger evidence must be `reorg_confirm_blocks`
    deep (fresh evidence waits for it) and its tx must still be canonical: a receipt exists and,
    for log-derived evidence, it holds a log of the token or its pair. E9 (canary state read) is
    exempt. Vanished evidence → `dismissed_reorg`, nothing sent, cooldown released.
  build (the canary's proven path: same router, same function, same [token, quote] path):
    balanceOf(wallet) → allowance(wallet, router) ≥ balance → getAmountsOut(balance) →
    amountOutMin = quote × (1 − slippage) → swapExactTokensForTokensSupportingFeeOnTransferTokens(
      balance, amountOutMin, [token, quote], wallet, decision time + deadline_s)
    → eth_call simulation from the wallet (a revert is not sent)
  gas: eth_estimateGas × gas_multiplier; maxFee = max(base fee of recent heads) ×
       base_fee_multiplier + tip (eth_maxPriorityFeePerGas, else config), capped at max_fee_cap_gwei
  value gate (after the fresh quote Q and the gas estimate): G = gas × (latest base fee + tip) + the
       OP-stack L1 data fee (GasPriceOracle.getL1Fee of the unsigned tx). Q < G × value_margin →
       `skipped_no_value`: nothing is sent, the tokens are kept and go on the REVIVAL WATCH (quote
       every revival_poll_s, logged as canary rows; a LOUD alert when Q crosses back above the
       gate; never an automatic buy). Per sell, on the live quote: a partial drain still exits.
       Q is in quote-token wei and G in native wei: the comparison assumes the quote token is the
       wrapped native token (WETH on Base).
  send: dry-run (default) logs and stores the exact tx; live (`--execute`) signs it with the
        position key (DEV_RADAR_EXECUTOR_KEY, never logged) and eth_sendRawTransaction.
  after a send: poll the receipt until mined or the tx deadline passed. Mined → `mined` with the
        block, gas paid, amount out and realized slippage against the quote at decision.
        Reverted / expired → loud alert and (if `rebroadcast`) ONE more attempt with a fresh quote,
        fresh gas (an expired tx is replaced at the same nonce with a fee bump) and a new deadline.

Nominal dry-run (smoke gate only, never live): when the wallet holds none of the token (or no
wallet is configured), the tx is still built for the canary's own probe amount so the exact
calldata and gas can be shown. The record says `nominal`; simulation and gas estimation are
skipped (a sell of tokens we do not hold would revert for that reason alone).

Every decision is stored (`executions` table, append-only) with the transition and its evidence
snapshot. The executor never approves anything: the router approval is a one-time operator step.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from typing import Any, Callable

from ..config import ConfigError, ExecutorConfig
from ..listener import abi
from ..listener.canary import CanaryProbe, _Reverted
from ..listener.decode import hex_int
from ..listener.rpc import TRANSIENT_ERRORS, RpcClient, RpcError
from ..scoring import RiskState, Transition
from ..types import BlockHeader, CanaryReading
from .signer import address_of, rlp, sign_eip1559

log = logging.getLogger(__name__)

GWEI = 10**9
ZERO = "0x" + "00" * 20
# Outcomes that count as "a sell was attempted" for the cooldown (a transient error or a dismissal does not).
FIRED = ("dry_run", "sent", "send_failed", "sim_reverted", "no_position", "allowance_short", "skipped_no_value")
STATE_READ = frozenset({"E9"})  # evidence from state reads, not logs: exempt from the reorg guard
NO_LOG = frozenset({"E8"})  # tx-based but carries no log (a plain native transfer): receipt only
REPLACE_BUMP = 1.125  # a same-nonce replacement must outbid the pending tx by ≥ 10 % (nodes' rule)
GAS_ORACLE = "0x420000000000000000000000000000000000000f"  # OP-stack GasPriceOracle predeploy (L1 data fee)
SEL_GET_L1_FEE = abi.selector("getL1Fee(bytes)")
OP_STACK = frozenset({8453, 84532, 10, 11155420})  # Base, Base Sepolia, OP, OP Sepolia
KEEP = ("skipped_no_value", "revival_candidate")  # newest record per token in these → on the revival watch


class _Dismissed(Exception):
    pass


class _StoredTransition:
    """A transition as stored (revival watch rebuilt after a restart): enough for `_record`."""

    def __init__(self, rec: dict):
        self.rec = rec
        self.token, self.block_number, self.timestamp = rec["token"], rec["block_number"], rec["timestamp"]

    def to_record(self) -> dict:
        return self.rec


def _hexify(tx: dict) -> dict:
    return {k: (hex(v) if isinstance(v, int) else v) for k, v in tx.items()}


class Executor:
    def __init__(
        self,
        rpc: RpcClient,
        cfg: ExecutorConfig,
        *,
        router: str,
        quote_token: str,
        chain_id: int,
        wallet: str,
        store=None,
        live: bool = False,
        private_key: int | None = None,
        symbols: Callable[[str], str] = lambda t: t[:10],
        pair_of: Callable[[str], str | None] = lambda t: None,
        clock: Callable[[], float] = time.time,
        emit: Callable[[str], None] = lambda s: log.warning("%s", s),
        nominal_amount: Callable[[str], int] | None = None,
        sleep=asyncio.sleep,
    ):
        if not cfg.enabled:
            raise ConfigError("executor is disabled ([executor] enabled = false): do not construct it")
        if live:
            nominal_amount = None  # a live sell is only ever of what the wallet holds
        if not wallet and nominal_amount is None:
            raise ConfigError("executor needs a position wallet ([executor] wallet or [canary] our_wallet)")
        self.wallet = (wallet or "").lower()
        self.nominal_amount = nominal_amount
        if live:
            if private_key is None:
                raise ConfigError("--execute needs DEV_RADAR_EXECUTOR_KEY (the position wallet's private key)")
            if address_of(private_key) != self.wallet:
                raise ConfigError("DEV_RADAR_EXECUTOR_KEY does not belong to the position wallet")
        self.rpc, self.cfg = rpc, cfg
        self.router, self.quote, self.chain_id = router.lower(), quote_token.lower(), chain_id
        self.live = live
        self._key = private_key
        self.store = store
        self.symbols = symbols
        self.pair_of = pair_of
        self.clock = clock
        self.emit = emit
        self._sleep = sleep
        self.probe = CanaryProbe(rpc, router=router, quote_token=quote_token, our_wallet=self.wallet or None,
                                 simulate_sell=True)  # fmt: skip
        self._claimed: set[tuple] = set()
        self._last_fire: dict[str, float] = store.last_fire_times(FIRED) if store is not None else {}
        self._base_fees: deque[int] = deque(maxlen=20)
        self._head = 0  # newest block number seen (consumer headers; eth_blockNumber when they stall)
        self._head_ts = 0
        self._head_evt = asyncio.Event()
        self._tasks: set[asyncio.Task] = set()
        self.records: list[dict] = []
        self.stats = {k: 0 for k in ("submitted", "duplicates", "cooldown", "refused", "fired", *FIRED, "error",
                                     "dismissed_reorg", "mined", "reverted", "expired", "rebroadcasts",
                                     "revival_quotes", "revival_candidates")}  # fmt: skip
        self.revival: dict[str, dict] = self._load_revival() if store is not None else {}
        self._revival_task: asyncio.Task | None = None

    # ------------------------------------------------------------ feed

    def observe(self, obs) -> None:
        if isinstance(obs, BlockHeader):
            if obs.base_fee is not None:
                self._base_fees.append(obs.base_fee)
            if obs.number > self._head:
                self._head, self._head_ts = obs.number, obs.timestamp
                self._head_evt.set()

    def on_transitions(self, transitions) -> None:
        for tr in transitions:
            if tr.to_state == RiskState.EXIT_NOW:
                self.submit(tr)

    # ------------------------------------------------------------ rails

    @staticmethod
    def _key_of(tr: Transition) -> tuple:
        return (tr.token, tr.block_number, tr.timestamp, tr.from_state.value, tr.reason)

    def submit(self, tr: Transition) -> str:
        """Synchronous rails; spawns the sell task when they pass. Returns the decision."""
        self.stats["submitted"] += 1
        key = self._key_of(tr)
        if key in self._claimed:
            self.stats["duplicates"] += 1
            log.info("executor: duplicate EXIT_NOW for %s ignored", self.symbols(tr.token))
            return "duplicate"
        self._claimed.add(key)
        sym = self.symbols(tr.token)
        if tr.token.lower() == self.quote:
            self.stats["refused"] += 1
            self._record(tr, "refused_quote", reason="never sells the quote token")
            return "refused_quote"
        now = self.clock()
        last = self._last_fire.get(tr.token)
        if last is not None and now - last < self.cfg.cooldown_s:
            self.stats["cooldown"] += 1
            self.emit(f"EXECUTOR {sym}: EXIT_NOW suppressed: last sell attempt {now - last:.0f}s ago "
                      f"(cooldown {self.cfg.cooldown_s:.0f}s)")  # fmt: skip
            self._record(tr, "suppressed_cooldown", reason=f"last attempt {now - last:.0f}s ago")
            return "cooldown"
        self._last_fire[tr.token] = now
        self.stats["fired"] += 1
        pair = self.pair_of(tr.token)  # now: the token may be retired before the guard runs
        task = asyncio.get_running_loop().create_task(self._execute(tr, pair))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return "accepted"

    async def drain(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def close(self) -> None:
        """Finish pending sells, then stop the revival watch."""
        await self.drain()
        t, self._revival_task = self._revival_task, None
        if t is not None:
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)

    # ------------------------------------------------------------ reorg guard

    async def _wait_head(self, target: int, timeout: float) -> int:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while self._head < target:
            left = end - loop.time()
            if left <= 0:
                raise asyncio.TimeoutError(f"head did not reach #{target} within {timeout:.0f}s")
            self._head_evt.clear()
            try:
                await asyncio.wait_for(self._head_evt.wait(), min(1.0, left))
            except asyncio.TimeoutError:  # no header for a second: ask the node directly
                n = hex_int(await self.rpc.call("eth_blockNumber", []))
                if n > self._head:
                    self._head = n
        return self._head

    async def _receipt(self, tx_hash: str, tries: int = 3) -> dict | None:
        """The receipt, or None after `tries` null answers one block apart (a lagging node is not a reorg)."""
        for i in range(tries):
            r = await self.rpc.call("eth_getTransactionReceipt", [tx_hash])
            if r:
                return r
            if i + 1 < tries:
                await self._sleep(0.25)
        return None

    async def _reorg_guard(self, tr: Transition, pair: str | None) -> dict:
        """Wait until the trigger is `reorg_confirm_blocks` deep and check it is still canonical.
        Returns what was checked (stored with the fire); raises _Dismissed if the evidence vanished."""
        ev, depth = tr.trigger, self.cfg.reorg_confirm_blocks
        if ev is not None and ev.detector in STATE_READ:
            return {"guard": "exempt (state read)", "detector": ev.detector}
        loop = asyncio.get_running_loop()
        block = (ev.block_number if ev is not None and ev.block_number is not None else tr.block_number)
        if self._head < block + depth:  # the consumer clock lags the chain by a block or two: ask the node
            self._head = max(self._head, hex_int(await self.rpc.call("eth_blockNumber", [])))
        t0, head0 = loop.time(), self._head
        info: dict[str, Any] = {"detector": ev.detector if ev else None, "evidence_block": block,
                                "tx_hash": ev.tx_hash if ev else None, "head_at_decision": head0,
                                "confirm_blocks": depth}  # fmt: skip
        await self._wait_head(block + depth, self.cfg.reorg_max_wait_s)
        if ev is None or not ev.tx_hash:
            info["guard"] = "depth only (no trigger tx)"
        else:
            receipt = await self._receipt(ev.tx_hash)
            if receipt is None:
                info["guard"] = "trigger tx not found in the canonical chain"
                raise _Dismissed(info)
            rb = hex_int(receipt.get("blockNumber"))
            if ev.detector not in NO_LOG:
                ours = {a for a in (tr.token, pair) if a}
                if not any(str(lg.get("address", "")).lower() in ours for lg in receipt.get("logs") or []):
                    info["guard"] = "trigger tx is canonical but no longer holds a log of the token/pair"
                    info["receipt_block"] = rb
                    raise _Dismissed(info)
            if rb != block:  # re-included in another block: that one must be deep enough too
                info["reincluded_at"] = rb
                await self._wait_head(rb + depth, self.cfg.reorg_max_wait_s)
            info["receipt_block"] = rb
            info["guard"] = "confirmed"
        info["confirmed_at_head"] = self._head
        info["waited_blocks"] = self._head - head0
        info["waited_s"] = round(loop.time() - t0, 3)
        return info

    # ------------------------------------------------------------ build + send

    async def _execute(self, tr: Transition, pair: str | None) -> dict:
        sym = self.symbols(tr.token)
        try:
            guard = await self._reorg_guard(tr, pair)
        except _Dismissed as d:
            self._last_fire.pop(tr.token, None)  # nothing sent: a later, real EXIT_NOW may fire
            info = d.args[0]
            self.emit(f"EXECUTOR {sym}: EXIT_NOW DISMISSED (reorg): {info['guard']} "
                      f"(evidence {info['detector']} blk {info['evidence_block']} tx {info['tx_hash']})")  # fmt: skip
            return self._record(tr, "dismissed_reorg", reason=info["guard"], reorg=info)
        except (*TRANSIENT_ERRORS, RpcError, ValueError, KeyError, TypeError, asyncio.TimeoutError) as e:
            self._last_fire.pop(tr.token, None)
            self.emit(f"EXECUTOR {sym}: reorg guard could not confirm the trigger ({e}); not sent, the next "
                      f"EXIT_NOW may retry")  # fmt: skip
            return self._record(tr, "error", reason=f"reorg guard: {type(e).__name__}: {e}"[:300])
        if guard.get("waited_blocks"):
            self.emit(f"EXECUTOR {sym}: trigger confirmed {self.cfg.reorg_confirm_blocks} blocks deep after "
                      f"waiting {guard['waited_blocks']} blocks / {guard['waited_s']:.2f}s ({guard['guard']})")  # fmt: skip
        try:
            return await self._build_and_send(tr, guard)
        except (*TRANSIENT_ERRORS, RpcError, ValueError, KeyError, TypeError) as e:
            self._last_fire.pop(tr.token, None)  # nothing was sent: the next EXIT_NOW may retry
            self.emit(f"EXECUTOR {sym}: FAILED before sending ({e}); the next EXIT_NOW may retry")
            return self._record(tr, "error", reason=f"{type(e).__name__}: {e}"[:300], reorg=guard)

    async def _prepare(self, tr: Transition, *, deadline: int, nonce: int | None = None,
                       min_fees: tuple[int, int] | None = None) -> dict:  # fmt: skip
        """Fresh balance, allowance, quote, calldata, simulation and gas. Returns a dict with either
        `tx` (ready to sign/log) or `status` (why nothing can be sent)."""
        sym, token, tag = self.symbols(tr.token), tr.token, "latest"
        path = [token, self.quote]
        balance = await self.probe._our_balance(token, tag) if self.wallet else 0
        nominal = False
        if balance <= 0:
            amount = self.nominal_amount(token) if self.nominal_amount else 0
            if amount <= 0:
                self.emit(f"EXECUTOR {sym}: EXIT_NOW but the position wallet holds none: nothing to sell")
                return {"status": "no_position", "reason": "balance 0"}
            balance, nominal = amount, True
        allowance = 0 if nominal else await self.probe._allowance(token, tag)
        if not nominal and allowance < balance:
            self.emit(f"EXECUTOR {sym}: EXIT_NOW but router allowance {allowance} < balance {balance}: "
                      f"cannot sell (approve the router once, as the operator)")  # fmt: skip
            return {"status": "allowance_short", "reason": f"allowance {allowance} < balance {balance}"}
        quote = await self.probe._quote(balance, path, tag)
        if not quote:
            raise RpcError(-1, "router quote failed (getAmountsOut reverted)")
        min_out = quote * (10_000 - self.cfg.slippage_bps) // 10_000
        data = sell_calldata(balance, min_out, path, self.wallet or ZERO, deadline)
        out = {"quote": quote, "min_out": min_out, "balance": balance, "nominal": nominal, "deadline": deadline}
        if not nominal:
            try:
                await self.probe._eth_call(self.router, data, tag, sender=self.wallet)
            except _Reverted as e:
                self.emit(f"EXECUTOR {sym}: simulated sell REVERTS ({e}): not sent")
                return {**out, "status": "sim_reverted", "reason": str(e)[:300]}
        tx = await self._tx(data, nominal=nominal, nonce=nonce, min_fees=min_fees)
        gate = await self._value_gate(quote, tx)
        out["value_gate"] = gate
        if not gate["pass"]:
            self.emit(f"EXECUTOR {sym}: SKIPPED_NO_VALUE: quote {quote} wei < gas {gate['gas_cost_wei']} wei × "
                      f"{self.cfg.value_margin:g}: not selling dust, tokens kept, REVIVAL WATCH on")  # fmt: skip
            return {**out, "status": "skipped_no_value", "gas_units": tx["gas"],
                    "reason": f"quote {quote} < gas cost {gate['gas_cost_wei']} × {self.cfg.value_margin:g}"}  # fmt: skip
        out["tx"] = tx
        return out

    # ------------------------------------------------------------ value gate + revival watch

    async def _l1_fee(self, tx: dict) -> int | None:
        """OP-stack L1 data fee of this tx (GasPriceOracle, read-only); None when unavailable."""
        if self.chain_id not in OP_STACK:
            return None
        fields = [tx["chainId"], tx["nonce"], tx["maxPriorityFeePerGas"], tx["maxFeePerGas"], tx["gas"], tx["to"],
                  tx["value"], tx["data"], []]  # fmt: skip
        unsigned = b"\x02" + rlp(fields)
        data = abi.encode_call(SEL_GET_L1_FEE, ["bytes"], [unsigned])
        try:
            return abi.decode_uint(await self.rpc.call("eth_call", [{"to": GAS_ORACLE, "data": data}, "latest"]))
        except (*TRANSIENT_ERRORS, RpcError, ValueError, IndexError) as e:
            log.warning("executor: L1 fee unavailable (%s); value gate uses the L2 fee only", e)
            return None

    def _gas_price(self, tip: int, max_fee: int | None = None) -> int:
        p = (self._base_fees[-1] if self._base_fees else 0) + tip
        return min(p, max_fee) if max_fee else p

    async def _value_gate(self, quote: int, tx: dict) -> dict:
        """Q (fresh quote) against G (gas × current price + L1 data fee) × value_margin."""
        if not self._base_fees:
            self._base_fees.append(await self._latest_base_fee())
        price = self._gas_price(tx["maxPriorityFeePerGas"], tx["maxFeePerGas"])
        l2 = tx["gas"] * price
        l1 = await self._l1_fee(tx)
        cost = l2 + (l1 or 0)
        need = int(cost * self.cfg.value_margin)
        return {"quote": quote, "gas_units": tx["gas"], "gas_price": price, "l2_fee_wei": l2, "l1_fee_wei": l1,
                "gas_cost_wei": cost, "margin": self.cfg.value_margin, "threshold_wei": need,
                "pass": quote >= need}  # fmt: skip

    def _load_revival(self) -> dict[str, dict]:
        """Tokens kept by the value gate (newest record per token), so the watch survives a restart."""
        last: dict[str, dict] = {}
        for rec in self.store.executions():
            last[rec["token"]] = rec
        out = {}
        for t, rec in last.items():
            if rec["status"] in KEEP and rec.get("balance"):
                g = rec.get("value_gate") or {}
                out[t] = {"symbol": rec.get("symbol") or t[:10], "balance": int(rec["balance"]),
                          "gas_units": int(rec.get("gas_units") or g.get("gas_units") or self.cfg.fallback_gas),
                          "l1_fee_wei": int(g.get("l1_fee_wei") or 0), "above": rec["status"] == "revival_candidate",
                          "transition": _StoredTransition(rec["transition"])}  # fmt: skip
        return out

    def _watch_revival(self, tr: Transition, p: dict) -> None:
        g = p.get("value_gate") or {}
        self.revival[tr.token] = {"symbol": self.symbols(tr.token), "balance": p["balance"],
                                  "gas_units": p.get("gas_units") or self.cfg.fallback_gas,
                                  "l1_fee_wei": g.get("l1_fee_wei") or 0, "above": False, "transition": tr}  # fmt: skip
        self.start_revival_watch()

    def start_revival_watch(self) -> None:
        if self.revival and (self._revival_task is None or self._revival_task.done()):
            self._revival_task = asyncio.get_running_loop().create_task(self._revival_loop())

    async def _revival_loop(self) -> None:
        while self.revival:
            await asyncio.sleep(self.cfg.revival_poll_s)  # wall-clock cadence (tests call revival_check directly)
            for token in list(self.revival):
                try:
                    await self.revival_check(token)
                except (*TRANSIENT_ERRORS, RpcError, ValueError) as e:
                    log.warning("executor: revival quote for %s failed: %s", self.symbols(token), e)

    async def revival_check(self, token: str) -> dict | None:
        """One revival-watch reading: quote the kept balance, store it as a canary row, alert on an upward
        crossing of the same gate. Never buys or sells: the operator decides."""
        w = self.revival.get(token)
        if w is None:
            return None
        quote = await self.probe._quote(w["balance"], [token, self.quote], "latest") or 0
        cost = w["gas_units"] * self._gas_price(int(self.cfg.priority_tip_gwei * GWEI)) + w["l1_fee_wei"]
        need = int(cost * self.cfg.value_margin)
        self.stats["revival_quotes"] += 1
        reading = {"quote": quote, "gas_cost_wei": cost, "threshold_wei": need, "above": quote >= need,
                   "head": self._head}  # fmt: skip
        log.info("revival watch %s: quote %d vs gate %d (%s)", w["symbol"], quote, need,
                 "ABOVE" if quote >= need else "below")  # fmt: skip
        if self.store is not None:
            self.store.write(CanaryReading(token, self._head, self._head_ts, w["balance"], quote, None))
        if quote >= need and not w["above"]:
            w["above"] = True
            self.stats["revival_candidates"] += 1
            self.emit(f"!!! REVIVAL CANDIDATE {w['symbol']} {token}: the kept balance quotes {quote} wei ≥ gas "
                      f"{cost} wei × {self.cfg.value_margin:g}. Sellable again; NO automatic action is taken.")  # fmt: skip
            self._record(w["transition"], "revival_candidate", balance=w["balance"], gas_units=w["gas_units"],
                         value_gate={**reading, "l1_fee_wei": w["l1_fee_wei"]})  # fmt: skip
        elif quote < need and w["above"]:
            w["above"] = False  # back below: the next crossing alerts again
        return reading

    async def _build_and_send(self, tr: Transition, guard: dict) -> dict:
        sym = self.symbols(tr.token)
        p = await self._prepare(tr, deadline=tr.timestamp + self.cfg.deadline_s)
        info = {k: p[k] for k in ("quote", "min_out", "balance", "value_gate", "gas_units") if k in p}
        if "tx" not in p:
            if p["status"] == "skipped_no_value":
                self._watch_revival(tr, p)
            return self._record(tr, p["status"], reason=p["reason"], reorg=guard, **info)
        tx = p["tx"]
        if not self.live:
            tag_n = (" (NOMINAL amount: " + ("no wallet configured" if not self.wallet else "wallet holds none")
                     + "; simulation and gas estimate skipped)") if p["nominal"] else ""  # fmt: skip
            self.emit(f"EXECUTOR {sym}: DRY-RUN would send{tag_n}: sell {p['balance']} for ≥ {p['min_out']} "
                      f"(quote {p['quote']}) nonce {tx['nonce']} gas {tx['gas']} maxFee "
                      f"{tx['maxFeePerGas'] / GWEI:.4f} gwei tip {tx['maxPriorityFeePerGas'] / GWEI:.4f} gwei "
                      f"data {tx['data'][:10]}… | value gate: quote {p['quote']} ≥ {self.cfg.value_margin:g} × gas "
                      f"{p['value_gate']['gas_cost_wei']} wei (L1 {p['value_gate']['l1_fee_wei']}) → sell")  # fmt: skip
            return self._record(tr, "dry_run", tx=tx, nominal=p["nominal"], reorg=guard, **info)
        rec = await self._send(tr, tx, guard, info, attempt=1)
        if rec["status"] != "sent":
            return rec
        outcome = await self._follow(tr, tx, rec["tx_hash"], p, attempt=1)
        if outcome["status"] == "mined" or not self.cfg.rebroadcast:
            if outcome["status"] != "mined":
                self.emit(f"!!! EXECUTOR {sym}: SELL {outcome['status'].upper()} and rebroadcast is off: "
                          f"POSITION STILL OPEN (tx {rec['tx_hash']})")  # fmt: skip
            return outcome
        return await self._rebroadcast(tr, tx, outcome, guard)

    async def _send(self, tr: Transition, tx: dict, guard: dict, info: dict, *, attempt: int) -> dict:
        sym = self.symbols(tr.token)
        raw, tx_hash = sign_eip1559(tx, self._key)
        try:
            sent = await self.rpc.call("eth_sendRawTransaction", [raw])
        except (*TRANSIENT_ERRORS, RpcError) as e:  # may still have been broadcast: keep the cooldown
            self.emit(f"!!! EXECUTOR {sym}: SEND FAILED ({e}); tx {tx_hash} may or may not be in the mempool")
            return self._record(tr, "send_failed", tx=tx, tx_hash=tx_hash, reason=str(e)[:300], attempt=attempt,
                                reorg=guard, **info)  # fmt: skip
        h = (sent or tx_hash).lower()
        self.emit(f"EXECUTOR {sym}: SENT sell of {info.get('balance')} (≥ {info.get('min_out')}) tx {h}"
                  + (f" (rebroadcast, attempt {attempt})" if attempt > 1 else ""))
        return self._record(tr, "sent", tx=tx, tx_hash=h, attempt=attempt, reorg=guard, **info)

    async def _follow(self, tr: Transition, tx: dict, tx_hash: str, p: dict, *, attempt: int) -> dict:
        """Poll the receipt until mined or past the tx deadline (chain time). Records the outcome."""
        sym = self.symbols(tr.token)
        loop = asyncio.get_running_loop()
        wall_end = loop.time() + self.cfg.deadline_s + self.cfg.receipt_grace_s
        polls = 0
        while True:
            polls += 1
            try:
                receipt = await self.rpc.call("eth_getTransactionReceipt", [tx_hash])
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("executor: receipt poll for %s failed: %s", tx_hash, e)
                receipt = None
            if receipt:
                return self._outcome(tr, tx, tx_hash, receipt, p, attempt=attempt, polls=polls)
            chain_past = self._head_ts and self._head_ts > p["deadline"] + self.cfg.receipt_grace_s
            if chain_past or loop.time() > wall_end:
                self.stats["expired"] += 1
                self.emit(f"!!! EXECUTOR {sym}: SELL NOT MINED by its deadline (tx {tx_hash}, {polls} polls)")
                return self._record(tr, "expired", tx=tx, tx_hash=tx_hash, attempt=attempt, polls=polls,
                                    reason="no receipt by the deadline")  # fmt: skip
            await self._sleep(self.cfg.receipt_poll_s)

    def _outcome(self, tr: Transition, tx: dict, tx_hash: str, receipt: dict, p: dict, *, attempt: int,
                 polls: int) -> dict:  # fmt: skip
        sym = self.symbols(tr.token)
        ok = hex_int(receipt.get("status") or "0x0") == 1
        gas_used = hex_int(receipt.get("gasUsed") or "0x0")
        price = hex_int(receipt.get("effectiveGasPrice") or "0x0")
        out = 0
        me = "0x" + "0" * 24 + (self.wallet or ZERO)[2:]
        for lg in receipt.get("logs") or []:
            t = lg.get("topics") or []
            if (str(lg.get("address", "")).lower() == self.quote and len(t) >= 3 and t[0] == abi.TOPIC_TRANSFER
                    and t[2].lower() == me):  # fmt: skip
                out += hex_int(lg.get("data") or "0x0")
        quote = p["quote"]
        slip_bps = round((1 - out / quote) * 10_000, 1) if ok and quote else None
        fields = {"mined_block": hex_int(receipt.get("blockNumber")), "gas_used": gas_used,
                  "effective_gas_price": price, "gas_paid_wei": gas_used * price, "amount_in": p["balance"],
                  "amount_out": out, "quote_at_decision": quote, "realized_slippage_bps": slip_bps,
                  "attempt": attempt, "polls": polls}  # fmt: skip
        if ok:
            self.stats["mined"] += 1
            self.emit(f"EXECUTOR {sym}: SELL MINED in block {fields['mined_block']}: {out} out vs quote {quote} "
                      f"(realized slippage {slip_bps} bps), gas paid {gas_used * price} wei")  # fmt: skip
            return self._record(tr, "mined", tx=tx, tx_hash=tx_hash, **fields)
        self.stats["reverted"] += 1
        self.emit(f"!!! EXECUTOR {sym}: SELL REVERTED on chain in block {fields['mined_block']} (tx {tx_hash})")
        return self._record(tr, "reverted", tx=tx, tx_hash=tx_hash, reason="receipt status 0", **fields)

    async def _rebroadcast(self, tr: Transition, first: dict, outcome: dict, guard: dict) -> dict:
        """One more attempt: fresh quote/min-out, fresh gas, new deadline. An expired tx may still be
        pending, so it is REPLACED (same nonce, fees bumped); a reverted one used its nonce up."""
        sym = self.symbols(tr.token)
        self.stats["rebroadcasts"] += 1
        expired = outcome["status"] == "expired"
        nonce = first["nonce"] if expired else None
        bump = (int(first["maxPriorityFeePerGas"] * REPLACE_BUMP) + 1, int(first["maxFeePerGas"] * REPLACE_BUMP) + 1)
        now_ts = max(self._head_ts, tr.timestamp)
        self.emit(f"!!! EXECUTOR {sym}: REBROADCASTING once ({'replacing nonce ' + str(nonce) if expired else 'new nonce'}"
                  f", fresh quote and gas)")  # fmt: skip
        try:
            p = await self._prepare(tr, deadline=now_ts + self.cfg.deadline_s, nonce=nonce,
                                    min_fees=bump if expired else None)  # fmt: skip
        except (*TRANSIENT_ERRORS, RpcError, ValueError, KeyError, TypeError) as e:
            self.emit(f"!!! EXECUTOR {sym}: rebroadcast could not be built ({e}): POSITION STILL OPEN")
            return self._record(tr, "error", reason=f"rebroadcast build: {e}"[:300], attempt=2)
        info = {k: p[k] for k in ("quote", "min_out", "balance", "value_gate", "gas_units") if k in p}
        if "tx" not in p:
            if p["status"] == "skipped_no_value":
                self._watch_revival(tr, p)
            self.emit(f"!!! EXECUTOR {sym}: rebroadcast not sent ({p['status']}: {p['reason']})")
            return self._record(tr, p["status"], reason=f"rebroadcast: {p['reason']}", attempt=2, **info)
        rec = await self._send(tr, p["tx"], guard, info, attempt=2)
        if rec["status"] != "sent":
            return rec
        final = await self._follow(tr, p["tx"], rec["tx_hash"], p, attempt=2)
        if final["status"] != "mined":
            self.emit(f"!!! EXECUTOR {sym}: rebroadcast {final['status'].upper()} too: GIVING UP, POSITION STILL "
                      f"OPEN; act manually")  # fmt: skip
        return final

    async def _tx(self, data: str, *, nominal: bool = False, nonce: int | None = None,
                  min_fees: tuple[int, int] | None = None) -> dict:  # fmt: skip
        call = {"from": self.wallet, "to": self.router, "data": data}

        async def skipped():
            raise RuntimeError("estimate skipped (nominal amount)")

        nonce_raw, gas_raw, tip_raw = await asyncio.gather(
            _const(hex(nonce)) if nonce is not None else
            self.rpc.call("eth_getTransactionCount", [self.wallet, "pending"]) if self.wallet else _const("0x0"),
            self.rpc.call("eth_estimateGas", [call]) if not nominal else skipped(),
            self.rpc.call("eth_maxPriorityFeePerGas", []),
            return_exceptions=True,
        )  # fmt: skip
        if isinstance(nonce_raw, BaseException):
            raise nonce_raw
        gas = (int(hex_int(gas_raw) * self.cfg.gas_multiplier) if not isinstance(gas_raw, BaseException)
               else self.cfg.fallback_gas)  # fmt: skip
        tip = hex_int(tip_raw) if not isinstance(tip_raw, BaseException) else int(self.cfg.priority_tip_gwei * GWEI)
        base = max(self._base_fees) if self._base_fees else await self._latest_base_fee()
        cap = int(self.cfg.max_fee_cap_gwei * GWEI)
        max_fee = int(base * self.cfg.base_fee_multiplier) + tip
        if min_fees is not None:  # replacement: outbid the pending tx
            tip, max_fee = max(tip, min_fees[0]), max(max_fee, min_fees[1])
        if max_fee > cap:
            log.warning("executor: fee %.4f gwei above the cap %.4f gwei; bidding the cap", max_fee / GWEI, cap / GWEI)
            max_fee = cap
        tip = min(tip, max_fee)
        return {"chainId": self.chain_id, "nonce": hex_int(nonce_raw), "maxPriorityFeePerGas": tip,
                "maxFeePerGas": max_fee, "gas": gas, "to": self.router, "value": 0, "data": data}  # fmt: skip

    async def _latest_base_fee(self) -> int:
        blk = await self.rpc.call("eth_getBlockByNumber", ["latest", False])
        return hex_int(blk.get("baseFeePerGas") or "0x0")

    # ------------------------------------------------------------ record

    def _record(self, tr: Transition, status: str, *, tx: dict | None = None, tx_hash: str | None = None,
                reason: str = "", **extra: Any) -> dict:  # fmt: skip
        if status in self.stats and status not in ("mined", "reverted", "expired"):
            self.stats[status] += 1
        rec = {
            "token": tr.token, "symbol": self.symbols(tr.token), "status": status, "live": self.live,
            "block_number": tr.block_number, "timestamp": tr.timestamp, "wall_ts": self.clock(),
            "wallet": self.wallet or None, "tx": _hexify(tx) if tx else None, "tx_hash": tx_hash, "reason": reason,
            **{k: (str(v) if type(v) is int and abs(v) >= 2**53 else v) for k, v in extra.items()},  # JSON-safe
            "transition": tr.to_record(),
        }  # fmt: skip
        self.records.append(rec)
        if self.store is not None:
            self.store.write_execution(rec)
        return rec


async def _const(v):
    return v


def sell_calldata(amount: int, min_out: int, path: list[str], to: str, deadline: int) -> str:
    return abi.encode_call(abi.SEL_SWAP_FOT, ["uint256", "uint256", "address[]", "address", "uint256"],
                           [amount, min_out, path, to, deadline])  # fmt: skip


def executor_rpc(cfg, live_rpc: RpcClient) -> RpcClient:
    """[executor] rpc_url (e.g. a future protect endpoint, HTTP(S)) or the live websocket."""
    url = cfg.executor.rpc_url
    if not url:
        return live_rpc
    if not url.startswith(("http://", "https://")):
        raise ConfigError("[executor] rpc_url must be an http(s) JSON-RPC endpoint")
    from ..listener.httprpc import HttpRpc

    return HttpRpc(url)


def build_executor(rpc: RpcClient, cfg, *, store=None, live: bool = False, private_key: int | None = None,
                   symbols: Callable[[str], str] = lambda t: t[:10],
                   pair_of: Callable[[str], str | None] = lambda t: None,
                   emit: Callable[[str], None] = lambda s: log.warning("%s", s),
                   nominal_amount: Callable[[str], int] | None = None) -> Executor | None:  # fmt: skip
    """None when the kill switch is off: then nothing is constructed and nothing goes out."""
    if not cfg.executor.enabled:
        if live:
            raise ConfigError("--execute given but [executor] enabled = false")
        return None
    return Executor(executor_rpc(cfg, rpc), cfg.executor, router=cfg.chain.router, quote_token=cfg.chain.quote_token,
                    chain_id=cfg.chain.chain_id, wallet=cfg.executor.wallet or (cfg.canary.our_wallet or ""),
                    store=store, live=live, private_key=private_key, symbols=symbols, pair_of=pair_of, emit=emit,
                    nominal_amount=nominal_amount)  # fmt: skip


__all__ = ["Executor", "FIRED", "build_executor", "executor_rpc", "sell_calldata"]
