"""Tier-2 history: background, budgeted, low priority (DESIGN.md §10).

Tier 1 (start-up, history.rebuild) replays the last `tier1_s` of token + pair logs.
Tier 2 runs after the live loop has started and fills in, per token, from creation
up to the block where tier-1 coverage begins:

  (a) LP holders: the pair's Transfer/Mint/Burn logs since pair creation. Every
      address that ever received LP and is unknown to the live state is re-read
      with balanceOf at the current head; holders > 0 are added. (An address the
      live state does not know has not moved LP since the snapshot, so a balance
      read now equals its balance at the snapshot.)
  (b) Insider outflows: token Transfer logs with topic1 = a linked wallet (OR-list),
      since token/pair creation. Recipients become links (depth + 1, up to
      max_depth; a second round follows newly linked wallets); transfers to the
      pair mark the insider as a seller.

Each token has its own call budget (`tier2_max_calls`). Coverage rule as in tier 1:
`backfill_logs` keeps only the unbroken stretch that ends at the tier-1 boundary,
so tier 1 + tier 2 together are always one unbroken range. The result is one
HistoryUpdate observation per token, applied through the normal pipeline (and so
stored). With `DEV_RADAR_HISTORY_RPC_URLS` set, tokens are spread round-robin over
those HTTP providers (failing over to the next); otherwise tier 2 shares the live
websocket, paced to `tier2_min_interval_s` between calls.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from ..config import HistoryConfig
from ..state import ChainState, TokenState
from ..types import ZERO_ADDRESS, HistoryUpdate
from . import abi
from .decode import hex_int
from .history import BackfillResult, CallBudget, backfill_logs
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError, redact_url

log = logging.getLogger(__name__)

_MAX_LP_CANDIDATES = 200


class Paced:
    """Low-priority wrapper: at most one call per `interval_s` (shares the live socket)."""

    def __init__(self, rpc: RpcClient, interval_s: float, *, sleep=asyncio.sleep, clock=time.monotonic):
        self.rpc = rpc
        self.interval_s = interval_s
        self.provider_key = getattr(rpc, "provider_key", None)  # same provider → same negotiated span
        self._sleep, self._clock = sleep, clock
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def call(self, method: str, params: list | None = None) -> Any:
        async with self._lock:
            wait = self._next - self._clock()
            if wait > 0:
                await self._sleep(wait)
            self._next = self._clock() + self.interval_s
        return await self.rpc.call(method, params)

    def subscribe(self, kind: str, *params: Any):
        return self.rpc.subscribe(kind, *params)


@dataclass
class TierStats:
    symbol: str
    lp_logs: int = 0
    mints: int = 0
    burns: int = 0
    lp_new_holders: int = 0
    insider_logs: int = 0
    insiders_queried: int = 0
    new_links: int = 0
    sellers: int = 0
    calls: int = 0
    elapsed_s: float = 0.0
    provider: str = ""
    notes: list[str] = field(default_factory=list)

    def line(self, upd: HistoryUpdate | None) -> str:
        if upd is None:
            return f"tier 2 {self.symbol}: skipped ({'; '.join(self.notes) or 'nothing to do'})"
        def rng(lo: int | None, complete: bool) -> str:
            if lo is None:
                return "not attempted"
            if lo > upd.to_block:
                return "none covered"
            return f"#{lo}–#{upd.to_block} {'complete' if complete else 'partial'}"

        lp, ins = rng(upd.lp_from_block, upd.lp_complete), rng(upd.insider_from_block, upd.insider_complete)
        return (f"tier 2 {self.symbol}: LP {lp}, {self.lp_logs} pair logs ({self.mints} mints, {self.burns} burns), "
                f"+{self.lp_new_holders} LP holders; insiders {ins}, {self.insiders_queried} wallets, "
                f"{self.insider_logs} outbound transfers, +{self.new_links} links, {self.sellers} sellers; "
                f"{self.calls} calls, {self.elapsed_s:.1f}s via {self.provider}"
                + (f" ({'; '.join(self.notes)})" if self.notes else ""))  # fmt: skip


def _topic_addr(a: str) -> str:
    return "0x" + "0" * 24 + a[2:].lower()


def _addr_of_topic(t: str) -> str:
    return "0x" + t[-40:].lower()


async def tier2_token(
    rpc: RpcClient,
    live_rpc: RpcClient,
    state: ChainState,
    ts: TokenState,
    cfg: HistoryConfig,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[HistoryUpdate | None, TierStats]:
    """Tier-2 history for one token. Balances are read on `live_rpc` at its current head."""
    st = TierStats(ts.watch.symbol, provider=redact_url(getattr(rpc, "provider_key", None) or "live websocket"))
    t0 = clock()
    end = (ts.history_from_block or state.block_number + 1) - 1
    starts = [b for b in (ts.pair_created_block, ts.token_created_block) if b is not None]
    if not starts:
        st.notes.append("creation block unknown")
        return None, st
    if end < min(starts):
        st.notes.append("tier 1 already reaches creation")
        return None, st
    # The budget is split so a long LP scan cannot starve the insider scan; whatever
    # part (a) leaves unused goes to part (b).
    lp_budget = CallBudget(cfg.tier2_max_calls // 2)
    budget = lp_budget

    # (a) LP holders from the pair's own logs.
    lp_bf: BackfillResult | None = None
    candidates: set[str] = set()
    if ts.pair_created_block is not None:
        flt = {"address": ts.pair, "topics": [[abi.TOPIC_TRANSFER, abi.TOPIC_MINT, abi.TOPIC_BURN]]}
        lp_bf = await backfill_logs(rpc, flt, ts.pair_created_block, end, budget=budget,
                                    concurrency=cfg.tier2_concurrency)  # fmt: skip
        st.lp_logs = len(lp_bf.logs)
        for lg in lp_bf.logs:
            t = lg.get("topics") or []
            if not t:
                continue
            if t[0] == abi.TOPIC_MINT:
                st.mints += 1
            elif t[0] == abi.TOPIC_BURN:
                st.burns += 1
            elif t[0] == abi.TOPIC_TRANSFER and len(t) >= 3:
                candidates.add(_addr_of_topic(t[2]))
        candidates -= {ZERO_ADDRESS, ts.pair, *ts.lp_balances}
        if lp_bf.stopped:
            st.notes.append(f"LP stopped: {lp_bf.stopped}")
    budget = CallBudget(cfg.tier2_max_calls - lp_budget.used)

    # (b) Insider outbound transfers, topic1 = insider (OR-list), up to max_depth rounds.
    linked = dict(ts.linked)
    infra = ts.infra(state.router, state.known_lockers)
    links: list[tuple[str, str]] = []
    sellers: set[str] = set()
    queried: set[str] = set()
    ins_from: int | None = None
    ins_complete = True
    start_b = min(starts)
    for _round in range(state.max_link_depth):
        wave = sorted(a for a, d in linked.items() if d < state.max_link_depth and a not in queried and a not in infra)
        wave = wave[: max(0, cfg.tier2_max_insiders - len(queried))]
        if not wave:
            break
        queried.update(wave)
        flt = {"address": ts.token, "topics": [abi.TOPIC_TRANSFER, [_topic_addr(a) for a in wave]]}
        bf = await backfill_logs(rpc, flt, start_b, end, budget=budget, concurrency=cfg.tier2_concurrency)
        ins_from = bf.covered_from if ins_from is None else max(ins_from, bf.covered_from)
        ins_complete = ins_complete and bf.complete
        if bf.stopped:
            st.notes.append(f"insiders stopped: {bf.stopped}")
        rows = sorted(bf.logs, key=lambda lg: (hex_int(lg["blockNumber"]), hex_int(lg.get("logIndex"))))
        st.insider_logs += len(rows)
        for lg in rows:
            t = lg.get("topics") or []
            if len(t) < 3:
                continue
            src, dst = _addr_of_topic(t[1]), _addr_of_topic(t[2])
            if dst == ts.pair:
                sellers.add(src)
            elif dst not in infra:
                links.append((src, dst))
                d = linked.get(src)
                if d is not None and d + 1 <= state.max_link_depth and d + 1 < linked.get(dst, 99):
                    linked[dst] = d + 1
        if bf.stopped:
            break
    st.insiders_queried = len(queried)
    st.new_links = len(set(linked) - set(ts.linked))
    st.sellers = len(sellers)

    # Exact balances for unknown LP candidates, at the live head.
    head_raw = await live_rpc.call("eth_getBlockByNumber", ["latest", False])
    head, head_ts = hex_int(head_raw["number"]), hex_int(head_raw["timestamp"])
    holders: dict[str, int] = {}
    cands = sorted(candidates)[:_MAX_LP_CANDIDATES]
    if len(candidates) > _MAX_LP_CANDIDATES:
        st.notes.append(f"{len(candidates)} LP candidates, first {_MAX_LP_CANDIDATES} read")
    for i in range(0, len(cands), 20):
        chunk = cands[i : i + 20]
        vals = await asyncio.gather(*(live_rpc.call("eth_call", [
            {"to": ts.pair, "data": abi.encode_call(abi.SEL_BALANCE_OF, ["address"], [a])}, hex(head)])
            for a in chunk))  # fmt: skip
        holders.update({a: int(v, 16) for a, v in zip(chunk, vals, strict=True) if v and int(v, 16) > 0})
    st.lp_new_holders = len(holders)
    st.calls = lp_budget.used + budget.used
    st.elapsed_s = clock() - t0
    upd = HistoryUpdate(
        token=ts.token, block_number=head, timestamp=head_ts,
        lp_holders=tuple(sorted(holders.items())), links=tuple(links), sellers=tuple(sorted(sellers)),
        lp_from_block=lp_bf.covered_from if lp_bf else None, insider_from_block=ins_from, to_block=end,
        lp_complete=bool(lp_bf and lp_bf.complete), insider_complete=bool(queried) and ins_complete,
        calls=st.calls,
    )  # fmt: skip
    return upd, st


async def run_tier2(
    state: ChainState,
    cfg: HistoryConfig,
    live_rpc: RpcClient,
    out: asyncio.Queue,
    *,
    history_rpcs: list[RpcClient] = (),
    emit: Callable[[str], None] = lambda s: log.info("%s", s),
    sleep=asyncio.sleep,
) -> list[TierStats]:
    """Tier 2 for every watched token, one token at a time (low priority)."""
    providers: list[RpcClient] = list(history_rpcs) or [Paced(live_rpc, cfg.tier2_min_interval_s, sleep=sleep)]
    stats: list[TierStats] = []
    for i, token in enumerate(list(state.tokens)):
        ts = state.tokens.get(token)
        while ts is not None and ts.tier1_pending:  # tier 2 continues below tier 1: wait for it
            await sleep(1.0)
            ts = state.tokens.get(token)
        if ts is None:  # retired meanwhile
            continue
        upd, st = None, None
        for k in range(len(providers)):
            rpc = providers[(i + k) % len(providers)]
            try:
                upd, st = await tier2_token(rpc, live_rpc, state, ts, cfg)
                break
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("tier 2 %s via %s failed: %s", ts.watch.symbol,
                            redact_url(getattr(rpc, "provider_key", None) or "live websocket"), e)  # fmt: skip
        if st is None:
            continue
        stats.append(st)
        emit(st.line(upd))
        if upd is not None and token in state.tokens:
            await out.put(upd)
    return stats


__all__ = ["Paced", "TierStats", "run_tier2", "tier2_token"]
