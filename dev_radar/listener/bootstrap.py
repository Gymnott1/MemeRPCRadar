"""Start-up: snapshot, history rebuild and lock discovery for watched tokens.

Everything is read at a single block so the snapshot is consistent. The block
listener then starts at block + 1. The returned observations (TokenMeta with
monitoring_start_block, pair_created_block and the full LP holder map, plus
LockSnapshot and Notice) are what the store must persist for replay.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from ..config import Config, ConfigError, WatchedToken
from ..state import ChainState, SeenSet, TokenState
from ..types import ZERO_ADDRESS, BlockHeader, Observation, TokenMeta
from . import abi
from .decode import hex_int
from .history import merge_history, rebuild
from .locks import LockMonitor
from .rpc import RpcClient, RpcError


_MAX_LP_CANDIDATES = 200


async def _call_uint(rpc: RpcClient, to: str, data: str, tag: str) -> int:
    return abi.decode_uint(await rpc.call("eth_call", [{"to": to, "data": data}, tag]))


async def _balances(rpc: RpcClient, contract: str, holders: list[str], tag: str) -> dict[str, int]:
    vals = await asyncio.gather(
        *(_call_uint(rpc, contract, abi.encode_call(abi.SEL_BALANCE_OF, ["address"], [h]), tag) for h in holders)
    )
    return {h: v for h, v in zip(holders, vals, strict=True) if v}


async def bootstrap_token(rpc: RpcClient, watch: WatchedToken, *, quote_token: str, tag: str,
                          head_ts: int = 0) -> TokenState:  # fmt: skip
    """Snapshot one token at block `tag` (hex number); monitoring starts at that block."""
    t0, t1, supply, lp_supply, reserves_raw = await asyncio.gather(
        _call_uint(rpc, watch.pair, abi.SEL_TOKEN0, tag),
        _call_uint(rpc, watch.pair, abi.SEL_TOKEN1, tag),
        _call_uint(rpc, watch.token, abi.SEL_TOTAL_SUPPLY, tag),
        _call_uint(rpc, watch.pair, abi.SEL_TOTAL_SUPPLY, tag),
        rpc.call("eth_call", [{"to": watch.pair, "data": abi.SEL_GET_RESERVES}, tag]),
    )
    token0, token1 = abi.word_to_address(t0), abi.word_to_address(t1)
    if {token0, token1} != {watch.token, quote_token}:
        raise ConfigError(
            f"{watch.symbol}: pair {watch.pair} is {token0}/{token1}, expected token/{quote_token}"
        )
    is0 = token0 == watch.token
    r0, r1 = abi.words(reserves_raw)[:2]

    holders = list(dict.fromkeys([watch.deployer, *watch.linked, *watch.lockers, watch.pair]))
    lp_holders = list(dict.fromkeys([watch.deployer, *watch.linked, *watch.lockers]))
    balances, lp_balances = await asyncio.gather(
        _balances(rpc, watch.token, holders, tag),
        _balances(rpc, watch.pair, lp_holders, tag),
    )
    return TokenState(
        watch=watch,
        token_is_token0=is0,
        total_supply=supply,
        balances=balances,
        lp_total_supply=lp_supply,
        lp_balances=lp_balances,
        reserve_token=r0 if is0 else r1,
        reserve_quote=r1 if is0 else r0,
        monitoring_started_at_block=int(tag, 16),
        monitoring_started_at_ts=head_ts,
    )


@dataclass
class BootstrapResult:
    state: ChainState
    observations: list[Observation] = field(default_factory=list)  # TokenMeta, LockSnapshot, Notice: persist these
    notes: list[str] = field(default_factory=list)
    pending: list[TokenState] = field(default_factory=list)  # background_history: tier 1 still to run (held)
    factory: str = ""
    head_ts: int = 0


async def bootstrap(
    rpc: RpcClient,
    cfg: Config,
    watchlist: list[WatchedToken],
    *,
    lock_monitor: LockMonitor | None = None,
    background_history: bool = False,
) -> BootstrapResult:
    """Snapshot every watched token at the current head, rebuild history (if
    enabled), and read LP locks. Start listening at state.block_number + 1.
    `background_history` (event mode): snapshot only; the tokens come back in
    `pending` with tier1_pending set, for listener.tier1bg.Tier1Runner."""
    head = await rpc.call("eth_getBlockByNumber", ["latest", False])
    number, head_ts = hex_int(head["number"]), hex_int(head["timestamp"])
    known_lockers = lock_monitor.known_lockers if lock_monitor else frozenset()
    seen = SeenSet(cfg.seen.max_entries)
    notes: list[str] = []

    factory = await _router_factory(rpc, cfg.chain.router) if cfg.history.enabled else ""
    tokens = []
    bg = background_history and cfg.history.enabled
    for w in watchlist:
        ts, tnotes = await prepare_token(rpc, cfg, w, number=number, head_ts=head_ts, factory=factory,
                                         known_lockers=known_lockers, seen=seen, history=not bg)  # fmt: skip
        ts.tier1_pending = bg
        tokens.append(ts)
        notes += tnotes

    state = ChainState(
        tokens={ts.token: ts for ts in tokens},
        router=cfg.chain.router,
        max_link_depth=cfg.linking.max_depth,
        block_number=number,
        timestamp=head_ts,
        known_lockers=known_lockers,
        block_time_s=cfg.chain.block_time_s,
        retention_s=cfg.linking.receipt_retention_s,
        seen=seen,
    )
    obs: list[Observation] = [token_meta(ts, number, head_ts) for ts in tokens]
    if lock_monitor is not None:
        header = BlockHeader(number, head.get("hash", "0x"), head.get("parentHash", "0x"), head_ts)
        obs += await lock_monitor.snapshot_all(state.interest().lock_targets, header)
    for o in obs:
        state.apply(o)
    return BootstrapResult(state, obs, notes, pending=[ts for ts in tokens if bg], factory=factory, head_ts=head_ts)


async def prepare_token(rpc: RpcClient, cfg: Config, w: WatchedToken, *, number: int, head_ts: int, factory: str,
                        known_lockers: frozenset[str], seen: SeenSet,
                        history: bool = True) -> tuple[TokenState, list[str]]:  # fmt: skip
    """Snapshot one token at block `number` and fold in tier-1 history (if enabled and `history`).
    Shared by start-up and discovery promotion."""
    tag = hex(number)
    ts = await bootstrap_token(rpc, w, quote_token=cfg.chain.quote_token, tag=tag, head_ts=head_ts)
    notes: list[str] = []
    if cfg.history.enabled and history:
        hist = await rebuild(
            rpc, ts.watch, token_is_token0=ts.token_is_token0, factory=factory, quote=cfg.chain.quote_token,
            router=cfg.chain.router, head=number, head_ts=head_ts, cfg=cfg.history,
            max_depth=cfg.linking.max_depth, block_time_s=cfg.chain.block_time_s,
            known_lockers=known_lockers, seen=seen,
        )  # fmt: skip
        merge_history(ts, hist)
        if hist.lp_candidates:  # replayed LP balances can be partial: re-read the exact ones
            cands = [a for a in hist.lp_candidates if a not in (ZERO_ADDRESS, ts.pair)][:_MAX_LP_CANDIDATES]
            exact = await _balances(rpc, ts.pair, cands, tag)
            ts.lp_balances = {**{a: b for a, b in ts.lp_balances.items() if a not in cands}, **exact}
        notes += [f"{w.symbol}: {n}" for n in hist.notes]
        notes.append(f"{w.symbol}: pair created @ {hist.pair_created_block}, token created @ "
                     f"{hist.token_created_block}, history {'complete' if hist.complete else 'partial'} "
                     f"({hist.log_calls} getLogs calls)")  # fmt: skip
    for a in (*ts.balances, *ts.lp_balances):  # snapshot addresses count as seen too
        seen.add(a)
    return ts, notes


def token_meta(ts: TokenState, number: int, head_ts: int) -> TokenMeta:
    return TokenMeta(
        token=ts.token, block_number=number, timestamp=head_ts, monitoring_start_block=number,
        pair_created_block=ts.pair_created_block, token_created_block=ts.token_created_block,
        history_complete=ts.history_complete, lp_total_supply=ts.lp_total_supply,
        lp_holders=tuple(sorted((a, b) for a, b in ts.lp_balances.items() if b > 0)),
        pair_created_ts=ts.pair_created_ts,
    )  # fmt: skip


async def _router_factory(rpc: RpcClient, router: str) -> str:
    try:
        return abi.word_to_address(await _call_uint(rpc, router, abi.SEL_FACTORY, "latest"))
    except (RpcError, ValueError, IndexError) as e:
        raise ConfigError(f"router {router} does not answer factory(): {e}") from e
