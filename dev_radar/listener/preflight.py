"""Start-up checks against the live chain, run before spending time monitoring.

Config holds addresses that were typed by hand, so verify them on chain:
  - the router is a contract that answers factory() and WETH(), and its WETH()
    is our quote token
  - factory.getPair(token, quote) is the pair in the watchlist, so the canary's
    getAmountsOut quotes the same pool we watch
  - (sell simulation) our wallet's allowance for the router covers our balance
  - each configured LP locker has code and answers its adapter's interface
    (WARN only: an unverified locker just yields no lock data, never guessed times)
"""

from __future__ import annotations

from dataclasses import dataclass

from ..config import Config, WatchedToken
from .locks import build_providers
from ..types import ZERO_ADDRESS
from . import abi
from .rpc import RpcClient, RpcError

OK, WARN, FATAL = "ok", "warn", "fatal"


@dataclass(frozen=True)
class Check:
    level: str  # ok | warn | fatal
    message: str


async def _call(rpc: RpcClient, to: str, data: str) -> str | None:
    """eth_call at latest; None when it reverts or returns no data (e.g. an EOA)."""
    try:
        res = await rpc.call("eth_call", [{"to": to, "data": data}, "latest"])
    except RpcError as e:
        if e.is_revert:
            return None
        raise
    return res if res and res != "0x" else None


async def _call_address(rpc: RpcClient, to: str, data: str) -> str | None:
    res = await _call(rpc, to, data)
    if res is None:
        return None
    try:
        addr = abi.word_to_address(abi.decode_uint(res))
    except (ValueError, IndexError):
        return None
    return None if addr == ZERO_ADDRESS else addr


async def _call_uint(rpc: RpcClient, to: str, data: str) -> int | None:
    res = await _call(rpc, to, data)
    try:
        return None if res is None else abi.decode_uint(res)
    except (ValueError, IndexError):
        return None


async def check_router(rpc: RpcClient, cfg: Config) -> tuple[list[Check], str | None]:
    router, quote = cfg.chain.router, cfg.chain.quote_token
    code = await rpc.call("eth_getCode", [router, "latest"])
    if not code or code in ("0x", "0x0"):
        return [Check(FATAL, f"no contract at router {router} on {cfg.chain.name}: wrong [chain] router?")], None
    factory = await _call_address(rpc, router, abi.SEL_FACTORY)
    if factory is None:
        return [Check(FATAL, f"router {router} does not answer factory(): not a UniswapV2-style router")], None
    checks = [Check(OK, f"router {router} → factory {factory}")]
    weth = await _call_address(rpc, router, abi.SEL_WETH)
    if weth != quote:
        checks.append(Check(FATAL, f"router WETH() = {weth}, but [chain] quote_token = {quote}"))
    else:
        checks.append(Check(OK, f"router WETH() matches quote_token {quote}"))
    return checks, factory


async def check_pairs(rpc: RpcClient, cfg: Config, factory: str, watchlist: list[WatchedToken]) -> list[Check]:
    checks = []
    for w in watchlist:
        data = abi.encode_call(abi.SEL_GET_PAIR, ["address", "address"], [w.token, cfg.chain.quote_token])
        pair = await _call_address(rpc, factory, data)
        if pair != w.pair:
            checks.append(Check(FATAL, f"{w.symbol}: factory.getPair(token, quote) = {pair}, watchlist pair = "
                                       f"{w.pair}; the canary would quote a different pool"))  # fmt: skip
        else:
            checks.append(Check(OK, f"{w.symbol}: pair {w.pair} confirmed by factory"))
    return checks


def approve_remedy(token: str, router: str, wallet: str, amount: int) -> str:
    data = abi.encode_call(abi.SEL_APPROVE, ["address", "uint256"], [router, amount])
    return (
        f"Remedy: from wallet {wallet}, send approve(spender={router}, amount={amount}) to token {token}.\n"
        f"    e.g. cast send {token} 'approve(address,uint256)' {router} {amount} --from {wallet}\n"
        f"    raw tx: to={token} data={data}\n"
        "    (Dev-Radar never signs; do this with your own wallet.) Or rerun with --quote-only to skip "
        "the sell simulation."
    )


async def check_allowances(rpc: RpcClient, cfg: Config, watchlist: list[WatchedToken]) -> list[Check]:
    wallet, router = cfg.canary.our_wallet, cfg.chain.router
    if wallet is None:
        return [Check(FATAL, "[canary] our_wallet is not set; the sell simulation needs it (or run quote-only)")]
    checks = []
    for w in watchlist:
        allowance = await _call_uint(rpc, w.token, abi.encode_call(abi.SEL_ALLOWANCE, ["address", "address"], [wallet, router]))
        balance = await _call_uint(rpc, w.token, abi.encode_call(abi.SEL_BALANCE_OF, ["address"], [wallet]))
        allowance, balance = allowance or 0, balance or 0
        if allowance == 0:
            checks.append(Check(FATAL, f"{w.symbol}: wallet {wallet} has ZERO allowance for router {router}. "
                                       "Every simulated sell would revert, so E9 could not see traps.\n    "
                                       + approve_remedy(w.token, router, wallet, 2**256 - 1)))  # fmt: skip
        elif balance == 0:
            checks.append(Check(WARN, f"{w.symbol}: wallet holds 0 tokens; sell simulation skipped, quote-only canary"))
        elif allowance < balance:
            checks.append(Check(FATAL, f"{w.symbol}: allowance {allowance} < balance {balance}; a simulated "
                                       "full-position sell would revert.\n    "
                                       + approve_remedy(w.token, router, wallet, 2**256 - 1)))  # fmt: skip
        else:
            checks.append(Check(OK, f"{w.symbol}: allowance covers our balance ({balance})"))
    return checks


async def check_lockers(rpc: RpcClient, cfg: Config, watchlist: list[WatchedToken]) -> list[Check]:
    checks = []
    probe_lp = watchlist[0].pair if watchlist else cfg.chain.quote_token
    for address, provider in build_providers(cfg.locks).items():
        code = await rpc.call("eth_getCode", [address, "latest"])
        if not code or code in ("0x", "0x0"):
            checks.append(Check(WARN, f"locker {provider.name} {address}: no contract code on {cfg.chain.name}; "
                                      "its locks will not be read"))  # fmt: skip
            continue
        try:
            await provider.verify(rpc, probe_lp)
        except (RpcError, ValueError, IndexError) as e:
            checks.append(Check(WARN, f"locker {provider.name} {address}: interface check failed ({e}); "
                                      "lock data from it will be missing"))  # fmt: skip
            continue
        checks.append(Check(OK, f"locker {provider.name} {address} answers its interface"))
    return checks


async def preflight(rpc: RpcClient, cfg: Config, watchlist: list[WatchedToken], *, check_allowance: bool) -> list[Check]:
    checks, factory = await check_router(rpc, cfg)
    if factory is None or any(c.level == FATAL for c in checks):
        return checks
    checks += await check_pairs(rpc, cfg, factory, watchlist)
    if check_allowance:
        checks += await check_allowances(rpc, cfg, watchlist)
    checks += await check_lockers(rpc, cfg, watchlist)
    return checks


def has_fatal(checks: list[Check]) -> bool:
    return any(c.level == FATAL for c in checks)
