"""LP lock discovery: per-locker adapters plus classification of LP holders.

LockProvider adapters read lock records for an LP token from a locker contract.
Every decoded record is sanity-checked. A structural mismatch (wrong
token/id, non-address owner, bad layout) fails the whole read and becomes a
LOCKER_DECODE_FAILED notice.

Unlock-time units are resolved by `resolve_unlock_time`, a two-candidate
check. The raw value is tried as seconds and, when it is above 10^10, as
milliseconds (raw // 1000). Whichever lands in [now − 2 y, now + 10 y] is
kept; the windows are too narrow for both to fit. If neither fits, the record
is skipped and reported as LOCK_TIME_UNRESOLVED with the raw value, and the
token's other locks still count. PinkLock V2 on Base stores tgeDate in
milliseconds for recent locks.

LockMonitor runs at start-up and every `refresh_s` seconds of chain time. For each LP holder
with at least `min_holder_share` of the LP:
  - burn address          → ignored (burned liquidity is not a risk)
  - known locker          → adapter reads the locks → LockSnapshot
  - other contract        → HOLDER_UNKNOWN notice (once per holder), no score
  - EOA                   → nothing (E4/E6 watch it)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Protocol

from ..config import LocksConfig
from ..types import BlockHeader, LockInfo, LockSnapshot, LockTarget, Notice, Observation
from . import abi
from .rpc import TRANSIENT_ERRORS, RpcClient, RpcError

log = logging.getLogger(__name__)

_MIN_TS, _MAX_TS = 1_400_000_000, 32_503_680_000  # 2014 … year 3000 (structural sanity only)
_YEAR_S = 365 * 86400
_MS_ABOVE = 10**10  # seconds values stay below this until the year 2286


def resolve_unlock_time(raw: int, now: int) -> tuple[int, str] | None:
    """(unix seconds, unit) for a raw unlock time, or None if no candidate fits."""
    lo, hi = now - 2 * _YEAR_S, now + 10 * _YEAR_S
    candidates = [(raw, "s")]
    if raw > _MS_ABOVE:
        candidates.append((raw // 1000, "ms"))
    fits = [(t, u) for t, u in candidates if lo <= t <= hi]
    return fits[0] if len(fits) == 1 else None


@dataclass(frozen=True)
class RawLock:
    lock_id: int
    owner: str
    amount: int
    unlock_time: int


@dataclass
class LockRead:
    locks: list[RawLock] = field(default_factory=list)  # unlock_time is the raw on-chain value

    def add(self, lock_id: int, owner: str, amount: int, unlock_raw: int) -> None:
        self.locks.append(RawLock(lock_id, owner, amount, unlock_raw))

    def resolved(self, now: int) -> tuple[list[RawLock], list[dict]]:
        """(locks with unlock times in seconds, unresolved problems) at chain time `now`."""
        ok, bad = [], []
        for r in self.locks:
            res = resolve_unlock_time(r.unlock_time, now)
            if res is None:
                bad.append({"lock_id": r.lock_id, "owner": r.owner, "amount": r.amount, "raw_unlock_time": r.unlock_time,
                            "problem": f"unlock time {r.unlock_time} fits neither seconds nor milliseconds"})  # fmt: skip
            else:
                ok.append(RawLock(r.lock_id, r.owner, r.amount, res[0]))
        return ok, bad


class DecodeError(ValueError):
    pass


def _addr(w: int) -> str:
    if w >> 160:
        raise DecodeError("owner word is not an address")
    return abi.word_to_address(w)


def _ts(w: int) -> int:
    if not _MIN_TS <= w <= _MAX_TS:
        raise DecodeError(f"implausible timestamp {w}")
    return w


class LockProvider(Protocol):
    name: str
    address: str

    async def locks_for(self, rpc: RpcClient, lp_token: str, tag: str) -> LockRead: ...

    async def verify(self, rpc: RpcClient, lp_token: str) -> None:
        """Raise if the contract does not answer this adapter's interface."""


async def _call(rpc: RpcClient, to: str, data: str, tag: str) -> str:
    res = await rpc.call("eth_call", [{"to": to, "data": data}, tag])
    if not res or res == "0x":
        raise DecodeError("empty return data")
    return res


class UncxV2Locker:
    """UNCX Uniswap-V2 LP locker, current interface (the Base deployment).

    Lock ids per LP: TOKEN_LOCKS(lp, i) for i < getNumLocksForToken(lp).
    Record: LOCKS(id) = (lpToken, lockDate, amount, initialAmount, unlockDate,
    lockID, owner, countryCode). Layout confirmed against live Base records
    (2026-12-20). amount == 0 means fully withdrawn."""

    name = "uncx_v2"

    def __init__(self, address: str):
        self.address = address

    async def _uint(self, rpc: RpcClient, sel: str, types: list[str], args: list, tag: str) -> int:
        return abi.decode_uint(await _call(rpc, self.address, abi.encode_call(sel, types, args), tag))

    async def _record(self, rpc: RpcClient, lp_token: str, lock_id: int, tag: str) -> tuple[str, int, int]:
        """(owner, amount, raw unlock time) of LOCKS(lock_id)."""
        w = abi.words(await _call(rpc, self.address, abi.encode_call(abi.SEL_UNCX_LOCK, ["uint256"], [lock_id]), tag))
        if len(w) < 7:
            raise DecodeError(f"LOCKS returned {len(w)} words")
        lp, lock_date, amount, _initial, unlock, rec_id, owner = w[:7]
        if _addr(lp) != lp_token or rec_id != lock_id:
            raise DecodeError("LOCKS record does not match the requested lp/id")
        _ts(lock_date)
        return _addr(owner), amount, unlock

    async def verify(self, rpc: RpcClient, lp_token: str) -> None:
        """Decode one real lock record end to end (not just 'a call answers')."""
        n = await self._uint(rpc, abi.SEL_UNCX_NUM_LOCKED_TOKENS, [], [], "latest")
        if n == 0:
            return
        lp = _addr(await self._uint(rpc, abi.SEL_UNCX_LOCKED_TOKEN_AT, ["uint256"], [n - 1], "latest"))
        if await self._uint(rpc, abi.SEL_UNCX_NUM_LOCKS, ["address"], [lp], "latest") == 0:
            return
        lock_id = await self._uint(rpc, abi.SEL_UNCX_TOKEN_LOCK_ID, ["address", "uint256"], [lp, 0], "latest")
        await self._record(rpc, lp, lock_id, "latest")

    async def locks_for(self, rpc: RpcClient, lp_token: str, tag: str) -> LockRead:
        out = LockRead()
        n = await self._uint(rpc, abi.SEL_UNCX_NUM_LOCKS, ["address"], [lp_token], tag)
        for i in range(n):
            lock_id = await self._uint(rpc, abi.SEL_UNCX_TOKEN_LOCK_ID, ["address", "uint256"], [lp_token, i], tag)
            owner, amount, unlock = await self._record(rpc, lp_token, lock_id, tag)
            if amount > 0:
                out.add(lock_id, owner, amount, unlock)
        return out


class UncxV2LegacyLocker:
    """Older UNCX UniswapV2Locker (e.g. Ethereum mainnet): tokenLocks(lp, i) =
    (lockDate, amount, initialAmount, unlockDate, lockID, owner), or the 5-field
    fork layout without initialAmount."""

    name = "uncx_v2_legacy"

    def __init__(self, address: str):
        self.address = address

    async def _count(self, rpc: RpcClient, lp_token: str, tag: str) -> int:
        data = abi.encode_call(abi.SEL_UNCX_NUM_LOCKS, ["address"], [lp_token])
        return abi.decode_uint(await _call(rpc, self.address, data, tag))

    async def verify(self, rpc: RpcClient, lp_token: str) -> None:
        await self._count(rpc, lp_token, "latest")

    async def locks_for(self, rpc: RpcClient, lp_token: str, tag: str) -> LockRead:
        out = LockRead()
        for i in range(await self._count(rpc, lp_token, tag)):
            data = abi.encode_call(abi.SEL_UNCX_TOKEN_LOCKS, ["address", "uint256"], [lp_token, i])
            w = abi.words(await _call(rpc, self.address, data, tag))
            if len(w) >= 6:
                _lock_date, amount, _initial, unlock, lock_id, owner = w[:6]
            elif len(w) == 5:
                _lock_date, amount, unlock, lock_id, owner = w
            else:
                raise DecodeError(f"tokenLocks returned {len(w)} words")
            _ts(_lock_date)
            if amount > 0:
                out.add(lock_id, _addr(owner), amount, unlock)
        return out


class PinkLockV2:
    """PinkSale PinkLock V2: getLocksForToken(token, 0, n-1), n = totalLockCountForToken.

    Lock = (id, token, owner, amount, lockDate, tgeDate, tgeBps, cycle, cycleBps,
    unlockedAmount, description). tgeDate is the (first) unlock time;
    amount − unlockedAmount is still locked."""

    name = "pinklock_v2"

    def __init__(self, address: str):
        self.address = address

    async def _count(self, rpc: RpcClient, lp_token: str, tag: str) -> int:
        data = abi.encode_call(abi.SEL_PINK_LOCK_COUNT, ["address"], [lp_token])
        return abi.decode_uint(await _call(rpc, self.address, data, tag))

    async def verify(self, rpc: RpcClient, lp_token: str) -> None:
        await self._count(rpc, lp_token, "latest")

    async def locks_for(self, rpc: RpcClient, lp_token: str, tag: str) -> LockRead:
        n = await self._count(rpc, lp_token, tag)
        if n == 0:
            return LockRead()
        data = abi.encode_call(abi.SEL_PINK_LOCKS_FOR_TOKEN, ["address", "uint256", "uint256"], [lp_token, 0, n - 1])
        w = abi.words(await _call(rpc, self.address, data, tag))
        try:
            arr = w[0] // 32
            count = w[arr]
            out = LockRead()
            for i in range(count):
                start = arr + 1 + w[arr + 1 + i] // 32
                lock_id, token, owner, amount, lock_date, tge_date, *_rest = w[start : start + 10]
                unlocked = w[start + 9]
                if _addr(token) != lp_token:
                    raise DecodeError("lock token mismatch")
                _ts(lock_date)
                remaining = amount - unlocked
                if remaining > 0:
                    out.add(lock_id, _addr(owner), remaining, tge_date)
            return out
        except IndexError as e:
            raise DecodeError("malformed Lock[] return") from e


ADAPTERS = {"uncx_v2": UncxV2Locker, "uncx_v2_legacy": UncxV2LegacyLocker, "pinklock_v2": PinkLockV2}


def build_providers(cfg: LocksConfig) -> dict[str, LockProvider]:
    out = {}
    for pr in cfg.providers:
        if pr.kind not in ADAPTERS:
            raise ValueError(f"unknown lock adapter kind {pr.kind!r}; have {sorted(ADAPTERS)}")
        out[pr.address] = ADAPTERS[pr.kind](pr.address)
    return out


class LockMonitor:
    def __init__(self, rpc: RpcClient, providers: dict[str, LockProvider], cfg: LocksConfig):
        self.rpc = rpc
        self.providers = providers
        self.cfg = cfg
        self._last_block: int | None = None
        self._last_ts: int | None = None
        self._is_contract: dict[str, bool] = {}
        self._reported: set[tuple[str, str, str]] = set()  # (token, holder, code[+lock id])

    @property
    def known_lockers(self) -> frozenset[str]:
        return frozenset(self.providers)

    async def on_block(self, header: BlockHeader, interest) -> list[Observation]:
        """Listener hook (per block or per snapshot tick): refresh every `refresh_s`."""
        if self._last_ts is not None and header.timestamp - self._last_ts < self.cfg.refresh_s:
            return []
        return await self.snapshot_all(interest.lock_targets, header)

    async def snapshot_all(self, targets: tuple[LockTarget, ...], header: BlockHeader) -> list[Observation]:
        self._last_block = header.number
        self._last_ts = header.timestamp
        out: list[Observation] = []
        for t in targets:
            out += await self.snapshot(t, header)
        return out

    async def snapshot(self, t: LockTarget, header: BlockHeader) -> list[Observation]:
        tag = hex(header.number)
        locks: list[LockInfo] = []
        queried: list[str] = []
        notices: list[Notice] = []
        if t.lp_total_supply <= 0:
            return []
        for holder, bal in sorted(t.lp_holders, key=lambda hb: -hb[1]):
            share = bal / t.lp_total_supply
            if share < self.cfg.min_holder_share or holder in self.cfg.burn_addresses:
                continue
            provider = self.providers.get(holder)
            if provider is not None:
                try:
                    raw = await provider.locks_for(self.rpc, t.pair, tag)
                except DecodeError as e:
                    notices.append(self._notice(t, header, "LOCKER_DECODE_FAILED", holder,
                                                provider=provider.name, error=str(e), lp_share=share))  # fmt: skip
                    continue
                except (*TRANSIENT_ERRORS, RpcError) as e:
                    log.warning("lock read %s for %s failed: %s", provider.name, t.token, e)
                    continue  # not queried: previous locks for this locker stay
                queried.append(holder)
                good, unresolved = raw.resolved(header.timestamp)
                locks += [LockInfo(holder, provider.name, r.lock_id, r.owner, r.amount, r.unlock_time, header.number)
                          for r in good]  # fmt: skip
                for u in unresolved:
                    notices.append(self._notice(t, header, "LOCK_TIME_UNRESOLVED", holder, provider=provider.name,
                                                key=str(u["lock_id"]), lp_share=u["amount"] / t.lp_total_supply,
                                                **u))  # fmt: skip
                continue
            try:
                contract = await self._contract(holder, tag)
            except (*TRANSIENT_ERRORS, RpcError) as e:
                log.warning("getCode %s failed: %s", holder, e)
                continue
            if contract:
                notices.append(self._notice(t, header, "HOLDER_UNKNOWN", holder, lp_share=share,
                                            hint="LP held by a contract with no lock adapter"))  # fmt: skip
        notices = [n for n in notices if n is not None]
        snap = LockSnapshot(t.token, header.number, header.timestamp, tuple(locks), tuple(queried))
        return [snap, *notices]

    def _notice(self, t: LockTarget, header: BlockHeader, code: str, holder: str, key: str = "",
                **details) -> Notice | None:  # fmt: skip
        key = (t.token, holder, code + key)
        if key in self._reported:
            return None
        self._reported.add(key)
        return Notice(t.token, header.number, header.timestamp, code, {"holder": holder, **details})

    async def _contract(self, addr: str, tag: str) -> bool:
        if addr not in self._is_contract:
            code = await self.rpc.call("eth_getCode", [addr, tag])
            self._is_contract[addr] = bool(code) and code not in ("0x", "0x0")
        return self._is_contract[addr]
