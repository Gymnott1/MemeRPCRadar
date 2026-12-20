"""Chain state as seen by detectors. `apply()` is the only mutator.

Detectors receive state *before* an observation; the engine applies the
observation afterwards (DESIGN.md §1).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field, replace

from .config import WatchedToken
from .flows import is_plain_native_transfer, is_sell, propagate_links, token_flows, transfers_of
from .types import (
    ZERO_ADDRESS,
    BlockHeader,
    CanaryReading,
    CanaryTarget,
    HistoryUpdate,
    Interest,
    Tier1Update,
    LockInfo,
    LockSnapshot,
    LockTarget,
    Observation,
    SyncLog,
    TokenMeta,
    TransferLog,
    Tx,
)


class SeenSet:
    """Insert-only set of addresses with FIFO eviction at `max_entries`.

    Addresses are stored as 20-byte keys (~90 B per entry with the deque), so the
    2 M default cap costs roughly 200 MB.
    """

    def __init__(self, max_entries: int):
        self.max_entries = max_entries
        self._set: set[bytes] = set()
        self._order: deque[bytes] = deque()

    @staticmethod
    def _key(addr: str) -> bytes:
        return bytes.fromhex(addr[2:])

    def __contains__(self, addr: str) -> bool:
        return self._key(addr) in self._set

    def __len__(self) -> int:
        return len(self._set)

    def add(self, addr: str) -> None:
        k = self._key(addr)
        if k in self._set:
            return
        self._set.add(k)
        self._order.append(k)
        while len(self._order) > self.max_entries:
            self._set.discard(self._order.popleft())


@dataclass(frozen=True, slots=True)
class Receipt:
    timestamp: int
    block: int
    wallet: str
    amount: int


@dataclass(frozen=True, slots=True)
class Sell:
    timestamp: int
    block: int
    amount: int
    balance_before: int


@dataclass(frozen=True, slots=True)
class Funding:
    timestamp: int
    block: int
    funder: str
    wallet: str
    was_fresh: bool  # wallet had never been seen before this funding


@dataclass
class TokenState:
    watch: WatchedToken
    token_is_token0: bool
    total_supply: int = 0
    balances: dict[str, int] = field(default_factory=dict)
    lp_total_supply: int = 0
    lp_balances: dict[str, int] = field(default_factory=dict)
    linked: dict[str, int] = field(default_factory=dict)  # address -> hops from deployer
    sold: set[str] = field(default_factory=set)  # linked wallets seen selling
    reserve_token: int = 0
    reserve_quote: int = 0
    last_canary: CanaryReading | None = None
    monitoring_started_at_block: int = 0  # snapshot block (chain identity)
    monitoring_started_at_ts: int = 0  # snapshot block's timestamp: the young-watch discount counts from here
    pair_created_block: int | None = None
    pair_created_ts: int | None = None  # chain time of pair creation (lifecycle age rule)
    token_created_block: int | None = None
    history_complete: bool = False  # token Transfer history rebuilt from creation
    history_from_block: int | None = None  # tier-1 coverage starts here (tier 2 continues below it)
    tier1_pending: bool = False  # background tier-1 not applied yet: the listener holds this token's logs
    first_seen_ts: dict[str, int] = field(default_factory=dict)  # chain time of the first token Transfer per address
    locks: tuple[LockInfo, ...] = ()
    receipts: deque[Receipt] = field(default_factory=deque)  # token inflows to linked wallets (E3)
    fundings: deque[Funding] = field(default_factory=deque)  # gas fundings by linked wallets (E8)
    sells: dict[str, deque[Sell]] = field(default_factory=dict)  # linked-wallet sells (E2c)

    def __post_init__(self) -> None:
        self.linked.setdefault(self.watch.deployer, 0)
        for a in self.watch.linked:
            self.linked.setdefault(a, 1)

    @property
    def token(self) -> str:
        return self.watch.token

    @property
    def pair(self) -> str:
        return self.watch.pair

    def infra(self, router: str, known_lockers: frozenset[str] = frozenset()) -> frozenset[str]:
        """Addresses that must never become 'linked'."""
        return frozenset({ZERO_ADDRESS, self.token, self.pair, router, *self.watch.lockers, *known_lockers})

    def lp_share(self, holder: str) -> float:
        if self.lp_total_supply <= 0:
            return 0.0
        return self.lp_balances.get(holder, 0) / self.lp_total_supply

    # ---------------------------------------------------------------- apply

    def apply_tx(
        self,
        tx: Tx,
        *,
        router: str,
        max_depth: int,
        known_lockers: frozenset[str] = frozenset(),
        seen: SeenSet | None = None,
        retention_s: float = 86400,
    ) -> None:
        if tx.pending:
            return
        infra = self.infra(router, known_lockers)
        block = tx.block_number or 0

        if is_sell(tx, self.pair, self.token_is_token0):
            for addr, delta in token_flows(tx, self.token).items():
                if delta < 0 and addr in self.linked:
                    self.sold.add(addr)
                    self.sells.setdefault(addr, deque()).append(
                        Sell(tx.timestamp, block, -delta, self.balances.get(addr, 0)))

        transfers = transfers_of(tx, self.token)
        self.linked.update(propagate_links(self.linked, transfers, infra, max_depth))

        for lg in tx.logs:
            if isinstance(lg, TransferLog):
                if lg.address == self.token:
                    self._move(self.balances, lg, supply_attr="total_supply")
                    for a in (lg.src, lg.dst):
                        if a != ZERO_ADDRESS:
                            self.first_seen_ts.setdefault(a, tx.timestamp)
                    if lg.dst in self.linked and lg.dst not in infra and self.linked[lg.dst] > 0:
                        self.receipts.append(Receipt(tx.timestamp, block, lg.dst, lg.value))
                elif lg.address == self.pair:
                    self._move(self.lp_balances, lg, supply_attr="lp_total_supply")
            elif isinstance(lg, SyncLog) and lg.address == self.pair:
                if self.token_is_token0:
                    self.reserve_token, self.reserve_quote = lg.reserve0, lg.reserve1
                else:
                    self.reserve_token, self.reserve_quote = lg.reserve1, lg.reserve0

        if is_plain_native_transfer(tx) and tx.sender in self.linked and tx.to not in infra:
            fresh = seen is not None and tx.to not in seen
            self.fundings.append(Funding(tx.timestamp, block, tx.sender, tx.to, fresh))
            self.linked.update(propagate_links(self.linked, [(tx.sender, tx.to)], infra, max_depth))

        cutoff = tx.timestamp - retention_s
        while self.receipts and self.receipts[0].timestamp < cutoff:
            self.receipts.popleft()
        while self.fundings and self.fundings[0].timestamp < cutoff:
            self.fundings.popleft()
        for addr in [a for a, q in self.sells.items() if q and q[-1].timestamp < cutoff]:
            del self.sells[addr]
        for q in self.sells.values():
            while q and q[0].timestamp < cutoff:
                q.popleft()

    def apply_history(self, upd: HistoryUpdate, *, router: str, max_depth: int,
                      known_lockers: frozenset[str] = frozenset()) -> None:  # fmt: skip
        """Merge tier-2 history: add only what live tracking cannot already know."""
        for a, bal in upd.lp_holders:  # absent from state ⇒ untouched since the snapshot
            if a not in self.lp_balances and bal > 0:
                self.lp_balances[a] = bal
        infra = self.infra(router, known_lockers)
        self.linked.update(propagate_links(self.linked, list(upd.links), infra, max_depth))
        self.sold |= {a for a in upd.sellers if a in self.linked}

    def apply_tier1(self, upd: Tier1Update) -> None:
        """Fold a background tier-1 rebuild into the snapshot (same rules as history.merge_history).
        The listener held this token's logs until now, so the state is still the pure snapshot."""
        self.tier1_pending = False
        if upd.error is not None:
            return
        self.pair_created_block = upd.pair_created_block
        self.pair_created_ts = upd.pair_created_ts
        self.token_created_block = upd.token_created_block
        self.history_from_block = upd.from_block
        snap_lp = dict(self.lp_balances)
        self.lp_balances = {a: b for a, b in upd.lp_replayed if b > 0}
        self.lp_balances.update(upd.lp_holders)  # exact re-reads at the snapshot block
        self.lp_balances.update(snap_lp)  # snapshot reads win
        if not upd.complete:
            return
        snap = dict(self.balances)
        self.balances = {a: b for a, b in upd.balances if b > 0}
        self.balances.update(snap)
        self.first_seen_ts = dict(upd.first_seen)
        self.sold |= set(upd.sold)
        for a, d in upd.linked:
            if d < self.linked.get(a, d + 1):
                self.linked[a] = d
        self.receipts = deque(Receipt(*r) for r in upd.receipts)
        self.sells = {}
        for w, t, b, amt, bal in upd.sells:
            self.sells.setdefault(w, deque()).append(Sell(t, b, amt, bal))
        self.history_complete = True

    def apply_locks(self, snap: LockSnapshot) -> None:
        """Replace locks of the queried lockers; keep first-discovery blocks of known locks."""
        known = {(lk.locker, lk.lock_id): lk for lk in self.locks}
        queried = set(snap.queried_lockers)
        kept = [lk for lk in self.locks if lk.locker not in queried]
        fresh = []
        for lk in snap.locks:
            old = known.get((lk.locker, lk.lock_id))
            fresh.append(replace(lk, discovered_block=old.discovered_block) if old else lk)
        self.locks = tuple(kept + fresh)

    def _move(self, book: dict[str, int], lg: TransferLog, *, supply_attr: str) -> None:
        if lg.src == ZERO_ADDRESS:
            setattr(self, supply_attr, getattr(self, supply_attr) + lg.value)
        else:
            book[lg.src] = book.get(lg.src, 0) - lg.value
        if lg.dst == ZERO_ADDRESS:
            setattr(self, supply_attr, getattr(self, supply_attr) - lg.value)
        else:
            book[lg.dst] = book.get(lg.dst, 0) + lg.value


def tx_addresses(tx: Tx) -> set[str]:
    out = {tx.sender}
    if tx.to:
        out.add(tx.to)
    for lg in tx.logs:
        if isinstance(lg, TransferLog):
            out.update((lg.src, lg.dst))
    out.discard(ZERO_ADDRESS)
    return out


@dataclass
class ChainState:
    tokens: dict[str, TokenState]
    router: str
    max_link_depth: int
    block_number: int = 0
    timestamp: int = 0
    known_lockers: frozenset[str] = frozenset()
    block_time_s: float = 2.0
    retention_s: float = 86400
    seen: SeenSet = field(default_factory=lambda: SeenSet(2_000_000))
    # Called when the watch set or a token's hold changes (the event listener resubscribes/releases at once).
    watch_hooks: list = field(default_factory=list, repr=False, compare=False)

    def watch_changed(self) -> None:
        for hook in list(self.watch_hooks):
            hook()

    def apply(self, obs: Observation) -> None:
        if isinstance(obs, BlockHeader):
            self.block_number, self.timestamp = obs.number, obs.timestamp
        elif isinstance(obs, Tx):
            if obs.pending:
                return
            for ts in self.tokens.values():
                ts.apply_tx(
                    obs,
                    router=self.router,
                    max_depth=self.max_link_depth,
                    known_lockers=self.known_lockers,
                    seen=self.seen,
                    retention_s=self.retention_s,
                )
            for a in tx_addresses(obs):  # after the tokens: they read "seen before this tx"
                self.seen.add(a)
        elif isinstance(obs, CanaryReading):
            ts = self.tokens.get(obs.token)
            if ts is not None:
                # A disabled reading resets the baseline: E9 restarts cleanly when re-enabled.
                ts.last_canary = None if obs.disabled_reason else obs
        elif isinstance(obs, LockSnapshot):
            ts = self.tokens.get(obs.token)
            if ts is not None:
                ts.apply_locks(obs)
        elif isinstance(obs, HistoryUpdate):
            ts = self.tokens.get(obs.token)
            if ts is not None:
                ts.apply_history(obs, router=self.router, max_depth=self.max_link_depth,
                                 known_lockers=self.known_lockers)  # fmt: skip
        elif isinstance(obs, Tier1Update):
            ts = self.tokens.get(obs.token)
            if ts is not None:
                ts.apply_tier1(obs)
                self.watch_changed()  # releases the held logs, which now land on the merged state
        elif isinstance(obs, TokenMeta):
            ts = self.tokens.get(obs.token)
            if ts is not None:
                ts.monitoring_started_at_block = obs.monitoring_start_block
                ts.monitoring_started_at_ts = obs.timestamp
                ts.pair_created_block = obs.pair_created_block
                ts.pair_created_ts = obs.pair_created_ts
                ts.token_created_block = obs.token_created_block
                ts.history_complete = obs.history_complete
                ts.lp_total_supply = obs.lp_total_supply
                ts.lp_balances = dict(obs.lp_holders)

    def interest(self) -> Interest:
        tokens = set(self.tokens)
        pairs = {ts.pair for ts in self.tokens.values()}
        senders: set[str] = set()
        canary, locks = [], []
        for ts in self.tokens.values():
            senders.update(ts.linked)
            holders = tuple((a, b) for a, b in ts.lp_balances.items() if b > 0)
            senders.update(a for a, _ in holders)
            canary.append(CanaryTarget(ts.token, ts.pair, ts.token_is_token0, ts.watch.canary_amount))
            locks.append(LockTarget(ts.token, ts.pair, ts.lp_total_supply, holders))
        return Interest(
            log_addresses=frozenset(tokens | pairs),
            call_targets=frozenset(tokens | pairs | {self.router}),
            tracked_senders=frozenset(senders),
            canary_targets=tuple(canary),
            lock_targets=tuple(locks),
            starts=tuple((a, ts.monitoring_started_at_block) for ts in self.tokens.values() for a in (ts.token, ts.pair)),
            held=frozenset(a for ts in self.tokens.values() if ts.tier1_pending for a in (ts.token, ts.pair)),
        )
