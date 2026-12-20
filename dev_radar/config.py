"""Load config/default.toml (all constants) and watchlist.toml (tokens)."""

from __future__ import annotations

import math
import os
import re
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any, Mapping

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "default.toml"

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_SCORING_KEYS = {"enabled", "weight", "half_life_s"}


class ConfigError(ValueError):
    pass


EVM_CHAINS = ("base",)
SOLANA_CHAINS = ("solana",)
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_EVM_RE = re.compile(r"0x[0-9a-fA-F]{40}")
# EVM watchlist field -> the Solana field that plays the same role
_EVM_TO_SOL = {"token": "mint", "pair": "pool", "deployer": "deployer", "linked": "linked"}
_SOL_TO_EVM = {v: k for k, v in _EVM_TO_SOL.items()}


def _field_name(label: str) -> str:
    """'watchlist token #0 (X): linked[1]' -> 'linked'."""
    words = re.findall(r"[A-Za-z_]+", re.sub(r"\[\d+\]$", "", label.strip()))
    return words[-1] if words else label


def is_evm_address(a: str) -> bool:
    """0x + 40 hex, any case. EIP-55 checksums are not enforced."""
    return isinstance(a, str) and bool(_EVM_RE.fullmatch(a.strip()))


def is_solana_address(a: str) -> bool:
    """Base58, 32–44 chars, decoding to a 32-byte public key."""
    if not isinstance(a, str) or not 32 <= len(a := a.strip()) <= 44 or any(c not in _B58 for c in a):
        return False
    n = 0
    for c in a:
        n = n * 58 + _B58.index(c)
    leading = len(a) - len(a.lstrip("1"))
    return leading + (n.bit_length() + 7) // 8 == 32


def norm_address(a: str, field: str = "address") -> str:
    """Validate and lower-case an EVM address; name `field` in the error."""
    if is_evm_address(a):
        return a.strip().lower()
    if is_solana_address(a):
        base = _field_name(field)
        hint = f" and field {_EVM_TO_SOL[base]!r}" if _EVM_TO_SOL.get(base, base) != base else ""
        raise ConfigError(f"{field} looks like a Solana address ({a!r}) — did you mean chain = 'solana'{hint}?")
    raise ConfigError(f"{field} is not an EVM address (0x + 40 hex): {a!r}")


def norm_solana_address(a: str, field: str = "address") -> str:
    """Validate a Solana address (case-sensitive, returned unchanged)."""
    if is_solana_address(a):
        return a.strip()
    if is_evm_address(a):
        base = _field_name(field)
        hint = f" and field {_SOL_TO_EVM[base]!r}" if _SOL_TO_EVM.get(base, base) != base else ""
        raise ConfigError(f"{field} looks like an EVM address ({a!r}) — did you mean chain = 'base'{hint}?")
    raise ConfigError(f"{field} is not a Solana address (base58, 32–44 chars, 32 bytes): {a!r}")


@dataclass(frozen=True)
class ChainConfig:
    name: str
    chain_id: int
    ws_url: str
    confirmations: int
    mempool_enabled: bool
    mempool_full_tx: bool
    router: str
    quote_token: str
    block_time_s: float  # nominal; converts time windows to block counts
    ws_url_backup: str = ""  # optional failover provider (DEV_RADAR_WS_URL_BACKUP)
    watchdog_s: float = 30.0  # no new head for this long → reconnect + resubscribe + gap-fill
    failover_after: int = 3  # failed reconnect cycles before switching to ws_url_backup
    alert_cooldown_s: float = 600.0  # identical alert (token + content hash) printed at most once per this
    health_interval_s: float = 60.0  # HEALTH heartbeat line period (wall clock)
    snapshot_interval_s: float = 30.0  # allowance re-checks and lock refresh ticks
    listener: str = "events"  # "events" (logs + newHeads subscriptions) or "blocks" (legacy per-block polling)
    tx_subscription: str = "alchemy_minedTransactions"  # insider tx feed for E8 / native links; "" = off
    header_store_interval_s: float = 10.0  # persist at most one bare BlockHeader per this (clock rows)
    interest_refresh_s: float = 5.0  # events listener: re-check the watch set (resubscribe on change)
    release_max_logs: int = 2000  # held/backfilled logs drain in slices of at most this many logs ...
    release_step_s: float = 0.3  # ... sized so one slice costs the consumer at most this long


@dataclass(frozen=True)
class AmmConfig:
    fee_bps: int


@dataclass(frozen=True)
class LinkingConfig:
    max_depth: int
    receipt_retention_s: float  # how long token receipts / gas fundings of linked wallets are kept (E3, E8)


@dataclass(frozen=True)
class HistoryConfig:
    enabled: bool
    max_log_calls: int  # eth_getLogs budget per token for the start-up backfill
    initial_span: int  # first getLogs block span; 0 = try the whole range, shrink on provider limits
    lookback_s: float  # PairCreated scan bound (seconds) when the creation block cannot be bisected
    tier1_s: float = 21600.0  # tier-1 start-up backfill: the last 6 h of token + pair logs
    concurrency: int = 4  # parallel eth_getLogs requests during backfill
    max_seconds: float = 0.0  # backfill time budget per token; 0 = none
    tier2_enabled: bool = True  # background: LP holders + insider outflows since creation
    tier2_max_calls: int = 3000  # per token, its own budget (not shared with tier 1)
    tier2_concurrency: int = 2
    tier2_min_interval_s: float = 0.25  # pacing between tier-2 calls on the live websocket (low priority)
    tier2_max_insiders: int = 50  # topic1-filtered insider wallets per token (OR-list per round)
    bg_min_interval_s: float = 0.2  # event mode: tier-1 runs in the background, paced on the live websocket


@dataclass(frozen=True)
class LifecycleConfig:
    """Watchlist rotation and outcome labels (dev_radar/lifecycle.py). All durations in seconds."""

    enabled: bool = True
    max_age_s: float = 14 * 86400  # retire: pair older than this
    lp_retire_drop: float = 0.60  # retire: LP (quote reserve) this far below its peak
    dead_volume_s: float = 86400  # retire: no Swap for this long
    rug_lp_drop: float = 0.70  # label RUGGED: LP drop within any rug_window_s
    rug_window_s: float = 48 * 3600
    rug_insider_sold: float = 0.80  # label RUGGED: insiders sold this share of their position
    check_interval_s: float = 60  # chain time between retirement checks
    sample_interval_s: float = 60  # LP window sampling (bounds memory)


@dataclass(frozen=True)
class ExecutorConfig:
    """Position protection (dev_radar/executor/). OFF by default; dry-run unless `--execute`."""

    enabled: bool = False  # kill switch: off = the executor is not even constructed (zero outbound)
    wallet: str = ""  # position wallet; "" = canary.our_wallet
    cooldown_s: float = 600  # at most one sell per token per this (wall clock, survives restarts via the store)
    slippage_bps: int = 1500  # amountOutMin = fresh quote × (1 − slippage); exits favour certainty over price
    deadline_s: int = 120  # router deadline from the chain time of the decision
    gas_multiplier: float = 1.3  # × eth_estimateGas
    fallback_gas: int = 500_000  # when estimateGas is unavailable
    base_fee_multiplier: float = 2.0  # maxFeePerGas = max(recent base fees) × this + tip
    priority_tip_gwei: float = 0.01  # fallback when eth_maxPriorityFeePerGas is unavailable
    max_fee_cap_gwei: float = 5.0  # never bid above this per gas
    reorg_confirm_blocks: int = 5  # the trigger evidence must be this deep (and still canonical) before a sell
    reorg_max_wait_s: float = 30.0  # give up (no send, cooldown released) if the depth cannot be confirmed
    receipt_poll_s: float = 0.5  # sent sell: receipt poll period until mined or past its deadline
    receipt_grace_s: float = 10.0  # chain-time grace after the tx deadline before declaring it expired
    rebroadcast: bool = True  # reverted/expired sell: ONE more attempt with fresh quote + gas
    rpc_url: str = ""  # "" = the live RPC; an http(s) endpoint (e.g. a protect RPC) for all executor calls
    value_margin: float = 2.0  # sell only if the fresh quote ≥ gas cost × this; else keep the tokens (revival watch)
    revival_poll_s: float = 30.0  # revival-watch quote cadence for tokens kept by the value gate


@dataclass(frozen=True)
class DiscoveryConfig:
    """New-pair discovery (dev_radar/discovery.py). Durations in seconds."""

    enabled: bool = True
    factory: str = ""  # UniV2 factory; "" = the router's factory()
    max_candidates: int = 50  # candidate set cap; the oldest unpromoted candidate is dropped
    poll_interval_s: float = 30  # candidate getReserves cadence
    eth_usd_approx: float = 3300  # rough ETH price: converts the USD threshold to WETH
    usd_threshold: float = 500  # promote when the pair's WETH side is worth more than this ...
    promotion_window_s: float = 600  # ... continuously for this long (chain time)
    watched_cap: int = 8  # promotions only fill free slots; nothing is evicted early
    symbol_blacklist: tuple[str, ...] = ()  # case-insensitive exact symbols
    deployer_blacklist: tuple[str, ...] = ()
    blacklist_rugged_deployers: bool = True  # skip a promotion whose deployer has a prior RUGGED label
    gap_max_calls: int = 300  # getLogs budget to recover PairCreated logs missed during a resubscribe

    @property
    def min_weth(self) -> float:
        return self.usd_threshold / self.eth_usd_approx


@dataclass(frozen=True)
class LockProviderConfig:
    kind: str  # adapter: "uncx_v2" | "pinklock_v2"
    address: str


@dataclass(frozen=True)
class LocksConfig:
    refresh_s: float  # re-read lockers this often (chain time)
    min_holder_share: float  # LP holders below this share are not classified
    burn_addresses: tuple[str, ...]
    providers: tuple[LockProviderConfig, ...]


@dataclass(frozen=True)
class SeenConfig:
    max_entries: int  # E8 never-seen set, FIFO-capped


@dataclass(frozen=True)
class CanaryConfig:
    enabled: bool
    our_wallet: str | None
    mode: str  # "quote" | "quote+swap"
    interval_s: float = 5.0  # time cadence; every Swap on a watched pair also triggers a reading


@dataclass(frozen=True)
class Thresholds:
    clear: float
    armed: float
    exit_now: float


@dataclass(frozen=True)
class YouthDiscount:
    """Evidence from `detectors` is scaled by 1 − exp(−age_s / tau_s), where
    age_s counts chain time from the token's monitoring start."""

    detectors: tuple[str, ...]
    tau_s: float


@dataclass(frozen=True)
class ScoringConfig:
    prune_below: float  # drop evidence once its decayed contribution w·s·decay falls below this
    youth: YouthDiscount


@dataclass(frozen=True)
class StoreConfig:
    path: str
    retention_days: float


@dataclass(frozen=True)
class EvidenceWeight:
    enabled: bool
    weight: float
    half_life_s: float

    @property
    def tau(self) -> float:
        """Decay constant τ for exp(−Δt/τ), from the half-life."""
        return self.half_life_s / math.log(2)


@dataclass(frozen=True)
class Config:
    chain: ChainConfig
    amm: AmmConfig
    linking: LinkingConfig
    canary: CanaryConfig
    thresholds: Thresholds
    scoring: ScoringConfig
    store: StoreConfig
    history: HistoryConfig
    locks: LocksConfig
    seen: SeenConfig
    evidence: dict[str, EvidenceWeight]
    detector_params: dict[str, dict[str, Any]]  # raw; validated by detectors.build_detectors
    lifecycle: LifecycleConfig = LifecycleConfig()
    discovery: DiscoveryConfig = DiscoveryConfig(enabled=False)  # parse_config fills it from [discovery]
    executor: ExecutorConfig = ExecutorConfig()


@dataclass(frozen=True)
class WatchedToken:
    symbol: str
    token: str
    pair: str
    deployer: str
    linked: tuple[str, ...] = ()
    lockers: tuple[str, ...] = ()
    canary_amount: int | None = None
    chain: str = "base"


@dataclass(frozen=True)
class SolanaWatchedToken:
    """Parsed and validated, but not monitored: there is no Solana listener yet."""

    symbol: str
    mint: str
    pool: str | None = None
    quote_mint: str | None = None
    deployer: str | None = None
    linked: tuple[str, ...] = ()
    chain: str = "solana"


@dataclass(frozen=True)
class Watchlist:
    tokens: tuple[WatchedToken, ...]  # EVM entries: the ones that are monitored
    solana: tuple[SolanaWatchedToken, ...] = ()

    @property
    def warnings(self) -> tuple[str, ...]:
        return tuple(f"SOLANA_LISTENER_NOT_BUILT: {s.symbol} (mint {s.mint}) is parsed but not monitored"
                     for s in self.solana)  # fmt: skip


def _expand_env(v: Any) -> Any:
    if isinstance(v, str):
        return _ENV_RE.sub(lambda m: os.environ.get(m.group(1), ""), v)
    if isinstance(v, dict):
        return {k: _expand_env(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_expand_env(x) for x in v]
    return v


def build_section(cls: type, section: Mapping[str, Any], where: str):
    """Instantiate dataclass `cls` from a config section; unknown or missing keys are errors."""
    names = {f.name for f in fields(cls)}
    unknown = set(section) - names
    missing = names - set(section)
    if unknown:
        raise ConfigError(f"[{where}] unknown keys: {sorted(unknown)}")
    if missing:
        raise ConfigError(f"[{where}] missing keys: {sorted(missing)}")
    return cls(**section)


def parse_config(raw: Mapping[str, Any]) -> Config:
    raw = _expand_env(dict(raw))
    expected = {"chain", "amm", "linking", "canary", "scoring", "detectors", "store", "history", "locks", "seen"}
    optional = {"lifecycle", "discovery", "executor"}
    if not expected <= set(raw) <= expected | optional:
        raise ConfigError(f"top-level sections must be {sorted(expected)} (+ optional {sorted(optional)}), "
                          f"got {sorted(raw)}")  # fmt: skip

    chain_raw = dict(raw["chain"])
    chain_raw["router"] = norm_address(chain_raw["router"], "[chain] router")
    chain_raw["quote_token"] = norm_address(chain_raw["quote_token"], "[chain] quote_token")
    chain = build_section(ChainConfig, chain_raw, "chain")

    canary_raw = dict(raw["canary"])
    wallet = canary_raw.get("our_wallet") or ""
    canary_raw["our_wallet"] = norm_address(wallet, "[canary] our_wallet") if wallet else None
    canary = build_section(CanaryConfig, canary_raw, "canary")
    if canary.mode not in ("quote", "quote+swap"):
        raise ConfigError(f"[canary] mode must be 'quote' or 'quote+swap', got {canary.mode!r}")

    scoring_raw = dict(raw["scoring"])
    extra = {k: scoring_raw.pop(k) for k in ("prune_below", "youth") if k in scoring_raw}
    th = build_section(Thresholds, scoring_raw, "scoring")
    if not 0.0 < th.clear < th.armed < th.exit_now < 1.0:
        raise ConfigError("[scoring] need 0 < clear < armed < exit_now < 1")
    if "prune_below" not in extra or "youth" not in extra:
        raise ConfigError("[scoring] needs prune_below and a [scoring.youth] table")
    youth_raw = dict(extra["youth"])
    youth_raw["detectors"] = tuple(youth_raw.get("detectors", ()))
    youth = build_section(YouthDiscount, youth_raw, "scoring.youth")
    scoring = ScoringConfig(prune_below=float(extra["prune_below"]), youth=youth)

    locks_raw = dict(raw["locks"])
    providers = []
    for i, pr in enumerate(locks_raw.pop("provider", [])):
        pr = dict(pr)
        pr["address"] = norm_address(pr.get("address", ""), f"[locks.provider[{i}]] address")
        providers.append(build_section(LockProviderConfig, pr, f"locks.provider[{i}]"))
    locks_raw["providers"] = tuple(providers)
    locks_raw["burn_addresses"] = tuple(norm_address(a, f"[locks] burn_addresses[{j}]")
                                        for j, a in enumerate(locks_raw.get("burn_addresses", [])))  # fmt: skip
    locks = build_section(LocksConfig, locks_raw, "locks")

    store = build_section(StoreConfig, raw["store"], "store")
    if store.retention_days <= 0:
        raise ConfigError("[store] retention_days must be > 0")

    evidence: dict[str, EvidenceWeight] = {}
    params: dict[str, dict[str, Any]] = {}
    for det_id, sec in raw["detectors"].items():
        sec = dict(sec)
        score_part = {k: sec.pop(k) for k in list(sec) if k in _SCORING_KEYS}
        ew = build_section(EvidenceWeight, score_part, f"detectors.{det_id}")
        if not 0.0 <= ew.weight <= 1.0 or ew.half_life_s <= 0:
            raise ConfigError(f"[detectors.{det_id}] need 0 ≤ weight ≤ 1 and half_life_s > 0")
        evidence[det_id] = ew
        params[det_id] = sec

    return Config(
        chain=chain,
        amm=build_section(AmmConfig, raw["amm"], "amm"),
        linking=build_section(LinkingConfig, raw["linking"], "linking"),
        canary=canary,
        thresholds=th,
        scoring=scoring,
        store=store,
        history=build_section(HistoryConfig, raw["history"], "history"),
        locks=locks,
        seen=build_section(SeenConfig, raw["seen"], "seen"),
        evidence=evidence,
        detector_params=params,
        lifecycle=_lifecycle(raw.get("lifecycle", {})),
        discovery=_discovery(raw.get("discovery", {"enabled": False})),
        executor=_executor(raw.get("executor", {})),
    )


def _executor(sec: Mapping[str, Any]) -> ExecutorConfig:
    sec = dict(sec)
    unknown = set(sec) - {f.name for f in fields(ExecutorConfig)}
    if unknown:
        raise ConfigError(f"[executor] unknown keys: {sorted(unknown)}")
    if sec.get("wallet"):
        sec["wallet"] = norm_address(sec["wallet"], "[executor] wallet")
    ec = ExecutorConfig(**sec)
    if not 0 <= ec.slippage_bps < 10_000 or ec.cooldown_s < 0 or ec.max_fee_cap_gwei <= 0:
        raise ConfigError("[executor] need 0 ≤ slippage_bps < 10000, cooldown_s ≥ 0, max_fee_cap_gwei > 0")
    if ec.value_margin < 0 or ec.revival_poll_s <= 0:
        raise ConfigError("[executor] need value_margin ≥ 0 and revival_poll_s > 0")
    return ec


def _discovery(sec: Mapping[str, Any]) -> DiscoveryConfig:
    sec = dict(sec)
    unknown = set(sec) - {f.name for f in fields(DiscoveryConfig)}
    if unknown:
        raise ConfigError(f"[discovery] unknown keys: {sorted(unknown)}")
    if sec.get("factory"):
        sec["factory"] = norm_address(sec["factory"], "[discovery] factory")
    sec["symbol_blacklist"] = tuple(str(x).upper() for x in sec.get("symbol_blacklist", ()))
    sec["deployer_blacklist"] = tuple(norm_address(a, "[discovery] deployer_blacklist")
                                      for a in sec.get("deployer_blacklist", ()))  # fmt: skip
    dc = DiscoveryConfig(**sec)
    if dc.max_candidates < 1 or dc.watched_cap < 1 or dc.eth_usd_approx <= 0 or dc.usd_threshold < 0:
        raise ConfigError("[discovery] need max_candidates ≥ 1, watched_cap ≥ 1, eth_usd_approx > 0, usd_threshold ≥ 0")
    return dc


def _lifecycle(sec: Mapping[str, Any]) -> LifecycleConfig:
    unknown = set(sec) - {f.name for f in fields(LifecycleConfig)}
    if unknown:
        raise ConfigError(f"[lifecycle] unknown keys: {sorted(unknown)}")
    lc = LifecycleConfig(**sec)
    for k in ("lp_retire_drop", "rug_lp_drop", "rug_insider_sold"):
        if not 0 < getattr(lc, k) < 1:
            raise ConfigError(f"[lifecycle] {k} must be in (0, 1)")
    return lc


def load_config(path: str | Path | None = None) -> Config:
    with open(path or DEFAULT_CONFIG_PATH, "rb") as f:
        return parse_config(tomllib.load(f))


def _evm_entry(t: dict, where: str) -> WatchedToken:
    def addr(key: str) -> str:
        if key not in t:
            raise ConfigError(f"{where}: missing {key!r}")
        return norm_address(t.pop(key), f"{where}: {key}")

    def addrs(key: str) -> tuple[str, ...]:
        return tuple(norm_address(a, f"{where}: {key}[{j}]") for j, a in enumerate(t.pop(key, [])))

    if "symbol" not in t:
        raise ConfigError(f"{where}: missing 'symbol'")
    for sol_key in ("mint", "pool", "quote_mint"):
        if sol_key in t:
            raise ConfigError(f"{where}: {sol_key!r} is a Solana field — did you mean chain = 'solana'?")
    return WatchedToken(symbol=str(t.pop("symbol")), token=addr("token"), pair=addr("pair"),
                        deployer=addr("deployer"), linked=addrs("linked"), lockers=addrs("lockers"),
                        canary_amount=t.pop("canary_amount", None), chain=t.pop("chain"))  # fmt: skip


def _solana_entry(t: dict, where: str) -> SolanaWatchedToken:
    def opt(key: str) -> str | None:
        v = t.pop(key, None)
        return None if v in (None, "") else norm_solana_address(v, f"{where}: {key}")

    for evm_key in ("token", "pair", "lockers", "canary_amount"):
        if evm_key in t:
            other = _EVM_TO_SOL.get(evm_key)
            hint = f" (Solana uses {other!r})" if other else ""
            raise ConfigError(f"{where}: {evm_key!r} is an EVM field{hint}; this entry has chain = 'solana'")
    if "mint" not in t:
        raise ConfigError(f"{where}: missing 'mint'")
    mint = norm_solana_address(t.pop("mint"), f"{where}: mint")
    linked = tuple(norm_solana_address(a, f"{where}: linked[{j}]") for j, a in enumerate(t.pop("linked", [])))
    return SolanaWatchedToken(symbol=str(t.pop("symbol", mint[:6])), mint=mint, pool=opt("pool"),
                              quote_mint=opt("quote_mint"), deployer=opt("deployer"), linked=linked,
                              chain=t.pop("chain"))  # fmt: skip


def parse_watchlist(raw: Mapping[str, Any]) -> Watchlist:
    """Validate every entry; fail fast on the first bad address, naming the field."""
    evm, sol = [], []
    for i, t in enumerate(raw.get("token", [])):
        t = dict(t)
        t.setdefault("chain", "base")
        chain = t["chain"]
        where = f"watchlist token #{i}" + (f" ({t['symbol']})" if "symbol" in t else "")
        if chain in EVM_CHAINS:
            evm.append(_evm_entry(t, where))
        elif chain in SOLANA_CHAINS:
            sol.append(_solana_entry(t, where))
        else:
            raise ConfigError(f"{where}: unsupported chain {chain!r} (expected one of {EVM_CHAINS + SOLANA_CHAINS})")
        if t:
            raise ConfigError(f"{where}: unknown keys {sorted(t)}")
    return Watchlist(tuple(evm), tuple(sol))


def load_watchlist(path: str | Path) -> Watchlist:
    with open(path, "rb") as f:
        return parse_watchlist(tomllib.load(f))
