"""Running 24/7: single-instance lock, alert rate limiting, HEALTH heartbeat."""

from __future__ import annotations

import hashlib
import logging
import os
import time
from collections import Counter
from pathlib import Path
from typing import Callable

from .types import BlockHeader, Evidence, Notice, Observation

log = logging.getLogger(__name__)

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX
    fcntl = None  # type: ignore[assignment]


# ------------------------------------------------------------ single instance


class AlreadyRunning(RuntimeError):
    pass


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class SingleInstance:
    """Exclusive lock file for `dev-radar live`.

    POSIX: an flock on the file. The kernel drops it when the holder dies, so a
    crash never leaves a lock that blocks a restart; a leftover pid in the file is
    reported as stale and taken over. Elsewhere: O_EXCL creation plus a liveness
    check of the recorded pid."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._fd: int | None = None
        self.took_over_stale: int | None = None  # pid of a dead previous holder

    def acquire(self) -> "SingleInstance":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if fcntl is not None:
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pid = self._read_pid(fd)
                os.close(fd)
                raise AlreadyRunning(f"dev-radar live is already running (pid {pid or '?'}, lock {self.path})") from None
            old = self._read_pid(fd)
            if old and old != os.getpid():
                self.took_over_stale = old
                log.warning("stale lock %s from pid %d (no longer running): taking over", self.path, old)
        else:  # pragma: no cover - non-POSIX fallback
            fd = self._acquire_excl()
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, f"{os.getpid()}\n".encode())
        self._fd = fd
        return self

    def _acquire_excl(self) -> int:  # pragma: no cover - non-POSIX fallback
        for _ in range(2):
            try:
                return os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
            except FileExistsError:
                pid = int(self.path.read_text().strip() or 0)
                if pid and _pid_alive(pid):
                    raise AlreadyRunning(f"dev-radar live is already running (pid {pid}, lock {self.path})") from None
                self.took_over_stale = pid or None
                self.path.unlink(missing_ok=True)
        raise AlreadyRunning(f"could not take lock {self.path}")

    @staticmethod
    def _read_pid(fd: int) -> int | None:
        os.lseek(fd, 0, os.SEEK_SET)
        raw = os.read(fd, 32).decode(errors="replace").strip()
        return int(raw) if raw.isdigit() else None

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            os.ftruncate(self._fd, 0)  # the file stays: unlinking would race with a waiting process
        finally:
            if fcntl is not None:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            os.close(self._fd)
            self._fd = None
            if fcntl is None:  # pragma: no cover
                self.path.unlink(missing_ok=True)

    def __enter__(self) -> "SingleInstance":
        return self.acquire()

    def __exit__(self, *exc) -> None:
        self.release()


# ------------------------------------------------------------ alert limiting


def alert_key(item: Evidence | Notice) -> tuple[str, str]:
    """(token, content hash). Identical alerts share a key; anything that differs does not."""
    if isinstance(item, Evidence):
        body = f"E|{item.detector}|{item.tx_hash or ''}|{item.block_number if item.tx_hash is None else ''}|{item.summary}"
    else:
        body = f"N|{item.code}|{sorted(item.details.items())!r}"
    return item.token, hashlib.sha256(body.encode()).hexdigest()[:16]


class AlertLimiter:
    """Emit an identical alert (same token + content hash) at most once per cooldown.

    Only the printed/forwarded output is limited: scoring and the store still see
    every item (the store is idempotent anyway)."""

    def __init__(self, cooldown_s: float = 600.0, *, clock: Callable[[], float] = time.monotonic, max_keys: int = 50_000):
        self.cooldown_s = cooldown_s
        self.clock = clock
        self.max_keys = max_keys
        self._last: dict[tuple[str, str], float] = {}
        self.suppressed = 0

    def allow(self, item: Evidence | Notice) -> bool:
        key = alert_key(item)
        now = self.clock()
        last = self._last.get(key)
        if last is not None and now - last < self.cooldown_s:
            self.suppressed += 1
            return False
        self._last[key] = now
        if len(self._last) > self.max_keys:  # forget expired keys
            self._last = {k: t for k, t in self._last.items() if now - t < self.cooldown_s}
        return True


# ------------------------------------------------------------ heartbeat


def _rss_mb() -> float:
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return float("nan")


def percentile(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    k = min(len(xs) - 1, max(0, round(q * (len(xs) - 1))))
    return xs[k]


class Heartbeat:
    """One HEALTH line every `interval_s` seconds of wall clock.

    Per window: blocks and observations (events/s), RPC calls/s, processing lag
    percentiles (wall clock − header time when the header is processed; headers
    carry timestampMs on Base), mean block interval and its drift from
    block_time_s, evidence by type, transport counters, canary readings
    (cadence / swap-triggered), queue depth, RSS (current and p95 of samples taken
    at most every `rss_sample_s` since the last line), discovery candidates /
    promotions / retirements, and suppressed duplicate alerts. Also canary_drop_rate (canary
    reads that returned no reading, per cadence cycle, this window) and the cumulative
    SKIPPED_NO_VALUE (executor value gate) and BLACKLISTED_DEPLOYER (prior RUGGED label)
    counters from `counters`.
    `windows` keeps the last `keep` windows as dicts for reports."""

    def __init__(
        self,
        *,
        interval_s: float = 60.0,
        block_time_s: float = 0.2,
        transport: Callable[[], dict[str, int]] = dict,
        canaries: Callable[[], tuple[int, int]] = lambda: (0, 0),
        suppressed: Callable[[], int] = lambda: 0,
        calls: Callable[[], int] = lambda: 0,
        queue_size: Callable[[], int] = lambda: 0,
        wall: Callable[[], float] = time.time,
        mono: Callable[[], float] = time.monotonic,
        rss: Callable[[], float] = _rss_mb,
        keep: int = 1440,
        rss_sample_s: float = 1.0,
        discovery: Callable[[], dict[str, int]] = dict,
        counters: Callable[[], dict[str, int]] = dict,
    ):
        self.interval_s = interval_s
        self.block_time_s = block_time_s
        self.transport = transport
        self.canaries = canaries
        self.suppressed = suppressed
        self.calls = calls
        self.queue_size = queue_size
        self.wall = wall
        self.mono = mono
        self.rss = rss
        self.keep = keep
        self.rss_sample_s = rss_sample_s
        self.discovery = discovery
        self.counters = counters
        self._last_rss_sample: float | None = None
        self.blocks = 0
        self.events = 0
        self.evidence: Counter[str] = Counter()
        self.windows: list[dict] = []
        self._start = mono()
        self._reset(mono())

    def _reset(self, now: float) -> None:
        self._w_start = now
        self._w_events = 0
        self._w_lags: list[float] = []
        self._w_first: BlockHeader | None = None
        self._w_last: BlockHeader | None = None
        self._w_calls0 = self.calls()
        self._w_transport0 = dict(self.transport())
        self._w_rss: list[float] = []

    def observe(self, obs: Observation, evidence: list[Evidence] = ()) -> str | None:
        self.events += 1
        self._w_events += 1
        self.evidence.update(e.detector for e in evidence)
        if isinstance(obs, BlockHeader):
            self.blocks += 1
            t = obs.timestamp_ms / 1000 if obs.timestamp_ms else obs.timestamp
            self._w_lags.append(self.wall() - t)
            if self._w_first is None:
                self._w_first = obs
            self._w_last = obs
        now = self.mono()
        if self._last_rss_sample is None or now - self._last_rss_sample >= self.rss_sample_s:
            self._last_rss_sample = now
            self._w_rss.append(self.rss())
        if now - self._w_start < self.interval_s or self._w_last is None:
            return None
        line = self._line(now)
        self._reset(now)
        return line

    def _line(self, now: float) -> str:
        dt = max(1e-9, now - self._w_start)
        first, last = self._w_first, self._w_last
        n = last.number - first.number if first and last else 0
        if n > 0 and first.timestamp_ms and last.timestamp_ms:
            interval = (last.timestamp_ms - first.timestamp_ms) / 1000 / n
        else:
            interval = (last.timestamp - first.timestamp) / n if n > 0 else float("nan")
        t = self.transport()
        d = {k: v - self._w_transport0.get(k, 0) for k, v in t.items()}
        active, total = self.canaries()
        w = {
            "uptime_s": round(now - self._start), "blocks": self.blocks, "head": last.number,
            "events": self.events, "events_per_s": self._w_events / dt, "calls_per_s": (self.calls() - self._w_calls0) / dt,
            "lag_p50": percentile(self._w_lags, 0.5), "lag_p95": percentile(self._w_lags, 0.95),
            "lag_max": max(self._w_lags) if self._w_lags else float("nan"), "interval": interval,
            "queue": self.queue_size(), "rss_mb": self.rss(), "suppressed": self.suppressed(),
            "cadence": d.get("cadence_readings", 0), "swap": d.get("swap_readings", 0),
            "canary_cycles": d.get("canary_cycles", 0), "canary_drops": d.get("canary_no_reading", 0),
        }  # fmt: skip
        w["canary_drop_rate"] = w["canary_drops"] / w["canary_cycles"] if w["canary_cycles"] else 0.0
        c = self.counters()
        w["skipped_no_value"] = c.get("skipped_no_value", 0)
        w["blacklisted_deployer"] = c.get("blacklisted_deployer", 0)
        w["rss_p95_mb"] = percentile(self._w_rss + [w["rss_mb"]], 0.95)
        disc = self.discovery()
        w.update({k: disc.get(k, 0) for k in ("candidates", "promotions", "retirements")})
        self.windows.append(w)
        del self.windows[: -self.keep]
        ev = ",".join(f"{k}:{v}" for k, v in sorted(self.evidence.items())) or "none"
        return (f"HEALTH up={w['uptime_s']}s blocks={self.blocks} head=#{last.number} events={self.events} "
                f"ev/s={w['events_per_s']:.1f} calls/s={w['calls_per_s']:.1f} lag p50={w['lag_p50']:.2f}s "
                f"p95={w['lag_p95']:.2f}s max={w['lag_max']:.2f}s interval={interval:.3f}s "
                f"drift={interval - self.block_time_s:+.3f}s evidence={ev} ws_errors={t.get('ws_errors', 0)} "
                f"stalls={t.get('stalls', 0)} reconnects={t.get('reconnects', 0)} failovers={t.get('failovers', 0)} "
                f"gaps={t.get('gaps', 0)} canary={active}/{total} readings cadence={w['cadence']} swap={w['swap']} "
                f"queue={w['queue']} rss={w['rss_mb']:.0f}MB p95={w['rss_p95_mb']:.0f}MB "
                f"cand={w['candidates']} promo={w['promotions']} retired={w['retirements']} "
                f"suppressed={w['suppressed']} canary_drop_rate={w['canary_drop_rate']:.2f} "
                f"skipped_no_value={w['skipped_no_value']} blacklisted_deployer={w['blacklisted_deployer']}")  # fmt: skip


def active_canaries(state) -> tuple[int, int]:
    """(tokens whose last canary reading is live with a quote, watched tokens)."""
    tokens = list(state.tokens.values())
    live = sum(1 for ts in tokens if ts.last_canary is not None and ts.last_canary.quote_out is not None)
    return live, len(tokens)
