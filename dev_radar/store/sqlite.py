"""Append-only SQLite store.

Tables:
  events             every observation (block, tx, pending_tx, canary) and every
                     evidence item, as a JSON record (types.to_record). Replay reads this.
  canary_readings    typed projection of canary observations, for calibration queries.
  score_transitions  every state change, with the evidence snapshot that caused it.
  token_meta         per-token start-up facts: monitoring_start_block, pair_created_block,
                     token_created_block, history_complete, LP holder count (the full LP
                     holder map is in the matching events record).
  labels             one row per retired token: reason, RUGGED/SURVIVED label and the
                     numbers behind it (dev_radar/lifecycle.py). Never pruned: labels are
                     the calibration targets. A labelled token is not re-monitored.
                     Rows carry first_evidence_ts / exit_now_ts / collapse_ts (lead times).
  label_backfills    timings computed later from stored events for label rows written
                     before those columns existed (append-only; overlaid by labels()).
  health             periodic HEALTH snapshots (JSON), for long soak runs.
  executions         every executor decision on an EXIT_NOW (dry-run tx, sent tx hash, or why
                     nothing was sent) with the transition and its evidence snapshot. Never
                     pruned; the per-token cooldown is rebuilt from it after a restart.

Each row has a content hash (sha256 of the canonical JSON record) with a UNIQUE
constraint, so writing the same thing twice is a no-op. Triggers reject
UPDATE. The only DELETE is retention pruning. uint256 values are kept as decimal
TEXT in typed columns (SQLite integers are 64-bit); JSON records keep them as
JSON numbers, which Python reads back exactly.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

from ..scoring import Transition
from ..types import CanaryReading, Evidence, Observation, TokenMeta, to_record

_SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY,
    event_hash   TEXT    NOT NULL UNIQUE,
    kind         TEXT    NOT NULL,
    token        TEXT,
    block_number INTEGER,
    timestamp    INTEGER NOT NULL,
    record       TEXT    NOT NULL,
    inserted_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS events_ts ON events(timestamp);
CREATE INDEX IF NOT EXISTS events_kind_block ON events(kind, block_number);

CREATE TABLE IF NOT EXISTS canary_readings (
    id            INTEGER PRIMARY KEY,
    reading_hash  TEXT    NOT NULL UNIQUE,
    token         TEXT    NOT NULL,
    block_number  INTEGER NOT NULL,
    timestamp     INTEGER NOT NULL,
    amount_in     TEXT    NOT NULL,
    quote_out     TEXT,
    sell_reverted INTEGER,
    reserve_token TEXT,
    reserve_quote TEXT,
    inserted_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS canary_token_block ON canary_readings(token, block_number);
CREATE INDEX IF NOT EXISTS canary_ts ON canary_readings(timestamp);

CREATE TABLE IF NOT EXISTS score_transitions (
    id              INTEGER PRIMARY KEY,
    transition_hash TEXT    NOT NULL UNIQUE,
    token           TEXT    NOT NULL,
    block_number    INTEGER NOT NULL,
    timestamp       INTEGER NOT NULL,
    from_state      TEXT    NOT NULL,
    to_state        TEXT    NOT NULL,
    score           REAL    NOT NULL,
    reason          TEXT    NOT NULL,
    record          TEXT    NOT NULL,
    inserted_at     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS transitions_token ON score_transitions(token, timestamp);

CREATE TABLE IF NOT EXISTS token_meta (
    id                     INTEGER PRIMARY KEY,
    meta_hash              TEXT    NOT NULL UNIQUE,
    token                  TEXT    NOT NULL,
    block_number           INTEGER NOT NULL,
    timestamp              INTEGER NOT NULL,
    monitoring_start_block INTEGER NOT NULL,
    pair_created_block     INTEGER,
    token_created_block    INTEGER,
    history_complete       INTEGER NOT NULL,
    lp_total_supply        TEXT    NOT NULL,
    lp_holder_count        INTEGER NOT NULL,
    inserted_at            INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS token_meta_token ON token_meta(token, block_number);
CREATE INDEX IF NOT EXISTS transitions_ts ON score_transitions(timestamp);

CREATE TABLE IF NOT EXISTS labels (
    id                INTEGER PRIMARY KEY,
    label_hash        TEXT    NOT NULL UNIQUE,
    token             TEXT    NOT NULL,
    symbol            TEXT    NOT NULL,
    block_number      INTEGER NOT NULL,
    timestamp         INTEGER NOT NULL,
    reason            TEXT    NOT NULL,
    label             TEXT    NOT NULL,
    pair_age_s        INTEGER,
    lp_peak           TEXT    NOT NULL,
    lp_last           TEXT    NOT NULL,
    max_drop_window   REAL    NOT NULL,
    insider_sold_frac REAL    NOT NULL,
    record            TEXT    NOT NULL,
    inserted_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS labels_token ON labels(token);

CREATE TABLE IF NOT EXISTS label_backfills (
    id                INTEGER PRIMARY KEY,
    token             TEXT    NOT NULL,
    first_evidence_ts INTEGER,
    exit_now_ts       INTEGER,
    collapse_ts       INTEGER,
    record            TEXT    NOT NULL,
    inserted_at       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS executions (
    id           INTEGER PRIMARY KEY,
    token        TEXT    NOT NULL,
    status       TEXT    NOT NULL,
    block_number INTEGER NOT NULL,
    timestamp    INTEGER NOT NULL,
    wall_ts      REAL    NOT NULL,
    tx_hash      TEXT,
    record       TEXT    NOT NULL,
    inserted_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS executions_token ON executions(token, wall_ts);

CREATE TABLE IF NOT EXISTS health (
    id          INTEGER PRIMARY KEY,
    timestamp   INTEGER NOT NULL,
    record      TEXT    NOT NULL,
    inserted_at INTEGER NOT NULL
);
"""
_TABLES = ("events", "canary_readings", "score_transitions", "token_meta")  # pruned by retention
_KEPT = ("labels", "label_backfills", "health", "executions")  # never pruned
_LABEL_TIMINGS = ("first_evidence_ts", "exit_now_ts", "collapse_ts")
_LABEL_COLUMNS = {"first_evidence_ts": "INTEGER", "exit_now_ts": "INTEGER", "collapse_ts": "INTEGER",
                  "deployer": "TEXT", "deployer_rug_count": "INTEGER", "rug_class": "TEXT"}  # added later
_NO_UPDATE = "CREATE TRIGGER IF NOT EXISTS {t}_append_only BEFORE UPDATE ON {t} BEGIN SELECT RAISE(ABORT, '{t} is append-only'); END;"


def canonical_json(rec: Any) -> str:
    return json.dumps(rec, sort_keys=True, separators=(",", ":"))


def content_hash(rec: Any) -> str:
    return hashlib.sha256(canonical_json(rec).encode()).hexdigest()


def _txt(v: int | None) -> str | None:
    return None if v is None else str(v)


@dataclass
class WriteResult:
    events: int = 0
    canary_readings: int = 0
    score_transitions: int = 0
    token_meta: int = 0


class Store:
    def __init__(
        self,
        path: str | Path,
        *,
        retention_days: float,
        clock: Callable[[], float] = time.time,
        prune_interval_s: float = 3600.0,
    ):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = str(path)
        self.retention_s = retention_days * 86400
        self.clock = clock
        self.prune_interval_s = prune_interval_s
        self._last_prune: float | None = None
        self._db = sqlite3.connect(self.path)
        self._db.executescript(_SCHEMA + "".join(_NO_UPDATE.format(t=t) for t in (*_TABLES, *_KEPT)))
        have = {r[1] for r in self._db.execute("PRAGMA table_info(labels)")}
        with self._db:  # additive migration of stores created before these label columns
            for col, typ in _LABEL_COLUMNS.items():
                if col not in have:
                    self._db.execute(f"ALTER TABLE labels ADD COLUMN {col} {typ}")
            self._db.execute("CREATE INDEX IF NOT EXISTS labels_deployer ON labels(deployer)")

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # ------------------------------------------------------------- writes

    def write(
        self,
        obs: Observation | None = None,
        evidence: Iterable[Evidence] = (),
        transitions: Iterable[Transition] = (),
    ) -> WriteResult:
        """Write one processing step atomically. Already-stored rows are skipped."""
        res = WriteResult()
        now = int(self.clock())
        with self._db:
            if obs is not None:
                res.events += self._event(to_record(obs), now)
                if isinstance(obs, CanaryReading):
                    res.canary_readings += self._canary(obs, now)
                elif isinstance(obs, TokenMeta):
                    res.token_meta += self._token_meta(obs, now)
            for ev in evidence:
                res.events += self._event(to_record(ev), now)
            for tr in transitions:
                res.score_transitions += self._transition(tr, now)
        self.maybe_prune()
        return res

    def _event(self, rec: dict[str, Any], now: int) -> int:
        cur = self._db.execute(
            "INSERT OR IGNORE INTO events (event_hash, kind, token, block_number, timestamp, record, inserted_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                content_hash(rec),
                rec["kind"],
                rec.get("token"),
                rec.get("block_number", rec.get("number")),
                rec["timestamp"],
                canonical_json(rec),
                now,
            ),
        )
        return cur.rowcount

    def _canary(self, r: CanaryReading, now: int) -> int:
        cur = self._db.execute(
            "INSERT OR IGNORE INTO canary_readings (reading_hash, token, block_number, timestamp, amount_in,"
            " quote_out, sell_reverted, reserve_token, reserve_quote, inserted_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                content_hash(to_record(r)),
                r.token,
                r.block_number,
                r.timestamp,
                str(r.amount_in),
                _txt(r.quote_out),
                None if r.sell_reverted is None else int(r.sell_reverted),
                _txt(r.reserve_token),
                _txt(r.reserve_quote),
                now,
            ),
        )
        return cur.rowcount

    def _token_meta(self, m: TokenMeta, now: int) -> int:
        cur = self._db.execute(
            "INSERT OR IGNORE INTO token_meta (meta_hash, token, block_number, timestamp, monitoring_start_block,"
            " pair_created_block, token_created_block, history_complete, lp_total_supply, lp_holder_count,"
            " inserted_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                content_hash(to_record(m)), m.token, m.block_number, m.timestamp, m.monitoring_start_block,
                m.pair_created_block, m.token_created_block, int(m.history_complete), str(m.lp_total_supply),
                len(m.lp_holders), now,
            ),
        )  # fmt: skip
        return cur.rowcount

    def token_meta(self, token: str) -> list[dict[str, Any]]:
        cur = self._db.execute("SELECT * FROM token_meta WHERE token = ? ORDER BY id", (token,))
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur]

    def _transition(self, tr: Transition, now: int) -> int:
        rec = tr.to_record()
        cur = self._db.execute(
            "INSERT OR IGNORE INTO score_transitions (transition_hash, token, block_number, timestamp,"
            " from_state, to_state, score, reason, record, inserted_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                content_hash(rec),
                tr.token,
                tr.block_number,
                tr.timestamp,
                tr.from_state.value,
                tr.to_state.value,
                tr.score,
                tr.reason,
                canonical_json(rec),
                now,
            ),
        )
        return cur.rowcount

    # ---------------------------------------------------------- retention

    def maybe_prune(self) -> int:
        now = self.clock()
        if self._last_prune is not None and now - self._last_prune < self.prune_interval_s:
            return 0
        return self.prune(now)

    def prune(self, now: float | None = None) -> int:
        """Delete rows whose event timestamp is older than the retention window."""
        now = self.clock() if now is None else now
        self._last_prune = now
        cutoff = int(now - self.retention_s)
        with self._db:
            return sum(self._db.execute(f"DELETE FROM {t} WHERE timestamp < ?", (cutoff,)).rowcount for t in _TABLES)

    def write_label(self, r) -> bool:
        """Persist a lifecycle Retirement. Returns False if the same label was already stored."""
        rec = r.record()
        with self._db:
            cur = self._db.execute(
                "INSERT OR IGNORE INTO labels (label_hash, token, symbol, block_number, timestamp, reason, label, "
                "pair_age_s, lp_peak, lp_last, max_drop_window, insider_sold_frac, record, inserted_at, "
                "first_evidence_ts, exit_now_ts, collapse_ts, deployer, deployer_rug_count, rug_class) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (content_hash(rec), r.token, r.symbol, r.block_number, r.timestamp, r.reason, r.label, r.pair_age_s,
                 str(r.lp_peak), str(r.lp_last), r.max_drop_window, r.insider_sold_frac, canonical_json(rec),
                 int(self.clock()), rec.get("first_evidence_ts"), rec.get("exit_now_ts"), rec.get("collapse_ts"),
                 (rec.get("deployer") or None), rec.get("deployer_rug_count"), rec.get("rug_class")),
            )  # fmt: skip
        return cur.rowcount > 0

    def write_label_backfill(self, token: str, rec: dict[str, Any]) -> None:
        """Timings for an existing label row, computed from stored events (labels are append-only)."""
        with self._db:
            self._db.execute(
                "INSERT INTO label_backfills (token, first_evidence_ts, exit_now_ts, collapse_ts, record, inserted_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (token, rec.get("first_evidence_ts"), rec.get("exit_now_ts"), rec.get("collapse_ts"),
                 canonical_json(rec), int(self.clock())),
            )  # fmt: skip

    def write_execution(self, rec: dict[str, Any]) -> None:
        with self._db:
            self._db.execute(
                "INSERT INTO executions (token, status, block_number, timestamp, wall_ts, tx_hash, record, inserted_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (rec["token"], rec["status"], rec["block_number"], rec["timestamp"], rec["wall_ts"], rec.get("tx_hash"),
                 canonical_json(rec), int(self.clock())),
            )  # fmt: skip

    def executions(self, token: str | None = None) -> list[dict[str, Any]]:
        sql, args = "SELECT record FROM executions", ()
        if token:
            sql, args = sql + " WHERE token = ?", (token,)
        return [json.loads(r) for (r,) in self._db.execute(sql + " ORDER BY id", args)]

    def last_fire_times(self, statuses: Iterable[str]) -> dict[str, float]:
        """token → wall time of its newest execution with one of `statuses` (cooldown after restart)."""
        st = tuple(statuses)
        q = (f"SELECT token, MAX(wall_ts) FROM executions WHERE status IN ({','.join('?' * len(st))}) "
             "GROUP BY token")  # fmt: skip
        return {t: ts for t, ts in self._db.execute(q, st)}

    def write_health(self, timestamp: int, rec: dict[str, Any]) -> None:
        with self._db:
            self._db.execute("INSERT INTO health (timestamp, record, inserted_at) VALUES (?, ?, ?)",
                             (int(timestamp), canonical_json(rec), int(self.clock())))  # fmt: skip

    # -------------------------------------------------------------- reads

    def labels(self) -> list[dict[str, Any]]:
        """Label records; timings missing from a row come from its newest backfill (marked)."""
        fills = {t: json.loads(r) for t, r in self._db.execute("SELECT token, record FROM label_backfills ORDER BY id")}
        out = []
        for (r,) in self._db.execute("SELECT record FROM labels ORDER BY id"):
            rec = json.loads(r)
            bf = fills.get(rec["token"])
            if bf is not None and all(rec.get(k) is None for k in _LABEL_TIMINGS):
                rec.update({k: bf.get(k) for k in (*_LABEL_TIMINGS, "exit_lead_s", "evidence_lead_s")})
                rec["timings_source"] = "backfill"
            if bf is not None and "rug_class" not in rec and "rug_class" in bf:
                rec.update({k: bf.get(k) for k in ("rug_class", "exit_now_detector", "lp_pulled", "insiders_sold")})
                rec["rug_class_source"] = "backfill"
            out.append(rec)
        return out

    def rugged_labels_by_deployer(self, deployer: str) -> list[dict[str, Any]]:
        """RUGGED label rows of this deployer, oldest first (id, token, symbol, block, timestamp)."""
        q = ("SELECT id, token, symbol, block_number, timestamp FROM labels WHERE deployer = ? AND label = 'RUGGED' "
             "ORDER BY id")  # fmt: skip
        return [{"label_id": i, "token": t, "symbol": s, "block_number": b, "timestamp": ts}
                for i, t, s, b, ts in self._db.execute(q, (deployer.lower(),))]

    def labelled_tokens(self) -> set[str]:
        return {t for (t,) in self._db.execute("SELECT DISTINCT token FROM labels")}

    def health_rows(self) -> list[dict[str, Any]]:
        return [json.loads(r) for (r,) in self._db.execute("SELECT record FROM health ORDER BY id")]

    def counts(self) -> dict[str, int]:
        return {t: self._db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in _TABLES}

    def iter_records(self, kinds: Iterable[str] | None = None) -> Iterator[dict[str, Any]]:
        """Stored event records in insertion order (the replay input)."""
        sql, args = "SELECT record FROM events", ()
        if kinds is not None:
            kinds = tuple(kinds)
            sql += f" WHERE kind IN ({','.join('?' * len(kinds))})"
            args = kinds
        for (rec,) in self._db.execute(sql + " ORDER BY id", args):
            yield json.loads(rec)

    def transitions(self, token: str | None = None) -> list[dict[str, Any]]:
        sql, args = "SELECT record FROM score_transitions", ()
        if token:
            sql, args = sql + " WHERE token = ?", (token,)
        return [json.loads(r) for (r,) in self._db.execute(sql + " ORDER BY id", args)]

    def canary_rows(self, token: str) -> list[sqlite3.Row]:
        self._db.row_factory = sqlite3.Row
        try:
            return list(self._db.execute("SELECT * FROM canary_readings WHERE token = ? ORDER BY block_number", (token,)))
        finally:
            self._db.row_factory = None


__all__ = ["Store", "WriteResult", "content_hash", "canonical_json"]
