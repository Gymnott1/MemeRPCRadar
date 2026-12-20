"""Store: append-only, idempotent, retention, faithful round-trip."""

from __future__ import annotations

import sqlite3

import pytest

from dev_radar.config import load_config
from dev_radar.scoring import Scorer
from dev_radar.store import Store
from dev_radar.types import BlockHeader, Evidence, from_record
from helpers import DEPLOYER, E18, T0, TOKEN, make_state, reading, sell_logs, tx

DAY = 86400


def store(tmp_path=None, now=T0, **kw) -> Store:
    path = tmp_path / "s.sqlite" if tmp_path else ":memory:"
    return Store(path, retention_days=kw.pop("retention_days", 90), clock=lambda: now, **kw)


def test_writes_are_idempotent():
    st = store()
    t = tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18))
    ev = Evidence("E2", TOKEN, 1.0, 101, T0, t.hash, "x", {"fraction": 0.01})
    first = st.write(t, [ev])
    second = st.write(t, [ev])
    assert (first.events, second.events) == (2, 0)
    assert st.counts()["events"] == 2


def test_canary_goes_to_events_and_typed_table_with_big_ints():
    st = store()
    big = 2**200 + 7  # beyond SQLite's 64-bit integers
    r = reading(101, big, big // 3, sell_reverted=None, reserves=(big, 5))
    assert st.write(r).canary_readings == 1
    assert st.write(r).canary_readings == 0
    (row,) = st.canary_rows(TOKEN)
    assert int(row["amount_in"]) == big and int(row["quote_out"]) == big // 3
    assert row["sell_reverted"] is None and int(row["reserve_token"]) == big
    (rec,) = st.iter_records(["canary"])
    assert from_record(rec) == r


def test_records_round_trip_in_insertion_order():
    st = store()
    objs = [
        BlockHeader(101, "0xa", "0x9", T0 + 2),
        tx(DEPLOYER, sell_logs(DEPLOYER, 1_000 * E18, E18)),
        reading(101, E18, 10**16),
    ]
    for o in objs:
        st.write(o)
    assert [from_record(r) for r in st.iter_records()] == objs


def test_transitions_stored_with_snapshot():
    st = store()
    state = make_state()
    sc = Scorer(load_config(), state)
    sc.tick(T0, 100)
    ev = Evidence("E9", TOKEN, 1.0, 100, T0, None, "sell reverts")
    trs = sc.add(ev)
    assert st.write(None, [ev], trs).score_transitions == 1
    assert st.write(None, [ev], trs).score_transitions == 0
    (rec,) = st.transitions(TOKEN)
    assert rec["to_state"] == "EXIT_NOW" and rec["snapshot"][0]["detector"] == "E9"
    assert rec["trigger"]["summary"] == "sell reverts"


def test_tables_reject_updates():
    st = store()
    st.write(BlockHeader(1, "0x1", "0x0", T0))
    with pytest.raises(sqlite3.DatabaseError, match="append-only"):
        st._db.execute("UPDATE events SET kind = 'x'")


def test_retention_prunes_only_old_rows():
    st = store(now=T0 + 100 * DAY, retention_days=90)
    old, new = BlockHeader(1, "0x1", "0x0", T0), BlockHeader(2, "0x2", "0x1", T0 + 95 * DAY)
    st._last_prune = T0 + 100 * DAY  # suppress the automatic prune during these writes
    st.write(old)
    st.write(new)
    st.write(reading(1, E18, 1))  # old: one row in events + one in canary_readings
    assert st.prune() == 3
    assert [r["number"] for r in st.iter_records(["block"])] == [2]
    assert st.counts()["canary_readings"] == 0


def test_automatic_prune_is_rate_limited():
    clock = {"now": T0 + 100 * DAY}
    st = Store(":memory:", retention_days=90, clock=lambda: clock["now"], prune_interval_s=3600)
    st.write(BlockHeader(1, "0x1", "0x0", T0))  # first write prunes, but it is inserted first → deleted
    assert st.counts()["events"] == 0
    st.write(BlockHeader(2, "0x2", "0x1", T0))  # within the hour: not pruned yet
    assert st.counts()["events"] == 1
    clock["now"] += 3601
    st.write(BlockHeader(3, "0x3", "0x2", T0 + 100 * DAY))
    assert [r["number"] for r in st.iter_records()] == [3]


def test_persists_and_stays_idempotent_across_reopen(tmp_path):
    h = BlockHeader(7, "0x7", "0x6", T0)
    with store(tmp_path) as st:
        st.write(h)
    with store(tmp_path) as st:
        assert st.write(h).events == 0
        assert st.counts()["events"] == 1
