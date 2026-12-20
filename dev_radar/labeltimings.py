"""Label timings from stored events, for label rows written before the live columns existed.

  first_evidence_ts  earliest stored evidence for the token
  exit_now_ts        earliest stored score transition into EXIT_NOW
  collapse_ts        first time the LP (quote-side reserve) stood more than rug_lp_drop
                     below its rug_window_s maximum, using the same sampler as the live
                     lifecycle (dev_radar/lifecycle.py) over every stored reserve sample:
                     canary readings plus Sync logs of the token's pair in stored txs.

The pair is the address of the Sync/Burn/Mint/Swap logs in stored txs that also move the
token. The quote side is token0 when the quote token's address sorts lower (Uniswap V2).

With the label record given, also the rug class (dev_radar/lifecycle.py rug_class): the
EXIT_NOW driver is the trigger detector of the earliest stored EXIT_NOW transition; LP
pulled / insiders sold come from the label's own max_drop_window / insider_sold_frac.
"""

from __future__ import annotations

from .config import LifecycleConfig
from .lifecycle import Lifecycle, TokenTrack, rug_class


def compute_timings(store, token: str, cfg: LifecycleConfig, quote_token: str, label: dict | None = None) -> dict:
    token, quote = token.lower(), quote_token.lower()
    db = store._db
    ev = [r["timestamp"] for r in store.iter_records(["evidence"]) if r.get("token") == token]
    exit_trs = sorted((r for r in store.transitions(token) if r.get("to_state") == "EXIT_NOW"),
                      key=lambda r: r["timestamp"])  # fmt: skip
    exits = [r["timestamp"] for r in exit_trs]
    driver = ((exit_trs[0].get("trigger") or {}).get("detector")) if exit_trs else None
    samples: list[tuple[int, int, int]] = [  # (ts, block, reserve_quote)
        (ts, b, int(rq)) for ts, b, rq in db.execute(
            "SELECT timestamp, block_number, reserve_quote FROM canary_readings WHERE token = ? AND reserve_quote IS NOT"
            " NULL", (token,))
    ]  # fmt: skip
    quote_is0 = int(quote, 16) < int(token, 16)
    pair, n_sync = None, 0
    for tx in store.iter_records(["tx"]):
        logs = tx.get("logs") or []
        if not any(lg["type"] == "transfer" and lg["address"] == token for lg in logs):
            continue
        for lg in logs:
            if lg["type"] in ("sync", "burn", "mint", "swap") and pair is None:
                pair = lg["address"]
            if lg["type"] == "sync" and lg["address"] == pair:
                samples.append((tx["timestamp"], tx["block_number"], int(lg["reserve0" if quote_is0 else "reserve1"])))
                n_sync += 1
    samples.sort()
    lc = Lifecycle(cfg)
    track = TokenTrack(started_ts=samples[0][0] if samples else 0)
    for ts, _, reserve in samples:
        lc._lp(track, ts, reserve)
    first_ev, exit_now, collapse = (min(ev) if ev else None), (min(exits) if exits else None), track.collapse_ts
    cls = {}
    if label is not None:
        lp_pulled = label["max_drop_window"] > cfg.rug_lp_drop
        sold = label["insider_sold_frac"] > cfg.rug_insider_sold
        cls = {"exit_now_detector": driver, "lp_pulled": lp_pulled, "insiders_sold": sold,
               "rug_class": rug_class(label["label"], lp_pulled, driver)}  # fmt: skip
    return {**cls,
        "token": token, "first_evidence_ts": first_ev, "exit_now_ts": exit_now, "collapse_ts": collapse,
        "exit_lead_s": None if collapse is None or exit_now is None else collapse - exit_now,
        "evidence_lead_s": None if collapse is None or first_ev is None else collapse - first_ev,
        "method": "backfill from stored events", "samples": len(samples), "sync_samples": n_sync, "pair": pair,
        "lp_peak": track.lp_peak, "max_drop_window": round(track.max_drop_window, 6),
    }  # fmt: skip


__all__ = ["compute_timings"]
