"""Backfill first_evidence_ts / exit_now_ts / collapse_ts (and rug_class) for label rows that predate them.

    .venv/bin/python scripts/backfill_label_timings.py --db data/gate2.sqlite [--token 0x…]

Labels are append-only: the timings go to `label_backfills`, and Store.labels() overlays them
(marked timings_source = "backfill"). Read-only on chain (no RPC at all).
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dev_radar.config import load_config  # noqa: E402
from dev_radar.labeltimings import compute_timings  # noqa: E402
from dev_radar.store import Store  # noqa: E402


def _t(ts):
    return "n/a" if ts is None else dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True)
    ap.add_argument("--token", default=None)
    ap.add_argument("--config", default=None)
    ap.add_argument("--force", action="store_true", help="recompute rows that already have a backfill (newest wins)")
    args = ap.parse_args()
    cfg = load_config(args.config)
    with Store(args.db, retention_days=cfg.store.retention_days) as st:
        rows = [r for r in st.labels() if (args.token is None or r["token"] == args.token.lower())
                and (all(r.get(k) is None for k in ("first_evidence_ts", "exit_now_ts", "collapse_ts"))
                     or "rug_class" not in r or (args.force and r.get("rug_class_source") == "backfill"))]  # fmt: skip
        if not rows:
            print("nothing to backfill")
        for r in rows:
            t = compute_timings(st, r["token"], cfg.lifecycle, cfg.chain.quote_token, label=r)
            st.write_label_backfill(r["token"], t)
            print(f"{r['symbol']} {r['label']} ({r['reason']}): first evidence {_t(t['first_evidence_ts'])}, "
                  f"EXIT_NOW {_t(t['exit_now_ts'])}, collapse (LP > {cfg.lifecycle.rug_lp_drop:.0%} down) "
                  f"{_t(t['collapse_ts'])}; lead: EXIT_NOW→collapse {t['exit_lead_s']} s, first evidence→collapse "
                  f"{t['evidence_lead_s']} s ({t['samples']} reserve samples, {t['sync_samples']} from Sync logs, "
                  f"pair {t['pair']}); rug class {t.get('rug_class')} (EXIT_NOW driver {t.get('exit_now_detector')}, "
                  f"LP pulled {t.get('lp_pulled')}, insiders sold {t.get('insiders_sold')})")  # fmt: skip


if __name__ == "__main__":
    main()
