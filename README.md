# Dev-Radar

A read-only monitor that gives early warning when a small-cap EVM token's
deployer or insiders are preparing to exit. The full design is in
[DESIGN.md](DESIGN.md). The one exception is the optional executor (below),
which is OFF by default and dry-run unless `--execute`.

**Status:**
- Event-driven listener: one logs subscription and one newHeads subscription
  (the clock), plus an optional mined-tx feed for E8. Ranged gap fill, and a
  canary on a 5 s cadence plus every Swap.
- Tiered history: the last 6 h at start-up, then creation → that point in the
  background (LP holders, insider outflows).
- Watchlist rotation with RUGGED/SURVIVED label rows.
- Discovery: new UniV2/WETH pairs from the factory become candidates, and are
  promoted into the watch set (cap 8) after holding > ~USD 500 of WETH for
  10 min. Symbol and deployer blacklists apply, and a deployer with a prior
  RUGGED label is never promoted again (`BLACKLISTED_DEPLOYER`).
- LP lock adapters: UNCX and PinkLock on Base.
- Detectors E1, E2, E2b, E2c, E3, E4, E6, E8, E9.
- Scoring and state machine.
- SQLite store.

All of it has tests. Replay comes next.

```bash
uv venv && uv pip install -e '.[dev]'
.venv/bin/python -m pytest              # no chain or network needed

cp .env.example .env && chmod 600 .env      # set ALCHEMY_API_KEY (or DEV_RADAR_WS_URL directly)
cp config/watchlist.example.toml config/watchlist.toml   # fill in token/pair/deployer
.venv/bin/python scripts/smoke_test.py --quote-only --seconds 120          # preflight + 2 min live
.venv/bin/python scripts/smoke_test.py --quote-only --no-history --seconds 60   # quick check, no backfill
.venv/bin/dev-radar live --watchlist config/watchlist.toml                 # runs until Ctrl-C
.venv/bin/dev-radar live --watchlist config/watchlist.toml --forever       # supervised (systemd: DESIGN.md §11)
```

All weights, half-lives, thresholds and detector constants are in
`config/default.toml`. Every duration there is in seconds of chain time.
Block counts are not a clock: Base makes 0.2 s blocks.

Watchlist addresses are validated at load time:
- EVM: 0x + 40 hex, any case.
- Solana: base58, 32-44 chars.

A mismatch fails fast and names the field. `chain = "solana"` entries are
parsed and validated, then skipped with a `SOLANA_LISTENER_NOT_BUILT` warning,
because no Solana listener exists yet.

Running 24/7 (DESIGN.md §11):
- A watchdog reconnects, gap-fills (ranged `eth_getLogs`) and resubscribes
  after 30 s without a head.
- `DEV_RADAR_WS_URL_BACKUP` (optional) is used after 3 failed reconnect cycles.
- `DEV_RADAR_HISTORY_RPC_URLS` (optional, HTTP, comma-separated) serves only
  history fetches.
- `dev-radar live` refuses to start while another instance holds its lock
  file. `--forever` restarts it with backoff after a crash.
- Identical alerts are rate-limited.
- A `HEALTH` line prints every 60 s: events/s, calls/s, lag p50/p95/max,
  canary readings by cause (cadence/swap), canary drop rate, queue, RSS, and
  the `skipped_no_value` / `blacklisted_deployer` counters.
- Retired tokens get a label row (`labels` table, with the rule that fired)
  and are not watched again. Discovery fills the free slots
  (`[discovery]`, DESIGN.md §12).
- The E8 mined-tx feed is filtered to insider wallets plus our own. If the
  provider refuses address filters, the feed is taken whole and filtered
  locally.

`.env` is git-ignored. Variables already set in the environment take
precedence over it.

On Alchemy's free tier, `eth_getLogs` is limited to a 10-block range (2 s at
0.2 s blocks). Tier-1 history then covers only what its budget allows, and
tier 2 reaches back slowly (DESIGN.md §9, §10). A history provider without
that limit fixes both.

## Executor (position protection): OFF by default

On `EXIT_NOW` it sells the position wallet's whole balance of that token
through the router (DESIGN.md §14).

1. **One-time operator step, outside the tool:** approve the router to spend
   the token from the position wallet. Dev-Radar never sends approvals.
2. `config/default.toml`: set `[executor] enabled = true`, and set `wallet`
   (or `[canary] our_wallet`).
3. `dev-radar live --watchlist …` runs in **dry-run**: each EXIT_NOW logs and
   stores the exact tx and sends nothing.
4. `DEV_RADAR_EXECUTOR_KEY=0x… dev-radar live --watchlist … --execute` sends.
   The key must belong to the configured wallet. It is removed from the
   environment once read and is never logged.

Rails:
- never sells the quote token;
- one fire per transition;
- at most one sell per token per 10 min, which survives restarts;
- every decision goes to the `executions` table with its evidence.

**Reorg guard.** Before selling, the trigger evidence must be 5 blocks deep and
its tx still canonical (receipt present, with a log of the token or pair). E9
is exempt. A vanished trigger is stored as `dismissed_reorg` and nothing is
sent.

**Value gate.** If the fresh quote for the whole balance is below 2 × the gas
cost (L2 + L1 data fee), the sell is skipped (`skipped_no_value`), the tokens
are kept, and the token goes on a revival watch: it is quoted every 30 s, and a
loud `REVIVAL CANDIDATE` line appears if the quote climbs back above the gate.
Nothing is ever bought or sold automatically by the revival watch. A partial
drain still sells.

**After a send.** The receipt is polled until mined, then the block, gas paid
and realized slippage are stored. A reverted or expired sell raises a loud
alert and gets one rebroadcast, with a fresh quote and gas. An expired tx is
replaced at the same nonce.

`[executor] rpc_url` can point all executor calls at an http(s) protect
endpoint. Read DESIGN.md §14 on Base sequencer-side ordering before holding
real size.

To exercise it live with no position:
`scripts/smoke_test.py --seconds 900 --executor-dry-run --inject-exit-now "SLIK@60!fresh,DAT@120!reorg,INSTAR@200!dup"`.
- `!fresh`: fire on the token's next real tx, so the guard visibly waits about 5 blocks.
- `!reorg`: **test only**, a trigger tx that does not exist; it must be dismissed.
- `!dup`: deliver the same transition twice.

Label rows carry lead times (first evidence, EXIT_NOW, LP collapse), the rug
class (`LP_PULL` / `INSIDER_SELL` / `MIXED`) and the deployer's rug count. For
rows written before those columns existed:
`scripts/backfill_label_timings.py --db data/….sqlite`.
# MemeRPCRadar
# MemeRPCRadar
