# Dev-Radar — Design

Behavioral risk monitor for small-cap EVM tokens. Read-only: it watches
on-chain preparation steps for an insider exit and turns them into a per-token
risk score. The one exception is the executor (§14): OFF by default, and dry-run
unless `dev-radar live --execute`. It is the only code that signs or sends anything.

## 0. Open questions and the defaults used until answered

| # | Question | Default assumed in code |
|---|----------|-------------------------|
| Q1 | Which venues? Uniswap V3/V4 positions are NFTs (no LP ERC-20), and Aerodrome uses a different router. Both change E4/E6/`sim`. | Base + **Uniswap V2-style pairs** (incl. forks). One watched pair per token. |
| Q2 | Base's sequencer mempool is private: pending-tx subscriptions return almost nothing there. On L1, private order flow (Flashbots etc.) also bypasses it. | Mempool listener implemented but **off by default**. Turn it on per chain. |
| Q3 | RPC provider and watch-list size? The canary makes ~4 `eth_call`s per token per block (~2 s on Base). | Any WS endpoint that supports `eth_subscribe newHeads`, `eth_getLogs` by `blockHash`, and full-tx blocks. A handful of tokens. |
| Q4 | Who counts as "deployer-linked"? | The deployer, plus addresses listed in the watchlist, plus anyone who gets native ETH (plain transfer) or the token directly from a linked wallet, up to `linking.max_depth` hops (2). Infra addresses (pair, router, lockers) are never linked. |
| Q5 | Is "first-ever sell" measured from genesis? | v0 takes a **snapshot** at start-up: balances for deployer, listed linked wallets, lockers and pair. Wallets linked later are assumed to start at zero. "First" means the first sell seen since monitoring began. A backfill from the deploy block (planned) removes both assumptions. |
| Q6 | Canary `swap` mode needs our wallet to have approved the router once, outside this tool, or every simulated sell reverts. Is that OK? | Mode `quote+swap` if `our_wallet` is set, otherwise `quote` only. |
| Q7 | Store format? | SQLite append-only (one file, easy to replay), with Parquet export for calibration. |
| Q8 | Ground truth for backtests: "LP drop > 70 % within 48 h". Measured how? | Quote-side reserve of the watched pair, taken from `Sync` events. |
| Q9 | E5 and E7 are missing from the spec. Intentional? | The IDs are left free. |
| Q10 | Alert sinks beyond stdout (Telegram, webhook)? | stdout only in v0. |

## 1. Data flow

```
             ┌──────────────────── listener/ ────────────────────┐
 WS JSON-RPC │ EventListener  CanaryScheduler  Snapshotter  Mempool │
             │ (tier-2 history in the background, own budget)     │
             └───────┬────────────┬──────────────┬────────────────┘
                     │ Observation (typed, normalized; see §3)
                     ▼
                  Engine ──► detectors/ (pure)  ──► Evidence
                     │            ▲ read-only
                     │            │
                     └──► ChainState.apply(obs)   (after detectors run)
                     │
                     ▼
                 scoring/  ──► score + state transitions
                     │
                     ▼
                  store/  (append-only: obs, evidence, transitions)
                     ▲
                 replay/ feeds stored observations back into Engine
```

**Ordering rule.** For each observation, every detector sees the state as it
was *before* that observation. The engine then calls `ChainState.apply(obs)`.
That makes "first-ever" and "dropped since last block" well defined. Replay is
deterministic for the same reason.

**Ordering across producers (events mode, §11).** The logs subscription
delivers txs in (blockNumber, logIndex) order. The clock (BlockHeader)
runs one block behind the tip, so every log of block N reaches the engine
before the header of N + 1. Canary readings and snapshots are independent
producers. A canary reading carries its own block number, and E9 drops a
reading older than the last one. The legacy `BlockListener` (`listener =
"blocks"`) still applies back-pressure per block with `queue.join()`.

## 2. Module boundaries

| Module | Owns | Must not |
|--------|------|----------|
| `config.py` + `config/default.toml` | **Every** weight, half-life, threshold and detector constant. The loader rejects unknown keys. | Hold token-specific data (that goes in `watchlist.toml`). |
| `types.py` | Observation and Evidence dataclasses, record (de)serialization. | Import anything else in the package. |
| `state.py` | `ChainState` / `TokenState`: balances, LP balances, reserves, linked set, sold set, last canary. Its `apply()` is the only mutator. | Do I/O. |
| `flows.py` | Pure tx analysis (net token flows, is-sell). Shared by state and detectors. | Mutate. |
| `listener/` | RPC transport (`rpc.py`), ABI and keccak (`abi.py`), raw→typed normalization (`decode.py`), block, mempool and canary producers, start-up snapshot (`bootstrap.py`). | Score, or decide anything about risk. |
| `detectors/` | One file per detector: `detect(ctx, obs, params) -> Evidence | None`. Registered with `@register`. | Do I/O or mutate state. The core never imports a specific detector. |
| `engine.py` | Runs the registered detectors, dedupes evidence, applies state. | Know any detector by name. |
| `sim/` | Constant-product math. v0 has only `get_amount_out`, which E9 uses. | — |
| `scoring/` | Decayed noisy-OR, youth discount, state machine (§5). | Read detector internals; it sees only Evidence. |
| `store/` | Append-only SQLite (§6). | Mutate rows. |
| `replay/` | Not implemented yet (§8). | — |

**Adding a detector:** add `detectors/eN_xxx.py` with a `Params` dataclass and
a `@register(...)` function, import it in `detectors/__init__.py`, and add a
`[detectors.EN]` section to `default.toml`. The core does not change.

## 3. Event schema

All addresses are lowercase `0x…` strings. All amounts are raw integers (no
decimals applied). Timestamps are unix seconds. Every observation has a `kind`.

### Observations (listener → engine, stored verbatim)

```
BlockHeader   kind="block"       number, hash, parent_hash, timestamp
Tx            kind="tx"          hash, block_number, tx_index, timestamp,
              kind="pending_tx"  sender, to, value, input, logs[], pending
                                 (pending: block_number=None, logs=(), timestamp=seen-at wall clock)
CanaryReading kind="canary"      token, block_number, timestamp, amount_in,
                                 quote_out|None   (None = getAmountsOut reverted)
                                 sell_reverted|None (None = swap sim not run)
                                 reserve_token|None, reserve_quote|None
```

`Tx.logs` contains only decoded logs we understand. Each has `address` and
`log_index`:

```
TransferLog  src, dst, value             (ERC-20 Transfer; 3 topics only)
ApprovalLog  owner, spender, value
SwapLog      sender, to, amount0_in, amount1_in, amount0_out, amount1_out  (UniV2)
SyncLog      reserve0, reserve1
MintLog      sender, amount0, amount1
BurnLog      sender, amount0, amount1, to
```

A confirmed `Tx` is emitted when it has at least one log from a watched
address (token or pair), **or** its sender is tracked (linked wallet or LP
holder). The sender rule is how native-ETH funding hops are seen.

### Evidence (detector → scoring)

```
Evidence  detector ("E4"), token, strength s ∈ [0,1], block_number|None,
          timestamp, tx_hash|None, summary (human string), details{}
          dedupe_key = (detector, token, tx_hash or "block:<n>")
```

The dedupe key means a pending `approve` followed by the same tx confirmed
produces evidence once.

### Records

`types.to_record(obj) -> dict` / `from_record(dict)` give a JSON-safe form
tagged by `kind` (logs by `type`). Store and replay use only this form.

## 4. Implemented detectors

**E2 — every linked-wallet sell of at least 0.5 % of holdings.**
A tx counts as a sell if it has a `Swap` on the watched pair with the token on
the input side and no `Mint` (a `Mint` means an LP add). The seller is any
linked address with a net negative token flow in that tx, which also covers
aggregator routes. The fraction sold is that outflow divided by the balance
before the tx.
- The wallet's first-ever sell (history included) → severity 1.0 at any size.
- A later sell → severity log-scaled from 0.3 at 0.5 % to 1.0 at 20 %:
  `0.3 + 0.7 · ln(f/0.005) / ln(0.20/0.005)`.
- A later sell above 20 % → E2b only.

Strength = `severity · 0.8^hops`. E2 is the only detector the young-watch
discount applies to. A first sell above 20 % fires both E2 (1.0) and E2b; that
is by design.

**E2c — cumulative selling (in `e2_first_sell.py`).** Rolling 6 h window per
linked wallet. `cum = sold in the window ÷ holdings left after this sell`.
It fires when `cum` exceeds 20 %, then once more per further 10 % (`step_frac`,
so it cannot flood). It needs at least 2 sells in the window, because a single
big sell is E2b's. Strength `min(1, cum / 0.40)`, weight 0.85, half-life 30 min.

The denominator is chosen so that the spec case works: 3 × 6 % sells are
≈ 17–18 % of the starting balance but 20.4–22 % of what is left. With the
starting balance as denominator, those three sells would stay under 20 % and
not fire. The evidence carries both figures (`cum_frac_of_start`,
`cum_frac_of_remaining`). The sell history (`TokenState.sells`) is kept for
`receipt_retention_s` (24 h) and is rebuilt by the start-up backfill.

**E4 — LP-token approval by an LP holder.**
Confirmed: an `Approval` log emitted by the pair. Pending: a tx to the pair
calling `approve` or `permit`. Holders below `min_lp_share` of LP supply are
ignored, and so is setting an approval to 0 (a revoke). Strength =
`min(1, share / full_lp_share)`, multiplied by `unlinked_factor` when the
holder isn't linked.
*Blind spot:* the router's `removeLiquidityWithPermit` needs no prior
`approve`. E6 covers that path (a pending `removeLiquidity*` call, or a
`Burn`).

**E9 — canary.** Every block, for each token:
- `balanceOf(our_wallet)` and `getReserves`
- `getAmountsOut(position, [token, quote])`
- optionally an `eth_call` of `swapExactTokensForTokensSupportingFeeOnTransferTokens`
  from our wallet

Fires at strength 1.0 when either of these goes from success to revert:
- the swap simulation (trap: blacklist, pause, max-tx)
- the quote (pool drained)

Otherwise it fires on a block-over-block drop in exit value, compared on equal
terms: last block's reserves are re-priced at the current position size.
Strength = `min(1, drop / full_drop)` when the drop is at least `min_drop`.
Transport errors, such as a node that is behind, produce **no reading**. They
are never treated as a revert, so they can't cause a false EXIT_NOW.
*Allowance (A4):* before every swap simulation the listener re-reads
`allowance(our_wallet, router)`. If it is below our balance, the reading is
marked `disabled_reason="allowance_short"`, one loud `!!! CANARY DISABLED`
error is logged, and E9 neither fires nor counts the reading as a baseline
until the allowance covers the balance again. Otherwise an allowance revoked
mid-run would look exactly like a honeypot trap.

**E2b — mass sell (in `e2_first_sell.py`).** Any single sell by a linked
wallet of more than 20 % of its holdings. Strength 0.95, half-life 10 min,
weight 0.90. **Ratified:** with weight 0.90, E2b alone reaches EXIT_NOW
(0.855). There is no longer a band gap: E2 covers 0.5–20 %, and repeat sells
above 20 % are E2b's.

**E1 — LP unlock window opens.** Uses the lock snapshots described in §10.
Fires once when chain time crosses `unlock − 24 h` for a lock holding at least
`min_lp_share` (5 %) of LP supply. A lock discovered already inside its window
fires on discovery. Strength 1.0, weight 0.25, half-life 24 h. Unlock times come
only from decoded locker records and are never guessed.

**E6 — liquidity leaving.** Strength 1.0 × LP share gate, weight 0.95,
half-life 5 min. Reasons:
- `lp_left_locker`: a known locker's LP balance falls in the tx.
- `liquidity_removed`: the pair emits `Burn` and no `Mint` in the same tx.
  Adds emit `Mint`, so an add is never read as a remove.
- `pending_remove_liquidity`: a mempool call to one of the router's six
  `removeLiquidity*` functions that names the token.

Evidence is deduped by tx hash, so a pending remove and its confirmation score
once.

**E3 — distribution.** Fires when at least 3 deployer-linked wallets that are
*fresh* (first token receipt inside the window) together receive more than
20 % of supply within 4 h. It fires once, on the tx that crosses the bar.
Strength = `min(1, n/3) · 0.8^(mean_hops − 1)`, multiplied by 0.5 when the token
history could not be rebuilt and freshness is therefore unverified. Since the
detector only triggers at n ≥ 3, `min(1, n/3)` is always 1 there; strength
varies only with hops and verification. **Ratified as a known
simplification.** Weight 0.60, half-life 1 h.

"Fresh" relies on the start-up backfill (§10). If the backfill covered
everything back to its target, freshness is verified: the wallet received no
token within the backfill depth (at most 14 days) before the window.

**E8 — burst funding.** At least 3 never-seen EOAs receive plain native
transfers (gas money) from the same linked insider within 20 blocks. Fires
once per burst. "Never-seen" uses an insert-only set of every address seen in
watched txs, capped at 2 M entries with FIFO eviction. Strength 0.5, weight
0.35, half-life 1 h.

## 5. Scoring and state machine (`scoring/`)

```
S(t) = 1 − Π_i (1 − w_i · s_i · y_i · exp(−Δt_i / τ_i)),    τ_i = half_life_i / ln 2
```

- `w_i` and `half_life_i` come from `[detectors.Ex]`. `s_i` is the strength the
  detector reports. `Δt` is measured in chain time (block timestamps), so a
  replay scores exactly as live did. It is clamped at ≥ 0, so a pending tx's
  wall-clock timestamp can't inflate its weight.
- `y_i` is the **young-watch discount**, `1 − exp(−age_s / tau_s)`.
  Age is counted in seconds of chain time from the token's
  `monitoring_started_at_ts` (the snapshot block's timestamp). It applies to the detectors listed in `[scoring.youth]` (E2): a
  "first-ever sell" seen minutes after start-up says little, because there is
  no history yet. It is 0 at start, 0.63 after `tau_s` (86400 = 24 h), and
  about 1 after three times that. (It was `tau_blocks = 43200`, which meant
  24 h at 2 s blocks but only 2.4 h at Base's measured 0.2 s blocks. §11
  explains why every duration is now in seconds.) `pair_created_block` is found at start-up and stored next to
  `monitoring_start_block` in `token_meta`, for analysis and replay. It does
  not feed the discount.
- States, with hysteresis:
  - TRACKING → ARMED when S ≥ 0.45
  - TRACKING or ARMED → EXIT_NOW when S ≥ 0.75
  - EXIT_NOW holds while S ≥ 0.45, then drops to ARMED
  - ARMED holds while S ≥ 0.15, then drops to TRACKING (`reason="cleared"`)
- Calibration (A3): E2 weight 0.65, E4 weight 0.85.
  - E2 + E4 within one half-life → EXIT_NOW.
  - E4 from a holder of ≥ 25 % of LP alone → EXIT_NOW (0.85).
  - E4 from a minor holder (≈ 14–20 %) alone → ARMED only. Below about 11 % it
    stays TRACKING.
  - An E9 trap (0.9), E2b (0.855) and E6 (0.95) each reach EXIT_NOW alone.
  - E1 + E8 alone peak at 0.38 and **cannot** arm. **Ratified as intended.**
    E3 (0.60) is the weak evidence that arms early.
  - Repeated insider selling: on a mature watch, three 6 % sells give E2 (first
    sell, 1.0) + E2 ×2 (~0.77) + E2c (~0.51) → EXIT_NOW. On a young watch E2
    is discounted to ≈ 0, so the same sequence gives only E2c ≈ 0.43, which is
    TRACKING. `test_three_six_percent_sells_fire_e2c_and_arm` checks the
    mature case.

  `tests/test_scoring.py` and `tests/test_lifecycle.py` check these against
  `default.toml`.
- Every `Transition` carries `trigger` (the evidence that caused it, if any)
  and `snapshot`: each live contribution, with weight, youth factor, decay
  and value.
- `Monitor` (in `monitor.py`) is one step: engine → `scorer.tick` (on block
  headers) → `scorer.add` (per evidence item) → store.

## 6. Store (`store/`)

SQLite, WAL mode, append-only. `UPDATE` is blocked by triggers; the only
`DELETE` is retention.

| Table | Contents | Idempotency key |
|-------|----------|-----------------|
| `events` | every observation and evidence item as a JSON record (replay input) | sha256 of the canonical record |
| `canary_readings` | typed projection of canary observations; uint256 stored as decimal TEXT | sha256 of the record |
| `score_transitions` | from/to state, score, reason, plus full record with trigger and snapshot | sha256 of the record |
| `token_meta` | per token: monitoring start, pair/token creation block, history completeness, LP supply and holders at start-up | sha256 of the record |
| `labels` | one row per retired token: reason, RUGGED/SURVIVED label, LP peak/last, worst 48 h LP drop, insider sold share (§11) | sha256 of the record |
| `health` | HEALTH snapshots: one at the first window, then one per day (`--forever` soak runs) | — |

Retention: `[store] retention_days` (90). Rows whose *event* timestamp is
older than that are deleted, at most once an hour. `labels` and `health` are
never pruned: labels are the calibration targets.

## 7. Smoke test (`scripts/smoke_test.py`)

Read-only. Exits with code 2 before monitoring starts if any of these fails:
- the router has code and answers `factory()`
- the router's `WETH()` equals `quote_token`
- `factory.getPair(token, quote)` equals each watched pair
- our wallet's router allowance is nonzero and covers our balance. If we hold
  none of a token, that's a warning only, and the canary is quote-only for it.
  `--quote-only` skips this check.

It then monitors `--blocks` blocks (default 60) for the first `--tokens`
tokens (default 3), and prints evidence and transitions live, then a summary of
at most 30 lines. The summary covers blocks seen, evidence by type, canary
readings (including DISABLED ones), store rows, notices and WARNING-or-worse
log lines. The logic lives in `dev_radar/smoke.py`, so the test suite runs it
against a fake chain. If `DEV_RADAR_WS_URL` or the watchlist is missing, it
prints `SKIPPED: …` and exits 0.
When the allowance check fails, the message prints the exact remedy: a `cast
send <token> approve(<router>, max)` command, the raw calldata, and a pointer to
`--quote-only`.

Lockers are checked as warnings: each configured locker must have code and
decode one real lock record.

## 8. Next milestones

1. **replay/** + `cli.py replay <db>`, scored against ground truth (Q8).
2. `sim/` exit queue (several sellers in one block) and price impact.
3. A getLogs-capable provider (see §10) so that history is complete by default.
4. Canary implied-tax measurement through an `eth_call` state-override helper
   contract.

## 9. Known v0 limitations

- One UniV2-style pair per token. Sells routed through other pools are not
  seen by E2.
- Reorgs: nothing is rolled back. In events mode, `removed: true` logs are
  counted (`removed_logs`) and ignored. `chain.confirmations` applies only to
  the legacy blocks listener.
- The store writes synchronously on the event loop. Bare headers are
  throttled to one per `header_store_interval_s` (10 s); headers with
  evidence or transitions are always stored. That is fine for a few tokens;
  move the store to a writer thread if the watch list grows.
- The linking heuristic can over-link if the deployer pays a CEX or a common
  service. `max_depth` limits how far that spreads.
- **Alchemy free tier caps `eth_getLogs` at a 10-block range.** The A2
  PairCreated lookup still works, because it bisects `getCode` and then
  confirms with a 1-block query. The backfill negotiates the 10-block span with
  one failed call, then covers `max_log_calls` × 10 blocks (1000 calls ≈ 28 min at 0.2 s blocks)
  or whatever fits in `max_seconds`, newest first. Anything short of the target
  is `history_complete = false`, so E3 strength is halved.

  LP holders found in the covered range are re-read with `balanceOf`, so their
  balances are exact. Holders who have not moved since before the covered range
  are still unknown.

  At 0.2 s blocks, 10 blocks is 2 s of chain time. Tier 1's 1000 calls cover
  ≈ 28 min, not 6 h. Tier 2's 3000 calls cover ≈ 1.7 h per token, far short of
  creation for a 2-day-old pair (~900k blocks). Both tiers work as designed,
  and the live check on 2026-12-20 showed it: budget stops, unbroken coverage,
  partial flags. For real coverage, point `DEV_RADAR_HISTORY_RPC_URLS` at a
  provider without the 10-block cap.
- E1, E6 and E4 see only lockers with an adapter. LP held by any other
  contract gets a `HOLDER_UNKNOWN` notice, which is informational and scores
  nothing.

## 10. History and locks (phase 3)

**History** is tiered. **Tier 1** (`listener/history.py`, start-up, blocking)
covers the last `tier1_s` (6 h). **Tier 2** (`listener/tier2.py`, background)
covers creation → tier-1 boundary (see the end of this section). Both are
read-only, for watched tokens only, each under its own call budget:
1. Find the token's and the pair's creation blocks by bisecting `eth_getCode`.
   Confirm the pair's with the factory's `PairCreated` log in that block. A
   non-archive node falls back to a bounded lookback scan.
2. **Backfill** token + pair logs over `[target, head]`, where
   `target = max(earliest creation block, block_at_time(head_ts − tier1_s))`.
   `block_at_time` bisects header timestamps, because block numbers are not a
   clock (Base went from 2 s to 0.2 s blocks).

   Fetching is newest first, `concurrency` (4) requests at a time. It stops at
   `max_log_calls` (1000) or `max_seconds` (90) per token. Only the contiguous
   range ending at head is kept: a hole left by a failed chunk ends the
   coverage there. Stats are logged per token: blocks covered against the
   target, calls, elapsed time, negotiated span, and stop reason.
3. **Range negotiation.** On a range or size error the window halves; a stated
   limit ("up to a N block range") or a range hint from the provider wins over
   halving. The span that works is cached per provider (keyed by URL) for the
   session, so later scans start at it. `initial_span` lets an operator give
   the limit up front. Rate-limit errors (429 / "compute units per second")
   back off and retry the same window; they never shrink it.
4. Replay through `TokenState.apply_tx` and merge with the snapshot. Live
   `balanceOf` wins, and LP holders seen in the backfill are re-read with
   `balanceOf` (up to 200).

After start-up, the LP holder map and receipt history are kept current from
live logs.

**Tier 2** runs after the live loop has started, one token at a time, at low
priority:
- (a) **LP holders:** the pair's Transfer/Mint/Burn logs from pair creation
  up to the block below tier-1 coverage. Every LP recipient the live state
  does not know is re-read with `balanceOf` at the current head (up to 200),
  and holders > 0 are added. Reasoning: an address the live state does not
  know has not moved LP since the snapshot, so its balance now equals its
  balance then. Live-tracked balances are never overwritten.
- (b) **Insider outflows:** token Transfer logs with `topic1` = a linked
  wallet (OR-list, up to `tier2_max_insiders`), from token/pair creation.
  Recipients become links at depth + 1, up to `max_depth`, and a second round
  follows the newly linked wallets. Transfers to the pair mark a seller.

Each token gets its own budget (`tier2_max_calls`, 3000), separate from tier
1. Half goes to part (a), the rest (plus anything (a) left unused) to part
(b), so a long LP scan cannot starve the insider scan. The coverage rule is unchanged: `backfill_logs` keeps only the unbroken
stretch ending at the tier-1 boundary, so tier 1 + tier 2 together always
form one unbroken range. The result is one `HistoryUpdate` observation per
token, applied and stored through the normal pipeline. A stat line per token
reports each part's range and completeness, mints/burns, new holders, links,
sellers, calls, time and provider.

Providers: `DEV_RADAR_HISTORY_RPC_URLS` (HTTP(S), comma-separated) is used
**only** for history. Tokens are spread round-robin over those providers,
failing over to the next. Each URL negotiates its own getLogs span, cached by
URL. The client is stdlib `urllib` in a worker thread, so there is no new
dependency. Without that variable, tier 2 shares the live websocket, paced to
one call per `tier2_min_interval_s` (0.25 s).

**Locks** (`listener/locks.py`): a `LockProvider` protocol, with adapters
verified on Base (2026-12-20, read-only `eth_call`s):

| Adapter | Address | Read path | Verified |
|---------|---------|-----------|----------|
| `uncx_v2` | `0xc4e637d37113192f4f1f060daebd7758de7f4131` | `getNumLocksForToken(lp)` → `TOKEN_LOCKS(lp,i)` → `LOCKS(id)` = (lpToken, lockDate, amount, initialAmount, unlockDate, lockID, owner, countryCode) | 8/8 recent LP tokens decoded |
| `pinklock_v2` | `0xdd6e31a046b828cbbafb939c2a394629aff8bbdc` | `totalLockCountForToken(lp)` → `getLocksForToken(lp,0,n−1)` → Lock[] (remaining = amount − unlockedAmount, unlock = tgeDate) | older locks decode (seconds) |

Notes on the adapters:
- `uncx_v2_legacy` keeps the older `tokenLocks(lp,i)` layout, such as
  Ethereum's UNCX V2, for use if needed.
- The Base UNCX contract does not implement `tokenLocks`.
- **Unlock-time units** (`resolve_unlock_time`, for every adapter): the raw
  value is tried as seconds and, if it is above 10¹⁰, as milliseconds. The
  candidate that lands in [now − 2 y, now + 10 y] is kept; the windows are too
  narrow for both to fit. If neither fits, the record is skipped and reported
  as `LOCK_TIME_UNRESOLVED` with the raw value. The token's other locks still
  count.

  The newest PinkLock V2 records on Base store milliseconds: `1829315160876`
  → 2027-12-20 15:06 UTC. That is a one-year lock created on 2026-12-20, not
  early 2028 as the review guessed.
- Any structural mismatch (wrong LP token or id, owner not an address, bad
  layout) produces `LOCKER_DECODE_FAILED`, and that locker is treated as not
  queried.

`LockMonitor` refreshes every `refresh_s` (3600) of chain time. It skips burn
addresses, and emits `HOLDER_UNKNOWN` once per (token, holder) for LP held by
an unadapted contract.

Team Finance was not included: no Base deployment address could be confirmed.

## 11. Running 24/7: event-driven, seconds-based (`listener/events.py`, `lifecycle.py`, `ops.py`)

All of this is read-only and uses no new dependencies.

### Why: the block is no longer the unit of time

On 2026-12-20 Base was measured making **0.2 s blocks** (5/s). The per-block
listener fetched each block, its logs and 2–3 canary calls per token: about 10
calls per block. On Alchemy's free tier it managed about 1.4 blocks/s, so its
lag grew without bound (318 s → 332 s in two minutes). Two consequences:
1. Ingest by **subscription**, not by fetching blocks.
2. Every **duration is in seconds** of chain time. A block count that meant
   24 h at 2 s blocks means 2.4 h at 0.2 s.

### Listener (`chain.listener = "events"`, default)

- **ONE `logs` subscription** for all watched addresses (tokens and pairs) and
  topics: Transfer, Approval (E4 mined approvals), Swap, Mint, Burn, Sync.
  Alchemy adds `blockTimestamp` to each log. Logs are buffered per block and
  released in (blockNumber, logIndex) order. A log of block b releases every
  block < b, because the stream is ordered.
- **ONE `newHeads` subscription**, used **only as the clock and for gap
  detection**. No per-block state is fetched. Heads and logs are separate
  streams, so the logs of block N can arrive just after head N + 1. The clock
  therefore runs one block behind: head H releases buffered blocks ≤ H − 2 and
  emits the header of H − 1. The engine always sees all logs of block N
  before the clock reaches N + 1, at a cost of about 0.2 s. Lag is measured
  from the header's `timestampMs`.
- **Gaps.** On start-up and after every reconnect, the listener fetches
  `[synced_to + 1, head]` with ranged `eth_getLogs`, using the negotiated span
  (§10) and a per-gap call budget. It does the same when heads skip numbers.
  Logs are deduplicated by (block, logIndex) at three layers: subscription vs
  released, gap fill vs released, and inside the buffer. A late log for an
  already released block is emitted on its own (`late_logs`), and `removed`
  logs are counted and ignored.
- **Watch-set changes never stall the clock.** Promotion, retirement and
  "tier 1 applied" call `state.watch_changed()`, which makes the listener
  re-check the interest set **at once** (`refresh()`). It also re-checks every
  `sender_refresh_s` (5 s), for links and LP holders added over time. If the
  watched addresses changed, it opens the new logs subscription before closing
  the old one; dedupe absorbs the overlap (`resubscribes`). Nothing on this
  path awaits RPC.
- **New addresses are captured, not released.**
  - Their logs go to a side buffer: both those from the new subscription and
    those from a **background** ranged fill of the rebuild window,
    `[snapshot + 1, head]`.
  - The fill's upper end is taken after `fill_settle_blocks` (5) heads, so the
    new subscription is surely live. It is only the few blocks between the
    snapshot and the rebuild.
  - Captured logs are released when the fill is done **and** the token's
    tier-1 history has been applied (`Interest.held` = tokens with
    `tier1_pending`). Release is in (block, txIndex, logIndex) order: blocks
    the clock already passed go out as late logs, newer ones join the normal
    buffer.
  - The background rebuild's `Tier1Update` goes through the consumer queue
    *before* the release is triggered. So the token's state is still the pure
    snapshot when history merges into it, and its logs land on the merged
    state: exactly the old inline semantics, while the clock and every other
    token keep flowing.
  - **The release is sliced.** A promoted token's backlog can be thousands of
    logs (SNDKB in gate 4: ~65 s of held logs, one 2.03 s lag spike). The
    addresses stay captured while their backlog drains, so live logs of the
    token still queue behind it and order is kept. One slice per step:
    - a step runs only when the consumer queue is empty **and** at least one
      header was emitted since the previous step, so a header never waits
      behind more than one slice;
    - a slice is at most `release_max_logs` (2000) logs, sized from the
      measured consumer cost per log of the previous slice to take at most
      `release_step_s` (0.3 s);
    - slices end on transaction boundaries (a tx is never split);
    - when everything left is newer than the clock, it joins the normal
      buffer and the capture ends.
    `tests/test_value_gate.py` scripts an 8 000-log backfill with a 0.5 ms/log
    consumer: every 1 s window has p95 < 0.4 s (max lag 0.35 s), against > 2 s
    for the same backfill released in one burst (the control).
  - Retirement resubscribes first; label writing and cleanup follow.
  - `tests/test_hardening.py` scripts a promotion with a 2.5 s fill. Header
    gaps stay < 0.6 s; the new token's logs come once, in order, after the
    fill and the hold.
- **Watchdog / failover.** No head for `watchdog_s` (30 s) → reconnect →
  gap-fill → resubscribe. After `failover_after` (3) cycles in a row without a
  head, it switches to `DEV_RADAR_WS_URL_BACKUP`.
- **E8 / native transfers: the mined-tx feed (a third subscription, optional).**
  Plain ETH transfers emit no logs, so the logs subscription cannot see E8's
  gas fundings or native-value link propagation. `chain.tx_subscription =
  "alchemy_minedTransactions"` (the default) subscribes to mined txs *from*
  the tracked insider wallets (deployer, links, LP holders) **and our own
  wallet** (`canary.our_wallet`). It resubscribes when that set changes, and
  those txs also supply the real sender of log-carrying txs.
  - If the provider refuses the address filter, the listener subscribes to
    the **whole feed** and drops non-matching txs locally (`feed_dropped`).
    That is heavy on a busy chain, but correct.
  - If the unfiltered feed is refused too: a `TX_FEED_UNAVAILABLE` notice
    once, and E8 is inert.
  - `tx_subscription = ""` disables the feed (E8 inert; exactly two
    subscriptions).
  - **Gap fill does not refetch mined txs.** Each gap logs "E8 and native
    transfer links blind for N blocks" and counts `feed_gap_blocks`.
- **Canary** (`CanaryScheduler`). It reads on a time cadence
  (`canary.interval_s`, 5 s) **plus** immediately on every Swap on a watched
  pair, at most one reading per (token, block). A node error gives no reading.
  A reading older than the last one emitted for that token is dropped
  (`stale_readings`), so E9 never compares backwards. Allowance < balance
  means the canary is off (unchanged). The allowance itself is re-checked on
  the snapshot cadence, not on every reading.
- **Snapshots** (`Snapshotter`) run every `snapshot_interval_s` (30 s): router
  allowance re-check, and a lock-monitor tick (lockers themselves are re-read
  every `locks.refresh_s`, 1 h).
- **Header store throttle.** A bare header is stored at most every
  `header_store_interval_s` (10 s). At 5 headers/s, storing them all would be
  about 430k rows a day.
- The legacy per-block listener stays available as `listener = "blocks"`.

### Durations (seconds) vs blocks

| Key | Default | Was |
|-----|---------|-----|
| `scoring.youth.tau_s` | 86400 | `tau_blocks` 43200 |
| `detectors.E8.window_s` | 60 | 20 blocks (4 s at 0.2 s blocks) |
| `chain.health_interval_s` | 60 | `health_every_blocks` 30 |
| `chain.watchdog_s` | 30 | `stall_timeout_s` 90 (now only the legacy listener's parameter name) |
| `canary.interval_s` | 5 | every block |
| `chain.snapshot_interval_s` | 30 | — |
| `locks.refresh_s` | 3600 | `refresh_blocks` 1800 |
| `history.tier1_s` / `lookback_s` | 21600 / 2592000 | `backfill_days` / block lookback |

Blocks remain only for chain-identity facts: block numbers in records,
creation blocks, (blockNumber, logIndex) ordering, and getLogs ranges.
`chain.block_time_s` (0.2) is used only for reporting (HEALTH drift) and for
first guesses in `block_at_time`. Tests assert the time semantics: youth by
age in seconds, E8 window by timestamp, lock refresh by chain time, and
heartbeat by wall time.

### Rotation and labels (`lifecycle.py`, `[lifecycle]`)

Per token, the lifecycle tracks:
- LP, the quote-side reserve from Sync logs and canary readings: its peak and
  the worst drop inside any 48 h window (a monotonic deque, sampled at most
  once per minute);
- the time of the last Swap;
- insider selling: tokens sold by linked wallets, against the largest insider
  position seen.

It checks once per minute of chain time and retires a token on the first of:

| Reason | Rule |
|--------|------|
| `age` | pair age > 14 d (needs the pair-creation timestamp, fetched once at start-up) |
| `lp_drawdown` | LP > 60 % below its peak |
| `dead_volume` | no Swap for 24 h (counted from monitoring start at the earliest) |

Label: **RUGGED** if LP fell > 70 % within some 48 h window, or insiders sold
> 80 % of their position; otherwise **SURVIVED**. The label row goes to the
`labels` table. The token is then dropped from the state and the scorer, and
the listener resubscribes to the smaller watch set. On restart, labelled
tokens are skipped. `tests/test_rotation.py` runs synthetic retirements:
- a rug → `lp_drawdown` / RUGGED;
- a slow bleed → `lp_drawdown` / SURVIVED (−15 %/day is never > 70 % in 48 h);
- an insider dump on an old pair → `age` / RUGGED;
- dead volume → SURVIVED.

"Volume dead" is read as *no swaps for 24 h*; a USD volume floor needs a price
feed, which v0 does not have.

Each label row records the rule that fired (`reason`: `age` / `lp_drawdown` /
`dead_volume`) and the numbers behind the label. New tokens come from
discovery (§12) or the watchlist.

**Lead time.** Every label row also carries three chain timestamps, as columns
and in the record:
- `first_evidence_ts`: the first evidence while the token was watched.
- `exit_now_ts`: the first transition into EXIT_NOW.
- `collapse_ts`: the first LP sample more than `rug_lp_drop` (70 %) below its
  48 h window maximum, the same measure as the RUGGED rule.

From these, `exit_lead_s = collapse_ts − exit_now_ts` and
`evidence_lead_s = collapse_ts − first_evidence_ts`. Labels are append-only. For
rows written before these columns existed,
`scripts/backfill_label_timings.py` recomputes the three timestamps from stored
evidence, transitions, canary reserves and Sync logs, and stores them in
`label_backfills`. `Store.labels()` overlays them, marked
`timings_source = "backfill"`.

**Rug class and deployer rug count.** Every label row (column and record) also
carries:
- `deployer` (the watch's deployer) and `deployer_rug_count`: the RUGGED labels
  of that deployer in the store, this row included. It comes from labels only;
  no lifetime scan of the deployer's history.
- `rug_class`, for RUGGED rows only, derived from what drove the first EXIT_NOW
  (`exit_now_detector`, the trigger's detector) and whether the LP survived
  (`lp_pulled` = max 48 h LP drop > 70 %):

  | rug_class | Rule |
  |-----------|------|
  | `LP_PULL` | LP collapsed; EXIT_NOW from LP-side evidence (E1, E4, E6), from E9, or none |
  | `INSIDER_SELL` | LP survived (RUGGED by insider selling); EXIT_NOW from sell-side evidence (E2, E2b, E2c, E3, E8), from E9, or none |
  | `MIXED` | the driver's side disagrees with the outcome: insider sells drove EXIT_NOW and then the LP was pulled, or LP-side evidence drove it and the LP survived |

  `insiders_sold` (> 80 % of the insider position) is recorded too, but does
  not change the class. On every rug so far the deployer pulled the LP first
  and then sold the rest of the bag into the empty pool 2–11 s later; that is
  an LP pull.

  The backfill script also fills `rug_class` for older rows (overlaid as
  `rug_class_source = "backfill"`); their deployer is not stored, so their
  `deployer_rug_count` stays empty.

The first backfill, 1KTO100M in the discovery gate, gives `first_evidence_ts`,
`exit_now_ts` and `collapse_ts` all at 1797792488 (block 73010562): **a lead of
0 s**. EXIT_NOW came from E6 on the deployer's LP burn, which is the collapse
itself. Detection was instant, but an LP pull is not something a sell can get
ahead of. Only preparation signals (E4 approvals, E1 unlocks, insider
distribution) can give lead time on that kind of rug.

### Process supervision

- **Single instance.** `dev-radar live` takes an flock on
  `dev_radar_live.lock` next to the store (`--lock` overrides). A second
  instance refuses to start. The kernel releases the lock when the holder
  dies, and a stale pid is taken over.
- **`--forever`.** Restarts after a crash with exponential backoff (5 s →
  300 s, ±20 % jitter). A run that lasted 10 minutes resets the backoff.
  Configuration errors are not retried.
- **systemd** (the alternative, or the outer layer):
  ```ini
  [Service]
  WorkingDirectory=/path/to/dev-radar
  ExecStart=/path/to/dev-radar/.venv/bin/python -m dev_radar live --watchlist config/watchlist.toml --forever
  Restart=always
  RestartSec=10
  ```
- **Alert rate limit.** The same (token, content) alert is printed at most
  once per `alert_cooldown_s` (600 s). Scoring and the store see everything.
- **Rate limits.** `WebSocketRpc.call` retries throughput errors up to 5 times
  with jittered backoff.
- **Secrets.** Provider URLs are logged only as `scheme://host/…`.

### HEALTH

A heartbeat every `health_interval_s` (60 s, wall time). It is one line, of
the same length whatever the uptime. It reports:
- uptime, headers and the last head;
- events and events/s;
- RPC calls/s;
- lag p50/p95/max over the window (from `timestampMs`);
- mean block interval and drift from `block_time_s`;
- evidence by type;
- ws errors, stalls, reconnects, failovers, gaps;
- active canaries and readings by cause (cadence / swap);
- queue depth;
- RSS: current, and the p95 of samples taken at most once a second since the
  last line;
- discovery: candidates in the set, promotions, retirements;
- suppressed alerts;
- `canary_drop_rate`: canary reads that returned no reading (node or rate-limit
  error), per cadence cycle, this window;
- `skipped_no_value` (executor value gate, §14) and `blacklisted_deployer`
  (promotions skipped for a prior RUGGED label, §12), cumulative.

Only counter digits grow, so the line stays the same width ± a few
characters. `--forever` runs also write a HEALTH row to the store once a day,
and once at the first window. The daily row holds:
- the window's numbers (RSS current and p95 included);
- the watched count and candidates in the set;
- promotions and retirements;
- labels in the store;
- the full discovery counters.

## 12. Discovery (`discovery.py`, `[discovery]`)

```
factory PairCreated (own logs subscription; gap-recovered on resubscribe)
   │ WETH-side pairs only · symbol blacklist · deployer blacklist · skip watched/labelled
   ▼
candidate set (max_candidates 50; the oldest unpromoted candidate is dropped)
   │ getReserves every poll_interval_s (30 s)
   ▼
promotion: WETH reserve > usd_threshold / eth_usd_approx (500 / 3300 ≈ 0.15 WETH)
           continuously for promotion_window_s (600 s of chain time),
           and a free slot under watched_cap (8): fill only, never evict
   ▼
Promoter: snapshot + tier-1 history + LP locks (bootstrap.prepare_token)
   → state + scorer → TokenMeta / LockSnapshot through the queue (stored)
   → the event listener sees the larger interest set (every interest_refresh_s),
     opens the new logs subscription before closing the old one, rebuilds the
     mined-tx filter, and gap-fills the new addresses from their snapshot block
     (`_fill_added`): released blocks get late logs, newer blocks stay buffered
```

- **Threshold formula.** The spec wrote "WETH reserves > eth_usd_approx ×
  usd_threshold", which as written is 1.65 M. Its own example (≈ 0.15 WETH at
  3300) is `usd_threshold / eth_usd_approx`, and that is what is implemented
  (`DiscoveryConfig.min_weth`). Equality does not count. The ETH price is a
  fixed approximation: this is a liveness floor, not a valuation.
- **Deployer** = the sender of the pair-creation tx. If that is
  infrastructure (router, factory, WETH, zero/dead), it falls back to the
  first LP-mint recipient. It is resolved when the candidate **enters** the
  set, so blacklisted deployers never take a candidate slot, and again at
  promotion if it was unknown.
- **Symbol blacklist:** exact, case-insensitive. Undecodable symbols are
  `?`.
- **Deployer blacklist from labels** (`blacklist_rugged_deployers`, default
  on). At promotion, the store is asked for RUGGED labels by the candidate's
  deployer (`Store.rugged_labels_by_deployer`). Any → the promotion is skipped,
  the candidate dropped, and a `BLACKLISTED_DEPLOYER` line names the latest
  prior label (token, label id, block). The case behind it: in gate 4 the
  BIDEN deployer redeployed BIDEN minutes after the first was labelled RUGGED,
  and the second was promoted. The static `deployer_blacklist` still applies
  at candidate entry.
- **A failed promotion** (node error during the snapshot) is retried on later
  polls and dropped after 3 failures.
- **Not persisted:** a restart begins with an empty candidate set. Watched
  and labelled tokens are never re-added.
- **Costs** at 50 candidates: ≈ 1.7 getReserves calls/s, plus one symbol and
  one tx lookup per WETH pair.
- **Promotion path:** a snapshot (about 10 calls), then join the watch set
  (listener resubscribes at once, logs captured), then the tier-1 history in
  the **background** (`listener/tier1bg.py`).
  - Tier 1 runs on one worker; promotions go ahead of start-up tokens.
  - Calls are paced at `history.bg_min_interval_s` (0.2 s) on the live
    socket, or go to `DEV_RADAR_HISTORY_RPC_URLS[0]` if set. 0.12 s plus the
    live load hit Alchemy-free 429s.
  - It keeps its own budget (`max_log_calls`, `max_seconds`) and the
    unbroken-coverage rule of `backfill_logs`.
  - A failed rebuild still queues a `Tier1Update(error=…)`, so the hold is
    always released (watched from the snapshot only).
  - Start-up uses the same path in event mode. Tier 2 waits per token until
    its tier 1 is applied.
  - Tier 2 is not run for promoted tokens.
- **Subscriptions:** discovery has its own `logs` subscription (factory,
  PairCreated). It could share the watched-token filter (the factory emits
  nothing else), but separate keeps it independent of the watch-set
  resubscribes.
- **Empty watch set:** if every token is retired, or the watchlist is empty
  with discovery on, the listener **never** subscribes or gap-fills with an
  empty address filter, which would mean "all logs on the chain". It keeps
  only the clock until a promotion.

## 13. Deferred (documented, not built)

- ~~Reorg confirmation depth for hard triggers~~: **built** in the executor
  (§14, reorg guard). Detection and alerts still act on logs as they arrive;
  only the sell waits.
- **Bloom filter for the E8 seen-set.** `SeenSet` is an exact FIFO-capped set
  (≈ 90 B per address, 2 M cap ≈ 200 MB worst case). Decide on a Bloom filter
  from the multi-day RSS trend once discovery has run for days. HEALTH now
  reports RSS current and p95 per minute, and the daily row keeps the trend.

## 14. Executor: position protection (`executor/`, `[executor]`)

On `EXIT_NOW(token)` the executor sells the position wallet's **whole balance**
of that token through the configured router. It is the only part of Dev-Radar
that signs or sends a transaction.

**Defaults are safe.**
- `[executor] enabled = false` is the kill switch. When it is off,
  `build_executor` returns `None`: nothing is constructed and nothing goes
  out. Tests pin both "no executor RPC calls" and "no executor lines".
- When enabled, it runs in **dry-run**: it builds the exact tx (calldata,
  nonce, gas, fees), logs it and stores it, but does not send it.
- `dev-radar live --execute` switches to live sending. It needs
  `DEV_RADAR_EXECUTOR_KEY`. The key is read once, removed from the
  environment, never printed, and must derive the configured position wallet
  (`[executor] wallet`, else `[canary] our_wallet`), or start-up is refused.
- The smoke test never sends (`--executor-dry-run` only).
- The executor never approves anything. The router approval from the position
  wallet is a one-time **operator step**, done outside the tool. Without it
  the executor records `allowance_short` and stops.

**Rails.** These are checked synchronously in `submit`, before any await, so two
fires racing in the same tick cannot both pass:

1. Never the quote token (`refused_quote`).
2. **Dedupe.** One fire per transition identity
   `(token, block, timestamp, from_state, reason)`. A re-delivered transition
   is dropped (`duplicate`); a new transition for the same token is not.
3. **Rate limit.** At most one sell attempt per token per `cooldown_s`
   (600 s, wall clock). It is rebuilt from the store at start-up, so a restart
   does not reset it. A failure *before* anything was sent (node error, failed
   quote) releases the cooldown so the next EXIT_NOW can retry. A failed
   *send* keeps it, because the tx may still have reached the mempool.

**Sell path.** This reuses the canary's proven path: the `CanaryProbe` helpers,
the same router function and the same path.
- `balanceOf(wallet)`, then `allowance(wallet, router) ≥ balance`, then
  `getAmountsOut(balance, [token, quote])`.
- `amountOutMin = quote × (1 − slippage_bps)`. The 15 % default favours
  getting out over price.
- The call is `swapExactTokensForTokensSupportingFeeOnTransferTokens(balance,
  amountOutMin, [token, quote], wallet, decision_ts + deadline_s)`.
- It is simulated with `eth_call` from the wallet. A simulated revert is not
  sent (`sim_reverted`).
- All reads use `latest`.

**Gas.**
- Gas limit: `eth_estimateGas × gas_multiplier`, or `fallback_gas` if the
  estimate fails.
- Tip: `eth_maxPriorityFeePerGas`, or `priority_tip_gwei` if that fails.
- Max fee: `max(base fee of the last 20 heads) × base_fee_multiplier + tip`,
  capped at `max_fee_cap_gwei`. The base fee comes from newHeads
  `baseFeePerGas`, now on `BlockHeader.base_fee`.
- Nonce: `eth_getTransactionCount(wallet, "pending")`.
- The tx is EIP-1559 type 2, chain id from `[chain]`, empty access list.

**Signing** (`executor/signer.py`) is stdlib only: secp256k1, RFC 6979
deterministic k, low-s, RLP, EIP-155 and type 2. It is checked against the
EIP-155 reference vector and by recovering the signer of every signed tx in
the tests.

**Value gate** (after the fresh quote and gas estimate, before any send).
- Q = the router quote for the whole balance; G = gas limit × (latest base fee
  + tip) + the OP-stack **L1 data fee** of this tx (`GasPriceOracle.getL1Fee`,
  a read; L2 fee only if the oracle is unavailable).
- Q < G × `value_margin` (2) → **`skipped_no_value`**: nothing is sent, the
  tokens are kept, and the row stores quote, gas breakdown and evidence. It
  holds the cooldown like a fire, so a repeat EXIT_NOW does not re-quote at once.
- It is decided per sell on the live quote, never per token class: a partial
  drain (Q = 40 % of the pre-drain quote) still sells, and `value_margin = 0`
  turns the gate off. The comparison assumes the quote token is the wrapped
  native token (WETH on Base).
- **Revival watch.** A kept token is quoted every `revival_poll_s` (30 s; the
  quote goes to `canary_readings`). If Q crosses back above the same gate, a
  loud `!!! REVIVAL CANDIDATE` line and a `revival_candidate` row; it re-arms
  once Q falls below again. **No automatic buy or sell, ever**: the operator
  decides. The watch is rebuilt from the store on restart.

**Records.** Every decision is one row in the `executions` table, which is
append-only and never pruned. The statuses are `dry_run`, `sent`,
`send_failed`, `sim_reverted`, `allowance_short`, `no_position`,
`suppressed_cooldown`, `refused_quote`, `skipped_no_value`, `dismissed_reorg`,
`error`, then `mined` / `reverted` / `expired` after a send and
`revival_candidate` from the revival watch. Each row holds the exact
tx (hex fields), tx hash, quote, minimum out, and the triggering transition
with its **evidence snapshot**.

**Nominal dry-run.** This exists for gates with no position and is never live.
If the wallet holds none of the token, or no wallet is configured, the smoke
test can still build the tx for the canary's last probe amount. The record
says `nominal`. Simulation and gas estimation are skipped, because selling
tokens we do not hold reverts for that reason alone.

**Synthetic injection (smoke only).**
`--inject-exit-now "SYM@secs[!dup],…"` hands synthetic EXIT_NOW transitions
(`reason = synthetic:injected#n`) to the executor only. They are never scored
and never written as transitions. `!dup` delivers the same transition twice,
to exercise the dedupe live.

**Reorg guard** (before anything is built). The trigger evidence of the
transition must be `reorg_confirm_blocks` (5, ≈ 1 s on Base) deep, and still
canonical:
- **Depth.** The head is read from the node first, because the consumer clock
  lags. Fresh evidence waits for it, and the wait is recorded (`reorg`:
  `evidence_block`, `confirmed_at_head`, `waited_blocks`, `waited_s`).
- **Canonical.** `eth_getTransactionReceipt(trigger tx)` must be non-null.
  Three tries a block apart, so a lagging node is not mistaken for a reorg.
- **Log present.** For log-derived evidence (E2/E2b/E2c/E4/E6, and anything
  else with a tx), the receipt must hold a log of the token or its pair. The
  pair is resolved at submit time, because the token may retire right after.
- **E8** (a plain native transfer, no logs) needs the receipt only.
- **E9** (canary, a state read) is exempt.
- **Re-included elsewhere.** If the tx was mined again in another block, that
  block must be deep enough too.

A vanished trigger means `dismissed_reorg`: nothing is sent, the row keeps
the original transition and evidence snapshot, and the cooldown is released.
If depth cannot be confirmed within `reorg_max_wait_s` (30 s), the outcome is
`error`: nothing is sent and the cooldown is released.

**Sent-sell lifecycle** (live only).
- The receipt is polled every `receipt_poll_s` (0.5 s) until it is mined, or
  until chain time passes the tx deadline + `receipt_grace_s` (wall clock:
  `deadline_s` + grace).
- **`mined`** records the mined block, gas used × effective price (gas paid),
  amount out (quote-token Transfers to the wallet), the quote at decision (the
  canary's router quote for our exact amount) and the **realized slippage**
  in bps.
- **`reverted`** or **`expired`** raises a loud `!!!` line. With `rebroadcast`
  (default on), there is exactly **one** more attempt, with a fresh balance,
  quote and min-out, simulation, gas and deadline:
  - an expired tx may still be pending, so it is **replaced** at the same
    nonce with both fees bumped ≥ 12.5 %, and the two can never both land;
  - a reverted tx used its nonce up, so the retry takes the next one.
- A second failure prints "GIVING UP, POSITION STILL OPEN; act manually".
- Rows are append-only: `sent` → `mined` | `reverted` | `expired` →
  (`sent` attempt 2 → …).

**`rpc_url`.** `[executor] rpc_url` sends every executor call (reads, guard,
send, receipts) to that http(s) endpoint instead of the live websocket.
Default `""` means the live RPC. It exists for a future protect endpoint.

**Front-running on Base: evaluate before holding real size.** Base has no
public mempool. Transactions go to the sequencer, and the sequencer orders
them. So the exposure of our sell to front-running or sandwiching is
**sequencer-side**: it depends on the sequencer's ordering policy and on
anyone it shares pending transactions with, not on public mempool watchers.
The 15 % `slippage_bps` is the worst case we accept per sell. Before holding
real size:
- measure realized slippage from `mined` rows;
- decide whether a private or protect endpoint (via `rpc_url`) changes
  anything on Base;
- tighten `slippage_bps` from that data.

**Doctrine: what the executor can and cannot protect.** Every RUGGED label so
far (1KTO100M, BIDEN, SNDKB, LIQUIDBGT) is `LP_PULL` with a measured lead of
0 s: EXIT_NOW lands in the block of the liquidity removal, and the sell would
arrive about a second after the liquidity is gone.
- **LP-pull protection is by entry selection, not by exit.** Hold only tokens
  whose LP is locked (with E1 watching the unlock timers) or burned. A sell
  cannot get ahead of a single-tx LP pull.
- **The executor protects against sell-rugs** (`INSIDER_SELL`, `MIXED`), where
  insiders dump into a live pool over several transactions and the E2 family
  gives seconds to minutes of lead.
- **LP-pull EXIT_NOWs are short and blacklist signals first.** They mark the
  deployer (the label blacklist above) and the pattern. The value gate makes
  sure they do not also burn gas selling dust.

**Not covered** (live mode):
- MEV protection: sells go to the sequencer through the configured RPC; a
  protect endpoint is only a knob (`rpc_url`), not evaluated;
- partial sells or re-entry after a failed sell beyond the next EXIT_NOW;
- reorg of our own mined sell (the receipt is taken once; it is not
  re-verified after more blocks).

