# lee

Lee's Korean-listing perp short: a stdlib Python service that shorts the Binance USDT-M perpetual after a coin gets a KRW market on Upbit or Bithumb, plus the research archive behind the strategy.

| Path | What it holds |
|---|---|
| `listings/` | The trade loop (`python3 -m listings`). Stdlib Python 3.9+, no install step |
| `worker/` | Cloudflare Worker that receives listing-alert webhooks and relays them. Parameterized, no deploy scripts |
| `docs/RUNBOOK.md` | Operating the alert pipeline |
| `research/` | The listing-pump study: dataset, analysis, scripts and the final report. See `research/README.md` |
| `scripts/verify.sh` | The single gate: `listings/` tests plus the `research/` dataset checks |

Research only. Nothing here is investment advice.

## Strategy

A long-running `watch` process takes listing alerts, waits for the first KRW trade, sends the short at the entry minute, puts an exchange-side stop right behind it, and manages the position to its exit. Paper trading is the default. The Binance futures executor is off unless configured.

| Rule | Value |
|---|---|
| Trigger | A `listing_live` event on Upbit or Bithumb with a KRW market, and a Binance `<COIN>USDT` perpetual with status `TRADING` |
| Entry | Market short at the open of the perp 1m candle two minutes after the anchor minute (the first KRW trade, adjusted by exchange) |
| Leverage | 1x, isolated margin, one-way mode |
| Stop | Live uses a Binance `STOP_MARKET` order with `MARK_PRICE`. Paper checks closed 1m mark-price candles |
| Time exit | Close of the 1m candle that opens 24 h after entry |
| Net | `gross - 0.6 + funding` (0.6% round-trip cost convention) |
| Waiting timeout | No first KRW trade within 6 h of the alert skips the event |
| Risk limits | Per-trade and total notional caps, max open positions, pause rules and go-live gates. All are configuration, see below. None is hard-coded here |

The study behind these rules is in `research/` (see `research/docs/FINAL_REPORT.md`).

## Architecture

```
alert service ──> Cloudflare Worker (worker/) ──> stored in D1, forwarded to a notifier
                          │
                          └── GET /read ──> python3 -m listings backfill ─┐
                                                                          ▼
 alert source ──> POST /ingest  or  drop dir  ──────────────>  listings watch (one loop thread)
                                                                          │
                              Upbit / Bithumb 1m candles, Binance public data
                                                                          │
                                         PaperExecutor, WhalePaperExecutor or BinanceFuturesExecutor
                                                                          │
                                                          SQLite ledger (state dir)
```

- **One loop, one ledger.** A single thread owns the SQLite ledger and the exchange connections. `watch`, `tick` and `flatten-all` take an exclusive lock on `<state dir>/loop.lock`.
- **Event intake.** `POST http://127.0.0.1:<port>/ingest` (loopback only, optional shared secret header), a drop directory scanned every second, or `ingest` / `backfill` commands. The event id is the key, so repeats change nothing.
- **State machine.** `pending -> waiting_first_krw_trade -> open -> closed | stopped`, or `skipped(reason)`. Skip reasons include `no_krw_pair`, `no_perp`, `not_trading`, `first_krw_trade_timeout`, `kill_switch`, `paused_loss_streak`, `paused_drawdown`, `max_open`, `entry_window_missed`, `order_too_small`, `per_trade_cap`, `total_cap` and `existing_position`.
- **Crash safety.** A `decision` stamp is committed before an order is sent. After a crash, the order is looked up by client id and adopted. It is never fired blind a second time.
- **Notice screening.** Token swaps and rebrands produce `token_swap`. An `_OLD` ticker and a subsequent listing of its base symbol within the receipt-time lookback produce `relisting`. BTC-only and USDT-only listings produce `no_krw_pair`. Bithumb still accepts an omitted pair list unless the notice rules out KRW. Investment caution, delisting, and futures-only notices produce `non_listing_event`.
- **Symbol ownership.** A pending, waiting, or open trade reserves its base symbol across Upbit and Bithumb. Later triggers get `duplicate_symbol`. A terminal trade releases the symbol.
- **Paper stops.** Paper checks each closed minute’s Binance mark-price high against the stop. If mark data is unavailable for a minute, paper uses that minute’s trade high. The simulated fill uses the higher of the stop price and the trade candle close. Live stops can trigger within the minute.
- **Paper report.** `python3 -m listings report` shows funding and two nonnegative percentages relative to entry. MFE measures the largest drop to a trade low. MAE measures the largest rise to a trade high. Both include the exit candle, so they can include movement after an intraminute trigger. SQLite adds missing columns on open and preserves existing trades. Missing values appear as dashes.
- **Latency.** Every event records stage timestamps. `python3 -m listings latency` reports them and `python3 -m listings bench` measures the decision path against a loopback mock.

## Setup

```bash
python3 -m listings watch                    # paper trading, the default
python3 -m listings ingest < alert.json      # or --file alert.json
python3 -m listings backfill --since 2026-11-01
python3 -m listings tick                     # one pass of the watch loop
python3 -m listings report                   # ledger, summary, gates, pause state
python3 -m listings flatten-all              # close every open position (stop watch first)
python3 -m listings latency
python3 -m listings bench
```

Exit codes: `0` ok, `1` bad input or refused config, `2` upstream unavailable.

Keep `watch` alive with any process supervisor (a systemd user unit with `Restart=always` works). Put secrets in an environment file outside the repository. A restart is safe at any time.

## Environment variables

| Var | Default | Used for |
|---|---|---|
| `LISTINGS_STATE_DIR` | `./state` (git-ignored) | SQLite ledger, `KILL` file, `loop.lock` |
| `LISTINGS_INGEST_PORT` | `8787` | Loopback ingest port. `--port 0` turns HTTP ingest off |
| `LISTINGS_INGEST_SECRET` | unset | If set, `/ingest` requires it in `X-Listings-Secret` |
| `LISTINGS_DROP_DIR` | unset (off) | Directory scanned every second for `*.json` events |
| `LISTINGS_WORKER_URL` | none | Worker base URL for `backfill` |
| `LISTINGS_WORKER_TOKEN_FILE` | none | Path to the Worker read token. Sent as a Bearer header, never printed or stored |
| `LISTINGS_RELISTING_LOOKBACK_MIN` | Strategy holding window | Minutes to look back for the matching `_OLD` ticker |
| `LISTINGS_KILL` | unset | `1` stops new entries. Open positions keep being managed |
| `LISTINGS_USER_AGENT` | `listings-bot` | User-Agent on every request |
| `LISTINGS_WHALE_LIVE_COMMAND` | unset | Separate local Whale MCP launcher for the Binance executor |
| `BINANCE_FUTURES_BASE_URL` | Binance futures testnet | Live executor base URL |
| `LISTINGS_LIVE` | unset | Required alongside the separate live command for the Binance executor |
| `LISTINGS_MAX_ENTRY_LAG_MIN` | `10` | Live only: skip entries this many minutes after the entry minute |
| `LISTINGS_HARD_MAX_USD_PER_TRADE` | placeholder | Ceiling for the per-trade notional, and the paper trade size |
| `LISTINGS_HARD_MAX_USD_TOTAL` | placeholder | Ceiling for the open notional across the whole futures account |
| `LISTINGS_MAX_USD_PER_TRADE` | the hard ceiling | Live per-trade notional. Can be lowered, never above the ceiling |
| `LISTINGS_MAX_USD_TOTAL` | the hard ceiling | Live total open notional. Can be lowered, never above the ceiling |
| `LISTINGS_MAX_OPEN` | placeholder | Maximum positions open at an entry minute |
| `LISTINGS_PAUSE_LOSS_STREAK` | placeholder | Consecutive losing trades that pause new entries |
| `LISTINGS_PAUSE_DRAWDOWN_PTS` | placeholder | Cumulative net points lost that pause new entries |
| `LISTINGS_GATE_MIN_N` | unset | Go-live gate: minimum finished trades |
| `LISTINGS_GATE_MEDIAN_NET_PCT` | unset | Go-live gate: minimum median net return, in percent |
| `LISTINGS_GATE_WIN_RATE_PCT` | unset | Go-live gate: minimum share of winning trades, in percent |
| `LISTINGS_GATE_MAX_BEST_SHARE_PCT` | unset | Go-live gate: maximum share of total net points from the best trade, in percent |

The defaults for caps, max-open and pause rules are neutral placeholders, not production values. Choose your own. A go-live gate that is unset never passes. `median_ex_best` (median after dropping the best trade is positive) is always checked.

## Optional whale paper execution

Set `LISTINGS_WHALE_COMMAND` to the local whale MCP server command, such as `node /path/to/whale/dist/src/mcp-server.js`. Use absolute file paths because the child runs in a temporary directory. Leave the variable unset for the built-in simulator.

Keep the same setting for `watch`, `tick` and `flatten-all` while paper trades are open. Both executors use the paper ledger. Whale provides public market data and simulates orders. Lee assumes one-way mode locally because whale's `position_mode` requires a signed read. Lee stores confirmed fills, checks stops against candles and computes PnL.

## Paper readiness and stop rehearsal

Keep a separate Lee paper ledger for each candidate. Record the expected entry IDs from the candidate's signal log before checking results. The ledger has no candidate column, so the caller supplies the candidate label and the full list of expected entries.

1. During the paper week, create a `KILL` file in the candidate's state directory. This blocks new entries. It leaves existing positions under management.
2. Confirm that Lee skipped an eligible event with reason `kill_switch` and no fill. Save its ID separately as `blocked_id`.
3. Remove the rehearsal file in the paper directory. Confirm that a fresh event opens and finishes in paper mode. Include its `recovered_id` in `expected_ids`.
4. Call `store.readiness_report(candidate, start, expected_ids, blocked_id, recovered_id, as_of=as_of, limits=core.Limits.from_env(env))`. Pass UTC dates for the first day and the exclusive reporting cutoff. Keep the returned report with the private paper ledger.

Lee checks for completed paper entries on each day of the week. Review missing days, unresolved or invalid entries in `gaps`, repeated IDs, and duplicate symbol and entry-time pairs. Unset performance gates fail. A true `can_request_approval` means you can ask Jhonny for a separate review. The report sends no request and places no orders.

## Approval for a live test

A qualifying paper run lets Jhonny review a test. It never authorizes a write. Paper and the local MockFapi simulator need no approval. The Binance executor requires approval even on testnet.

Lee calls Whale’s `binance_perp` tool through a separate local stdio launcher. Lee passes a temporary home directory, the search path and the approved venue URL as `BINANCE_FUTURES_API_URL`. Use absolute paths. The launcher must preserve the approved URL and isolate exchange authentication inside Whale. Lee never supplies exchange credentials or enables broadcast. Whale owns exchange timestamps. Lee schedules entries using the host clock.

Lee compares `LISTINGS_RUN_ID` and `LISTINGS_TEST_ID` with the reviewed identifiers in `LISTINGS_APPROVAL`. This JSON object has exactly these fields.

| Field | Required value |
|---|---|
| `strategy` | `lee` |
| `run_id`, `test_id` | Reviewed run and unique test identifiers |
| `base_url` | Executor base URL without a trailing slash |
| `expires_at` | Expiry in Unix seconds as an integer |
| `actions` | Distinct triples of `POST`, `/binance_perp/<action>` and Python `json.dumps(params, sort_keys=True)` excluding action and mode |

Lee verifies `LISTINGS_APPROVAL_SIGNATURE` as the lowercase hex HMAC-SHA256 of the exact UTF-8 JSON using `LISTINGS_APPROVAL_SECRET`. Only Jhonny’s signing process and the trusted verifier should have that secret. Anyone with it can issue approvals.

All Lee processes must share the same persistent SQLite file at the absolute path in `LISTINGS_APPROVAL_DB`. Replacing it loses replay protection. Lee claims the test before its first matching write. Only that executor can send the remaining approved actions, each once before expiry. A failed send still consumes the action. A restart requires a fresh test and approval.

Scope includes setup, entry, protection, cancellation and exit. If a fill changes the stop parameters, Lee refuses an unmatched stop. Expiry can also block exits. Keep live trading off until recovery is covered.

## Safety model

1. **Paper is the default.** `watch`, `tick` and `flatten-all` use the configured paper executor unless you pass `--executor binance`.
2. **Live trading requires Jhonny’s approval for each test.** Testnet is the default. The Binance executor requires `LISTINGS_LIVE=true` and its own launcher. Caps can only go down from the hard ceilings.
3. **Caps.** Every entry is sized at or below the per-trade cap from the mark price, floored to the lot step. The prepare step sums `|notional|` over all account positions plus the new order and refuses anything over the total cap. A symbol that already has a position and an account in hedge mode are refused.
4. **Order recovery.** Client IDs derive from the event ID. An uncertain entry stays unresolved until Whale confirms it. Lee cancels any outstanding remainder and protects the actual exposure.
5. **Exchange-side stop.** Placed after a confirmed fill. On exchange failure Lee attempts a reduce-only close. Both writes require approval in live mode.
6. **Kill switch.** `LISTINGS_KILL=1` or a `KILL` file in the state dir skips new entries.
7. **No secrets in output or in the repo.** Errors carry the path, HTTP status and Binance code, never the query string, key or secret.


## Testing

```bash
./scripts/verify.sh
```

CI runs the same script through the shared `verify / verify` gate. The script runs two checks:

1. `python3 -m unittest discover -s listings/tests -t .`: the offline `listings/` test suite. It needs no network and no keys. Binance is an in-process fake transport or a mock on 127.0.0.1, and public data comes from in-process fakes.
2. `research/scripts/15_check_dataset.py`: the dataset checks for the study archive. It must print `all dataset checks passed`.

## Documentation

- [`docs/RUNBOOK.md`](docs/RUNBOOK.md): operating the alert pipeline and the Worker.
- [`research/`](research/README.md): the listing-pump study and its dataset.
- `worker/wrangler.toml.example`: Worker configuration template. Fill in your own values and keep the result out of git.

## Known gaps

- The live executor has only run against mocks. Run it on testnet first.
- The Korean first-trade probe is polling, not a WebSocket, so it lags the trade by up to about 1 s. The entry minute is 60 to 120 s later, so the lag does not move the entry.
- The HTTP ingest queue is in memory. A 202 means queued. A crash before the loop drains it loses the record, so the alert source should retry, or use the drop directory.
- Live funding uses the public funding rate, not the account's actual funding income.
- Pause and max-open count every executor, so a paper loss streak also pauses live entries.

### Historical paper replay

Run `python3 -m listings.paper_report` from the repository root. The report reads the completed KRW listing short outcomes used by the ledger replay tests, including stops, funding and the study cost model. It skips incomplete outcomes. No exchange connection is needed.

In fixture order the eight completed events yielded an 87.50% win rate, 20.57% maximum drawdown and +88.15% compounded PnL. Drawdown compares each closing equity value with the highest value so far, including the initial baseline. This is a small event study. Concurrent exchange listings are treated sequentially, so the result does not represent a time-aligned portfolio or intratrade drawdown.

The fixture contains nine rows, one unfinished. Six distinct symbols account for eight completed outcomes. Weighting each symbol equally gives a mean of +8.06% after the study's 0.60% cost. The empirical symbol bootstrap spans −4.76% to +17.74% and assumes independent symbols. Shared market conditions could violate that assumption.

Increasing every round-trip cost by one percentage point reduces each arithmetic mean by one point, holding fills, stops and funding fixed. The equal-symbol mean reaches zero at 8.66% **total** cost. Removing one symbol at a time, including all its listings, gives break-even costs of 5.51% to 14.00% for the remaining event-weighted mean. These are retrospective sensitivities. They do not estimate attainable fills or account for variable slippage.

The fixture has no observation, entry or exit timestamps. Its row order cannot establish chronology or an out-of-sample result. A prospective audit needs independently recorded observations after a frozen cutoff and before entry. Use `listings.event_audit.prospective_cohort` to check that ordering and count unfinished entries separately at review time. The repository supplies no such independent cohort.
