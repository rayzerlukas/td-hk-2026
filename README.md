# Alert engine

An alert engine for the Twelve Data hackathon (backend track). Traders describe
market events as JSON rules; the engine watches the market and notifies each of
them exactly once per firing, also across a `kill -9`.

- **Deployed:** https://td-hk-2026.fly.dev (UI at `/`, API description at `/openapi.json`)
- **Architecture:** [docs/DESIGN.md](docs/DESIGN.md)

## Levels

Verified on the deployed build. Levels 1, 2, 3 and 6 with the organisers' public
evals; the public evals have no section for levels 4, 5, 7 and 9, so those were
checked with our own scripts, described in the table.

| Level | State | Evidence |
| --- | --- | --- |
| 1 Daily data | passes | `validation` 8/8, `crud` 5/5, `daily` 13/13 |
| 2 Stream | passes | `stream` 9/9 on the live WebSocket |
| 3 Restart | passes | `restart` 3/3 after `kill -9` of the engine process |
| 4 Indicators on the stream | passes own check | alerts through `/eval/ticks` equal a reference computed with the textbook formulas (sma, ema, rsi, roc, bbands, macd; 1min and 5min candles); live BTC/USD rsi, ema, macd signal and bbands equal the API's values to the last printed digit |
| 5 Stream at scale | passes own check | 5,000 rules of 200 users on 100 symbols; 76 requests of 100 ticks each answered in a median of 102 ms including the network round trip (8 ms locally); 10,000 alerts, exactly two per rule, none repeated |
| 6 Fundamentals | passes | `fundamentals` 3/3 |
| 7 Thousands of instruments under load | passes own check | 300 users ran backtests of daily indicator rules over 20 of 100 instruments each: 152 credits in total, at most 153 of the 590 per minute, no `429`. Waiting out a `429` is covered by tests on a fake clock; it was not provoked live |
| 8 News and earnings | implemented; firing verified by tests only | earnings fields work through `field` (level 6). A news rule (`{"news": {}}` as the whole condition) fires once per fresh press release of its symbol, polled from `/press_releases` once a minute. Tests on fakes cover parsing and validation, one alert per item and rule, repeats, restart and `kill -9`, deletion and the poller. On the deployed build a news rule was created, survived `kill -9`, was polled against the live API and did not alert on older items; no fresh press release appeared before the freeze to see one fire |
| 9 UI | done | the page at `/` builds a rule from `/meta`, lists and deletes rules, runs a backtest and shows alerts as they fire; checked in a browser against the deployed build |

## Run it

```
cp .env.example .env    # set TWELVEDATA_API_KEY
make run                # builds ./bin/engine and serves on :8080
make check              # gofmt, golangci-lint, go test -race
make evals URL=http://localhost:8080            # the organisers' public evals
make restart-check URL=http://localhost:8080    # then kill -9 the engine, start it,
make restart-check URL=http://localhost:8080 AFTER=1
```

Configuration is read from the environment: `TWELVEDATA_API_KEY`, `PORT` (8080),
`DATA_DIR` (`./data`, holds the two SQLite files), `CREDITS_PER_MINUTE` (590),
`STREAM_ENABLED` (`true`), `LOG_LEVEL`.

The deployment is one Fly.io machine with a volume; `main` is deployed by GitHub
Actions after gofmt, golangci-lint and `go test -race` pass. Two manually started
workflows operate it: `kill-engine` sends `kill -9` to the engine process (the
restart check), `engine-logs` prints its recent logs.

## How rules are found for a tick

The engine keeps a map from symbol to that symbol's state, and each symbol holds
the list of rules bound to it. A tick costs one map lookup; then only the rules
of that symbol are evaluated, each as a walk over a small compiled tree. The
total number of rules or symbols does not enter the cost of a tick. Evaluating
a rule that does not fire does not allocate; with 1,000 rules on one symbol a
tick takes about 21 µs (30 µs when the rules read indicators), and closing a
candle with 50 indicators on it takes about 2 µs.

All stream state belongs to one goroutine that reads ticks, rule creations and
rule deletions from one bounded queue. Ticks from the WebSocket and ticks from
`POST /eval/ticks` are the same message on that queue; nothing after it knows
where a tick came from.

## How duplicate alerts are prevented

- A rule on a symbol has one bit: "the condition is currently true". It fires
  when the condition turns true while the bit is clear, and re-arms when the
  condition turns false.
- The alert, the bit and the fire counter are written in **one SQLite
  transaction**, together with everything else the same batch of ticks changed.
  Replies are sent only after the commit. There is no moment at which an alert
  exists without its bit or a bit without its alert, so a `kill -9` at any point
  leaves either both or neither.
- `alert_id` is derived from (rule, symbol, fire counter) and inserted with
  "insert or ignore": even a replayed firing cannot create a second row.
- After a restart the bits are loaded before the first tick is processed. A rule
  whose inputs are still loading (an indicator waiting for its warm-up) is not
  evaluated at all, so "not ready" can never be read as "false" and re-arm a
  rule that has already fired.
- If a commit ever fails the process exits and reloads from the database: memory
  is never ahead of disk.

## How credits are spent

Every REST call goes through one client with one limiter and one cache.

- **Budget:** a fixed number of credits per UTC clock minute (590 of the key's
  610), granted by priority (a user's backtest, indicator warm-up, background
  work) with a guaranteed share per class. The limiter corrects itself from the
  `Api-Credits-*` headers of every response.
- **429:** all requests pause until one second into the next minute. Nothing is
  retried immediately, and requests that already held a credit for the exhausted
  minute are not sent into it.
- **Cache:** daily candles and daily indicator series until the next UTC
  midnight, fundamentals for 24 hours, "this symbol has no such data" likewise;
  stored in its own SQLite file, so a restart spends nothing on valid data.
- **One credit, many symbols:** requests for candles or for one indicator that
  differ only in the symbol are sent as one call, which Twelve Data charges one
  credit: at most 100 symbols and about 40,000 rows per call, after waiting
  15 ms for other requests like it. 120 daily series cost 2 credits instead of
  120; a warm-up of 8 symbols with 5,000 one-minute candles each costs 1.
  Fundamentals take one symbol per call and are not batched. `/status` shows
  how many requests were sent and how many symbols shared one.
- **What costs what:** a backtest needs one call per indicator, shared by up
  to 100 symbols (the candles come along with the indicator), one call for the
  candles of a price-only rule, and one call per fundamentals endpoint and
  symbol. The public daily and fundamentals evals (16 rules) cost 15 credits on
  a cold cache and 0 afterwards.
- The WebSocket is one connection; a change of the symbol set is sent as one
  subscribe and one unsubscribe message, and it uses no API credits.

## Rule semantics worth knowing

Where the task left a choice, the engine does this, and says so in its errors:

- **Stream or daily, not both.** A rule with an intraday indicator is a stream
  rule; a rule with a `1day` indicator or a `field` is a daily rule, evaluated by
  `backtest`. Mixing them is a `400` that names both parts.
- **A rule never sees a tick from before it existed.** Its first evaluation for
  a symbol has no previous tick, so a crossing cannot fire there.
- **A value that does not exist makes its comparison false:** a `field` path
  that is missing or not a number, an indicator that has too few candles yet.
- **Live ticks carry two times.** Twelve Data stamps a WebSocket event with the
  minute the price belongs to; the moment of the price is its arrival. The
  arrival is `triggered_at`; the minute decides the candle. An event with an
  older minute is a correction to a closed candle, never a new price.
- **Multi-line indicators** take `output` (`macd_signal`, `lower_band`, ...);
  without it the line named like the indicator is used if there is one
  (`macd`), otherwise the first (`upper_band`). An unknown `output` is a `400`.
- **Funds have no company reports.** For an instrument the API types as ETF,
  `earnings`, `income_statement`, `balance_sheet` and `cash_flow` do not exist,
  as the task defines, although the live API returns rows for them.
- **Closed candles only.** A daily candle dated today (UTC) or later is not
  counted; the window follows the calendar while the engine runs.
- **A new stream indicator waits for its history.** On a live symbol a rule is
  not evaluated until the candles from `/time_series` have arrived, which for
  1min candles is up to 70 seconds after the rule is created (the API serves a
  closed candle that late). Not evaluated means it neither fires nor re-arms.
- **Live candles are built from the WebSocket's prices.** On BTC/USD the closes
  equal the API's candles exactly. On EUR/USD the WebSocket's last price of a
  minute differed from the API's close by 0.00001 to 0.00003 while we watched,
  which moves a 1min RSI by about 1%; the engine's arithmetic on the same
  candles is exact.
- **News rules.** A rule whose whole condition is `{"news": {}}` fires once for
  every press release of its symbol that is published after the rule was
  created; older items are the baseline. The alert's `triggered_at` is the
  item's time and its `values` are empty. `alert_id` is derived from (rule,
  symbol, item id), so the same item never alerts twice, also after a restart.
  A news condition inside `all` or `any` and a backtest of a news rule are a
  `400` that says so; next to a group or a comparison, `news` is an unknown key
  like any other and is ignored. Items arrive within about a minute (one credit per
  symbol and minute, at most 60 symbols a round).
- **`POST /eval/ticks`** accepts only `EVAL:` symbols and is all or nothing.

## For agents

`GET /openapi.json` describes every endpoint and the rule schema; `GET /meta`
lists the operands, operators, intervals and indicators the engine accepts, from
the same registries the validator uses. Every error is
`{"error": "<json path>: <what is wrong>; <what is allowed>"}`.

## Code

`app/<domain>/{controller,service,repository,worker}` for rules, alerts, the
stream engine, daily backtests and the web surface; `pkg/` for the Twelve Data
client, indicators, candles and storage. `main.go` only calls the cobra root
command. A new operand, operator or stream indicator is one file that registers
itself.
