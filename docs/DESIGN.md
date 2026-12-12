# Alert engine: architecture

The engine lets traders describe market events as JSON rules and notifies each of
them exactly once per firing. It is one Go binary and two SQLite files. Its two
design goals, in this order, are **precision** (the alerts match a reference
implementation exactly, also across a `kill -9`) and **performance** (a tick is
checked against its rules in microseconds and an alert is durable within
milliseconds).

## Data flow

```mermaid
flowchart LR
    WS[Twelve Data WebSocket] -->|price events| FEED[stream worker: feed]
    EVAL[POST /eval/ticks] -->|tick batch, waits for commit| Q
    FEED -->|tick batch| Q[(bounded queue)]
    RULES[rules API] -->|create / delete rule, waits for commit| Q
    WARM[stream worker: warm-up] -->|closed candles| Q

    Q --> ENGINE

    subgraph ENGINE[engine loop: one goroutine owns all stream state]
        direction TB
        IDX[symbol to rules index] --> SNAP[previous and current snapshot]
        SNAP --> CANDLES[candle builders and incremental indicators]
        CANDLES --> EVALUATE[evaluate compiled rules, detect fire and clear]
    end

    ENGINE -->|one transaction: rules, alerts, fire state, EVAL symbol state| DB[(engine.db)]
    DB --> ALERTS[GET alerts]

    REST[Twelve Data REST] --> CLIENT[REST client: credit limiter]
    CLIENT --- CACHE[(cache.db)]
    CLIENT --> WARM
    CLIENT --> DAILY[daily service: backtest]
```

Live ticks and eval ticks enter the same queue as the same message type. After
that point nothing in the engine knows where a tick came from.

## Rule language

A rule is `{name, symbols, condition}`; `name` is optional. The condition is
parsed once, at creation, into a tree of three node types: `all`, `any` and a
comparison `left op right`. The original JSON is what gets stored; the tree is
rebuilt from it at startup.

One rule is not a comparison: the news rule, whose whole condition is
`{"news": {}}`. It fires on news items, not on prices, so it cannot be nested in
`all` or `any` (a `400` that says so); next to a group or a comparison `news` is
an unknown key like any other and is ignored, so that no rule that was valid
before news rules existed is rejected. A news rule is never evaluated on ticks
and it cannot be backtested. It is the third kind of rule,
next to stream and daily. See "News" below.

The language lives in `app/rule/condition` and is built around two registries:

- **Operands** (`value`, `price`, `indicator`, `field`). Each operand type is one
  file that registers a name, a parser for its JSON, and a reference to the market
  value it needs. At evaluation time an operand reads its value from a snapshot
  through that reference.
- **Operators** (`gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`). Each
  is a function over the operand values of the previous and the current snapshot.
  `gt` looks only at the current one; `crosses_above` is true when
  `left <= right` held on the previous snapshot and `left > right` holds now.

Adding an operand or operator means adding one file with one registration. The
validator, the evaluator, the OpenAPI enums and the UI's pickers all read the
registries, so nothing else changes.

**A value that does not exist makes its comparison false.** That covers a `field`
path that is absent or not a number for a symbol, an indicator on a series that
is still too short, and the previous snapshot of a rule's first evaluation. A rule
never sees a tick from before it existed: on its first evaluation for a symbol it
has no previous snapshot, so a crossing cannot fire there, whatever other rules
were already watching that symbol.

**A value that is not ready is different from one that does not exist.** While an
input of a rule is still being loaded (an indicator series waiting for its
warm-up, a daily series whose fetch failed), the rule is not evaluated for that
symbol at all: it neither fires nor clears. Reading "not ready" as "false" would
re-arm a rule that had already fired and make it fire again after a restart.

**Rule kinds** are derived from the operands, not declared:

| Operands in the rule | Kind | `price` means | Evaluated |
| --- | --- | --- | --- |
| an indicator with an intraday interval | stream | latest tick | on every tick |
| a `1day` indicator or a `field` | daily | close of the latest daily candle | in backtest, over closed daily candles |
| only `price` and `value` | stream | latest tick | on every tick; backtest runs it on daily closes |

A rule that mixes an intraday interval with `1day` or `field` is rejected with a
`400` naming both parts. Stream intervals are `1min`, `5min`, `15min`, `30min`
and `1h`, aligned to the UTC epoch; daily rules use `1day`. Anything else is a
`400` listing what is supported.

**Indicators.** `{"indicator": {"name", "interval", ...parameters}}`.

- In daily rules every Twelve Data indicator is accepted. The name is checked
  against the list of indicators in Twelve Data's OpenAPI description, embedded in
  the binary, so an unknown name is a precise `400` and costs no credits.
  Parameters are passed through to the API as given; the API owns their meaning
  and defaults.
- In stream rules the six locally computed indicators are accepted, with the
  parameters each one understands.
- An indicator with several lines (`macd`, `bbands`) takes an optional `output`,
  the line's key in the API response (for example `macd_signal`, `lower_band`).
  Without it the rule uses the indicator's first line (`macd`, `upper_band`), as
  the task defines. An unknown `output` is a `400` listing the lines.

**Validation errors** are `{"error": "<json path>: <what is wrong>; <what is
allowed>"}`, for example
`condition.all[1].left.indicator.interval: unsupported interval "13min"; supported: 1min, 5min, ...`.
Validation rejects only what cannot be evaluated; it does not second-guess a rule
the API would accept. Unknown extra keys in a rule or in a condition node are
ignored.

## Tick engine

`app/stream` holds the engine: a single goroutine that owns every piece of stream
state and reads messages from one bounded queue. There are no locks on the tick
path. HTTP handlers and workers never touch engine state; they send a message and,
where they need the result, wait for the reply.

For each symbol the engine keeps:

- the **previous and current snapshot**: the tick price, the tick time and the
  latest value of every indicator some rule on this symbol uses;
- **candle series** per interval: the candle being built, a bounded ring of recent
  closes, and the incremental indicators fed by that series;
- the **rule bindings**: the compiled rules for this symbol, each with a fire bit
  ("condition is currently true"), a fire counter and a flag saying whether it has
  been evaluated before.

A live symbol has state while at least one stream rule names it, and a candle
series for each interval its rules use. An `EVAL:` symbol has state from its first
tick, with series for every stream interval whether or not a rule uses them yet,
because nothing but the ticks themselves can rebuild its history later.

A tick has two times. The **moment of the price** is what an alert's
`triggered_at` is and what the order of a symbol's ticks is checked on. The
**candle minute** decides which candle the price goes into. For an eval tick the
two are the same timestamp. The WebSocket stamps a price event with the minute it
belongs to, so for a live tick the moment of the price is the arrival of the
event and the candle minute is the event's timestamp. A live event for a minute
older than the latest one its symbol has seen is not a price but a **correction**:
the price and its previous value stay, and the event becomes the close of the
closed candles it falls into, unless a price of a later minute already closed
them. The indicators on a corrected candle are rebuilt, and the rules that read
them are evaluated as on a tick on which the indicators moved and the price did
not.

Processing one tick:

1. The current snapshot becomes the previous one.
2. The tick goes into each candle series. A candle closes when the first tick of
   the next interval arrives; the close is appended to the ring and pushed through
   that series' indicators, and their new values go into the current snapshot.
   There are no timers and the wall clock is never read, for live and `EVAL:`
   symbols alike, so the same ticks always produce the same candles, indicator
   values and alerts.
3. Each rule bound to the symbol whose inputs are ready is evaluated against the
   two snapshots. Only the rules of this symbol are touched: the index is a map
   from symbol to bindings.
4. If a rule's condition is true and its fire bit is clear, it **fires**: the bit
   is set, the counter increments and an alert is recorded with `triggered_at`
   equal to the moment of the tick's price. If the condition is false and the bit
   is set, the bit is cleared, which re-arms the rule. Nothing else is written.

**Indicators on the stream** (`pkg/indicator`) are `sma`, `ema`, `rsi`, `macd`,
`bbands` and `roc`, each computed incrementally in O(1) per closed candle from
closes, with the same defaults and seeding conventions as the Twelve Data API so
values agree within the required 0.5%. A registry maps the indicator name to its
constructor; a new stream indicator is one file.

**Warm-up.** When a rule first needs an indicator on a live symbol, that series is
marked not ready and the warm-up worker fetches the symbol's recent closed candles
from `/time_series` (in UTC, ten times the longest warm-up in use, 500 at minimum
and 5000, one call's worth, at most), dropping the candle that is still open. It
asks only once the API is sure to serve the candle that closed last before the
series began: the API publishes a candle up to a minute after its close, and an
earlier answer would leave a hole of one candle between the API's history and the
engine's own candles. The price of exact values is that a rule on a 1min series
is not evaluated for up to 70 seconds after it is created and after every
reconnect. If the API's newest closed candle is the one the engine is still
building, the API's candle replaces it, because after a quiet stream the last
price the engine saw is not the close. A value that is not a number (`roc` from
a price of zero) does not exist. The engine receives them as a message, puts them under the
candles it closed itself (where both have a candle the API's close counts),
replays the ring through the indicators and marks the series ready. The same
replay creates any further indicator on a series that is already warm, without
another API call, unless it needs a longer ring than the series has. Every time
the WebSocket is connected, the live series are warmed again, because candles may
have closed while it was not.

**`EVAL:` symbols** go through exactly this pipeline. They differ only in policy:
they are never subscribed on the WebSocket, never warmed up from the API, and
their state is persisted. `POST /eval/ticks` hands the batch to the engine, which
validates all of it before applying any of it: shape, `EVAL:` prefix, and per
symbol that no timestamp is earlier than the tick before it (an equal timestamp is
accepted). A `400` therefore leaves nothing applied, and the `200` is sent only
after the transaction holding the batch's alerts has committed.

## Exactly one alert per firing

Durable engine state is in `engine.db`, a SQLite database in WAL mode with
`synchronous=FULL`, accessed through the pure-Go driver `modernc.org/sqlite`
(no cgo, static binary). The engine goroutine is its only writer and uses a single
connection, so a write can never fail because another writer holds the lock.
Readers (`GET` handlers) use their own connections and are never blocked.

The engine drains whatever is waiting in its queue, processes it in memory while
collecting a write set, and commits that write set in **one transaction**:

- rules created or deleted in this batch;
- new alert rows;
- changed fire bits, counters and first-evaluation flags (keyed by rule and symbol);
- for `EVAL:` symbols: the last tick, from which the candles being built follow,
  and every closed candle.

Only then are replies sent and the next messages read. There is no moment at which
an alert exists without its fire bit or a fire bit without its alert, and a rule
deletion can never interleave with a tick that is firing it. If a commit fails the
process exits; on restart it reloads from the database, so memory can never run
ahead of disk. `alert_id` is derived from (rule, symbol, fire counter), and alerts
are inserted with "insert or ignore", so even a replayed firing cannot produce a
second row.

`kill -9` leaves the database at the last committed transaction. Startup then is:

1. open the database and apply migrations;
2. load rules, compile them, load fire bits, rebuild the symbol index;
3. load `EVAL:` symbol state and rebuild their indicators by replaying the stored
   closes;
4. start serving HTTP;
5. connect the WebSocket and subscribe every live symbol in the index;
6. warm live indicators in the background, within the credit budget.

Steps 1 to 4 take well under a second, and the stream follows within a few more,
so price rules are live again far inside the 30 second limit. A rule that was true
before the restart still has its bit set and does not fire again. A live indicator
rule is not evaluated until its series is warm, so its bit is neither lost nor
cleared in between.

## Twelve Data

`pkg/twelvedata` is the only code that talks to Twelve Data.

**REST client.** Every request passes through one credit limiter and one cache.

- The limiter grants a fixed number of credits per UTC clock minute
  (`CREDITS_PER_MINUTE`, 590 by default against the 610 the key allows) and
  corrects itself from the credit counters Twelve Data returns in every
  response's headers, so a restart or a second process cannot make it overspend.
  Requests wait in three classes: a user's request (backtest), indicator
  warm-up, background work. Each class is guaranteed a share of the minute while
  it has requests waiting, so backtests cannot starve warm-up.
- A `429`, as an HTTP status or as `code` in the response body, stops all granting
  until the next minute starts; then the request is retried. Nothing retries
  immediately, and a request that already held a credit for the exhausted minute
  is not sent into it either.
- Identical requests that are in flight at the same time are merged into one call.
- Requests for candles or for one indicator that differ only in the symbol are
  sent as one call. Twelve Data charges a call that names many symbols one
  credit, so a backtest or a warm-up over a hundred symbols costs one credit
  instead of a hundred. A request waits 15 ms for others like it; a call
  carries at most 100 symbols and about 40,000 rows, and each symbol's part of
  the answer is cached and failed on its own, so one unknown symbol does not
  spoil the others. Fundamentals take one symbol per call and are not batched.
- Responses are cached in `cache.db`, a second SQLite file, so cache writes never
  compete with the engine's commits. Daily candles and daily indicator series
  expire exactly at the next UTC midnight (the moment a candle that was open
  becomes a closed one), fundamentals after 24 hours, and
  "this symbol has no such data" answers likewise. A cache key carries no date,
  so each day's answer replaces the previous one and the cache does not grow with
  time. A restart or deploy spends no credits on data that is still valid.
- An unknown symbol or endpoint (a 404-style answer) is "no data". A request the
  API rejects (a 400-style answer, for example an invalid indicator parameter) is
  an error that reaches the caller; it is never cached and never read as "no data".

**WebSocket client.** One connection to `/v1/quotes/price`, authenticated with the
`X-TD-APIKEY` header so the key never appears in a URL or a log line. The set of
subscribed symbols is derived from the rule index: after every commit that
changed it, the engine hands the stream the full set of live symbols that have
rules. Changes are collected for a second and sent as a single subscribe or
unsubscribe message, because the server accepts a limited number of client
messages. A heartbeat goes out every 10 seconds. On an error, or when nothing
(not even a heartbeat reply) has arrived for a while, the client reconnects with
a capped backoff and resubscribes the full set. Symbols the server refuses,
reconnect counts and the time of the last tick are reported by the status
endpoint. The stream can be switched off by configuration for local runs, because
a key allows only three connections.

## Daily rules and backtest

`app/daily` evaluates rules over closed daily candles.

All daily values come from the API, which is what the reference is built from:
closes from `/time_series`, each indicator from its own endpoint
(`/rsi`, `/sma`, any other) with the rule's parameters passed through, and each
`field` from the endpoint named by its first path segment
(`statistics`, `earnings`, `income_statement`, ...). Indicator calls ask for the
candles alongside (`include_ohlc`), so a rule with an indicator needs no separate
`/time_series` call. Two indicators (`ichimoku`, `vwap`) return no candles; a rule
that uses only those gets its closes from `/time_series`.

Daily series are requested with 60 rows for windows up to 58 days and 400 rows
beyond that. The length is fixed per size class so that the cache key does not
depend on `days`, and it is short because the API rounds the last decimal of some
values differently on long series than on the short ones the graders' reference
was built from. A series that turns out too short for the window (`ichimoku`
spends rows on future dates) is read again at 400 rows.

**`field` paths.** The rest of the path is walked through the JSON response; a
numeric segment is an array index. It is resolved from the root of the response
first (`earnings.earnings.0.surprise_prc`) and, if the first step is not there,
from the object named like the endpoint
(`statistics.valuations_metrics.trailing_pe`, where the response wraps everything
in `statistics`). A path that leads nowhere, to `null` or to something that is not
a number does not exist for that symbol.

**Funds have no company reports.** The task says a path such as `earnings` does
not exist for an ETF, but the live API answers `/earnings` for funds with rows
that are not the fund's own. For an instrument the API types as `ETF`, the
company-report endpoints (`earnings`, `income_statement`, `balance_sheet`,
`cash_flow`) are therefore treated as non-existent and not fetched. Other
endpoints, such as `statistics`, are read for funds like for stocks.

A candle counts once its day is over: a candle dated today (UTC) or later is still
open and is dropped. "The last N trading days" are the N most recent closed
candles the API returns for that symbol, so the window is per symbol.

**Backtest** runs the same compiled rule and the same fire and clear logic as the
stream, with one snapshot per candle. It starts on the candle before the window,
which sets the initial state of both the fire bit and the "previous" side of
crossings, and reports firings inside the window with `triggered_at` set to the
candle's date. A `field` is the current value and therefore constant across the
window. Symbols of a rule are fetched concurrently. If any input cannot be
fetched, the backtest fails with an error rather than reporting a partial result:
`400` when the API rejected the rule's indicator parameters, `502` for other
upstream failures, `503` when the data could not be fetched within 100 seconds
under the credit limit (what was fetched is cached, so a retry resumes).
Backtest of a rule with an intraday indicator is a `400` with a reason.

Which candle is "today" is decided on every backtest from the clock, so the
window follows the calendar for as long as the process runs.

Daily rules are evaluated on demand, by backtest. The engine does not raise live
alerts for them at the daily close.

**News.** The source is `/press_releases`; the API has no `/news` endpoint. The
engine keeps, per symbol, the news rules bound to it and tells the news worker
(`app/news/worker`) which symbols have one, the same way it tells the stream
which symbols are live. The worker asks for the latest 10 items of each symbol
once a minute, in the background credit class, uncached, for at most 60 symbols a
round; a larger set is covered in turn over several rounds. Each answer becomes
one message on the engine's queue. For every news rule on the symbol and every
item published after the rule was created ("fresh"), the engine writes one alert
in the batch's transaction: `triggered_at` is the item's time, `values` is
empty, and the alert id is derived from the rule, the symbol and the item's id,
which makes "once per item" a property of the primary key, also after a restart
and however often an item is delivered. In memory the engine only remembers the
items of the last delivery, to keep repeats out of the write set. The item's
body is never read or stored. Without an API key the worker does not run and
news rules do not fire.

## HTTP API

Gin, created with `gin.New()` and an explicit chain: panic recovery, request
logging through `log/slog`, a request body limit large enough for big eval
batches. No endpoint requires authentication.

| Endpoint | Purpose |
| --- | --- |
| `POST /users/{user_id}/rules` | create, `201 {"rule_id"}` |
| `GET /users/{user_id}/rules` | list |
| `GET /users/{user_id}/rules/{rule_id}` | one rule |
| `DELETE /users/{user_id}/rules/{rule_id}` | delete |
| `GET /users/{user_id}/alerts?since=` | alerts with `detected_at >= since`, oldest first |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | firings over the last N trading days |
| `POST /eval/ticks` | feed ticks for `EVAL:` symbols |
| `GET /openapi.json` | OpenAPI 3.1 description of all of the above and the rule schema |
| `GET /meta` | registered operands, operators, intervals and indicators |
| `GET /healthz`, `GET /status` | liveness; state of the price stream, its subscriptions, the credit limiter and the candle series |
| `GET /` | the UI |

Every error is `{"error": "..."}` with a message that says what to fix. Times are
RFC 3339 in UTC with millisecond precision (microseconds when the input had them).
Lists are always JSON arrays, never `null`. Alerts are ordered by `detected_at`,
then by the order in which they were written. Users are implicit: any `user_id` is
valid and sees only its own rules and alerts.

The OpenAPI document is written by hand and embedded; a test fails if a registered
operand, operator or interval is missing from it. The UI is one embedded page in
plain JavaScript with no build step: a rule builder driven by `/meta`, the list of
active rules with a one-click backtest, and a live feed of alerts.

## Performance and bounds

- **Hot path.** A tick costs one map lookup for the symbol, O(1) work per candle
  series, and one tree walk per rule bound to that symbol. Evaluation allocates
  nothing; operand references are resolved when the rule is compiled.
- **Writes.** A tick writes only when a rule fires or clears. Ticks that arrive
  together are committed together.
- **Memory.** Live state exists only for symbols that have rules. Each candle
  series keeps a bounded ring of closes; alerts and caches live on disk; the queue
  is bounded.
- **Backpressure.** If the engine falls behind, the WebSocket reader blocks on the
  queue. Ticks are never dropped or reordered, because a skipped tick can be a
  skipped crossing.
- **Latency.** `detected_at - triggered_at` is the time from the tick to its
  commit: the queue hop, the evaluation and one SQLite commit.

## Code layout and technology

```
main.go                 calls cmd.Execute(), nothing else
cmd/                    cobra commands; "serve" wires the application
config/                 environment: TWELVEDATA_API_KEY, STREAM_ENABLED,
                        CREDITS_PER_MINUTE, PORT, DATA_DIR
app/
  rule/                 controller, service, repository, condition/ (the language)
  alert/                controller, service, repository
  stream/               controller (eval ticks), service (engine), repository (state),
                        worker (WebSocket feed, warm-up)
  daily/                controller (backtest), service
  news/                 worker (press release polling)
  web/                  controller: UI, OpenAPI, meta, health, status
pkg/
  twelvedata/           REST client, credit limiter, cache, WebSocket client,
                        indicator list
  indicator/            incremental indicators and their registry
  candle/               intervals and the candle builder
  storage/              SQLite open, pragmas, migrations
  httpx/                middleware and JSON error helpers
api/openapi.json        embedded API description
```

Go 1.24. Dependencies are limited to what the standard library does not provide:
`gin` (HTTP routing), `cobra` (commands), `modernc.org/sqlite` (storage) and
`github.com/coder/websocket` (WebSocket client). Logging is `log/slog`; tests use
`testing` only.

## Deployment

One Fly.io machine with a volume mounted at `/data` (both databases), HTTPS
terminated by Fly, restart policy "always", never auto-stopped. The image is a
static binary on Alpine. Inside the container a few lines of shell keep the engine
running: when the engine process is killed with `kill -9` it is started again at
once, without the machine itself going down, which keeps the restart to about a
second. The Twelve Data key is a Fly secret and is never in the repository.

GitHub Actions runs `gofmt`, `golangci-lint` and `go test -race` on every pull
request and on `main`, and deploys `main` to Fly when they pass.

## Testing

- Table tests for the rule language: parsing, every validation error, every
  operator including crossings, missing values and first evaluation.
- The candle builder and each indicator against recorded Twelve Data values,
  including the first values at the start of a series.
- The engine as a whole: tick sequences in, alerts out, including a restart in
  the middle (close the database, reopen, continue) that must not repeat or lose
  an alert, and a series that becomes ready only after its rule has fired.
- HTTP handlers through `httptest`, the REST client and its limiter against a fake
  Twelve Data server that returns `429`, the WebSocket client against a fake
  server that drops the connection.
- The organisers' public evals (`make evals URL=...`, `make restart-check URL=...`)
  against the local and the deployed build.
