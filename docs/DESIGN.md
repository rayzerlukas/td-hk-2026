# Alert engine: architecture

The engine lets traders describe market events as JSON rules and notifies each of
them exactly once per firing. It is one Go binary and one SQLite file. Its two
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
    RULES[rules API] -->|add / remove rule| Q
    WARM[stream worker: warm-up] -->|closed candles| Q

    Q --> ENGINE

    subgraph ENGINE[engine loop: one goroutine owns all stream state]
        direction TB
        IDX[symbol to rules index] --> SNAP[previous and current snapshot]
        SNAP --> CANDLES[candle builders and incremental indicators]
        CANDLES --> EVALUATE[evaluate compiled rules, detect fire and clear]
    end

    ENGINE -->|one transaction: alerts, fire state, EVAL symbol state| DB[(SQLite, WAL)]
    DB --> ALERTS[GET alerts]

    REST[Twelve Data REST] --> CLIENT[REST client: credit limiter and cache]
    CLIENT --> WARM
    CLIENT --> DAILY[daily service: backtest and daily evaluation]
    CLIENT --> NEWS[news worker]
    DAILY --> DB
    NEWS --> DB
    DB --- CLIENT
```

Live ticks and eval ticks enter the same queue as the same message type. After
that point nothing in the engine knows where a tick came from.

## Rule language

A rule is `{name, symbols, condition}`. The condition is parsed once, at creation,
into a tree of three node types: `all`, `any` and a comparison `left op right`.
The original JSON is what gets stored; the tree is rebuilt from it at startup.

The language lives in `app/rule/condition` and is built around two registries:

- **Operands** (`value`, `price`, `indicator`, `field`, `news`). Each operand type
  is one file that registers a name, a parser for its JSON, and a reference to the
  market value it needs. At evaluation time an operand reads its value from a
  snapshot through that reference.
- **Operators** (`gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`). Each
  is a function over the operand values of the previous and the current snapshot.
  `gt` looks only at the current one; `crosses_above` is true when
  `left <= right` held on the previous snapshot and `left > right` holds now.

Adding an operand or operator means adding one file with one registration. The
validator, the evaluator, the OpenAPI enums and the UI's pickers all read the
registries, so nothing else changes.

An operand that has no value (an indicator that is not warm yet, a `field` path
that does not exist for a symbol, the previous snapshot of a symbol's first tick)
makes its comparison false. That is why a crossing never fires on a first tick.

**Rule kinds** are derived from the operands, not declared:

| Operands in the rule | Kind | `price` means | Evaluated |
| --- | --- | --- | --- |
| an indicator with an intraday interval | stream | latest tick | on every tick |
| a `1day` indicator or a `field` | daily | close of the latest daily candle | when a daily candle closes, and in backtest |
| only `price` and `value` | stream | latest tick | on every tick; backtest runs it on daily closes |

A rule that mixes an intraday interval with `1day` or `field` is rejected with a
`400` naming both parts. Stream intervals are the fixed-length ones aligned to the
UTC epoch (`1min`, `5min`, `15min`, `30min`, `45min`, `1h`, `2h`, `4h`); daily
rules use `1day`. Anything else is a `400` listing what is supported.

**Indicators.** `{"indicator": {"name", "interval", ...parameters}}` accepts every
Twelve Data indicator. Names, parameter names and output names are validated
against a catalog generated from Twelve Data's OpenAPI description and embedded in
the binary, so a typo is a precise `400` and costs no credits. Indicators with
several outputs (`macd`, `bbands`) take an optional `output` (for example
`macd_signal`, `upper_band`) and default to their main line.

**Validation errors** are `{"error": "<json path>: <what is wrong>; <what is
allowed>"}`, for example
`condition.all[1].left.indicator.interval: unsupported interval "13min"; supported: 1min, 5min, ...`.

## Tick engine

`app/stream` holds the engine: a single goroutine that owns every piece of stream
state and reads messages from one bounded queue. There are no locks on the tick
path. HTTP handlers and workers never touch engine state; they send a message and,
where they need the result, wait for the reply.

For each symbol that has at least one stream rule the engine keeps:

- the **previous and current snapshot**: the tick price, the tick time and the
  latest value of every indicator some rule on this symbol uses;
- one **candle series per interval in use**: the candle being built, a fixed-size
  ring of recent closes, and the incremental indicators fed by that series;
- the **rule bindings**: the compiled rules for this symbol, each with one bit
  ("condition is currently true") and a fire counter.

Processing one tick:

1. The current snapshot becomes the previous one.
2. The tick goes into each candle series. A candle closes when the first tick of
   the next interval arrives; the close is appended to the ring and pushed through
   that series' indicators, and their new values go into the current snapshot.
   There are no timers and the wall clock is never read, for live and `EVAL:`
   symbols alike, so the same ticks always produce the same candles, indicator
   values and alerts.
3. Each rule bound to the symbol is evaluated against the two snapshots. Only the
   rules of this symbol are touched: the index is a map from symbol to bindings.
4. If a rule's condition is true and its bit is clear, it **fires**: the bit is
   set, the counter increments and an alert is recorded with `triggered_at` equal
   to the tick time. If the condition is false and the bit is set, the bit is
   cleared, which re-arms the rule. Nothing else is written.

**Indicators on the stream** (`pkg/indicator`) are `sma`, `ema`, `rsi`, `macd`,
`bbands` and `roc`, each computed incrementally in O(1) per closed candle, with
the same defaults and seeding conventions as the Twelve Data API so values agree
within the required 0.5%. A registry maps the indicator name to its constructor;
a new stream indicator is one file.

**Warm-up.** When a rule first needs an indicator on a live symbol, the warm-up
worker fetches that symbol's recent closed candles from `/time_series` and hands
them to the engine as a message. The engine merges them into the ring (dropping
the still-open candle) and replays the ring through the indicator. The same
replay creates any further indicator on a series that is already warm, without
another API call.

**`EVAL:` symbols** go through exactly this pipeline. They differ only in policy:
they are never subscribed on the WebSocket, never warmed up from the API, and
their per-symbol state is persisted (see below). `POST /eval/ticks` validates the
whole batch first (shape, `EVAL:` prefix, per-symbol timestamp order against the
last accepted tick), so a `400` leaves nothing applied, and it answers `200` only
after the transaction holding the batch's alerts has committed.

## Exactly one alert per firing

All durable state is in one SQLite database in WAL mode, accessed through the
pure-Go driver `modernc.org/sqlite` (no cgo, static binary).

The engine drains whatever is waiting in its queue, processes it in memory while
collecting a write set, and commits that write set in **one transaction**:

- new alert rows;
- changed fire bits and counters (`rule_state`, keyed by rule and symbol);
- for `EVAL:` symbols, the symbol state: last tick, open candles, ring of closes.

Only then are replies sent and the next messages read. There is no moment at which
an alert exists without its fire bit or a fire bit without its alert. If a commit
fails the process exits; on restart it reloads from the database, so memory can
never run ahead of disk. `alert_id` is derived from (rule, symbol, fire counter),
and alerts are inserted with "insert or ignore", so even a replayed firing cannot
produce a second row.

`kill -9` leaves the database at the last committed transaction, because committed
WAL pages are already in the operating system's hands. Startup then is:

1. open the database and apply migrations;
2. load rules, compile them, load fire bits, rebuild the symbol index;
3. load `EVAL:` symbol state and rebuild their indicators by replaying the stored
   closes;
4. connect the WebSocket and subscribe every live symbol in the index;
5. warm live indicators in the background, within the credit budget.

Steps 1 to 4 take a few seconds, so price rules are live again well inside the
30 second limit. A rule that was true before the restart still has its bit set and
does not fire again; a live indicator rule reads as false until its series is warm.

## Twelve Data

`pkg/twelvedata` is the only code that talks to Twelve Data.

**REST client.** Every request passes through one credit limiter and one cache.

- The limiter grants a fixed number of credits per clock minute, set just below
  the 610 the key allows. Requests wait in three priority classes: a user's
  request (backtest), indicator warm-up, background refresh. Background work may
  not use the last part of a minute's budget, so a user request is never starved.
- On `429` the limiter stops granting until the next minute starts, then retries.
  Nothing retries immediately.
- Identical requests that are in flight at the same time are merged into one call.
- Responses are cached in SQLite with an expiry: daily candles and daily
  indicator series until the next UTC midnight, fundamentals for 24 hours,
  "symbol has no such data" answers likewise. A restart or deploy spends no
  credits on data that is still valid.

**WebSocket client.** One connection to `/v1/quotes/price`, authenticated with the
`X-TD-APIKEY` header so the key never appears in a URL or a log line. The set of
subscribed symbols is derived from the rule index: symbols are reference-counted
and changes are collected for a short moment and sent as a single subscribe or
unsubscribe message, because the server accepts a limited number of client
messages. A heartbeat goes out every 10 seconds. On an error, or when nothing
(not even a heartbeat reply) has arrived for a while, the client reconnects with
a capped backoff and resubscribes the full set. Symbols the server refuses are
logged and reported by the status endpoint.

## Daily rules and backtest

`app/daily` evaluates rules over closed daily candles.

All daily values come from the API, which is what the reference is built from:
closes from `/time_series`, each indicator from its own endpoint
(`/rsi`, `/sma`, any other) with the rule's parameters passed through, and each
`field` from the endpoint named by the first path segment
(`statistics`, `earnings`, `income_statement`, ...), with the rest of the path
walked through the JSON response; a numeric segment is an array index. Indicator
calls ask for the candles alongside (`include_ohlc`), so a rule with an indicator
needs no separate `/time_series` call.

A candle counts once its day is over: the candle dated today (UTC) is still open
and is dropped. "The last N trading days" are the N most recent closed candles the
API returns for that symbol, so the window is per symbol.

**Backtest** runs the same compiled rule and the same fire and clear logic as the
stream, with one snapshot per candle. It starts on the candle before the window,
which sets the initial state of both the fire bit and the "previous" side of
crossings, and reports firings inside the window with `triggered_at` set to the
candle's date. A `field` is the current value and therefore constant across the
window. Symbols of a rule are fetched concurrently.

**Daily evaluation.** A worker keeps the cache fresh for every symbol used by a
daily rule and, when a new daily candle has closed, evaluates those rules on it
and writes alerts and fire bits in one transaction, the same way the engine does.

**News.** A rule can use the `news` operand; such a rule fires once per fresh item
returned by `/press_releases` for its symbol. A worker polls within the background
credit budget, and the alert id is derived from the rule and the item, which makes
"once per item" a property of the primary key.

## HTTP API

Gin, created with `gin.New()` and an explicit chain: panic recovery, request
logging through `log/slog`, a request body limit, and bearer-token authentication
on `/eval/ticks` only.

| Endpoint | Purpose |
| --- | --- |
| `POST /users/{user_id}/rules` | create, `201 {"rule_id"}` |
| `GET /users/{user_id}/rules` | list |
| `DELETE /users/{user_id}/rules/{rule_id}` | delete |
| `GET /users/{user_id}/alerts?since=` | alerts with `detected_at >= since`, oldest first |
| `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` | firings over the last N trading days |
| `POST /eval/ticks` | feed ticks for `EVAL:` symbols, bearer token required |
| `GET /openapi.json` | OpenAPI 3.1 description of all of the above and the rule schema |
| `GET /meta` | registered operands, operators, intervals and the indicator catalog |
| `GET /healthz`, `GET /status` | liveness; stream, subscription and credit state |
| `GET /` | the UI |

Every error is `{"error": "..."}` with a message that says what to fix. Times are
RFC 3339 in UTC with millisecond precision (microseconds when the input had them).
Users are implicit: any `user_id` is valid and sees only its own rules and alerts.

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
- **Memory.** State exists only for symbols that have rules. Each candle series
  keeps a fixed-size ring of closes; alerts and caches live on disk; the queue is
  bounded.
- **Backpressure.** If the engine falls behind, the WebSocket reader blocks on the
  queue. Ticks are never dropped or reordered, because a skipped tick can be a
  skipped crossing.
- **Latency.** `detected_at - triggered_at` is the time from the tick to its
  commit: the queue hop, the evaluation and one SQLite commit.

## Code layout and technology

```
main.go                 calls cmd.Execute(), nothing else
cmd/                    cobra commands; "serve" wires the application
config/                 environment: TWELVEDATA_API_KEY, EVAL_TOKEN, PORT, DATA_DIR
app/
  rule/                 controller, service, repository, condition/ (the language)
  alert/                controller, service, repository
  stream/               controller (eval ticks), service (engine), repository (state),
                        worker (WebSocket feed, warm-up)
  daily/                controller (backtest), service, repository, worker
  news/                 service, repository, worker
  web/                  controller: UI, OpenAPI, meta, health, status
pkg/
  twelvedata/           REST client, credit limiter, cache, WebSocket client, catalog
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

One Fly.io machine with a volume mounted at `/data` (the database), HTTPS
terminated by Fly, restart policy "always", never auto-stopped. The image is a
static binary on Alpine, which provides the shell needed to `kill -9` the process
over `fly ssh console`. Secrets (`TWELVEDATA_API_KEY`, `EVAL_TOKEN`) are Fly
secrets and are never in the repository.

GitHub Actions runs `gofmt`, `golangci-lint` and `go test -race` on every pull
request and on `main`, and deploys `main` to Fly when they pass.

## Testing

- Table tests for the rule language: parsing, every validation error, every
  operator including crossings and missing values.
- The candle builder and each indicator against recorded Twelve Data values.
- The engine as a whole: tick sequences in, alerts out, including a restart in
  the middle (close the database, reopen, continue) that must not repeat or lose
  an alert.
- HTTP handlers through `httptest`, the REST client and its limiter against a fake
  Twelve Data server that returns `429`.
- The organisers' public evals (`make evals URL=...`, `make restart-check URL=...`)
  against the local and the deployed build.
