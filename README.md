# Alert engine

An alert engine for the Twelve Data hackathon (backend track): traders describe
market events as JSON rules, the engine watches the market and notifies each of
them exactly once per firing.

The architecture is described in [docs/DESIGN.md](docs/DESIGN.md).

## Run

```
cp .env.example .env    # fill in TWELVEDATA_API_KEY
make run                # builds ./bin/engine and serves on :8080
make check              # gofmt, golangci-lint, go test -race
```

## Status

Deployed at https://td-hk-2026.fly.dev. Levels verified on the deployed build with
the organisers' public evals:

| Level | State |
| --- | --- |
| 1 Daily data | passes: `validation` 8/8, `crud` 5/5, `daily` 13/13 |
| 2 Stream | passes: `validation` 8/8, `crud` 5/5, `stream` 9/9 |
| 3 Restart | passes: `restart` 3/3 after `kill -9` of the engine process |
| 4 Indicators on the stream | verified: alerts through `/eval/ticks` equal a reference computed with the textbook formulas (sma, ema, rsi, roc, bbands, macd on 1min and 5min candles); live BTC/USD values equal the API's to its last printed digit |
| 6 Fundamentals | passes: `fundamentals` 3/3 |

The other levels are in progress.
