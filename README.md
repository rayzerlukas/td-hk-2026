# Alert engine

An alert engine for the Twelve Data hackathon (backend track): traders describe
market events as JSON rules, the engine watches the market and notifies each of
them exactly once per firing.

The architecture is described in [docs/DESIGN.md](docs/DESIGN.md).

## Run

```
cp .env.example .env    # fill in TWELVEDATA_API_KEY and EVAL_TOKEN
make run                # builds ./bin/engine and serves on :8080
make check              # gofmt, golangci-lint, go test -race
```

## Status

Work in progress. This section will list the completed levels.
