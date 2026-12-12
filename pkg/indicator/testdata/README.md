# Test data

`btcusd_1min.json` holds real Twelve Data API output, fetched on 2026-12-12
(last candle 2026-12-12 10:43 UTC) for `symbol=BTC/USD`, `interval=1min`:

- `closes`: the closes of the last 1,500 one-minute candles from
  `/time_series`, oldest first, with their `datetime` (UTC).
- `indicators`: for the last 300 of those candles, every output of the API's
  own indicator endpoints, keyed by `datetime`, with the parameters each was
  fetched with (`series_type=close` throughout, `ma_type=SMA` for bbands):
  - `sma`, `ema`: `time_period=9`
  - `rsi`: `time_period=14`
  - `roc`: `time_period=9`
  - `bbands`: `time_period=20`, `sd=2`
  - `macd`: `fast_period=12`, `slow_period=26`, `signal_period=9`

The values are the API's strings converted to JSON numbers; nothing else was
changed. The tests feed the closes through the engine's calculators and compare
the results with these values.
