# Test data

- `public_cases.json`, `public_candles.json`: the organisers' public eval cases
  and the candles, `rsi`/`sma` values and `/earnings` responses their expected
  alerts were built from. Copied unchanged from `evals/` of
  https://github.com/twelvedata/hackathon-backend (commit 2e38231, 2026-12-12).
  `TestPublicCases` runs every `daily` and `fundamentals` case against them.
- `statistics_aapl.json`: the Twelve Data `/statistics` response for AAPL,
  saved on 2026-12-12. It shows the wrapper object that some endpoints put
  around their data.
