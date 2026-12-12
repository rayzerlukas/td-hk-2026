# CLAUDE.md

## The task

Twelve Data hackathon, backend track, 12 Dec 2026. Solo, Go. Code freeze is
**19:30 Dubai time (15:30 UTC)**, postponed from 19:12; the demo that follows
includes `kill -9` and restart.

We build an alert engine: traders post JSON rules, the engine watches Twelve Data
(WebSocket for the stream, REST for daily candles, indicators and fundamentals)
and creates exactly one alert per firing. The task and the public evals are at
https://github.com/twelvedata/hackathon-backend (`README.md`, `evals/`). Read
`docs/DESIGN.md` before changing anything structural; it describes the
architecture the owner decided on.

Deliverables at freeze: public HTTPS URL, this public repository, and a README
(how to run, levels completed, how rules are found for a tick, how duplicates are
prevented, how credits are spent).

## Priorities

**Quality over mass.** The score comes from levels that pass completely, so the
level count grows one milestone at a time and every milestone leaves `main` in a
state that could be submitted as it is.

1. **Correctness over features.** A level scores only if it passes its hidden
   checks completely; "partly works" is 0. Never weaken something that passes to
   add something new.
2. **Precision, then performance.** Alerts must match a reference exactly: no
   misses, no extras, no repeats, also after `kill -9`. Then latency.
3. **Build for the general case.** Hidden checks use other symbols, operators and
   deeper nesting than the public cases. Never special-case a public case.
4. **Code quality decides ties.** See conventions below.

Levels: 1 daily + backtest, 2 stream, 3 restart, 4 stream indicators, 5 scale,
6 fundamentals, 7 credit-limited load, 8 news and earnings, 9 UI. Level 1 and 2
both also require validation and CRUD to pass in full.

## Milestones

Milestones are worked strictly in this order. Each one is a GitHub milestone
holding its issues, and ends with a tag on `main`.

| Milestone | Levels locked in | Done when |
| --- | --- | --- |
| M0 Live skeleton | none | CI green, `/healthz` answers on the public URL |
| M1 Stream and restart | 2, 3 | public evals `validation`, `crud`, `stream` and the restart check pass on the deployed build |
| M2 Daily and fundamentals | 1, 6 | public evals `daily` and `fundamentals` pass on the deployed build |
| M3 Stream indicators | 4 | stream indicator values are within 0.5% of the API on the same candles, live and through `/eval/ticks` |
| M4 Scale and credits | 5, 7 | load test with thousands of rules stays under 1 s; the engine never exceeds the credit budget and waits out a `429` |
| M5 Agents and traders | 9 | OpenAPI and `/meta` are served; a trader can create a rule, see active rules and fired alerts in the UI |
| M6 News | 8 | a news rule fires exactly once per fresh item; earnings fields work through `field` |

Rules for moving through them:

- A milestone is done only when its "done when" holds **on the deployed build**,
  every earlier milestone's evals still pass there, and the README states the
  levels reached so far. Then its GitHub milestone is closed and it is tagged.
- Do not start a milestone while an earlier one is not done. If something that
  passed starts failing, fixing it comes before any new work.
- Before starting a milestone, check the clock. If it cannot be finished and
  verified before 18:45 Dubai time, do not start it; spend the time hardening
  what is already tagged (more tests, edge cases from the hidden-check
  categories, latency).
- Work that belongs to a later milestone is not pulled forward "because it is
  easy".

## Conventions

- Layout: `app/<domain>/{controller,service,repository,worker}`, shared code in
  `pkg/`. `main.go` has no logic; run modes are cobra commands in `cmd/`.
- `gin.New()` with an explicit middleware chain. No `gin.Default()`.
- `log/slog` only. No `fmt.Println`, no `log.Printf`.
- Standard library before dependencies. The allowed dependencies are gin, cobra,
  `modernc.org/sqlite` and `github.com/coder/websocket`. Ask before adding one.
- Tests use `testing` only: table tests, `httptest`, hand-written fakes. No
  testify, no mock generators.
- `gofmt`, `golangci-lint run` (default settings) and `go test -race ./...` must
  be clean before every push.
- Extensibility: a new operand, operator, stream indicator or data source is added
  in one place through its registry. If a change needs edits in several unrelated
  packages, the design is being bypassed; stop and reconsider.
- No abstractions that do nothing today. No dead code, no commented-out code.
- Comments explain why, not what.

## Rules of the system that are easy to break

- **One tick path.** WebSocket ticks and `/eval/ticks` ticks become the same
  message on the same queue. Nothing after the queue may branch on the source.
- **One writer.** Only the engine goroutine touches engine state and only it
  writes to `engine.db`, rule creation and deletion included. Everything else
  sends it a message. The Twelve Data cache lives in its own file, `cache.db`.
- **One transaction per batch.** Rules, alerts, fire bits and `EVAL:` symbol state
  commit together, before any reply is sent.
- **No wall clock in the engine.** Candles close on the first tick of the next
  interval. `detected_at` is the only place the engine reads the time.
- **A value that does not exist makes a comparison false.** Not an error, not
  zero. A rule's first evaluation for a symbol has no previous snapshot.
- **Not ready is not false.** While an input is still loading (warm-up pending,
  fetch failed) the rule is not evaluated: it neither fires nor clears. Treating
  "not ready" as false re-arms a fired rule and duplicates its alert.
- **Validation rejects only what cannot be evaluated.** Every extra `400` risks
  rejecting a rule the graders consider valid, and one failed validation case
  costs levels 1 and 2. `name` is optional; daily indicator parameters are passed
  through to the API unvalidated.
- **All Twelve Data REST calls go through the one client** with its credit limiter
  and cache. On `429`, wait for the next minute.

## Wire formats the graders parse

- Errors: `{"error": "..."}` for every `400` and `404`, with a message that
  names the JSON path and says what to fix.
- Times: RFC 3339, UTC, `Z` suffix, exactly 3 fractional digits (6 only if the
  input had microseconds). Python 3.8's `fromisoformat` rejects other lengths.
- `POST .../rules` returns `201 {"rule_id": "..."}`.
- `GET .../rules` returns `{"rules": [{"rule_id", "name", "symbols", "condition"}]}`.
- `GET .../alerts?since=` returns `{"alerts": [...]}` with `alert_id`, `rule_id`,
  `symbol`, `triggered_at`, `detected_at`, `values`, oldest first.
- An empty list is `[]`, never `null` (a nil Go slice marshals as `null`).
- `GET .../backtest?days=30` returns `{"alerts": [{"symbol", "triggered_at":
  "YYYY-MM-DD", "values"}]}`.
- `POST /eval/ticks` returns `{"accepted": N}`; all or nothing. The endpoint is
  public: the graders call it with no token (the organisers dropped the bearer
  token from the task at 10:57 on the day).

## Commands

```
make build            build ./bin/engine
make run              run locally (needs .env, see .env.example)
make fmt lint test    gofmt, golangci-lint, go test -race ./...
make evals URL=...    run the organisers' public evals against a URL
make restart-check URL=...   save stream state, then run the after-restart check
```

## Way of working

The owner decides the architecture; the lead session gets it implemented and keeps
`docs/DESIGN.md` true. A change to anything that document describes is proposed to
the owner first, not made silently.

### Issues, branches, pull requests

- Work is planned as GitHub issues, grouped by milestone. An issue is a step that
  can be verified on its own; split it into sub-issues only when it is handed to
  more than one agent. No issue for a one-line fix.
- One branch per issue, named after it: `feature/<issue-number>-<short-slug>`,
  for example `feature/4-stream-engine`. Fixes found after a merge use
  `fix/<issue-number>-<short-slug>`. No tool prefixes, no generated names.
- **Serial work: one open pull request at a time.** The next branch is cut from
  `main` only after the previous pull request is merged. This keeps `main` linear
  and avoids conflicts.
- A pull request closes its issue (`Closes #N`), states which level it serves, and
  lists how it was verified (tests, which eval sections, local or deployed).
- Merge to `main` (squash) only when both hold: CI is green, and the review agent
  reports no blocking finding. Then delete the branch.
- Every merge to `main` deploys. After the deploy, run the relevant public eval
  sections against the public URL before starting the next issue.

### Milestone tags

When a milestone is done, the lead closes its GitHub milestone and records the
verified commit and time in the milestone's description. The cloud session cannot
create tags, so the owner pushes the annotated tag for that commit:
`milestone-<n>-<what-works>`, for example `milestone-1-stream-restart`. Tags
mark known-good states to return to; a failed deploy is rolled back to the last
tag rather than debugged live. The tag message lists the levels that pass.

### Agents

The lead session is the **orchestrator**. It owns the plan, the design and the
state of `main`; coding agents write the code. For each issue the lead:

1. writes the brief (below) and decides how the issue splits into agent tasks;
2. starts the coding agent or agents and waits for them;
3. reads every line they produced, runs `make check` and the relevant evals
   itself, and sends findings back to the same agent until it is right;
4. opens the pull request, starts the review agent, merges, verifies the deployed
   build and tags.

The lead writes code itself only where doing it is quicker than briefing it: glue
between agents' work, a small fix found in review, a merge conflict.

Choose the model and effort for the task, and when unsure go one level up: a
cheap agent's wrong code costs more than the tokens saved, and here it can cost a
level.

| Work | Model | Effort |
| --- | --- | --- |
| The core where a subtle bug costs a level: rule language and evaluation, engine loop, persistence and exactly-once, backtest evaluator, credit limiter | fable or opus | high |
| Self-contained but subtle: an indicator that must match the API, WebSocket reconnect | opus or fable | high |
| Well-specified and mechanical: OpenAPI document, UI page, Makefile and CI, tests for existing code, catalog generation | sonnet | medium |
| Finding things: where something is defined, what an API returns | haiku, or the Explore agent | low |

Rules for delegating:

- A brief names the goal, the issue, the files to create or change, the interfaces
  to meet (as Go signatures where they cross packages), the sections of
  `docs/DESIGN.md` that apply, this file's conventions, and a definition of done
  that can be checked: which tests must exist and pass, `make check` clean. An
  agent knows nothing that is not in its brief or in the repository.
- Agents work in the current issue's branch. Two agents run at the same time only
  on packages that do not overlap, and the interface between them is fixed in
  both briefs before either starts.
- An agent's "done" is a claim, not a result. Nothing is committed before the
  lead has read it and run the checks.
- An agent that finds the design does not work as described stops and reports
  back; it does not redesign on its own.

**Review agent.** Every pull request is reviewed by an independent agent with a
fresh context. Its model and effort follow the risk of the change: the strongest
model at high effort for the rule language, engine, persistence, limiter and
indicators; a lighter one for scaffolding, documents and the UI. It runs while CI
runs, not after it. It gets the diff, the task
README, `docs/DESIGN.md` and this file, and it is not told what the lead thinks of
the change. It looks for: behaviour that would fail a hidden check, anything that
breaks the rules of the system above, races, and violations of the conventions.
It reports findings as blocking or non-blocking. Blocking findings are fixed and
re-reviewed before merge; non-blocking ones are fixed or noted in the pull request.

### Hygiene

- Small commits, one concern each, imperative subject line.
- Each deploy restarts the live engine for a few seconds. After 18:45 Dubai time,
  merge only fixes.
- **Never commit secrets** (`TWELVEDATA_API_KEY`, Fly tokens, `.env`)
  **or AI transcripts** (`ai-transcripts/`, `*.jsonl`). Both are in `.gitignore`;
  check `git status` before every commit anyway.
- `docs/DESIGN.md` describes what exists. If the implementation deviates, update
  the document in the same pull request.
