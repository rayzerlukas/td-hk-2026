.PHONY: build run fmt lint test check evals restart-check

BIN := bin/engine
EVALS_DIR := .cache/hackathon-backend
EVALS_REPO := https://github.com/twelvedata/hackathon-backend.git

build:
	CGO_ENABLED=0 go build -trimpath -o $(BIN) .

# Local run. Reads .env when present; see .env.example.
run: build
	set -a; [ -f .env ] && . ./.env; set +a; $(BIN) serve

fmt:
	gofmt -w .

lint:
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed on:"; gofmt -l .; exit 1; }
	golangci-lint run

test:
	go test -race ./...

check: lint test

$(EVALS_DIR):
	git clone --depth 1 $(EVALS_REPO) $(EVALS_DIR)

# The organisers' public evals. URL is required; ONLY narrows the sections,
# e.g. make evals URL=http://localhost:8080 ONLY=validation,crud
evals: $(EVALS_DIR)
	@test -n "$(URL)" || { echo "usage: make evals URL=https://... [ONLY=daily]"; exit 2; }
	git -C $(EVALS_DIR) pull --ff-only --quiet
	cd $(EVALS_DIR)/evals && python3 run_evals.py --url $(URL) $(if $(ONLY),--only $(ONLY),)

# Level 3. Step 1 saves the stream state; then kill -9 the engine, start it
# again and run step 2 right away: make restart-check URL=... AFTER=1
restart-check: $(EVALS_DIR)
	@test -n "$(URL)" || { echo "usage: make restart-check URL=https://... [AFTER=1]"; exit 2; }
	cd $(EVALS_DIR)/evals && python3 run_evals.py --url $(URL) \
		$(if $(AFTER),--after-restart state.json,--only stream --save-state state.json)
