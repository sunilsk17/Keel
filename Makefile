# Common tasks. Everything is plain `go` underneath; see docs/ for details.

GO    ?= go
SEEDS ?= 1000

.PHONY: all build test test-short race vet fmt check oracles fuzz experiments figures clean

all: vet test build

build:
	$(GO) build -o bin/ ./cmd/...

test:
	$(GO) test ./...

test-short:
	$(GO) test -short ./...

race:
	$(GO) test -race -short ./...

vet:
	$(GO) vet ./...
	$(GO) vet -tags simbugs ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)

fmt:
	gofmt -w .

# Randomized correctness campaigns: SEEDS seeds per system.
check: build
	bin/keel-sim check -systems baseline,keel -seeds $(SEEDS)

# Show that the oracles catch each deliberately seeded bug.
oracles:
	$(GO) test -tags simbugs ./sim -run TestOracles -v -timeout 60m

fuzz:
	$(GO) test ./wire -run '^$$' -fuzz FuzzDecodeMessage -fuzztime 30s
	$(GO) test ./kv -run '^$$' -fuzz FuzzRestore -fuzztime 30s

# Rerun all experiments. Takes about an hour.
experiments: build
	./experiments/run.sh

figures:
	python3 experiments/plot.py

clean:
	rm -rf bin
