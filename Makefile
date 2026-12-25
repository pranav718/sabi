BINARY  := sabi
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

.PHONY: build test bench bench-cold bench-replay bench-compare vet clean

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/sabi

test:
	go test -race -count=1 ./...

bench:
	go test -run '^$$' -bench . -benchmem ./internal/encoding ./internal/index ./internal/model ./internal/query ./internal/trace ./cmd/sabi

bench-cold:
	go test ./internal/storage -run '^$$' -bench '^BenchmarkColdTrace' -benchmem -count=3

PROFILE ?= small
PROTOCOL ?= all
SYNC ?= all

bench-replay:
	@CGO_ENABLED=0 go build -buildvcs=true -o bin/bench-replay ./cmd/bench-replay
	@bin/bench-replay -profile "$(PROFILE)" -protocol "$(PROTOCOL)" -sync "$(SYNC)"

COMPARE_PROFILE ?= small
COMPARE_PROTOCOL ?= http
COMPARE_SYNC ?= batch
COMPARE_TARGETS ?= sabi,otel-lgtm,signoz
COMPARE_RUNS ?= 5
COMPARE_OFFLINE ?= false

bench-compare:
	@CGO_ENABLED=0 go build -buildvcs=true -o bin/sabi ./cmd/sabi
	@CGO_ENABLED=0 go build -buildvcs=true -o bin/bench-compare ./cmd/bench-compare
	@bin/bench-compare -profile "$(COMPARE_PROFILE)" -protocol "$(COMPARE_PROTOCOL)" -sync "$(COMPARE_SYNC)" -targets "$(COMPARE_TARGETS)" -runs "$(COMPARE_RUNS)" -offline="$(COMPARE_OFFLINE)" -sabi-bin bin/sabi

vet:
	go vet ./...

clean:
	rm -rf bin/
