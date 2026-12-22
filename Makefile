BINARY  := sabi
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

.PHONY: build test bench bench-cold vet clean

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/sabi

test:
	go test -race -count=1 ./...

bench:
	go test -run '^$$' -bench . -benchmem ./internal/encoding ./internal/index ./internal/model ./internal/query ./internal/trace ./cmd/sabi

bench-cold:
	go test ./internal/storage -run '^$$' -bench '^BenchmarkColdTrace' -benchmem -count=3

vet:
	go vet ./...

clean:
	rm -rf bin/
