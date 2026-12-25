BINARY        := sabi
BUILD_VERSION  = $(if $(VERSION),$(VERSION),$(shell git describe --tags --always --dirty 2>/dev/null || echo dev))
BUILD_COMMIT   = $(if $(COMMIT),$(COMMIT),$(shell git rev-parse --short HEAD 2>/dev/null || echo none))
BUILD_DATE     = $(if $(DATE),$(DATE),$(shell date -u +%Y-%m-%dT%H:%M:%SZ))
LDFLAGS        = -s -w -X main.version=$(BUILD_VERSION) -X main.commit=$(BUILD_COMMIT) -X main.date=$(BUILD_DATE)

.PHONY: build release test test-short test-recovery-full test-soak-1h bench bench-cold bench-replay bench-compare vet clean

build:
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/sabi

OUT_DIR ?= dist
TARGETS ?= linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

release:
	$(if $(VERSION),VERSION="$(VERSION)") $(if $(COMMIT),COMMIT="$(COMMIT)") $(if $(DATE),DATE="$(DATE)") OUT_DIR="$(OUT_DIR)" TARGETS="$(TARGETS)" sh scripts/release.sh

test:
	go test -race -count=1 ./...

test-short:
	go test -race -short -count=1 ./...

RECOVERY_REPORT ?= /tmp/sabi-recovery-200.json
SOAK_DURATION ?= 1h
SOAK_REPORT ?= /tmp/sabi-soak-1h.json

test-recovery-full:
	SABI_RECOVERY_PROFILE=full SABI_RECOVERY_REPORT="$(RECOVERY_REPORT)" go test -v -count=1 -timeout 40m ./internal/storage -run '^TestRecoveryProfile$$'

test-soak-1h:
	SABI_SOAK_DURATION="$(SOAK_DURATION)" SABI_SOAK_REPORT="$(SOAK_REPORT)" go test -v -race -count=1 -timeout 85m ./internal/storage -run '^TestMixedLoadSoakProfile$$'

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
