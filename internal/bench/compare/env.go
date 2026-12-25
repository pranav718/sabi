package compare

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"text/template"
)

const (
	TargetSabi     = "sabi"
	TargetOtelLGTM = "otel-lgtm"
	TargetSignoz   = "signoz"

	SignalScopeTracesOnly = "traces-only"

	DurabilitySabiAlways = "wal-sync-always"
	DurabilitySabiBatch  = "wal-sync-batch"
	DurabilitySabiOff    = "wal-sync-off"

	DurabilityOtelLGTM = "collector-batch-then-tempo-wal"
	DurabilitySignoz   = "collector-batch-then-clickhouse-insert"

	AckDurabilitySabiAlways     = "wal-fsync-per-batch"
	AckDurabilitySabiBatch      = "wal-write-periodic-fsync"
	AckDurabilitySabiOff        = "wal-write-no-fsync"
	AckDurabilityCollectorBatch = "collector-memory-batch-enqueue"

	StorageDurabilitySabi     = "local-wal-and-segments"
	StorageDurabilityOtelLGTM = "tempo-local-wal-and-blocks"
	StorageDurabilitySignoz   = "clickhouse-single-node-insert"
)

// Pinned image references. The multi-arch digests were verified when these
// environments were added; tag plus digest makes pulls immutable.
const (
	ImageOtelLGTM   = "grafana/otel-lgtm:0.44.0@sha256:9fe7517699e00adb1573b52f5c6217813b1360090629e1f115e2d9f5721a53a2"
	ImageSignoz     = "signoz/signoz:v0.129.0@sha256:50447bb4461c075f52b8fe331324db389f7475b0b6abd1f0a4c9ce7ab3967ca8"
	ImageCollector  = "signoz/signoz-otel-collector:v0.144.5@sha256:f9bf94d566055d06581f3befbf361cc26d670f31ad00cb31fda2ec380210c5ec"
	ImageClickhouse = "clickhouse/clickhouse-server:25.5.6@sha256:4536143e22dc9bddb217c7e610f6b7ed5e6efd8fefdbc61acdeadb5d8022213a"
	ImageZookeeper  = "signoz/zookeeper:3.7.1@sha256:fcc4a3288154ccaa3bdb5ae6dc10180c084d29a8a6a26b62ac8e30a8940dc2e6"
)

//go:embed all:envfiles
var envFS embed.FS

// Environment describes the pinned target configuration recorded in reports.
type Environment struct {
	Target            string            `json:"target"`
	SignalScope       string            `json:"signal_scope"`
	Durability        string            `json:"durability"`
	AckDurability     string            `json:"ack_durability,omitempty"`
	StorageDurability string            `json:"storage_durability,omitempty"`
	Images            []string          `json:"images,omitempty"`
	ConfigSHA256      map[string]string `json:"config_sha256,omitempty"`
	BinarySHA256      string            `json:"binary_sha256,omitempty"`
	Skipped           bool              `json:"skipped"`
	SkipReason        string            `json:"skip_reason,omitempty"`
}

func requiredRuntimeServices(target string) []string {
	switch target {
	case TargetOtelLGTM:
		return []string{"otel-lgtm"}
	case TargetSignoz:
		return []string{"zookeeper-1", "clickhouse", "signoz", "otel-collector"}
	default:
		return nil
	}
}

func startupOnlyServices(target string) []string {
	if target == TargetSignoz {
		return []string{"signoz-telemetrystore-migrator"}
	}
	return nil
}

func expectedComposeVolumes(target string) []string {
	switch target {
	case TargetOtelLGTM:
		return []string{"lgtm-data"}
	case TargetSignoz:
		return []string{"zookeeper-data", "clickhouse-data", "signoz-data"}
	default:
		return nil
	}
}

func volumeMeasureImage(target string) string {
	switch target {
	case TargetOtelLGTM:
		return ImageOtelLGTM
	case TargetSignoz:
		return ImageClickhouse
	default:
		return ""
	}
}

func otelLGTMImages() []string { return []string{ImageOtelLGTM} }

func signozImages() []string {
	return []string{ImageSignoz, ImageCollector, ImageClickhouse, ImageZookeeper}
}

func sabiDurability(sync string) string {
	return "wal-sync-" + sync
}

func embeddedConfigHashes(target string) (map[string]string, error) {
	dir := "envfiles/" + target
	if _, err := fs.ReadDir(envFS, dir); err != nil {
		return nil, err
	}
	out := make(map[string]string)
	var walk func(rel string) error
	walk = func(rel string) error {
		path := dir
		if rel != "" {
			path = dir + "/" + rel
		}
		entries, err := fs.ReadDir(envFS, path)
		if err != nil {
			return err
		}
		for _, e := range entries {
			child := e.Name()
			if rel != "" {
				child = rel + "/" + e.Name()
			}
			if e.IsDir() {
				if err := walk(child); err != nil {
					return err
				}
				continue
			}
			data, err := envFS.ReadFile(dir + "/" + child)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			out[child] = hex.EncodeToString(sum[:])
		}
		return nil
	}
	if err := walk(""); err != nil {
		return nil, err
	}
	return out, nil
}

func envTemplate(name string) (*template.Template, error) {
	data, err := envFS.ReadFile(name)
	if err != nil {
		return nil, err
	}
	return template.New(name).Option("missingkey=error").Parse(string(data))
}

// materializeOtelLGTMConfigs writes the embedded otel-lgtm collector and Tempo
// configs into envDir. They match upstream docker-otel-lgtm v0.44.0 and are
// mounted at the documented customization paths.
func materializeOtelLGTMConfigs(envDir string) error {
	files := []struct {
		src  string
		dst  string
		mode fs.FileMode
	}{
		{"envfiles/otel-lgtm/otelcol-config.yaml", "otel-lgtm/otelcol-config.yaml", 0o644},
		{"envfiles/otel-lgtm/tempo-config.yaml", "otel-lgtm/tempo-config.yaml", 0o644},
	}
	for _, f := range files {
		data, err := envFS.ReadFile(f.src)
		if err != nil {
			return err
		}
		dst := filepath.Join(envDir, filepath.FromSlash(f.dst))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, f.mode); err != nil {
			return err
		}
	}
	return nil
}

// materializeSignozConfigs writes the embedded SigNoz configs into envDir.
func materializeSignozConfigs(envDir string) error {
	files := []struct {
		src  string
		dst  string
		mode fs.FileMode
	}{
		{"envfiles/signoz/otel-collector-config.yaml", "signoz/otel-collector-config.yaml", 0o644},
		{"envfiles/signoz/otel-collector-opamp-config.yaml", "signoz/otel-collector-opamp-config.yaml", 0o644},
		{"envfiles/signoz/clickhouse/config.xml", "clickhouse/config.xml", 0o644},
		{"envfiles/signoz/clickhouse/users.xml", "clickhouse/users.xml", 0o644},
		{"envfiles/signoz/clickhouse/custom-function.xml", "clickhouse/custom-function.xml", 0o644},
		{"envfiles/signoz/clickhouse/cluster.xml", "clickhouse/cluster.xml", 0o644},
		{"envfiles/signoz/clickhouse/user_scripts/histogramQuantile", "clickhouse/user_scripts/histogramQuantile", 0o755},
	}
	for _, f := range files {
		data, err := envFS.ReadFile(f.src)
		if err != nil {
			return err
		}
		dst := filepath.Join(envDir, filepath.FromSlash(f.dst))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, f.mode); err != nil {
			return err
		}
	}
	return nil
}

type composePorts struct {
	HTTP            int
	GRPC            int
	Tempo           int
	CollectorHealth int
	Grafana         int
	Loki            int
	Prometheus      int
	Pyroscope       int
	ClickHouse      int
	Signoz          int
}

type composeData struct {
	Project         string
	RunDir          string
	EnvDir          string
	DataDir         string
	ImageOtelLGTM   string
	ImageSignoz     string
	ImageCollector  string
	ImageClickhouse string
	ImageZookeeper  string
	Ports           composePorts
}

func renderCompose(target string, data composeData) ([]byte, error) {
	path := "envfiles/" + target + "/compose.yaml.tmpl"
	data.RunDir = filepath.ToSlash(data.RunDir)
	data.EnvDir = filepath.ToSlash(data.EnvDir)
	data.DataDir = filepath.ToSlash(data.DataDir)
	tmpl, err := envTemplate(path)
	if err != nil {
		return nil, err
	}
	var b strings.Builder
	if err := tmpl.Execute(&b, data); err != nil {
		return nil, fmt.Errorf("render %s compose: %w", target, err)
	}
	return []byte(b.String()), nil
}
