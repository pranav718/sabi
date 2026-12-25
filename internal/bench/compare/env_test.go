package compare

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPinnedImagesHaveDigests(t *testing.T) {
	images := map[string]string{
		"otel-lgtm":  ImageOtelLGTM,
		"signoz":     ImageSignoz,
		"collector":  ImageCollector,
		"clickhouse": ImageClickhouse,
		"zookeeper":  ImageZookeeper,
	}
	for name, image := range images {
		if !strings.Contains(image, "@sha256:") {
			t.Errorf("%s image is not pinned by digest: %q", name, image)
		}
		parts := strings.SplitN(image, "@sha256:", 2)
		if parts[0] == "" || len(parts[1]) != 64 {
			t.Errorf("%s image has malformed pin: %q", name, image)
		}
	}
}

func TestEmbeddedConfigHashesCoverTargetFiles(t *testing.T) {
	cases := map[string][]string{
		TargetOtelLGTM: {"compose.yaml.tmpl", "otelcol-config.yaml", "tempo-config.yaml"},
		TargetSignoz: {
			"compose.yaml.tmpl", "otel-collector-config.yaml", "otel-collector-opamp-config.yaml",
			"clickhouse/config.xml", "clickhouse/users.xml", "clickhouse/custom-function.xml",
			"clickhouse/cluster.xml", "clickhouse/user_scripts/histogramQuantile",
		},
	}
	for target, wantFiles := range cases {
		hashes, err := embeddedConfigHashes(target)
		if err != nil {
			t.Fatalf("%s hashes: %v", target, err)
		}
		for _, f := range wantFiles {
			if h := hashes[f]; len(h) != 64 {
				t.Errorf("%s missing config hash for %s: %q", target, f, h)
			}
		}
	}
	if _, err := embeddedConfigHashes("missing"); err == nil {
		t.Fatal("expected error for missing target")
	}
}

func TestMaterializeOtelLGTMConfigs(t *testing.T) {
	dir := t.TempDir()
	if err := materializeOtelLGTMConfigs(dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"otelcol-config.yaml", "tempo-config.yaml"} {
		got, err := os.ReadFile(filepath.Join(dir, "otel-lgtm", name))
		if err != nil {
			t.Fatalf("read materialized %s: %v", name, err)
		}
		want, err := envFS.ReadFile("envfiles/otel-lgtm/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("%s content differs from embedded file", name)
		}
		info, err := os.Stat(filepath.Join(dir, "otel-lgtm", name))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Errorf("%s mode=%o, want 644", name, info.Mode().Perm())
		}
	}
	tempoData, err := os.ReadFile(filepath.Join(dir, "otel-lgtm", "tempo-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(tempoData), "max_traces_per_user: 0") {
		t.Errorf("tempo-config.yaml must disable the 10k active trace cap:\n%s", string(tempoData))
	}
}

func TestMaterializeSignozConfigs(t *testing.T) {
	dir := t.TempDir()
	if err := materializeSignozConfigs(dir); err != nil {
		t.Fatal(err)
	}
	wantFiles := []string{
		"signoz/otel-collector-config.yaml", "signoz/otel-collector-opamp-config.yaml",
		"clickhouse/config.xml", "clickhouse/users.xml", "clickhouse/custom-function.xml",
		"clickhouse/cluster.xml", "clickhouse/user_scripts/histogramQuantile",
	}
	for _, f := range wantFiles {
		p := filepath.Join(dir, filepath.FromSlash(f))
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s not materialized: %v", f, err)
		}
	}
	info, err := os.Stat(filepath.Join(dir, "clickhouse", "user_scripts", "histogramQuantile"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Errorf("histogramQuantile stub is not executable: %o", info.Mode().Perm())
	}
}

func TestRenderComposeMountsPinnedConfigs(t *testing.T) {
	ports := composePorts{
		HTTP: 1001, GRPC: 1002, Tempo: 1003, CollectorHealth: 1004, Grafana: 1005,
		Loki: 1006, Prometheus: 1007, Pyroscope: 1008, ClickHouse: 1009, Signoz: 1010,
	}
	data := composeData{
		Project: "sabicmp-test", RunDir: "/tmp/run", EnvDir: "/tmp/run/env", DataDir: "/tmp/run/data",
		ImageOtelLGTM: ImageOtelLGTM, ImageSignoz: ImageSignoz, ImageCollector: ImageCollector,
		ImageClickhouse: ImageClickhouse, ImageZookeeper: ImageZookeeper, Ports: ports,
	}
	otel, err := renderCompose(TargetOtelLGTM, data)
	if err != nil {
		t.Fatal(err)
	}
	otelText := string(otel)
	for _, want := range []string{
		"image: " + ImageOtelLGTM,
		"127.0.0.1:1001:4318", "127.0.0.1:1002:4317",
		"/tmp/run/env/otel-lgtm/otelcol-config.yaml:/otel-lgtm/otelcol-config.yaml:ro",
		"/tmp/run/env/otel-lgtm/tempo-config.yaml:/otel-lgtm/tempo-config.yaml:ro",
		"lgtm-data:/data",
	} {
		if !strings.Contains(otelText, want) {
			t.Errorf("otel-lgtm compose missing %q:\n%s", want, otelText)
		}
	}

	signoz, err := renderCompose(TargetSignoz, data)
	if err != nil {
		t.Fatal(err)
	}
	signozText := string(signoz)
	for _, want := range []string{
		"image: " + ImageZookeeper, "image: " + ImageClickhouse,
		"image: " + ImageCollector, "image: " + ImageSignoz,
		"127.0.0.1:1009:8123", "127.0.0.1:1010:8080",
		"127.0.0.1:1001:4318", "127.0.0.1:1002:4317", "127.0.0.1:1004:13133",
		"/tmp/run/env/signoz/otel-collector-config.yaml:/etc/otel-collector-config.yaml:ro",
		"/tmp/run/env/clickhouse/config.xml:/etc/clickhouse-server/config.xml:ro",
		"/tmp/run/env/clickhouse/user_scripts:/etc/clickhouse-server/user_scripts:ro",
		"zookeeper-data:/bitnami/zookeeper",
		"clickhouse-data:/var/lib/clickhouse",
		"signoz-data:/var/lib/signoz",
	} {
		if !strings.Contains(signozText, want) {
			t.Errorf("signoz compose missing %q:\n%s", want, signozText)
		}
	}
	if _, err := renderCompose("missing", data); err == nil {
		t.Fatal("expected error for unknown target")
	}
}
