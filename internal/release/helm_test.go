package release_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"text/template"
	"time"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/model"
)

type helmContext struct {
	Chart    map[string]any
	Release  map[string]any
	Values   map[string]any
	Template map[string]string
}

func loadHelmChart(t *testing.T, root string) (*yamlNode, map[string]any, map[string]string) {
	t.Helper()
	chartDir := filepath.Join(root, "deploy", "helm", "sabi")
	chartBytes, err := os.ReadFile(filepath.Join(chartDir, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	chartDoc, err := parseSimpleYAML(string(chartBytes))
	if err != nil {
		t.Fatalf("parse Chart.yaml: %v", err)
	}
	chartMap := yamlNodeToAny(chartDoc).(map[string]any)

	valuesBytes, err := os.ReadFile(filepath.Join(chartDir, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	valuesDoc, err := parseSimpleYAML(string(valuesBytes))
	if err != nil {
		t.Fatalf("parse values.yaml: %v", err)
	}
	valuesMap := yamlNodeToAny(valuesDoc).(map[string]any)

	tplDir := filepath.Join(chartDir, "templates")
	entries, err := os.ReadDir(tplDir)
	if err != nil {
		t.Fatal(err)
	}
	tpls := make(map[string]string)
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(tplDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		tpls[e.Name()] = string(b)
	}
	return chartDoc, map[string]any{"chart": chartMap, "values": valuesMap}, tpls
}

func yamlNodeToAny(n *yamlNode) any {
	switch n.kind {
	case yamlScalar:
		switch n.scalar {
		case "true":
			return true
		case "false":
			return false
		}
		if i, err := strconv.ParseInt(n.scalar, 10, 64); err == nil {
			return i
		}
		return n.scalar
	case yamlSeq:
		out := make([]any, 0, len(n.seq))
		for _, item := range n.seq {
			out = append(out, yamlNodeToAny(item))
		}
		return out
	case yamlMap:
		out := make(map[string]any, len(n.m))
		for k, v := range n.m {
			out[k] = yamlNodeToAny(v)
		}
		return out
	default:
		return nil
	}
}

func deepCopyAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = deepCopyAny(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = deepCopyAny(val)
		}
		return out
	default:
		return x
	}
}

func mergeMaps(dst, src map[string]any) map[string]any {
	for k, v := range src {
		if sm, ok := v.(map[string]any); ok {
			if dm, ok := dst[k].(map[string]any); ok {
				dst[k] = mergeMaps(dm, sm)
				continue
			}
		}
		dst[k] = deepCopyAny(v)
	}
	return dst
}

func renderHelmTemplates(t *testing.T, chartMeta map[string]any, tpls map[string]string, releaseName string, overrides map[string]any) map[string]string {
	t.Helper()
	chart := deepCopyAny(chartMeta["chart"]).(map[string]any)
	// Normalize Chart.yaml keys to Helm's camelCase fields.
	if v, ok := chart["appVersion"]; ok {
		chart["AppVersion"] = v
	}
	if v, ok := chart["name"]; ok {
		chart["Name"] = v
	}
	if v, ok := chart["version"]; ok {
		chart["Version"] = v
	}
	values := deepCopyAny(chartMeta["values"]).(map[string]any)
	if overrides != nil {
		values = mergeMaps(values, overrides)
	}

	var root *template.Template
	funcs := template.FuncMap{
		"include": func(name string, data any) (string, error) {
			var buf strings.Builder
			if err := root.ExecuteTemplate(&buf, name, data); err != nil {
				return "", err
			}
			return buf.String(), nil
		},
		"default": func(d, v any) any {
			if v == nil {
				return d
			}
			if s, ok := v.(string); ok && s == "" {
				return d
			}
			return v
		},
		"trunc": func(n int, s string) string {
			if len(s) <= n {
				return s
			}
			return s[:n]
		},
		"trimSuffix": func(suffix, s string) string {
			return strings.TrimSuffix(s, suffix)
		},
		"contains": func(sub, s string) bool {
			return strings.Contains(s, sub)
		},
		"replace": func(old, newStr, s string) string {
			return strings.ReplaceAll(s, old, newStr)
		},
		"quote": func(v any) string {
			return strconv.Quote(fmt.Sprint(v))
		},
		"indent": func(spaces int, s string) string {
			pad := strings.Repeat(" ", spaces)
			lines := strings.Split(s, "\n")
			for i, l := range lines {
				if l != "" || i < len(lines)-1 {
					lines[i] = pad + l
				}
			}
			return strings.Join(lines, "\n")
		},
		"nindent": func(spaces int, s string) string {
			pad := strings.Repeat(" ", spaces)
			lines := strings.Split(s, "\n")
			for i, l := range lines {
				lines[i] = pad + l
			}
			return "\n" + strings.Join(lines, "\n")
		},
		"toYaml": func(v any) (string, error) {
			return marshalSimpleYAML(v, 0)
		},
		"dict": func(kv ...any) (map[string]any, error) {
			if len(kv)%2 != 0 {
				return nil, fmt.Errorf("dict requires even args")
			}
			m := make(map[string]any, len(kv)/2)
			for i := 0; i < len(kv); i += 2 {
				m[fmt.Sprint(kv[i])] = kv[i+1]
			}
			return m, nil
		},
		"set": func(d map[string]any, key string, val any) map[string]any {
			d[key] = val
			return d
		},
		"deepCopy": func(v any) any {
			return deepCopyAny(v)
		},
		"mergeOverwrite": func(dst map[string]any, src map[string]any) map[string]any {
			return mergeMaps(dst, src)
		},
		"toPrettyJson": func(v any) (string, error) {
			b, err := json.MarshalIndent(v, "", "  ")
			if err != nil {
				return "", err
			}
			return string(b), nil
		},
		"sha256sum": func(s string) string {
			sum := sha256.Sum256([]byte(s))
			return hex.EncodeToString(sum[:])
		},
		"int64": func(v any) int64 {
			switch x := v.(type) {
			case int:
				return int64(x)
			case int64:
				return x
			case float64:
				return int64(x)
			case string:
				n, _ := strconv.ParseInt(x, 10, 64)
				return n
			default:
				return 0
			}
		},
	}

	root = template.New("helm").Funcs(funcs)
	for name, content := range tpls {
		if _, err := root.New("templates/" + name).Parse(content); err != nil {
			t.Fatalf("parse template %s: %v", name, err)
		}
	}

	rendered := make(map[string]string, len(tpls))
	for name := range tpls {
		if strings.HasPrefix(name, "_") {
			continue
		}
		ctx := helmContext{
			Chart: chart,
			Release: map[string]any{
				"Name":    releaseName,
				"Service": "Helm",
			},
			Values:   values,
			Template: map[string]string{"BasePath": "templates"},
		}
		var buf strings.Builder
		if err := root.ExecuteTemplate(&buf, "templates/"+name, ctx); err != nil {
			t.Fatalf("execute template %s: %v", name, err)
		}
		rendered[name] = buf.String()
	}
	return rendered
}

func marshalSimpleYAML(v any, indent int) (string, error) {
	pad := strings.Repeat(" ", indent)
	switch x := v.(type) {
	case map[string]any:
		if len(x) == 0 {
			return "{}", nil
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		// Deterministic key order matching Helm's sorted map YAML output.
		sortStrings(keys)
		var lines []string
		for _, k := range keys {
			val := x[k]
			switch val.(type) {
			case map[string]any, []any:
				if m, ok := val.(map[string]any); ok && len(m) == 0 {
					lines = append(lines, fmt.Sprintf("%s%s: {}", pad, k))
					continue
				}
				if s, ok := val.([]any); ok && len(s) == 0 {
					lines = append(lines, fmt.Sprintf("%s%s: []", pad, k))
					continue
				}
				sub, err := marshalSimpleYAML(val, indent+2)
				if err != nil {
					return "", err
				}
				lines = append(lines, fmt.Sprintf("%s%s:\n%s", pad, k, sub))
			default:
				lines = append(lines, fmt.Sprintf("%s%s: %s", pad, k, formatYAMLScalar(val)))
			}
		}
		return strings.Join(lines, "\n"), nil
	case []any:
		if len(x) == 0 {
			return "[]", nil
		}
		var lines []string
		for _, item := range x {
			lines = append(lines, fmt.Sprintf("%s- %s", pad, formatYAMLScalar(item)))
		}
		return strings.Join(lines, "\n"), nil
	default:
		return formatYAMLScalar(v), nil
	}
}

func sortStrings(ss []string) {
	for i := 1; i < len(ss); i++ {
		for j := i; j > 0 && ss[j] < ss[j-1]; j-- {
			ss[j], ss[j-1] = ss[j-1], ss[j]
		}
	}
}

func formatYAMLScalar(v any) string {
	switch x := v.(type) {
	case string:
		if x == "true" || x == "false" || x == "null" || x == "" || strings.ContainsAny(x, ":#{}[]&*!|>'\"%@`") {
			return strconv.Quote(x)
		}
		if _, err := strconv.ParseInt(x, 10, 64); err == nil {
			return strconv.Quote(x)
		}
		return x
	case bool, int, int64, float64:
		return fmt.Sprint(x)
	default:
		return strconv.Quote(fmt.Sprint(v))
	}
}

func TestHelmChartMatrix(t *testing.T) {
	root := repoRoot(t)
	bin := sabiBinary(t)
	serveFlags := flagNamesFromHelp(t, bin, "serve")
	chartDoc, chartMeta, tpls := loadHelmChart(t, root)

	if chartDoc.m["apiVersion"].stringVal() != "v2" {
		t.Fatalf("Chart.yaml apiVersion = %q, want v2", chartDoc.m["apiVersion"].stringVal())
	}

	alertsRaw, err := os.ReadFile(filepath.Join(root, "deploy", "alerts.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	var exampleAlerts struct {
		Rules []any `json:"rules"`
	}
	if err := json.Unmarshal(alertsRaw, &exampleAlerts); err != nil {
		t.Fatal(err)
	}

	// 1. Default persistence enabled.
	def := renderHelmTemplates(t, chartMeta, tpls, "my-sabi", nil)
	dep := mustParseYAML(t, "default deployment.yaml", def["deployment.yaml"])
	pvc := mustParseYAML(t, "default pvc.yaml", def["pvc.yaml"])
	svc := mustParseYAML(t, "default service.yaml", def["service.yaml"])
	sa := mustParseYAML(t, "default serviceaccount.yaml", def["serviceaccount.yaml"])
	if dep.m["kind"].stringVal() != "Deployment" || pvc.m["kind"].stringVal() != "PersistentVolumeClaim" ||
		svc.m["kind"].stringVal() != "Service" || sa.m["kind"].stringVal() != "ServiceAccount" {
		t.Fatal("unexpected default resource kinds")
	}
	if s, _ := dep.getPath("spec", "strategy", "type"); s.stringVal() != "Recreate" {
		t.Fatalf("deployment strategy.type = %q, want Recreate", s.stringVal())
	}
	if r, _ := dep.getPath("spec", "template", "spec", "securityContext", "runAsNonRoot"); r.stringVal() != "true" {
		t.Fatal("expected runAsNonRoot: true")
	}
	if ro, _ := dep.getPath("spec", "template", "spec", "containers"); ro == nil || len(ro.seq) != 1 {
		t.Fatal("expected single sabi container")
	} else {
		c := ro.seq[0]
		if v, _ := c.getPath("securityContext", "readOnlyRootFilesystem"); v.stringVal() != "true" {
			t.Fatal("expected readOnlyRootFilesystem: true")
		}
		if args, ok := c.get("args"); ok {
			for _, a := range args.seq[1:] {
				if name, isFlag := flagNameFromArg(a.stringVal()); isFlag && !serveFlags[name] {
					t.Fatalf("Helm deployment uses unknown sabi serve flag %q", name)
				}
			}
		}
	}
	if strings.TrimSpace(def["servicemonitor.yaml"]) != "" {
		t.Fatal("expected no ServiceMonitor by default")
	}
	if !strings.Contains(def["NOTES.txt"], "http://127.0.0.1:8080/healthz") {
		t.Fatalf("default NOTES.txt should use http://, got:\n%s", def["NOTES.txt"])
	}

	// 2. Persistence disabled -> emptyDir, no PVC.
	noPersist := renderHelmTemplates(t, chartMeta, tpls, "my-sabi", map[string]any{
		"persistence": map[string]any{"enabled": false},
	})
	if strings.TrimSpace(noPersist["pvc.yaml"]) != "" {
		t.Fatalf("expected empty pvc.yaml when persistence disabled, got:\n%s", noPersist["pvc.yaml"])
	}
	depNP := mustParseYAML(t, "no-persist deployment.yaml", noPersist["deployment.yaml"])
	if !hasVolumeEmptyDir(depNP, "data") {
		t.Fatal("expected emptyDir data volume when persistence disabled")
	}

	// 3. Full matrix: TLS + Auth + ServiceMonitor + Alerts + S3 secret quoting.
	full := renderHelmTemplates(t, chartMeta, tpls, "prod-sabi", map[string]any{
		"tls":  map[string]any{"existingSecret": "sabi-tls-secret"},
		"auth": map[string]any{"existingSecret": "sabi-auth-secret", "tokenKey": "token"},
		"metrics": map[string]any{
			"scrapeAnnotations": true,
			"serviceMonitor": map[string]any{
				"enabled": true,
				"labels":  map[string]any{"release": "prom"},
				"tlsConfig": map[string]any{
					"caFile": "/etc/prom/ca.crt",
				},
			},
		},
		"alerts": map[string]any{
			"enabled": true,
			"rules":   exampleAlerts.Rules,
		},
		"sabi": map[string]any{
			"s3": map[string]any{
				"bucket":         "sabi-cold",
				"region":         "us-east-1",
				"existingSecret": "12345",
				"accessKeyKey":   "access-key.id",
				"secretKeyKey":   "true",
			},
		},
	})
	depFull := mustParseYAML(t, "full deployment.yaml", full["deployment.yaml"])
	c := depFull.m["spec"].m["template"].m["spec"].m["containers"].seq[0]
	gotArgs := make([]string, 0, len(c.m["args"].seq))
	for _, a := range c.m["args"].seq {
		gotArgs = append(gotArgs, a.stringVal())
	}
	for _, want := range []string{
		"--tls-cert=/etc/sabi-tls/tls.crt",
		"--tls-key=/etc/sabi-tls/tls.key",
		"--alerts-config=/etc/sabi/alerts.json",
		"--s3-bucket=sabi-cold",
		"--s3-region=us-east-1",
	} {
		if !containsString(gotArgs, want) {
			t.Fatalf("full deployment missing arg %q (got %v)", want, gotArgs)
		}
	}
	for _, arg := range gotArgs[1:] {
		if name, isFlag := flagNameFromArg(arg); isFlag && !serveFlags[name] {
			t.Fatalf("full Helm deployment uses unknown sabi serve flag %q", name)
		}
	}

	// Verify S3 secret names/keys are properly quoted in raw YAML.
	for _, quoted := range []string{`name: "12345"`, `key: "access-key.id"`, `key: "true"`} {
		if !strings.Contains(full["deployment.yaml"], quoted) {
			t.Fatalf("expected quoted secretKeyRef %s in deployment.yaml:\n%s", quoted, full["deployment.yaml"])
		}
	}

	// Verify probes switched to HTTPS while keeping unauthenticated /healthz.
	for _, probe := range []string{"readinessProbe", "livenessProbe"} {
		scheme, _ := c.getPath(probe, "httpGet", "scheme")
		path, _ := c.getPath(probe, "httpGet", "path")
		if scheme.stringVal() != "HTTPS" || path.stringVal() != "/healthz" {
			t.Fatalf("%s = (%s, %s), want (HTTPS, /healthz)", probe, scheme.stringVal(), path.stringVal())
		}
	}

	// Verify pod annotations include checksum/alerts and prometheus.io/scheme: https.
	ann, _ := depFull.getPath("spec", "template", "metadata", "annotations")
	if ann.m["prometheus.io/scheme"].stringVal() != "https" || ann.m["prometheus.io/path"].stringVal() != "/metrics" {
		t.Fatalf("unexpected prometheus annotations: %+v", ann.m)
	}
	if _, ok := ann.get("checksum/alerts"); !ok {
		t.Fatal("missing checksum/alerts pod annotation")
	}

	// Verify ServiceMonitor targets /metrics with https and Bearer auth.
	sm := mustParseYAML(t, "servicemonitor.yaml", full["servicemonitor.yaml"])
	if sm.m["apiVersion"].stringVal() != "monitoring.coreos.com/v1" || sm.m["kind"].stringVal() != "ServiceMonitor" {
		t.Fatal("unexpected ServiceMonitor header")
	}
	ep := sm.m["spec"].m["endpoints"].seq[0]
	if ep.m["path"].stringVal() != "/metrics" || ep.m["scheme"].stringVal() != "https" {
		t.Fatalf("unexpected ServiceMonitor endpoint: %+v", ep.m)
	}
	if authType, _ := ep.getPath("authorization", "type"); authType.stringVal() != "Bearer" {
		t.Fatalf("ServiceMonitor authorization.type = %q, want Bearer", authType.stringVal())
	}

	// Verify ConfigMap alerts.json parses cleanly through alerts.ParseConfig.
	cm := mustParseYAML(t, "configmap-alerts.yaml", full["configmap-alerts.yaml"])
	alertsJSON := cm.m["data"].m["alerts.json"].stringVal()
	parsedRules, err := alerts.ParseConfig([]byte(alertsJSON))
	if err != nil || len(parsedRules) != len(exampleAlerts.Rules) {
		t.Fatalf("ConfigMap alerts.json failed alerts.ParseConfig: len=%d err=%v\n%s", len(parsedRules), err, alertsJSON)
	}

	// Verify NOTES.txt switches to https:// when TLS is enabled.
	if !strings.Contains(full["NOTES.txt"], "https://127.0.0.1:8080/healthz") ||
		!strings.Contains(full["NOTES.txt"], "https://prod-sabi:4318") {
		t.Fatalf("TLS NOTES.txt should use https://, got:\n%s", full["NOTES.txt"])
	}

	// Verify helm CLI lint/template if available.
	if helmPath, err := exec.LookPath("helm"); err == nil {
		chartDir := filepath.Join(root, "deploy", "helm", "sabi")
		lintOut, err := exec.Command(helmPath, "lint", chartDir).CombinedOutput()
		if err != nil {
			t.Fatalf("helm lint failed: %v\n%s", err, lintOut)
		}
		tmplOut, err := exec.Command(helmPath, "template", "prod-sabi", chartDir,
			"--set", "tls.existingSecret=sabi-tls-secret",
			"--set", "auth.existingSecret=sabi-auth-secret",
			"--set", "metrics.serviceMonitor.enabled=true").CombinedOutput()
		if err != nil {
			t.Fatalf("helm template failed: %v\n%s", err, tmplOut)
		}
		docs, err := parseYAMLDocuments(string(tmplOut))
		if err != nil || len(docs) < 4 {
			t.Fatalf("helm template output invalid: docs=%d err=%v", len(docs), err)
		}
	} else {
		t.Log("helm CLI not on PATH; validated chart templates via Go renderer and live binary check")
	}
}

func TestHelmFlagsLiveTLSAuthMonitoringAndRestart(t *testing.T) {
	bin := sabiBinary(t)
	root := repoRoot(t)
	certPath, keyPath, _, tlsCfg := makeSelfSignedTLS(t)
	alertsPath := filepath.Join(root, "deploy", "alerts.example.json")
	dataDir := t.TempDir()
	const token = "helm-smoke-bearer-token"
	env := []string{"SABI_AUTH_TOKEN=" + token}

	// Render deploy/helm/sabi/templates/deployment.yaml with TLS, auth, and alerts
	// enabled, then run the compiled binary with those exact rendered flags
	// (remapping only container mount paths and listener addresses for local ports).
	_, chartMeta, tpls := loadHelmChart(t, root)
	alertsRaw, err := os.ReadFile(alertsPath)
	if err != nil {
		t.Fatal(err)
	}
	var exampleAlerts struct {
		Rules []any `json:"rules"`
	}
	if err := json.Unmarshal(alertsRaw, &exampleAlerts); err != nil {
		t.Fatal(err)
	}
	rendered := renderHelmTemplates(t, chartMeta, tpls, "live-sabi", map[string]any{
		"tls":  map[string]any{"existingSecret": "sabi-tls-secret"},
		"auth": map[string]any{"existingSecret": "sabi-auth-secret", "tokenKey": "token"},
		"alerts": map[string]any{
			"enabled": true,
			"rules":   exampleAlerts.Rules,
		},
	})
	dep := mustParseYAML(t, "live deployment.yaml", rendered["deployment.yaml"])
	container := dep.m["spec"].m["template"].m["spec"].m["containers"].seq[0]
	var helmArgs []string
	for _, node := range container.m["args"].seq[1:] {
		arg := node.stringVal()
		switch {
		case strings.HasPrefix(arg, "--data-dir="),
			strings.HasPrefix(arg, "--api-addr="),
			strings.HasPrefix(arg, "--otlp-grpc-addr="),
			strings.HasPrefix(arg, "--otlp-http-addr="):
			continue
		case arg == "--tls-cert=/etc/sabi-tls/tls.crt":
			helmArgs = append(helmArgs, "--tls-cert="+certPath)
		case arg == "--tls-key=/etc/sabi-tls/tls.key":
			helmArgs = append(helmArgs, "--tls-key="+keyPath)
		case arg == "--alerts-config=/etc/sabi/alerts.json":
			helmArgs = append(helmArgs, "--alerts-config="+alertsPath)
		default:
			helmArgs = append(helmArgs, arg)
		}
	}
	if !containsString(helmArgs, "--tls-cert="+certPath) ||
		!containsString(helmArgs, "--tls-key="+keyPath) ||
		!containsString(helmArgs, "--alerts-config="+alertsPath) {
		t.Fatalf("rendered Helm args missing expected TLS/alerts flags: %v", helmArgs)
	}

	srv := startSabiServe(t, bin, dataDir, env, helmArgs...)
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsCfg},
	}
	defer client.CloseIdleConnections()

	// Readiness/liveness probe over HTTPS without auth must succeed.
	waitHealthz(t, client, srv.apiURL(true))

	// /metrics over HTTPS enforces Bearer auth (matching ServiceMonitor configuration).
	if code, _, _ := doAuthGET(t, client, srv.apiURL(true)+"/metrics", ""); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated HTTPS /metrics: got %d, want 401", code)
	}
	if code, _, _ := doAuthGET(t, client, srv.apiURL(true)+"/metrics", "bad-token"); code != http.StatusUnauthorized {
		t.Fatalf("wrong-token HTTPS /metrics: got %d, want 401", code)
	}
	code, metricsBody, _ := doAuthGET(t, client, srv.apiURL(true)+"/metrics", token)
	if code != http.StatusOK || !strings.Contains(string(metricsBody), "sabi_") {
		t.Fatalf("authenticated HTTPS /metrics: status=%d len=%d", code, len(metricsBody))
	}

	// Ingest a checkout trace over HTTPS OTLP/HTTP with Bearer auth.
	tid := model.TraceID{0xbe, 0xef, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e}
	if code := sendOTLPTracesHTTP(t, client, srv.otlpHTTPURL(true), token, buildCheckoutTraceRequest(tid, 3, time.Now().UTC().Add(-2*time.Second))); code != http.StatusOK {
		t.Fatalf("HTTPS OTLP/HTTP ingest: got %d, want 200", code)
	}

	// Restart (Recreate strategy) on the same persistent directory and confirm readback.
	srv.stopGraceful(t)
	restarted := startSabiServe(t, bin, dataDir, env, helmArgs...)
	waitHealthz(t, client, restarted.apiURL(true))

	code, body, _ := doAuthGET(t, client, restarted.apiURL(true)+"/api/traces/"+tid.String(), token)
	if code != http.StatusOK || !strings.Contains(string(body), "POST /checkout") || !strings.Contains(string(body), "SELECT item") {
		t.Fatalf("post-restart HTTPS trace readback: status=%d body=%s", code, body)
	}

	restarted.stopGraceful(t)
}

func mustParseYAML(t *testing.T, label, src string) *yamlNode {
	t.Helper()
	doc, err := parseSimpleYAML(src)
	if err != nil {
		t.Fatalf("parse %s: %v\n%s", label, err, src)
	}
	return doc
}

func hasVolumeEmptyDir(dep *yamlNode, name string) bool {
	vols, ok := dep.getPath("spec", "template", "spec", "volumes")
	if !ok {
		return false
	}
	for _, v := range vols.seq {
		if v.m["name"].stringVal() == name {
			if _, ok := v.get("emptyDir"); ok {
				return true
			}
		}
	}
	return false
}

func containsString(ss []string, want string) bool {
	for _, s := range ss {
		if s == want {
			return true
		}
	}
	return false
}
