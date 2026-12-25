package release_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/pranav718/sabi/internal/model"
)

const (
	testBuildVersion = "v0.1.0-smoke"
	testBuildCommit  = "abc1234"
	testBuildDate    = "2026-12-25T12:00:00Z"
)

var (
	buildOnce   sync.Once
	builtBinDir string
	builtBin    string
	buildErr    error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if builtBinDir != "" {
		_ = os.RemoveAll(builtBinDir)
	}
	os.Exit(code)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to resolve caller path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func sabiBinary(t *testing.T) string {
	t.Helper()
	root := repoRoot(t)
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "sabi-release-bin-*")
		if err != nil {
			buildErr = err
			return
		}
		builtBinDir = dir
		bin := filepath.Join(dir, "sabi")
		ldflags := fmt.Sprintf("-s -w -X main.version=%s -X main.commit=%s -X main.date=%s",
			testBuildVersion, testBuildCommit, testBuildDate)
		cmd := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-ldflags", ldflags, "-o", bin, "./cmd/sabi")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("build sabi binary: %w\n%s", err, out)
			return
		}
		builtBin = bin
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return builtBin
}

type runningServer struct {
	apiAddr  string
	grpcAddr string
	httpAddr string
	cmd      *exec.Cmd
	logs     *bytes.Buffer
	logsMu   sync.Mutex
	waitCh   chan error
	stopped  bool
}

func (s *runningServer) apiURL(tlsEnabled bool) string {
	if tlsEnabled {
		return "https://" + s.apiAddr
	}
	return "http://" + s.apiAddr
}

func (s *runningServer) otlpHTTPURL(tlsEnabled bool) string {
	if tlsEnabled {
		return "https://" + s.httpAddr
	}
	return "http://" + s.httpAddr
}

func (s *runningServer) logString() string {
	s.logsMu.Lock()
	defer s.logsMu.Unlock()
	return s.logs.String()
}

func (s *runningServer) stopGraceful(t *testing.T) {
	t.Helper()
	if s.stopped {
		return
	}
	s.stopped = true
	if err := s.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case err := <-s.waitCh:
		if err != nil {
			t.Fatalf("expected clean exit 0 on SIGTERM, got %v\nlogs:\n%s", err, s.logString())
		}
	case <-time.After(15 * time.Second):
		_ = s.cmd.Process.Kill()
		<-s.waitCh
		t.Fatalf("timed out waiting for SIGTERM shutdown\nlogs:\n%s", s.logString())
	}
}

func (s *runningServer) cleanup() {
	if s.stopped {
		return
	}
	s.stopped = true
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.waitCh:
	case <-time.After(5 * time.Second):
		_ = s.cmd.Process.Kill()
		<-s.waitCh
	}
}

func cleanChildEnv(extra []string) []string {
	base := os.Environ()
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if strings.HasPrefix(kv, "SABI_AUTH_TOKEN=") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

func startSabiServe(t *testing.T, bin string, dataDir string, env []string, extraArgs ...string) *runningServer {
	t.Helper()
	args := []string{
		"serve",
		"--data-dir", dataDir,
		"--api-addr", "127.0.0.1:0",
		"--otlp-grpc-addr", "127.0.0.1:0",
		"--otlp-http-addr", "127.0.0.1:0",
	}
	args = append(args, extraArgs...)

	cmd := exec.Command(bin, args...)
	cmd.Env = cleanChildEnv(env)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sabi serve: %v", err)
	}

	rs := &runningServer{
		cmd:    cmd,
		logs:   &bytes.Buffer{},
		waitCh: make(chan error, 1),
	}
	readyCh := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stderr)
		sentReady := false
		for scanner.Scan() {
			line := scanner.Text()
			rs.logsMu.Lock()
			rs.logs.WriteString(line)
			rs.logs.WriteByte('\n')
			rs.logsMu.Unlock()
			if !sentReady && strings.HasPrefix(line, "sabi api=") {
				sentReady = true
				readyCh <- line
			}
		}
		if !sentReady {
			close(readyCh)
		}
	}()
	go func() {
		rs.waitCh <- cmd.Wait()
	}()
	t.Cleanup(rs.cleanup)

	select {
	case line, ok := <-readyCh:
		if !ok {
			err := <-rs.waitCh
			rs.stopped = true
			t.Fatalf("sabi serve exited before ready: %v\nlogs:\n%s", err, rs.logString())
		}
		if _, err := fmt.Sscanf(line, "sabi api=%s otlp-grpc=%s otlp-http=%s", &rs.apiAddr, &rs.grpcAddr, &rs.httpAddr); err != nil {
			t.Fatalf("parse startup line %q: %v", line, err)
		}
	case <-time.After(15 * time.Second):
		rs.cleanup()
		t.Fatalf("timed out waiting for sabi serve ready\nlogs:\n%s", rs.logString())
	}
	return rs
}

func waitHealthz(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		res, err := client.Get(baseURL + "/healthz")
		if err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("healthz did not return 200 at %s", baseURL)
}

func runSabiCLI(t *testing.T, bin string, env []string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = cleanChildEnv(env)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func makeSelfSignedTLS(t *testing.T) (certPath, keyPath string, roots *x509.CertPool, tlsCfg *tls.Config) {
	t.Helper()
	srv := httptest.NewTLSServer(nil)
	defer srv.Close()
	cert := srv.Certificate()
	roots = x509.NewCertPool()
	roots.AddCert(cert)
	keyDER, err := x509.MarshalPKCS8PrivateKey(srv.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath = filepath.Join(dir, "tls.crt")
	keyPath = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	tlsCfg = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return certPath, keyPath, roots, tlsCfg
}

func buildCheckoutTraceRequest(traceID model.TraceID, dbCalls int, baseTime time.Time) *coltrace.ExportTraceServiceRequest {
	rootID := model.SpanID{0x01}
	totalDur := time.Duration(20+dbCalls*5) * time.Millisecond
	spans := make([]*tracev1.Span, 0, 1+dbCalls)
	spans = append(spans, &tracev1.Span{
		TraceId:           traceID[:],
		SpanId:            rootID[:],
		Name:              "POST /checkout",
		Kind:              tracev1.Span_SPAN_KIND_SERVER,
		StartTimeUnixNano: uint64(baseTime.UnixNano()),
		EndTimeUnixNano:   uint64(baseTime.Add(totalDur).UnixNano()),
		Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
	})
	for i := range dbCalls {
		var sid model.SpanID
		sid[0] = 0x10
		sid[7] = byte(i + 1)
		start := baseTime.Add(time.Duration(i*4+2) * time.Millisecond)
		end := start.Add(6 * time.Millisecond)
		spans = append(spans, &tracev1.Span{
			TraceId:           traceID[:],
			SpanId:            sid[:],
			ParentSpanId:      rootID[:],
			Name:              "SELECT item",
			Kind:              tracev1.Span_SPAN_KIND_CLIENT,
			StartTimeUnixNano: uint64(start.UnixNano()),
			EndTimeUnixNano:   uint64(end.UnixNano()),
			Attributes: []*commonv1.KeyValue{
				{Key: "db.system", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "postgres"}}},
			},
			Status: &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
		})
	}
	return &coltrace.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{
					{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
				},
			},
			ScopeSpans: []*tracev1.ScopeSpans{{
				Spans: spans,
			}},
		}},
	}
}

func sendOTLPTracesHTTP(t *testing.T, client *http.Client, url string, token string, req *coltrace.ExportTraceServiceRequest) int {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	httpReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/v1/traces", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

func doAuthGET(t *testing.T, client *http.Client, url string, token string) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, body, res.Header
}

// minimalYAMLNode parses the subset of block-style YAML used by Compose and Helm manifests.
type yamlNode struct {
	kind   yamlKind
	scalar string
	seq    []*yamlNode
	m      map[string]*yamlNode
	order  []string
}

type yamlKind int

const (
	yamlScalar yamlKind = iota
	yamlMap
	yamlSeq
)

func (n *yamlNode) get(key string) (*yamlNode, bool) {
	if n == nil || n.kind != yamlMap {
		return nil, false
	}
	v, ok := n.m[key]
	return v, ok
}

func (n *yamlNode) getPath(keys ...string) (*yamlNode, bool) {
	cur := n
	for _, k := range keys {
		var ok bool
		cur, ok = cur.get(k)
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

func (n *yamlNode) stringVal() string {
	if n == nil {
		return ""
	}
	return n.scalar
}

type yamlLine struct {
	indent  int
	content string
	lineNo  int
}

func parseSimpleYAML(src string) (*yamlNode, error) {
	var lines []yamlLine
	rawLines := strings.Split(src, "\n")
	for i, raw := range rawLines {
		raw = strings.TrimRight(raw, "\r")
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || trimmed == "---" || trimmed == "..." {
			continue
		}
		if strings.ContainsRune(raw[:len(raw)-len(strings.TrimLeft(raw, " \t"))], '\t') {
			return nil, fmt.Errorf("line %d: tabs not allowed for YAML indentation", i+1)
		}
		indent := len(raw) - len(strings.TrimLeft(raw, " "))
		content := stripYAMLComment(strings.TrimLeft(raw, " "))
		if strings.TrimSpace(content) == "" {
			continue
		}
		lines = append(lines, yamlLine{indent: indent, content: strings.TrimRight(content, " "), lineNo: i + 1})
	}
	if len(lines) == 0 {
		return &yamlNode{kind: yamlMap, m: map[string]*yamlNode{}}, nil
	}
	node, next, err := parseYAMLBlock(lines, 0, lines[0].indent)
	if err != nil {
		return nil, err
	}
	if next != len(lines) {
		return nil, fmt.Errorf("line %d: unexpected trailing YAML content %q", lines[next].lineNo, lines[next].content)
	}
	return node, nil
}

func stripYAMLComment(s string) string {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == '#' && !inSingle && !inDouble {
			if i == 0 || s[i-1] == ' ' {
				return s[:i]
			}
		}
	}
	return s
}

func parseYAMLScalar(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil
	}
	if strings.HasPrefix(s, "\"") {
		v, err := strconv.Unquote(s)
		if err != nil {
			return "", fmt.Errorf("invalid double-quoted scalar %s: %w", s, err)
		}
		return v, nil
	}
	if strings.HasPrefix(s, "'") && strings.HasSuffix(s, "'") && len(s) >= 2 {
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'"), nil
	}
	return s, nil
}

func splitYAMLKeyValue(s string) (key, val string, ok bool) {
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble && c == '\\' {
			escaped = true
			continue
		}
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if c == ':' && !inSingle && !inDouble {
			if i+1 == len(s) || s[i+1] == ' ' {
				return strings.TrimSpace(s[:i]), strings.TrimSpace(s[i+1:]), true
			}
		}
	}
	return "", "", false
}

func parseYAMLBlock(lines []yamlLine, idx, indent int) (*yamlNode, int, error) {
	if idx >= len(lines) {
		return &yamlNode{kind: yamlScalar}, idx, nil
	}
	if strings.HasPrefix(lines[idx].content, "- ") || lines[idx].content == "-" {
		return parseYAMLSeq(lines, idx, indent)
	}
	return parseYAMLMap(lines, idx, indent)
}

func parseYAMLSeq(lines []yamlLine, idx, indent int) (*yamlNode, int, error) {
	seq := &yamlNode{kind: yamlSeq}
	for idx < len(lines) && lines[idx].indent == indent {
		c := lines[idx].content
		if c != "-" && !strings.HasPrefix(c, "- ") {
			break
		}
		rest := ""
		if len(c) > 1 {
			rest = strings.TrimSpace(c[1:])
		}
		if rest == "" {
			idx++
			if idx < len(lines) && lines[idx].indent > indent {
				child, next, err := parseYAMLBlock(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				seq.seq = append(seq.seq, child)
				idx = next
			} else {
				seq.seq = append(seq.seq, &yamlNode{kind: yamlScalar})
			}
			continue
		}
		if k, v, ok := splitYAMLKeyValue(rest); ok {
			key, err := parseYAMLScalar(k)
			if err != nil {
				return nil, idx, fmt.Errorf("line %d: %w", lines[idx].lineNo, err)
			}
			m := &yamlNode{kind: yamlMap, m: map[string]*yamlNode{}, order: []string{key}}
			itemIndent := indent + 2
			idx++
			if v == "" {
				if idx < len(lines) && lines[idx].indent > indent {
					child, next, err := parseYAMLBlock(lines, idx, lines[idx].indent)
					if err != nil {
						return nil, idx, err
					}
					m.m[key] = child
					idx = next
				} else {
					m.m[key] = &yamlNode{kind: yamlScalar}
				}
			} else if v == "|" || v == ">" {
				blockVal, next := consumeYAMLBlockScalar(lines, idx, indent)
				m.m[key] = &yamlNode{kind: yamlScalar, scalar: blockVal}
				idx = next
			} else {
				sv, err := parseYAMLScalar(v)
				if err != nil {
					return nil, idx, fmt.Errorf("line %d: %w", lines[idx].lineNo, err)
				}
				m.m[key] = &yamlNode{kind: yamlScalar, scalar: sv}
			}
			if idx < len(lines) && lines[idx].indent == itemIndent {
				more, next, err := parseYAMLMap(lines, idx, itemIndent)
				if err != nil {
					return nil, idx, err
				}
				for _, mk := range more.order {
					m.m[mk] = more.m[mk]
					m.order = append(m.order, mk)
				}
				idx = next
			}
			seq.seq = append(seq.seq, m)
			continue
		}
		sv, err := parseYAMLScalar(rest)
		if err != nil {
			return nil, idx, fmt.Errorf("line %d: %w", lines[idx].lineNo, err)
		}
		seq.seq = append(seq.seq, &yamlNode{kind: yamlScalar, scalar: sv})
		idx++
	}
	return seq, idx, nil
}

func consumeYAMLBlockScalar(lines []yamlLine, idx, parentIndent int) (string, int) {
	if idx >= len(lines) || lines[idx].indent <= parentIndent {
		return "", idx
	}
	baseIndent := lines[idx].indent
	var out []string
	for idx < len(lines) && lines[idx].indent >= baseIndent {
		pad := strings.Repeat(" ", lines[idx].indent-baseIndent)
		out = append(out, pad+lines[idx].content)
		idx++
	}
	return strings.Join(out, "\n") + "\n", idx
}

func parseYAMLMap(lines []yamlLine, idx, indent int) (*yamlNode, int, error) {
	m := &yamlNode{kind: yamlMap, m: map[string]*yamlNode{}}
	for idx < len(lines) && lines[idx].indent == indent {
		c := lines[idx].content
		if c == "-" || strings.HasPrefix(c, "- ") {
			break
		}
		k, v, ok := splitYAMLKeyValue(c)
		if !ok {
			return nil, idx, fmt.Errorf("line %d: expected key: value, got %q", lines[idx].lineNo, c)
		}
		key, err := parseYAMLScalar(k)
		if err != nil {
			return nil, idx, fmt.Errorf("line %d: %w", lines[idx].lineNo, err)
		}
		lineNo := lines[idx].lineNo
		idx++
		if v == "" {
			if idx < len(lines) && (lines[idx].indent > indent || (lines[idx].indent == indent && (lines[idx].content == "-" || strings.HasPrefix(lines[idx].content, "- ")))) {
				child, next, err := parseYAMLBlock(lines, idx, lines[idx].indent)
				if err != nil {
					return nil, idx, err
				}
				m.m[key] = child
				idx = next
			} else {
				m.m[key] = &yamlNode{kind: yamlScalar}
			}
		} else if v == "|" || v == ">" {
			blockVal, next := consumeYAMLBlockScalar(lines, idx, indent)
			m.m[key] = &yamlNode{kind: yamlScalar, scalar: blockVal}
			idx = next
		} else if v == "{}" {
			m.m[key] = &yamlNode{kind: yamlMap, m: map[string]*yamlNode{}}
		} else if v == "[]" {
			m.m[key] = &yamlNode{kind: yamlSeq}
		} else {
			sv, err := parseYAMLScalar(v)
			if err != nil {
				return nil, idx, fmt.Errorf("line %d: %w", lineNo, err)
			}
			m.m[key] = &yamlNode{kind: yamlScalar, scalar: sv}
		}
		m.order = append(m.order, key)
	}
	return m, idx, nil
}

func parseYAMLDocuments(src string) ([]*yamlNode, error) {
	var docs []*yamlNode
	var cur []string
	flush := func() error {
		text := strings.Join(cur, "\n")
		cur = nil
		if strings.TrimSpace(text) == "" {
			return nil
		}
		hasContent := false
		for _, line := range strings.Split(text, "\n") {
			t := strings.TrimSpace(line)
			if t != "" && !strings.HasPrefix(t, "#") {
				hasContent = true
				break
			}
		}
		if !hasContent {
			return nil
		}
		doc, err := parseSimpleYAML(text)
		if err != nil {
			return err
		}
		docs = append(docs, doc)
		return nil
	}
	for _, line := range strings.Split(src, "\n") {
		if strings.TrimSpace(line) == "---" {
			if err := flush(); err != nil {
				return nil, err
			}
			continue
		}
		cur = append(cur, line)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return docs, nil
}

func flagNamesFromHelp(t *testing.T, bin string, subcmd ...string) map[string]bool {
	t.Helper()
	args := append(append([]string(nil), subcmd...), "--help")
	out, err := runSabiCLI(t, bin, nil, args...)
	if err != nil {
		t.Fatalf("sabi %v: %v\n%s", args, err, out)
	}
	flags := make(map[string]bool)
	for _, line := range strings.Split(out, "\n") {
		for _, tok := range strings.Fields(line) {
			if strings.HasPrefix(tok, "--") && len(tok) > 2 {
				name := strings.TrimRight(tok, ",=:")
				if idx := strings.IndexByte(name, '='); idx > 0 {
					name = name[:idx]
				}
				flags[name] = true
			}
		}
	}
	return flags
}

func flagNameFromArg(arg string) (string, bool) {
	if !strings.HasPrefix(arg, "--") {
		return "", false
	}
	if idx := strings.IndexByte(arg, '='); idx > 0 {
		return arg[:idx], true
	}
	return arg, true
}


