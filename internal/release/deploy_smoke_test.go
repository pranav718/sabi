package release_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/trace"
)

func TestBinaryQuickstartSmoke(t *testing.T) {
	checkQuickstart(t, sabiBinary(t))
}

func checkQuickstart(t *testing.T, bin string) {
	t.Helper()
	root := repoRoot(t)
	alertsPath := filepath.Join(root, "deploy", "alerts.example.json")
	dataDir := t.TempDir()
	const token = "sabi-smoke-secret-token"
	serverEnv := []string{"SABI_AUTH_TOKEN=" + token}

	srv := startSabiServe(t, bin, dataDir, serverEnv, "--alerts-config", alertsPath)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	waitHealthz(t, client, srv.apiURL(false))

	if strings.Contains(srv.logString(), token) {
		t.Fatal("startup logs disclosed bearer token")
	}

	healthyTID := model.TraceID{0xaa, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x01}
	slowTID := model.TraceID{0xaa, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x12}

	// Verify unauthenticated and wrong-token requests are rejected across API and OTLP listeners.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"missing", ""},
		{"wrong", "wrong-token"},
	} {
		for _, path := range []string{"/api/search?q=service%3Dcheckout", "/api/traces/" + healthyTID.String()} {
			code, body, hdr := doAuthGET(t, client, srv.apiURL(false)+path, tc.token)
			if code != http.StatusUnauthorized {
				t.Fatalf("%s auth GET %s: got %d, want 401 (body=%s)", tc.name, path, code, body)
			}
			if hdr.Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("%s auth GET %s: missing Bearer challenge, got %q", tc.name, path, hdr.Get("WWW-Authenticate"))
			}
		}
		if code := sendOTLPTracesHTTP(t, client, srv.otlpHTTPURL(false), tc.token, &coltrace.ExportTraceServiceRequest{}); code != http.StatusUnauthorized {
			t.Fatalf("%s auth OTLP/HTTP: got %d, want 401", tc.name, code)
		}
	}

	grpcConn, err := grpc.NewClient(srv.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial grpc: %v", err)
	}
	defer grpcConn.Close()
	grpcClient := coltrace.NewTraceServiceClient(grpcConn)

	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"missing", t.Context()},
		{"wrong", metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer wrong-token")},
	} {
		_, err := grpcClient.Export(tc.ctx, &coltrace.ExportTraceServiceRequest{})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("%s auth OTLP/gRPC: got %v, want Unauthenticated", tc.name, err)
		}
	}

	// Send a 1-call healthy checkout trace via OTLP/HTTP and a 12-call checkout trace via OTLP/gRPC.
	now := time.Now().UTC().Add(-5 * time.Second)
	if code := sendOTLPTracesHTTP(t, client, srv.otlpHTTPURL(false), token, buildCheckoutTraceRequest(healthyTID, 1, now)); code != http.StatusOK {
		t.Fatalf("OTLP/HTTP healthy checkout: got %d, want 200", code)
	}
	authGRPCCtx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+token)
	slowReq := buildCheckoutTraceRequest(slowTID, 12, now.Add(500*time.Millisecond))
	if _, err := grpcClient.Export(authGRPCCtx, slowReq); err != nil {
		t.Fatalf("OTLP/gRPC 12-call checkout: %v", err)
	}

	// Verify inspection via sabi trace, sabi explain, and sabi query.
	traceOut, err := runSabiCLI(t, bin, serverEnv, "trace", "--addr", srv.apiURL(false), slowTID.String())
	if err != nil {
		t.Fatalf("sabi trace: %v\n%s", err, traceOut)
	}
	if !strings.Contains(traceOut, "POST /checkout") || !strings.Contains(traceOut, "SELECT item") {
		t.Fatalf("sabi trace missing checkout spans:\n%s", traceOut)
	}

	explainOut, err := runSabiCLI(t, bin, serverEnv, "explain", "--addr", srv.apiURL(false), "--against", healthyTID.String(), "--json", slowTID.String())
	if err != nil {
		t.Fatalf("sabi explain: %v\n%s", err, explainOut)
	}
	var exp trace.Explanation
	if err := json.Unmarshal([]byte(explainOut), &exp); err != nil {
		t.Fatalf("parse sabi explain json: %v\n%s", err, explainOut)
	}
	foundExtra := false
	for _, op := range exp.Operations {
		if len(op.Path) > 0 && op.Path[len(op.Path)-1].Name == "SELECT item" {
			if op.ReferenceCalls == 1 && op.Calls == 12 {
				foundExtra = true
			}
		}
	}
	if !foundExtra {
		t.Fatalf("expected 1->12 SELECT item comparison in explain output: %+v", exp.Operations)
	}

	queryOut, err := runSabiCLI(t, bin, serverEnv, "query", "--addr", srv.apiURL(false), "service = checkout")
	if err != nil {
		t.Fatalf("sabi query: %v\n%s", err, queryOut)
	}
	if !strings.Contains(queryOut, "POST /checkout") {
		t.Fatalf("sabi query missing checkout span:\n%s", queryOut)
	}

	// Clean SIGTERM shutdown (must exit 0).
	srv.stopGraceful(t)

	// Restart on the same data directory and confirm the checkout traces persist.
	restarted := startSabiServe(t, bin, dataDir, serverEnv, "--alerts-config", alertsPath)
	waitHealthz(t, client, restarted.apiURL(false))
	checkPersistedCheckout(t, client, restarted.apiURL(false), token, slowTID, slowReq)

	afterTraceOut, err := runSabiCLI(t, bin, serverEnv, "trace", "--addr", restarted.apiURL(false), slowTID.String())
	if err != nil {
		t.Fatalf("post-restart sabi trace: %v\n%s", err, afterTraceOut)
	}
	if !strings.Contains(afterTraceOut, "POST /checkout") || !strings.Contains(afterTraceOut, "SELECT item") {
		t.Fatalf("post-restart sabi trace missing spans:\n%s", afterTraceOut)
	}
	if strings.Count(afterTraceOut, "SELECT item") != 12 {
		t.Fatalf("expected 12 SELECT item spans after restart, got %d:\n%s", strings.Count(afterTraceOut, "SELECT item"), afterTraceOut)
	}

	afterQueryOut, err := runSabiCLI(t, bin, serverEnv, "query", "--addr", restarted.apiURL(false), "service = checkout")
	if err != nil {
		t.Fatalf("post-restart sabi query: %v\n%s", err, afterQueryOut)
	}
	if !strings.Contains(afterQueryOut, "POST /checkout") {
		t.Fatalf("post-restart sabi query missing checkout:\n%s", afterQueryOut)
	}

	restarted.stopGraceful(t)
}

func TestDockerfileAndComposeValidation(t *testing.T) {
	bin := sabiBinary(t)
	root := repoRoot(t)
	serveFlags := flagNamesFromHelp(t, bin, "serve")

	// Validate Dockerfile structure.
	dockerfileBytes, err := os.ReadFile(filepath.Join(root, "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	df := string(dockerfileBytes)
	for _, want := range []string{
		"FROM gcr.io/distroless/static-debian12:nonroot",
		"USER 65532:65532",
		"VOLUME [\"/var/lib/sabi\"]",
		"EXPOSE 8080 4317 4318",
		"CGO_ENABLED=0",
		"-trimpath",
		"main.version=",
		"main.commit=",
		"main.date=",
		`ENTRYPOINT ["/usr/local/bin/sabi"]`,
	} {
		if !strings.Contains(df, want) {
			t.Fatalf("Dockerfile missing required directive %q", want)
		}
	}

	// Verify default CMD flags in Dockerfile are valid sabi serve flags.
	for _, line := range strings.Split(df, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "CMD ") {
			continue
		}
		var cmdArgs []string
		if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(trimmed, "CMD"))), &cmdArgs); err != nil {
			t.Fatalf("parse Dockerfile CMD JSON array: %v", err)
		}
		if len(cmdArgs) == 0 || cmdArgs[0] != "serve" {
			t.Fatalf("Dockerfile CMD must start with serve, got %v", cmdArgs)
		}
		for _, arg := range cmdArgs[1:] {
			if name, ok := flagNameFromArg(arg); ok && !serveFlags[name] {
				t.Fatalf("Dockerfile CMD uses unknown sabi serve flag %q", name)
			}
		}
	}

	// Validate deploy/alerts.example.json with real alert parser.
	alertsPath := filepath.Join(root, "deploy", "alerts.example.json")
	rules, err := alerts.LoadConfig(alertsPath)
	if err != nil {
		t.Fatalf("alerts.LoadConfig(%s): %v", alertsPath, err)
	}
	if len(rules) == 0 {
		t.Fatal("expected at least one example alert rule")
	}

	// Parse and validate deploy/docker-compose.yml.
	composeBytes, err := os.ReadFile(filepath.Join(root, "deploy", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseSimpleYAML(string(composeBytes))
	if err != nil {
		t.Fatalf("parse docker-compose.yml: %v", err)
	}
	sabiSvc, ok := doc.getPath("services", "sabi")
	if !ok {
		t.Fatal("docker-compose.yml missing services.sabi")
	}
	if dfNode, ok := sabiSvc.getPath("build", "dockerfile"); !ok || dfNode.stringVal() != "Dockerfile" {
		t.Fatalf("docker-compose.yml unexpected build.dockerfile: %+v", dfNode)
	}

	portsNode, ok := sabiSvc.get("ports")
	if !ok || portsNode.kind != yamlSeq {
		t.Fatal("docker-compose.yml missing services.sabi.ports")
	}
	gotPorts := make(map[string]bool)
	for _, p := range portsNode.seq {
		gotPorts[p.stringVal()] = true
	}
	for _, want := range []string{"8080:8080", "4317:4317", "4318:4318"} {
		if !gotPorts[want] {
			t.Fatalf("docker-compose.yml missing port mapping %q (got %v)", want, gotPorts)
		}
	}

	volsNode, ok := sabiSvc.get("volumes")
	if !ok || volsNode.kind != yamlSeq {
		t.Fatal("docker-compose.yml missing services.sabi.volumes")
	}
	var hasDataVol, hasAlertsMount bool
	for _, v := range volsNode.seq {
		switch v.stringVal() {
		case "sabi-data:/var/lib/sabi":
			hasDataVol = true
		case "./alerts.example.json:/etc/sabi/alerts.json:ro":
			hasAlertsMount = true
		}
	}
	if !hasDataVol {
		t.Fatal("docker-compose.yml missing persistent volume sabi-data:/var/lib/sabi")
	}
	if !hasAlertsMount {
		t.Fatal("docker-compose.yml missing read-only alerts.example.json mount")
	}
	if _, ok := doc.getPath("volumes", "sabi-data"); !ok {
		t.Fatal("docker-compose.yml missing top-level volumes.sabi-data declaration")
	}

	cmdNode, ok := sabiSvc.get("command")
	if !ok || cmdNode.kind != yamlSeq || len(cmdNode.seq) == 0 || cmdNode.seq[0].stringVal() != "serve" {
		t.Fatalf("docker-compose.yml command must start with serve")
	}
	for _, item := range cmdNode.seq[1:] {
		if name, ok := flagNameFromArg(item.stringVal()); ok && !serveFlags[name] {
			t.Fatalf("docker-compose.yml uses unknown sabi serve flag %q", name)
		}
	}
}

func TestDockerComposeLiveSmoke(t *testing.T) {
	if os.Getenv("SABI_DEPLOY_DOCKER_SMOKE") != "1" {
		t.Skip("set SABI_DEPLOY_DOCKER_SMOKE=1 to run the Compose smoke test")
	}
	dockerPath, err := exec.LookPath("docker")
	if err != nil {
		t.Fatalf("Compose smoke test requested: %v", err)
	}
	t.Parallel()
	root := repoRoot(t)
	composeFile := filepath.Join(root, "deploy", "docker-compose.yml")
	project := fmt.Sprintf("sabi-smoke-%d", time.Now().UnixNano())

	runCompose := func(args ...string) string {
		t.Helper()
		full := append([]string{"compose", "-p", project, "-f", composeFile}, args...)
		cmd := exec.Command(dockerPath, full...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("docker %v: %v\n%s", full, err, out)
		}
		return string(out)
	}
	t.Cleanup(func() {
		cmd := exec.Command(dockerPath, "compose", "-p", project, "-f", composeFile, "down", "-v", "--remove-orphans")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("remove Compose project %s: %v\n%s", project, err, out)
		}
	})

	runCompose("up", "-d", "--build")
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	waitHealthz(t, client, "http://127.0.0.1:8080")

	tid := model.TraceID{0xd0, 0xc0, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e}
	req := buildCheckoutTraceRequest(tid, 2, time.Now().UTC().Add(-2*time.Second))
	if code := sendOTLPTracesHTTP(t, client, "http://127.0.0.1:4318", "", req); code != http.StatusOK {
		t.Fatalf("compose OTLP/HTTP: got %d, want 200", code)
	}

	runCompose("up", "-d", "--no-build", "--force-recreate", "sabi")
	waitHealthz(t, client, "http://127.0.0.1:8080")

	checkPersistedCheckout(t, client, "http://127.0.0.1:8080", "", tid, req)
}

func checkPersistedCheckout(t *testing.T, client *http.Client, addr, token string, tid model.TraceID, req *coltrace.ExportTraceServiceRequest) {
	t.Helper()
	code, body, _ := doAuthGET(t, client, addr+"/api/traces/"+tid.String(), token)
	spans := req.ResourceSpans[0].ScopeSpans[0].Spans
	var tree struct {
		TraceID    string `json:"trace_id"`
		TotalSpans int    `json:"total_spans"`
		Roots      []struct {
			Name     string
			Children []struct {
				Name   string
				SpanID string `json:"span_id"`
			}
		}
	}
	if code != http.StatusOK || json.Unmarshal(body, &tree) != nil ||
		tree.TraceID != tid.String() || tree.TotalSpans != len(spans) || len(tree.Roots) != 1 ||
		tree.Roots[0].Name != "POST /checkout" || len(tree.Roots[0].Children) != len(spans)-1 {
		t.Fatalf("checkout trace after restart: status=%d body=%s", code, body)
	}
	for i, child := range tree.Roots[0].Children {
		want := spans[i+1]
		if child.Name != want.Name || child.SpanID != model.SpanID(want.SpanId).String() {
			t.Fatalf("checkout child %d after restart: got %+v, want %s (%x)", i, child, want.Name, want.SpanId)
		}
	}
}
