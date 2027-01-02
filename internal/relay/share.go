package relay

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/pranav718/sabi/internal/trace"
	"github.com/pranav718/sabi/internal/wire"
)

const shareAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

var validShareID = regexp.MustCompile(`^[a-z0-9]{10}$`)

type ShareStoreConfig struct {
	Dir       string
	PublicURL string
	TTL       time.Duration
	MaxBytes  int
	MaxShares int
	Now       func() time.Time
}

type ShareStore struct {
	dir       string
	publicURL string
	ttl       time.Duration
	maxBytes  int
	maxShares int
	now       func() time.Time

	mu      sync.Mutex
	limiter map[string]*ipWindow
}

type ipWindow struct {
	windowStart time.Time
	count       int
}

type storedShare struct {
	ID        string      `json:"id"`
	ExpiresAt time.Time   `json:"expires_at"`
	Bundle    ShareBundle `json:"bundle"`
}

func NewShareStore(cfg ShareStoreConfig) (*ShareStore, error) {
	if cfg.Dir == "" {
		return nil, errors.New("share store dir is required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultShareTTL
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = MaxShareBytes
	}
	maxShares := cfg.MaxShares
	if maxShares <= 0 {
		maxShares = 10000
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	pub := strings.TrimRight(strings.TrimSpace(cfg.PublicURL), "/")
	if pub == "" {
		pub = DefaultShareURL
	}
	return &ShareStore{
		dir:       cfg.Dir,
		publicURL: pub,
		ttl:       ttl,
		maxBytes:  maxBytes,
		maxShares: maxShares,
		now:       nowFn,
		limiter:   make(map[string]*ipWindow),
	}, nil
}

func (s *ShareStore) allowIP(ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if len(s.limiter) > 4096 {
		for k, w := range s.limiter {
			if now.Sub(w.windowStart) > 2*time.Minute {
				delete(s.limiter, k)
			}
		}
	}
	w, ok := s.limiter[ip]
	if !ok || now.Sub(w.windowStart) >= time.Minute {
		s.limiter[ip] = &ipWindow{windowStart: now, count: 1}
		return true
	}
	if w.count >= 20 {
		return false
	}
	w.count++
	return true
}

func (s *ShareStore) Create(raw []byte) (ShareResponse, error) {
	if len(raw) == 0 || len(raw) > s.maxBytes {
		return ShareResponse{}, fmt.Errorf("share payload must be between 1 and %d bytes", s.maxBytes)
	}
	redacted, err := RedactShareJSON(raw)
	if err != nil {
		return ShareResponse{}, fmt.Errorf("invalid share JSON: %w", err)
	}
	var bundle ShareBundle
	if err := json.Unmarshal(redacted, &bundle); err != nil {
		return ShareResponse{}, fmt.Errorf("invalid share bundle: %w", err)
	}
	if len(bundle.Trace) == 0 || string(bundle.Trace) == "null" {
		return ShareResponse{}, errors.New("share bundle requires trace data")
	}
	if bundle.Version == 0 {
		bundle.Version = 1
	}
	now := s.now().UTC()
	if bundle.CreatedAt.IsZero() {
		bundle.CreatedAt = now
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return ShareResponse{}, err
	}
	if len(entries) >= s.maxShares {
		s.sweepExpiredLocked(now)
		entries, _ = os.ReadDir(s.dir)
		if len(entries) >= s.maxShares {
			return ShareResponse{}, errors.New("share store capacity reached")
		}
	}

	id, err := randomID(10)
	if err != nil {
		return ShareResponse{}, err
	}
	rec := storedShare{
		ID:        id,
		ExpiresAt: now.Add(s.ttl),
		Bundle:    bundle,
	}
	encoded, err := json.Marshal(rec)
	if err != nil {
		return ShareResponse{}, err
	}
	if err := writeAtomically(filepath.Join(s.dir, id+".json"), encoded); err != nil {
		return ShareResponse{}, err
	}
	return ShareResponse{
		ID:        id,
		URL:       s.publicURL + "/t/" + id,
		ExpiresAt: rec.ExpiresAt,
	}, nil
}

func (s *ShareStore) Get(id string) (*storedShare, error) {
	if !validShareID.MatchString(id) {
		return nil, os.ErrNotExist
	}
	path := filepath.Join(s.dir, id+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rec storedShare
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	if !rec.ExpiresAt.IsZero() && s.now().UTC().After(rec.ExpiresAt) {
		_ = os.Remove(path)
		return nil, os.ErrNotExist
	}
	return &rec, nil
}

func (s *ShareStore) SweepExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sweepExpiredLocked(s.now().UTC())
}

func (s *ShareStore) sweepExpiredLocked(now time.Time) int {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0
	}
	removed := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		path := filepath.Join(s.dir, e.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var meta struct {
			ExpiresAt time.Time `json:"expires_at"`
		}
		if json.Unmarshal(data, &meta) != nil || (!meta.ExpiresAt.IsZero() && now.After(meta.ExpiresAt)) {
			if os.Remove(path) == nil {
				removed++
			}
		}
	}
	return removed
}

func (s *ShareStore) HandleCreate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}
	if !s.allowIP(clientIP(r)) {
		http.Error(w, `{"error":"rate limit exceeded"}`, http.StatusTooManyRequests)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(s.maxBytes)+1))
	if err != nil {
		http.Error(w, `{"error":"failed to read body"}`, http.StatusBadRequest)
		return
	}
	if len(body) > s.maxBytes {
		http.Error(w, `{"error":"share payload exceeds limit"}`, http.StatusRequestEntityTooLarge)
		return
	}
	resp, err := s.Create(body)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(resp)
}

func (s *ShareStore) HandleGetJSON(w http.ResponseWriter, r *http.Request, id string) {
	rec, err := s.Get(id)
	if err != nil {
		http.Error(w, `{"error":"shared trace not found or expired"}`, http.StatusNotFound)
		return
	}
	setShareSecurityHeaders(w)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rec)
}

func (s *ShareStore) HandleViewHTML(w http.ResponseWriter, r *http.Request, id string) {
	rec, err := s.Get(id)
	if err != nil {
		setShareSecurityHeaders(w)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "<!doctype html><title>Sabi · Not Found</title><body style='background:#0b0d10;color:#e5e7eb;font-family:ui-monospace,monospace;padding:48px'><h2>Shared trace not found or expired</h2><p>Shared traces expire automatically after 14 days.</p></body>")
		return
	}

	view := buildShareHTMLModel(rec)
	setShareSecurityHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = sharePageTmpl.Execute(w, view)
}

func setShareSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

type shareTracePayload struct {
	TraceID    string          `json:"trace_id"`
	TotalSpans int             `json:"total_spans"`
	DurationNS int64           `json:"duration_ns"`
	Roots      []shareSpanNode `json:"roots"`
	Logs       []wire.LogData  `json:"logs"`
}

type shareSpanNode struct {
	wire.SpanData
	Depth        int             `json:"depth"`
	DisplayStart int64           `json:"display_start_ns,string"`
	DisplayEnd   int64           `json:"display_end_ns,string"`
	Children     []shareSpanNode `json:"children"`
}

type shareHTMLOp struct {
	Indent   string
	Service  string
	Name     string
	Calls    string
	Total    string
	Changed  bool
	SpanHint string
}

type shareHTMLSpan struct {
	Indent   string
	Service  string
	Name     string
	Status   string
	Duration string
	LeftPct  string
	WidthPct string
	IsError  bool
}

type shareHTMLModel struct {
	ID         string
	TraceID    string
	Duration   string
	Reference  string
	RefDur     string
	Baseline   string
	TotalSpans int
	ExpiresAt  string
	Operations []shareHTMLOp
	Spans      []shareHTMLSpan
	Logs       []wire.LogData
}

func buildShareHTMLModel(rec *storedShare) shareHTMLModel {
	m := shareHTMLModel{
		ID:        rec.ID,
		ExpiresAt: rec.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC"),
	}
	var tr shareTracePayload
	if json.Unmarshal(rec.Bundle.Trace, &tr) == nil {
		m.TraceID = tr.TraceID
		m.TotalSpans = tr.TotalSpans
		m.Duration = fmtDurNS(tr.DurationNS)
		m.Logs = tr.Logs

		var flat []shareSpanNode
		flattenShareNodes(tr.Roots, &flat)
		var minStart, maxEnd int64
		for i, n := range flat {
			if i == 0 || n.DisplayStart < minStart {
				minStart = n.DisplayStart
			}
			if i == 0 || n.DisplayEnd > maxEnd {
				maxEnd = n.DisplayEnd
			}
		}
		totalSpan := maxEnd - minStart
		if totalSpan <= 0 {
			totalSpan = 1
		}
		for _, n := range flat {
			left := float64(n.DisplayStart-minStart) / float64(totalSpan) * 100
			width := float64(n.DisplayEnd-n.DisplayStart) / float64(totalSpan) * 100
			if left < 0 {
				left = 0
			}
			if left > 99 {
				left = 99
			}
			if width < 1.2 {
				width = 1.2
			}
			if left+width > 100 {
				width = 100 - left
			}
			m.Spans = append(m.Spans, shareHTMLSpan{
				Indent:   strings.Repeat("  ", min(max(0, n.Depth), 12)),
				Service:  n.Service,
				Name:     n.Name,
				Status:   n.Status,
				Duration: fmtDurNS(n.Duration),
				LeftPct:  fmt.Sprintf("%.2f%%", left),
				WidthPct: fmt.Sprintf("%.2f%%", width),
				IsError:  strings.EqualFold(n.Status, "error"),
			})
		}
	}

	if len(rec.Bundle.Explain) > 0 && string(rec.Bundle.Explain) != "null" {
		var exp trace.Explanation
		if json.Unmarshal(rec.Bundle.Explain, &exp) == nil {
			if m.TraceID == "" {
				m.TraceID = exp.TraceID
			}
			if m.Duration == "" {
				m.Duration = fmtDurNS(exp.DurationNS)
			}
			m.Reference = exp.ReferenceID
			if exp.ReferenceID != "" {
				m.RefDur = fmtDurNS(exp.ReferenceDurationNS)
			}
			if exp.Baseline != nil && exp.Baseline.Samples > 0 {
				m.Baseline = fmt.Sprintf("%d healthy samples · median %s", exp.Baseline.Samples, fmtDurNS(exp.Baseline.MedianNS))
			}
			for _, op := range exp.Operations {
				if len(op.Path) == 0 {
					continue
				}
				leaf := op.Path[len(op.Path)-1]
				calls := fmt.Sprintf("%d", op.Calls)
				total := fmtDurNS(op.TotalNS)
				changed := false
				if exp.ReferenceID != "" {
					if op.Calls != op.ReferenceCalls {
						calls = fmt.Sprintf("%d → %d (%+d)", op.ReferenceCalls, op.Calls, op.Calls-op.ReferenceCalls)
						changed = true
					}
					total = fmtDurNS(op.ReferenceTotalNS) + " → " + total
					if op.TotalNS > op.ReferenceTotalNS {
						changed = true
					}
				}
				spanHint := "-"
				if len(op.SpanIDs) > 0 {
					spanHint = op.SpanIDs[0]
					if len(op.SpanIDs) > 1 {
						spanHint += fmt.Sprintf(" (+%d)", len(op.SpanIDs)-1)
					}
				}
				m.Operations = append(m.Operations, shareHTMLOp{
					Indent:   strings.Repeat("  ", min(max(0, len(op.Path)-1), 12)),
					Service:  leaf.Service,
					Name:     leaf.Name,
					Calls:    calls,
					Total:    total,
					Changed:  changed,
					SpanHint: spanHint,
				})
			}
		}
	}
	return m
}

func flattenShareNodes(nodes []shareSpanNode, out *[]shareSpanNode) {
	for i := range nodes {
		*out = append(*out, nodes[i])
		flattenShareNodes(nodes[i].Children, out)
	}
}

func fmtDurNS(ns int64) string {
	d := time.Duration(ns)
	switch {
	case d < time.Microsecond && d > -time.Microsecond:
		return fmt.Sprintf("%dns", ns)
	case d < time.Millisecond && d > -time.Millisecond:
		return fmt.Sprintf("%.2fµs", float64(ns)/1e3)
	case d < time.Second && d > -time.Second:
		return fmt.Sprintf("%.2fms", float64(ns)/1e6)
	default:
		return fmt.Sprintf("%.2fs", float64(ns)/1e9)
	}
}

func randomID(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	out := make([]byte, n)
	for i, b := range buf {
		out[i] = shareAlphabet[int(b)%len(shareAlphabet)]
	}
	return string(out), nil
}

func writeAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".share-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

var sharePageTmpl = template.Must(template.New("share").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sabi · Trace {{.TraceID}}</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin: 0; background: #0b0d10; color: #e5e7eb; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; line-height: 1.5; }
  .wrap { max-width: 1040px; margin: 0 auto; padding: 32px 20px 64px; }
  .top { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; gap: 12px; border-bottom: 1px solid #1f242d; padding-bottom: 16px; margin-bottom: 24px; }
  .brand { font-weight: 700; font-size: 16px; color: #fff; text-decoration: none; letter-spacing: 0.04em; }
  .meta { color: #9ca3af; font-size: 13px; }
  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin-bottom: 28px; }
  .card { background: #12161d; border: 1px solid #1f242d; border-radius: 8px; padding: 14px 16px; }
  .label { font-size: 11px; text-transform: uppercase; letter-spacing: 0.08em; color: #9ca3af; }
  .val { font-size: 18px; font-weight: 600; color: #f9fafb; margin-top: 4px; word-break: break-all; }
  h2 { font-size: 13px; text-transform: uppercase; letter-spacing: 0.08em; color: #9ca3af; margin: 28px 0 12px; }
  table { width: 100%; border-collapse: collapse; background: #12161d; border: 1px solid #1f242d; border-radius: 8px; overflow: hidden; font-size: 13px; }
  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid #1f242d; white-space: pre; }
  th { color: #9ca3af; font-weight: 600; font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; background: #0f1319; }
  tr:last-child td { border-bottom: 0; }
  .changed { color: #fbbf24; font-weight: 600; }
  .wf { background: #12161d; border: 1px solid #1f242d; border-radius: 8px; padding: 12px 14px; }
  .wf-row { display: grid; grid-template-columns: minmax(220px, 38%) 1fr 84px; gap: 12px; align-items: center; padding: 5px 0; font-size: 12.5px; border-bottom: 1px solid #171c24; }
  .wf-row:last-child { border-bottom: 0; }
  .wf-name { overflow: hidden; text-overflow: ellipsis; white-space: pre; }
  .track { position: relative; height: 14px; background: #0b0d10; border-radius: 3px; overflow: hidden; }
  .bar { position: absolute; top: 2px; bottom: 2px; background: #38bdf8; border-radius: 2px; }
  .bar.err { background: #f87171; }
  .dur { text-align: right; color: #9ca3af; }
  .log { background: #12161d; border: 1px solid #1f242d; border-radius: 8px; padding: 10px 14px; margin-bottom: 8px; font-size: 12.5px; }
  .foot { margin-top: 40px; padding-top: 16px; border-top: 1px solid #1f242d; color: #9ca3af; font-size: 12px; display: flex; flex-wrap: wrap; justify-content: space-between; gap: 10px; }
  code { background: #181e28; padding: 2px 6px; border-radius: 4px; color: #e5e7eb; }
  a { color: #38bdf8; }
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <a class="brand" href="/">SABI · SHARED TRACE</a>
    <div class="meta">id={{.ID}} · expires {{.ExpiresAt}}</div>
  </div>
  <div class="cards">
    <div class="card"><div class="label">Trace</div><div class="val" style="font-size:13px">{{.TraceID}}</div></div>
    <div class="card"><div class="label">Elapsed</div><div class="val">{{.Duration}}</div></div>
    {{if .RefDur}}<div class="card"><div class="label">Baseline</div><div class="val">{{.RefDur}}</div></div>{{end}}
    <div class="card"><div class="label">Spans</div><div class="val">{{.TotalSpans}}</div></div>
  </div>
  {{if .Baseline}}<div class="meta" style="margin:-16px 0 24px">Baseline comparison: {{.Baseline}}</div>{{end}}
  {{if .Operations}}
  <h2>Explain</h2>
  <div style="overflow-x:auto">
  <table>
    <thead><tr><th>Operation</th><th>Calls</th><th>Sum</th><th>Span</th></tr></thead>
    <tbody>
      {{range .Operations}}
      <tr><td>{{.Indent}}{{.Service}} / {{.Name}}</td><td class="{{if .Changed}}changed{{end}}">{{.Calls}}</td><td class="{{if .Changed}}changed{{end}}">{{.Total}}</td><td class="meta">{{.SpanHint}}</td></tr>
      {{end}}
    </tbody>
  </table>
  </div>
  {{end}}
  {{if .Spans}}
  <h2>Waterfall</h2>
  <div class="wf">
    {{range .Spans}}
    <div class="wf-row">
      <div class="wf-name">{{.Indent}}{{.Service}} / {{.Name}}</div>
      <div class="track"><div class="bar{{if .IsError}} err{{end}}" style="left:{{.LeftPct}};width:{{.WidthPct}}"></div></div>
      <div class="dur">{{.Duration}}</div>
    </div>
    {{end}}
  </div>
  {{end}}
  {{if .Logs}}
  <h2>Correlated Logs</h2>
  {{range .Logs}}
  <div class="log"><strong>[{{.Severity}}] {{.Service}}</strong> {{.Body}}</div>
  {{end}}
  {{end}}
  <div class="foot">
    <div>Explained locally with <a href="https://github.com/pranav718/sabi">Sabi</a> · single-binary OpenTelemetry backend</div>
    <div>Try in 3s: <code>sabi demo</code></div>
  </div>
</div>
</body>
</html>
`))
