package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/coder/websocket"
	"github.com/pranav718/sabi/internal/alerts"
	"github.com/pranav718/sabi/internal/topology"
	"github.com/pranav718/sabi/internal/wire"
	"github.com/spf13/cobra"
)

const (
	defaultCLIAddr      = "http://127.0.0.1:8080"
	maxAPIResponseBytes = 16 << 20
)

func normalizeBaseURL(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return defaultCLIAddr
	}
	scheme, rest, found := strings.Cut(addr, "://")
	if !found {
		scheme, rest = "http", addr
	}
	return scheme + "://" + strings.TrimRight(rest, "/")
}

func wsEndpoint(baseURL, pathAndQuery string) string {
	u := normalizeBaseURL(baseURL)
	lower := strings.ToLower(u)
	switch {
	case strings.HasPrefix(lower, "https://"):
		u = "wss://" + u[len("https://"):]
	case strings.HasPrefix(lower, "http://"):
		u = "ws://" + u[len("http://"):]
	}
	return u + pathAndQuery
}

type apiClient struct {
	noRedirect bool
	addr       string
	token      string
	handler    http.Handler
	client     *http.Client
}

func addClientFlags(cmd *cobra.Command) {
	cmd.Flags().String("addr", defaultCLIAddr, "Sabi HTTP API base URL")
	addAuthTokenFlag(cmd)
}

func clientFor(cmd *cobra.Command) apiClient {
	addr, _ := cmd.Flags().GetString("addr")
	return apiClient{addr: addr, token: authToken(cmd)}
}

func (c apiClient) headers() http.Header {
	h := make(http.Header)
	if c.token != "" {
		h.Set("Authorization", "Bearer "+c.token)
	}
	return h
}

func (c apiClient) httpClient() *http.Client {
	client := &http.Client{}
	if c.noRedirect {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	} else if c.token != "" {
		// Never forward credentials to another origin, including a different port.
		client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			origin := via[0].URL
			if req.URL.Scheme != origin.Scheme || req.URL.Host != origin.Host {
				return errors.New("refusing authenticated redirect to another origin")
			}
			if len(via) >= 10 {
				return errors.New("too many redirects")
			}
			return nil
		}
	}
	return client
}

func (c apiClient) withScopedHTTPClient() (apiClient, func()) {
	client := c.httpClient()
	client.Timeout = 30 * time.Second
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		client.Transport = dt.Clone()
	}
	c.client = client
	return c, client.CloseIdleConnections
}

func (c apiClient) redact(msg string) string {
	if c.token == "" {
		return msg
	}
	return strings.ReplaceAll(msg, c.token, "[redacted]")
}

func (c apiClient) transportError(err error) error {
	if c.token != "" && strings.Contains(err.Error(), c.token) {
		return errors.New(c.redact(err.Error()))
	}
	return err
}

func (c apiClient) fetchAllowStatus(ctx context.Context, pathAndQuery string) (int, []byte, error) {
	if c.handler != nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://archive.local"+pathAndQuery, nil)
		if err != nil {
			return 0, nil, err
		}
		var rw archiveResponseWriter
		c.handler.ServeHTTP(&rw, req)
		status := rw.code
		if status == 0 {
			status = http.StatusOK
		}
		if rw.overflow || rw.body.Len() > maxAPIResponseBytes {
			return status, nil, fmt.Errorf("response exceeds %d MiB limit", maxAPIResponseBytes>>20)
		}
		return status, rw.body.Bytes(), nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, normalizeBaseURL(c.addr)+pathAndQuery, nil)
	if err != nil || req.URL.Hostname() == "" {
		return 0, nil, errors.New("invalid --addr: expected an HTTP or HTTPS base URL with a host")
	}
	req.Header = c.headers()
	client := c.client
	if client == nil {
		client = c.httpClient()
		client.Timeout = 30 * time.Second
		defer client.CloseIdleConnections()
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, c.transportError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBytes+1))
	if err != nil {
		return resp.StatusCode, nil, c.transportError(err)
	}
	if len(body) > maxAPIResponseBytes {
		return resp.StatusCode, nil, fmt.Errorf("response exceeds %d MiB limit", maxAPIResponseBytes>>20)
	}
	return resp.StatusCode, body, nil
}

func (c apiClient) fetch(ctx context.Context, pathAndQuery string) ([]byte, error) {
	status, body, err := c.fetchAllowStatus(ctx, pathAndQuery)
	if err != nil {
		return nil, err
	}
	if status >= http.StatusBadRequest {
		var apiErr struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(body, &apiErr) == nil && apiErr.Error != "" {
			return nil, fmt.Errorf("HTTP %d: %s", status, terminalText(c.redact(apiErr.Error)))
		}
		if msg := strings.TrimSpace(string(body)); msg != "" {
			return nil, fmt.Errorf("HTTP %d: %s", status, terminalText(c.redact(msg)))
		}
		return nil, fmt.Errorf("HTTP %d", status)
	}
	return body, nil
}

func formatDurationNS(ns int64) string {
	return formatDurationValue(float64(ns))
}

func formatDurationValue(ns float64) string {
	abs := math.Abs(ns)
	switch {
	case abs >= 1e9:
		return fmt.Sprintf("%.2fs", ns/1e9)
	case abs >= 1e6:
		return fmt.Sprintf("%.2fms", ns/1e6)
	case abs >= 1e3:
		return fmt.Sprintf("%.1fus", ns/1e3)
	default:
		return strconv.FormatFloat(ns, 'f', -1, 64) + "ns"
	}
}

func writeIndentedJSON(w io.Writer, raw []byte) error {
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return err
	}
	buf.WriteByte('\n')
	_, err := w.Write(buf.Bytes())
	return err
}

func newTailCmd() *cobra.Command {
	var queryStr string
	var jsonOut, interactive bool
	var count int
	cmd := &cobra.Command{
		Use:   "tail",
		Short: "Stream live spans from a running sabi server",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			sigCtx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			if interactive {
				return interactiveTail(sigCtx, cmd.InOrStdin(), cmd.OutOrStdout(), clientFor(cmd), queryStr)
			}
			return runTail(sigCtx, cmd.OutOrStdout(), clientFor(cmd), queryStr, jsonOut, count)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().StringVarP(&queryStr, "query", "q", "", "SabiQL filter expression")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Emit one JSON object per line")
	cmd.Flags().IntVarP(&count, "count", "n", 0, "Stop after printing N spans (0 streams indefinitely)")
	cmd.Flags().BoolVarP(&interactive, "interactive", "i", false, "Browse live spans, filter with / and inspect a trace with Enter")
	cmd.MarkFlagsMutuallyExclusive("interactive", "json")
	cmd.MarkFlagsMutuallyExclusive("interactive", "count")
	return cmd
}

func runTail(ctx context.Context, out io.Writer, client apiClient, queryStr string, jsonOut bool, maxSpans int) error {
	if maxSpans < 0 {
		return errors.New("--count must not be negative")
	}
	return streamTail(ctx, client, queryStr, maxSpans, func(data []byte) error {
		if jsonOut {
			_, err := fmt.Fprintf(out, "%s\n", bytes.TrimSpace(data))
			return err
		}
		var s wire.SpanData
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		extra := ""
		if len(s.Events) > 0 {
			extra = fmt.Sprintf(" [%d events]", len(s.Events))
		}
		_, err := fmt.Fprintf(out, "%-5s  %-16s  %-28s  %9s  %s%s\n",
			terminalText(s.Status), terminalText(s.Service), terminalText(s.Name), formatDurationNS(s.Duration), terminalText(s.TraceID), extra)
		return err
	})
}

func streamTail(ctx context.Context, client apiClient, queryStr string, maxSpans int, emit func([]byte) error) error {
	path := "/ws/tail"
	if queryStr != "" {
		path += "?q=" + url.QueryEscape(queryStr)
	}
	httpClient := client.httpClient()
	defer httpClient.CloseIdleConnections()
	conn, resp, err := websocket.Dial(ctx, wsEndpoint(client.addr, path), &websocket.DialOptions{
		HTTPClient: httpClient,
		HTTPHeader: client.headers(),
	})
	if err != nil {
		if resp != nil && resp.Body != nil {
			defer resp.Body.Close()
			if msg, readErr := io.ReadAll(io.LimitReader(resp.Body, 4096)); readErr == nil && len(bytes.TrimSpace(msg)) > 0 {
				return fmt.Errorf("connect /ws/tail (HTTP %d): %s", resp.StatusCode, terminalText(client.redact(strings.TrimSpace(string(msg)))))
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		return client.transportError(err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(maxAPIResponseBytes)

	seen := 0
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			status := websocket.CloseStatus(err)
			if status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway {
				return nil
			}
			return client.transportError(err)
		}
		if err := emit(data); err != nil {
			return err
		}
		seen++
		if maxSpans > 0 && seen >= maxSpans {
			_ = conn.Close(websocket.StatusNormalClosure, "limit reached")
			return nil
		}
	}
}

// Bound padded columns so one oversized value cannot expand every row.
func tableField(s string) string {
	return terminalText(clipUTF8(s, 256))
}

func newQueryCmd() *cobra.Command {
	var since time.Duration
	var metric string
	var limit int
	var jsonOut bool
	var af archiveFlags
	cmd := &cobra.Command{
		Use:   "query [SabiQL]",
		Short: "Execute a SabiQL query",
		Long: `Search spans, aggregate results, or join logs on trace_id.

For a log join, --since and --limit select spans. Sabi looks up logs from
the entire trace for up to 100 distinct traces among the first 1,000 selected
spans. Results include up to 1,000 logs in total. Metric context uses the
selected services and the --since window.`,
		Example: `  sabi query 'status=error | bucket(1m) count() by service' --since 1h
  sabi query 'status=error | join logs on trace_id' --since 15m --context-metric db.pool
  sabi query '| bucket(30s) p95(duration)' --since 15m --json`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			q := ""
			if len(args) == 1 {
				q = args[0]
			}
			client, cleanup, err := resolveCommandClient(cmd.Context(), cmd, af)
			if err != nil {
				return err
			}
			defer cleanup()
			return runQuery(cmd.Context(), cmd.OutOrStdout(), client, q, metric, since, limit, jsonOut)
		},
	}
	addClientFlags(cmd)
	addArchiveFlags(cmd, &af)
	cmd.Flags().DurationVar(&since, "since", 0, "Look back duration from now (e.g. 15m, 1h)")
	cmd.Flags().StringVar(&metric, "context-metric", "", "Include a metric for the matched services and --since window in a log join")
	cmd.Flags().IntVar(&limit, "limit", 0, "Maximum spans, groups or series to return (0 uses server/query limit)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runQuery(ctx context.Context, out io.Writer, client apiClient, q, metric string, since time.Duration, limit int, jsonOut bool) error {
	if since < 0 {
		return errors.New("--since must not be negative")
	}
	if limit < 0 {
		return errors.New("--limit must not be negative")
	}
	params := url.Values{}
	if q != "" {
		params.Set("q", q)
	}
	if metric != "" {
		params.Set("context_metric", metric)
	}
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	if since > 0 {
		addSinceParams(params, since)
	}

	raw, err := client.fetch(ctx, "/api/search?"+params.Encode())
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}

	var resp struct {
		wire.TimeSeries
		Join   *wire.LogJoin   `json:"join"`
		Spans  []wire.SpanData `json:"spans"`
		Groups []struct {
			Group       string  `json:"group"`
			Count       int     `json:"count"`
			Value       any     `json:"value"`
			Low         any     `json:"low"`
			High        any     `json:"high"`
			MaxRelError float64 `json:"max_rel_error"`
		} `json:"groups"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&resp); err != nil {
		return err
	}

	if resp.Join != nil {
		return writeLogJoin(out, resp.Matched, resp.Join)
	}
	if resp.Series != nil {
		return writeTimeSeries(out, resp.TimeSeries)
	}
	buf := bufio.NewWriter(out)
	tw := tabwriter.NewWriter(buf, 0, 2, 2, ' ', 0)
	if resp.Groups != nil {
		header := fmt.Sprintf("matched=%d groups=%d", resp.Matched, len(resp.Groups))
		if resp.Summarized {
			header += " summarized=true"
		}
		if resp.Approximate {
			header += " approximate=true"
		}
		if _, err := fmt.Fprintln(buf, header); err != nil {
			return err
		}
		hasBounds := false
		for _, g := range resp.Groups {
			if g.Low != nil && g.High != nil {
				hasBounds = true
				break
			}
		}
		var err error
		if hasBounds {
			_, err = fmt.Fprintln(tw, "GROUP\tCOUNT\tVALUE\tLOW\tHIGH\tMAX_REL_ERR")
		} else {
			_, err = fmt.Fprintln(tw, "GROUP\tCOUNT\tVALUE")
		}
		if err != nil {
			return err
		}
		for _, g := range resp.Groups {
			name := tableField(g.Group)
			if name == "" {
				name = "*"
			}
			if hasBounds {
				_, err = fmt.Fprintf(tw, "%s\t%d\t%v\t%v\t%v\t%g\n", name, g.Count, tableField(fmt.Sprint(g.Value)), tableField(fmt.Sprint(g.Low)), tableField(fmt.Sprint(g.High)), g.MaxRelError)
			} else {
				_, err = fmt.Fprintf(tw, "%s\t%d\t%v\n", name, g.Count, terminalText(fmt.Sprint(g.Value)))
			}
			if err != nil {
				return err
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
		return buf.Flush()
	}

	header := fmt.Sprintf("matched=%d showing=%d", resp.Matched, len(resp.Spans))
	if resp.Summarized {
		header += " summarized=true"
	}
	if _, err := fmt.Fprintln(buf, header); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(tw, "TRACE_ID\tSERVICE\tNAME\tSTATUS\tDURATION"); err != nil {
		return err
	}
	for _, s := range resp.Spans {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", tableField(s.TraceID), tableField(s.Service), tableField(s.Name), tableField(s.Status), formatDurationNS(s.Duration)); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return buf.Flush()
}

type cliTraceNode struct {
	wire.SpanData
	Depth        int            `json:"depth"`
	DisplayStart int64          `json:"display_start_ns,string"`
	DisplayEnd   int64          `json:"display_end_ns,string"`
	Orphan       bool           `json:"orphan,omitempty"`
	CycleBroken  bool           `json:"cycle_broken,omitempty"`
	Skew         bool           `json:"clock_skew_adjusted,omitempty"`
	Children     []cliTraceNode `json:"children"`
}

func flattenCLITraceNodes(nodes []cliTraceNode, out *[]cliTraceNode) {
	for i := range nodes {
		*out = append(*out, nodes[i])
		flattenCLITraceNodes(nodes[i].Children, out)
	}
}

func newTraceCmd() *cobra.Command {
	var includeLogs, jsonOut bool
	var af archiveFlags
	cmd := &cobra.Command{
		Use:   "trace <trace-id>",
		Short: "Inspect a trace waterfall and optional correlated logs",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			client, cleanup, err := resolveCommandClient(cmd.Context(), cmd, af)
			if err != nil {
				return err
			}
			defer cleanup()
			return runTrace(cmd.Context(), cmd.OutOrStdout(), client, args[0], includeLogs, jsonOut)
		},
	}
	addClientFlags(cmd)
	addArchiveFlags(cmd, &af)
	cmd.Flags().BoolVar(&includeLogs, "logs", false, "Include trace-correlated logs")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runTrace(ctx context.Context, out io.Writer, client apiClient, traceID string, includeLogs, jsonOut bool) error {
	tid, err := parseNonzeroTraceID(traceID, "trace ID")
	if err != nil {
		return err
	}
	path := "/api/traces/" + tid.String()
	if includeLogs {
		path += "?logs=1"
	}
	raw, err := client.fetch(ctx, path)
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}

	var resp struct {
		TraceID    string         `json:"trace_id"`
		TotalSpans int            `json:"total_spans"`
		DurationNS int64          `json:"duration_ns"`
		Orphans    int            `json:"orphan_count"`
		Cycles     int            `json:"cycle_count"`
		Skews      int            `json:"skew_count"`
		Roots      []cliTraceNode `json:"roots"`
		Logs       []wire.LogData `json:"logs"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(out, "trace=%s spans=%d duration=%s orphans=%d cycles=%d skews=%d\n",
		terminalText(resp.TraceID), resp.TotalSpans, formatDurationNS(resp.DurationNS), resp.Orphans, resp.Cycles, resp.Skews); err != nil {
		return err
	}

	var flat []cliTraceNode
	flattenCLITraceNodes(resp.Roots, &flat)
	if len(flat) > 0 {
		minTS, maxTS := flat[0].DisplayStart, flat[0].DisplayEnd
		for i := 1; i < len(flat); i++ {
			if flat[i].DisplayStart < minTS {
				minTS = flat[i].DisplayStart
			}
			if flat[i].DisplayEnd > maxTS {
				maxTS = flat[i].DisplayEnd
			}
		}
		spanRange := maxTS - minTS
		if spanRange <= 0 {
			spanRange = 1
		}

		const barWidth = 24
		for _, n := range flat {
			bar := renderASCIIBar(n.DisplayStart-minTS, n.DisplayEnd-minTS, spanRange, barWidth)
			indent := strings.Repeat("  ", max(0, min(n.Depth, 16)))
			flags := ""
			if n.Orphan {
				flags += " [orphan]"
			}
			if n.CycleBroken {
				flags += " [cycle]"
			}
			if n.Skew {
				flags += " [skew]"
			}
			if _, err := fmt.Fprintf(out, "[%s] %s%s / %s (%s, %s)%s\n",
				bar, indent, terminalText(n.Service), terminalText(n.Name), terminalText(n.Status), formatDurationNS(n.Duration), flags); err != nil {
				return err
			}
			for _, ev := range n.Events {
				if _, err := fmt.Fprintf(out, "%s  * +%s %s\n", indent, formatDurationNS(ev.Timestamp-n.Start), terminalText(ev.Name)); err != nil {
					return err
				}
			}
			for _, lk := range n.Links {
				if _, err := fmt.Fprintf(out, "%s  -> link %s/%s\n", indent, terminalText(lk.TraceID), terminalText(lk.SpanID)); err != nil {
					return err
				}
			}
		}
	}

	if includeLogs {
		if _, err := fmt.Fprintf(out, "\nlogs=%d\n", len(resp.Logs)); err != nil {
			return err
		}
		if len(resp.Logs) > 0 {
			tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "SEVERITY\tSERVICE\tSPAN_ID\tBODY")
			for _, l := range resp.Logs {
				sev := l.SeverityText
				if sev == "" {
					sev = l.Severity
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", terminalText(clipUTF8(sev, 32)), tableField(l.Service), terminalText(clipUTF8(l.SpanID, 64)), terminalText(l.Body))
			}
			return tw.Flush()
		}
	}
	return nil
}

func renderASCIIBar(startOff, endOff, total int64, width int) string {
	cells := make([]byte, width)
	for i := range cells {
		cells[i] = '.'
	}
	left := int(float64(startOff) / float64(total) * float64(width))
	right := int(float64(endOff) / float64(total) * float64(width))
	left = max(0, min(left, width-1))
	right = max(left+1, min(right, width))
	for i := left; i < right; i++ {
		cells[i] = '#'
	}
	return string(cells)
}

func newStatusCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show server health and storage statistics",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runStatus(cmd.Context(), cmd.OutOrStdout(), clientFor(cmd), jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runStatus(ctx context.Context, out io.Writer, client apiClient, jsonOut bool) error {
	healthCode, healthRaw, err := client.fetchAllowStatus(ctx, "/healthz")
	if err != nil {
		return err
	}
	statsRaw, err := client.fetch(ctx, "/api/stats")
	if err != nil {
		return err
	}
	if jsonOut {
		healthVal := healthRaw
		if !json.Valid(healthVal) {
			quoted, err := json.Marshal(client.redact(strings.TrimSpace(string(healthRaw))))
			if err != nil {
				return err
			}
			healthVal = quoted
		} else if healthCode >= 400 && client.token != "" && bytes.Contains(healthRaw, []byte(client.token)) {
			healthVal = []byte(`{"error":"[redacted]"}`)
		}
		combined := struct {
			HealthCode int             `json:"health_http_status"`
			Health     json.RawMessage `json:"health"`
			Stats      json.RawMessage `json:"stats"`
		}{
			HealthCode: healthCode,
			Health:     healthVal,
			Stats:      statsRaw,
		}
		enc, err := json.MarshalIndent(combined, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%s\n", enc)
		return err
	}

	var health map[string]string
	_ = json.Unmarshal(healthRaw, &health)
	var st struct {
		LocalSegments   int    `json:"local_segments"`
		ColdSegments    int    `json:"cold_segments"`
		LocalBytes      int64  `json:"local_bytes"`
		ColdBytes       int64  `json:"cold_bytes"`
		Compactions     uint64 `json:"compactions"`
		TieredSegments  uint64 `json:"tiered_segments"`
		ExpiredSegments uint64 `json:"expired_segments"`
		WALSyncs        uint64 `json:"wal_syncs"`
		TailSubscribers int    `json:"tail_subscribers"`
		LastError       string `json:"last_error"`
	}
	if err := json.Unmarshal(statsRaw, &st); err != nil {
		return err
	}

	state := health["status"]
	if state == "" {
		state = fmt.Sprintf("http-%d", healthCode)
	}
	if _, err := fmt.Fprintf(out, "health=%s local=%d (%dB) cold=%d (%dB) compactions=%d tiered=%d expired=%d wal_syncs=%d tail=%d\n",
		terminalText(client.redact(state)), st.LocalSegments, st.LocalBytes, st.ColdSegments, st.ColdBytes,
		st.Compactions, st.TieredSegments, st.ExpiredSegments, st.WALSyncs, st.TailSubscribers); err != nil {
		return err
	}
	if st.LastError != "" {
		if _, err := fmt.Fprintf(out, "last_error=%s\n", terminalText(client.redact(st.LastError))); err != nil {
			return err
		}
	}
	return nil
}

func newAlertsCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "alerts",
		Short: "List configured alert rules and their evaluation state",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAlerts(cmd.Context(), cmd.OutOrStdout(), clientFor(cmd), jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runAlerts(ctx context.Context, out io.Writer, client apiClient, jsonOut bool) error {
	raw, err := client.fetch(ctx, "/api/alerts")
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var resp struct {
		Rules []alerts.RuleStatus `json:"rules"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&resp); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "rules=%d\n", len(resp.Rules)); err != nil {
		return err
	}
	if len(resp.Rules) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "RULE\tSTATE\tVALUE\tGROUP\tFIRES\tQUERY")
	for _, r := range resp.Rules {
		fmt.Fprintf(tw, "%s\t%s\t%v\t%s\t%d\t%s\n", tableField(r.Name), tableField(string(r.State)), tableField(fmt.Sprint(r.LastValue)), tableField(r.MatchingGroup), r.Fires, terminalText(r.Query))
	}
	return tw.Flush()
}

func addSinceParams(params url.Values, since time.Duration) {
	now := time.Now().UnixNano()
	start := max(int64(0), now-since.Nanoseconds())
	params.Set("start", strconv.FormatInt(start, 10))
	params.Set("end", strconv.FormatInt(now, 10))
}

func newServicesCmd() *cobra.Command {
	var since time.Duration
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "services",
		Short: "List distinct services seen by sabi",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServices(cmd.Context(), cmd.OutOrStdout(), clientFor(cmd), since, jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().DurationVar(&since, "since", 0, "Look back duration from now (e.g. 15m, 1h)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runServices(ctx context.Context, out io.Writer, client apiClient, since time.Duration, jsonOut bool) error {
	if since < 0 {
		return errors.New("--since must not be negative")
	}
	path := "/api/services"
	if since > 0 {
		params := url.Values{}
		addSinceParams(params, since)
		path += "?" + params.Encode()
	}
	raw, err := client.fetch(ctx, path)
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var resp struct {
		Services []string `json:"services"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return err
	}
	for _, svc := range resp.Services {
		if _, err := fmt.Fprintln(out, terminalText(svc)); err != nil {
			return err
		}
	}
	return nil
}

type cliDiffNode struct {
	Service      string        `json:"service"`
	Name         string        `json:"name"`
	Depth        int           `json:"depth"`
	BaseCount    int           `json:"base_count"`
	TargetCount  int           `json:"target_count"`
	BaseAvgNS    int64         `json:"base_avg_ns"`
	TargetAvgNS  int64         `json:"target_avg_ns"`
	TotalDeltaNS int64         `json:"total_delta_ns"`
	BaseErrors   int           `json:"base_errors"`
	TargetErrors int           `json:"target_errors"`
	Children     []cliDiffNode `json:"children"`
}

func flattenCLIDiffNodes(nodes []cliDiffNode, out *[]cliDiffNode) {
	for i := range nodes {
		*out = append(*out, nodes[i])
		flattenCLIDiffNodes(nodes[i].Children, out)
	}
}

func newDiffCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "diff <base-trace-id> <target-trace-id>",
		Short: "Compare two traces structurally and report latency deltas",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDiff(cmd.Context(), cmd.OutOrStdout(), clientFor(cmd), args[0], args[1], jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runDiff(ctx context.Context, out io.Writer, client apiClient, baseID, targetID string, jsonOut bool) error {
	baseTrim := strings.TrimSpace(baseID)
	targetTrim := strings.TrimSpace(targetID)
	if baseTrim == "" || targetTrim == "" {
		return errors.New("both base and target trace IDs are required")
	}
	params := url.Values{}
	params.Set("base", baseTrim)
	params.Set("target", targetTrim)
	raw, err := client.fetch(ctx, "/api/diff?"+params.Encode())
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var resp struct {
		BaseDurationNS   int64         `json:"base_duration_ns"`
		TargetDurationNS int64         `json:"target_duration_ns"`
		DurationDeltaNS  int64         `json:"duration_delta_ns"`
		Regressions      int           `json:"regressions"`
		AddedCount       int           `json:"added_count"`
		RemovedCount     int           `json:"removed_count"`
		Roots            []cliDiffNode `json:"roots"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return err
	}
	sign := ""
	if resp.DurationDeltaNS > 0 {
		sign = "+"
	}
	if _, err := fmt.Fprintf(out, "base=%s target=%s delta=%s%s regressions=%d added=%d removed=%d\n",
		formatDurationNS(resp.BaseDurationNS), formatDurationNS(resp.TargetDurationNS),
		sign, formatDurationNS(resp.DurationDeltaNS), resp.Regressions, resp.AddedCount, resp.RemovedCount); err != nil {
		return err
	}
	var flat []cliDiffNode
	flattenCLIDiffNodes(resp.Roots, &flat)
	if len(flat) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "OPERATION\tCOUNT\tAVG\tDELTA\tERRORS")
	for _, n := range flat {
		indent := strings.Repeat("  ", max(0, min(n.Depth, 16)))
		dSign := ""
		if n.TotalDeltaNS > 0 {
			dSign = "+"
		}
		fmt.Fprintf(tw, "%s%s / %s\t%d->%d\t%s->%s\t%s%s\t%d->%d\n",
			indent, tableField(n.Service), tableField(n.Name), n.BaseCount, n.TargetCount,
			formatDurationNS(n.BaseAvgNS), formatDurationNS(n.TargetAvgNS),
			dSign, formatDurationNS(n.TotalDeltaNS), n.BaseErrors, n.TargetErrors)
	}
	return tw.Flush()
}

func formatTimestampNS(ts int64) string {
	if ts <= 0 {
		return "-"
	}
	return time.Unix(0, ts).UTC().Format("2006-01-02T15:04:05.000Z")
}

func newLogsCmd() *cobra.Command {
	var (
		service, severity, body, traceID string
		since                            time.Duration
		limit                            int
		jsonOut                          bool
		af                               archiveFlags
	)
	cmd := &cobra.Command{
		Use:   "logs",
		Short: "Query logs stored in sabi",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flags().Changed("trace") && strings.TrimSpace(traceID) == "" {
				return errors.New("--trace requires a nonzero trace ID")
			}
			client, cleanup, err := resolveCommandClient(cmd.Context(), cmd, af)
			if err != nil {
				return err
			}
			defer cleanup()
			return runLogs(cmd.Context(), cmd.OutOrStdout(), client, service, severity, body, traceID, since, limit, jsonOut)
		},
	}
	f := cmd.Flags()
	addClientFlags(cmd)
	addArchiveFlags(cmd, &af)
	f.StringVar(&service, "service", "", "Filter by service name")
	f.StringVar(&severity, "severity", "", "Filter by severity (trace, debug, info, warn, error, fatal)")
	f.StringVarP(&body, "q", "q", "", "Filter by log body substring")
	f.StringVar(&traceID, "trace", "", "Filter by 32-hex trace ID")
	f.DurationVar(&since, "since", 0, "Lookback window ending now (e.g. 15m, 1h)")
	f.IntVar(&limit, "limit", 100, "Maximum number of log records (1-10000)")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func validateLimitAndSince(limit int, since time.Duration) error {
	if limit < 1 || limit > 10000 {
		return errors.New("--limit must be between 1 and 10000")
	}
	if since < 0 {
		return errors.New("--since must not be negative")
	}
	return nil
}

func runLogs(ctx context.Context, out io.Writer, client apiClient, service, severity, body, traceID string, since time.Duration, limit int, jsonOut bool) error {
	if err := validateLimitAndSince(limit, since); err != nil {
		return err
	}
	params := url.Values{}
	params.Set("limit", strconv.Itoa(limit))
	if svc := strings.TrimSpace(service); svc != "" {
		params.Set("service", svc)
	}
	if sev := strings.TrimSpace(severity); sev != "" {
		params.Set("severity", sev)
	}
	if body != "" {
		params.Set("q", body)
	}
	if tid := strings.TrimSpace(traceID); tid != "" {
		parsed, err := parseNonzeroTraceID(tid, "--trace")
		if err != nil {
			return err
		}
		params.Set("trace_id", parsed.String())
	}
	if since > 0 {
		addSinceParams(params, since)
	}
	raw, err := client.fetch(ctx, "/api/logs?"+params.Encode())
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var resp struct {
		Matched int            `json:"matched"`
		Logs    []wire.LogData `json:"logs"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "matched=%d showing=%d\n", resp.Matched, len(resp.Logs)); err != nil {
		return err
	}
	if len(resp.Logs) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIME\tSEVERITY\tSERVICE\tTRACE_ID\tBODY")
	for _, l := range resp.Logs {
		ts := l.Timestamp
		if ts == 0 {
			ts = l.ObservedTime
		}
		sev := l.SeverityText
		if sev == "" {
			sev = l.Severity
		}
		tid := l.TraceID
		if tid == "" {
			tid = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", formatTimestampNS(ts), tableField(sev), tableField(l.Service), tableField(tid), terminalText(l.Body))
	}
	return tw.Flush()
}

func newMetricsCmd() *cobra.Command {
	var (
		name, service string
		since         time.Duration
		limit         int
		jsonOut       bool
		af            archiveFlags
	)
	cmd := &cobra.Command{
		Use:   "metrics",
		Short: "Query metrics stored in sabi",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, cleanup, err := resolveCommandClient(cmd.Context(), cmd, af)
			if err != nil {
				return err
			}
			defer cleanup()
			return runMetrics(cmd.Context(), cmd.OutOrStdout(), client, name, service, since, limit, jsonOut)
		},
	}
	f := cmd.Flags()
	addClientFlags(cmd)
	addArchiveFlags(cmd, &af)
	f.StringVar(&name, "name", "", "Filter by exact metric name")
	f.StringVar(&service, "service", "", "Filter by service name")
	f.DurationVar(&since, "since", 0, "Lookback window ending now (e.g. 15m, 1h)")
	f.IntVar(&limit, "limit", 100, "Maximum number of metric points (1-10000)")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runMetrics(ctx context.Context, out io.Writer, client apiClient, name, service string, since time.Duration, limit int, jsonOut bool) error {
	if err := validateLimitAndSince(limit, since); err != nil {
		return err
	}
	params := url.Values{}
	params.Set("limit", strconv.Itoa(limit))
	if n := strings.TrimSpace(name); n != "" {
		params.Set("name", n)
	}
	if svc := strings.TrimSpace(service); svc != "" {
		params.Set("service", svc)
	}
	if since > 0 {
		addSinceParams(params, since)
	}
	raw, err := client.fetch(ctx, "/api/metrics?"+params.Encode())
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var resp struct {
		Matched int               `json:"matched"`
		Metrics []wire.MetricData `json:"metrics"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&resp); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "matched=%d showing=%d\n", resp.Matched, len(resp.Metrics)); err != nil {
		return err
	}
	if len(resp.Metrics) == 0 {
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIME\tNAME\tSERVICE\tTYPE\tVALUE")
	for _, m := range resp.Metrics {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%v\n", formatTimestampNS(m.Timestamp), tableField(m.Name), tableField(m.Service), tableField(m.Type), terminalText(fmt.Sprint(m.Value)))
	}
	return tw.Flush()
}

func newTopologyCmd() *cobra.Command {
	var since time.Duration
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "topology",
		Short: "Inspect service dependency graph from sabi",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runTopology(cmd.Context(), cmd.OutOrStdout(), clientFor(cmd), since, jsonOut)
		},
	}
	addClientFlags(cmd)
	cmd.Flags().DurationVar(&since, "since", 0, "Lookback window ending now (e.g. 15m, 1h)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Print raw JSON response")
	return cmd
}

func runTopology(ctx context.Context, out io.Writer, client apiClient, since time.Duration, jsonOut bool) error {
	if since < 0 {
		return errors.New("--since must not be negative")
	}
	pathAndQuery := "/api/topology"
	if since > 0 {
		params := url.Values{}
		addSinceParams(params, since)
		pathAndQuery += "?" + params.Encode()
	}
	raw, err := client.fetch(ctx, pathAndQuery)
	if err != nil {
		return err
	}
	if jsonOut {
		return writeIndentedJSON(out, raw)
	}
	var g topology.Graph
	if err := json.Unmarshal(raw, &g); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "nodes=%d edges=%d\n", len(g.Nodes), len(g.Edges)); err != nil {
		return err
	}
	if len(g.Nodes) > 0 {
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SERVICE\tCOUNT\tERRORS\tERR_RATE\tP50\tP95\tP99\tRPS")
		for _, n := range g.Nodes {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%.1f%%\t%s\t%s\t%s\t%.2f\n",
				tableField(n.Service), n.Count, n.Errors, n.ErrorRate*100,
				formatDurationNS(int64(n.P50NS)), formatDurationNS(int64(n.P95NS)),
				formatDurationNS(int64(n.P99NS)), n.PerSecond)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	if len(g.Edges) > 0 {
		if _, err := fmt.Fprintln(out); err != nil {
			return err
		}
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "SOURCE\tTARGET\tCOUNT\tERRORS\tERR_RATE\tP50\tP95")
		for _, e := range g.Edges {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%.1f%%\t%s\t%s\n",
				tableField(e.Source), tableField(e.Target), e.Count, e.Errors, e.ErrorRate*100,
				formatDurationNS(int64(e.P50NS)), formatDurationNS(int64(e.P95NS)))
		}
		return tw.Flush()
	}
	return nil
}
