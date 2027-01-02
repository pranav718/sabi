package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pranav718/sabi/internal/api"
	"github.com/pranav718/sabi/internal/model"
	"github.com/pranav718/sabi/internal/storage"
	"github.com/pranav718/sabi/internal/wal"
	"github.com/spf13/cobra"
)

type demoOptions struct {
	scenario string
	apiAddr  string
	jsonOut  bool
	serve    bool
}

func newDemoCmd() *cobra.Command {
	var opts demoOptions
	cmd := &cobra.Command{
		Use:   "demo",
		Short: "Run a self-contained checkout regression demo in one command",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDemo(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), opts)
		},
	}
	f := cmd.Flags()
	f.StringVar(&opts.scenario, "scenario", "nplus1", "Regression to explain: nplus1, retry, or both")
	f.BoolVar(&opts.jsonOut, "json", false, "Print raw JSON explanation (not supported with --scenario both)")
	f.BoolVar(&opts.serve, "serve", false, "Keep the demo query API running until Ctrl+C")
	f.StringVar(&opts.apiAddr, "api-addr", "127.0.0.1:8080", "HTTP API address when --serve is set")
	return cmd
}

type demoTraces struct {
	healthy []model.TraceID
	nplus1  model.TraceID
	retry   model.TraceID
}

func runDemo(ctx context.Context, out, errOut io.Writer, opts demoOptions) error {
	switch opts.scenario {
	case "nplus1", "retry", "both":
	default:
		return fmt.Errorf("invalid --scenario %q: expected nplus1, retry, or both", opts.scenario)
	}
	if opts.jsonOut && opts.scenario == "both" {
		return errors.New("--json cannot be combined with --scenario both (pick nplus1 or retry)")
	}
	if opts.serve && opts.apiAddr == "" {
		return errors.New("--api-addr must not be empty")
	}

	dir, err := os.MkdirTemp("", "sabi-demo-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	engine, err := storage.Open(dir, storage.Options{
		SyncMode:                    wal.SyncOff,
		DisableBackgroundCompaction: true,
	})
	if err != nil {
		return fmt.Errorf("open demo storage: %w", err)
	}
	defer engine.Close()

	traces, err := seedDemoCheckoutData(ctx, engine, time.Now().UTC().Truncate(time.Millisecond))
	if err != nil {
		return fmt.Errorf("seed demo data: %w", err)
	}

	srv := api.New(engine, 64)
	defer srv.Close()

	client := apiClient{handler: srv}

	if !opts.jsonOut {
		fmt.Fprintln(out, "Sabi checkout demo (10 traces: 8 healthy ~29ms, 1 N+1 query 128ms, 1 lock-wait retry 250ms)")
		fmt.Fprintln(out)
	}

	explainOne := func(title string, id model.TraceID, withLogs bool) error {
		if !opts.jsonOut {
			fmt.Fprintf(out, "=== %s ===\n", title)
		}
		if err := runExplain(ctx, out, client, id.String(), "", opts.jsonOut); err != nil {
			return err
		}
		if !opts.jsonOut {
			fmt.Fprintln(out)
			if err := runTrace(ctx, out, client, id.String(), withLogs, false); err != nil {
				return err
			}
			fmt.Fprintln(out)
		}
		return nil
	}

	switch opts.scenario {
	case "nplus1":
		if err := explainOne("N+1 query regression (29ms -> 128ms, +11 SELECT order calls)", traces.nplus1, false); err != nil {
			return err
		}
	case "retry":
		if err := explainOne("Lock-wait retry regression (29ms -> 250ms, single slow query)", traces.retry, true); err != nil {
			return err
		}
	case "both":
		if err := explainOne("N+1 query regression (29ms -> 128ms, +11 SELECT order calls)", traces.nplus1, false); err != nil {
			return err
		}
		if err := explainOne("Lock-wait retry regression (29ms -> 250ms, single slow query)", traces.retry, true); err != nil {
			return err
		}
	}

	if !opts.serve {
		if !opts.jsonOut {
			fmt.Fprintln(out, "Next steps:")
			fmt.Fprintln(out, "  sabi demo --serve                  # keep this demo API running to explore with CLI/MCP")
			fmt.Fprintln(out, "  sabi dev -- <your-app-command>     # run your own app with OTLP wired automatically")
		}
		return nil
	}

	ln, err := net.Listen("tcp", opts.apiAddr)
	if err != nil {
		return err
	}
	defer ln.Close()

	serveCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpSrv := &http.Server{
		Handler:           srv,
		BaseContext:       func(net.Listener) context.Context { return serveCtx },
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		err := httpSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	addr := "http://" + ln.Addr().String()
	fmt.Fprintf(errOut, "sabi demo API listening on %s (press Ctrl+C to stop)\n", addr)
	fmt.Fprintf(errOut, "  sabi explain --addr %s %s\n", addr, traces.nplus1.String())
	fmt.Fprintf(errOut, "  sabi explain --addr %s %s\n", addr, traces.retry.String())
	fmt.Fprintf(errOut, "  sabi query --addr %s 'service=web'\n", addr)

	select {
	case <-serveCtx.Done():
	case err = <-serveErr:
		return err
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(httpSrv.Shutdown(shutCtx), <-serveErr)
}

func seedDemoCheckoutData(ctx context.Context, engine *storage.Engine, now time.Time) (demoTraces, error) {
	var res demoTraces
	var spans []model.Span
	var logs []model.LogRecord

	// Space the 8 healthy baseline requests cleanly inside the preceding 2 minutes
	// so automatic baseline selection finds all 8 healthy samples.
	for i := range 8 {
		tid := newDemoTraceID()
		res.healthy = append(res.healthy, tid)
		t0 := now.Add(-time.Duration(10-i) * 5 * time.Second)
		spans = append(spans, buildDemoCheckoutSpans(tid, t0, 1, 9*time.Millisecond, false)...)
	}

	// Regression 1: N+1 query (12x 9ms SELECT item = 108ms instead of 1x 9ms -> 128ms total).
	res.nplus1 = newDemoTraceID()
	spans = append(spans, buildDemoCheckoutSpans(res.nplus1, now.Add(-8*time.Second), 12, 9*time.Millisecond, false)...)

	// Regression 2: single 230ms lock-wait query with retry event and correlated warning log -> 250ms total.
	res.retry = newDemoTraceID()
	retrySpans := buildDemoCheckoutSpans(res.retry, now.Add(-4*time.Second), 1, 230*time.Millisecond, true)
	spans = append(spans, retrySpans...)
	if len(retrySpans) > 2 {
		dbSpan := retrySpans[2]
		logs = append(logs, model.LogRecord{
			Timestamp:    dbSpan.StartTime + int64(140*time.Millisecond),
			ObservedTime: dbSpan.StartTime + int64(140*time.Millisecond),
			Severity:     model.Severity(13),
			SeverityText: "WARN",
			Body:         "postgres lock wait exceeded 120ms on table orders; retrying statement",
			ServiceName:  "db",
			TraceID:      res.retry,
			SpanID:       dbSpan.SpanID,
			Attributes: []model.Attribute{
				model.StringAttr("db.system", "postgresql"),
				model.StringAttr("db.table", "orders"),
			},
		})
	}

	if err := engine.WriteSpans(ctx, spans); err != nil {
		return demoTraces{}, err
	}
	if len(logs) > 0 {
		if err := engine.WriteLogs(ctx, logs); err != nil {
			return demoTraces{}, err
		}
	}
	return res, nil
}

func buildDemoCheckoutSpans(tid model.TraceID, start time.Time, dbCalls int, dbDur time.Duration, withRetry bool) []model.Span {
	rootID := newDemoSpanID()
	cur := start
	children := make([]model.Span, 0, dbCalls+2)

	// 1. validate_cart (2ms)
	valEnd := cur.Add(2 * time.Millisecond)
	children = append(children, model.Span{
		TraceID:      tid,
		SpanID:       newDemoSpanID(),
		ParentSpanID: rootID,
		ServiceName:  "web",
		Name:         "validate_cart",
		Kind:         model.SpanKindInternal,
		StartTime:    cur.UnixNano(),
		EndTime:      valEnd.UnixNano(),
		Status:       model.StatusOk,
	})
	cur = valEnd

	// 2. db / SELECT order (dbCalls x dbDur)
	for i := range dbCalls {
		end := cur.Add(dbDur)
		s := model.Span{
			TraceID:      tid,
			SpanID:       newDemoSpanID(),
			ParentSpanID: rootID,
			ServiceName:  "db",
			Name:         "SELECT order",
			Kind:         model.SpanKindClient,
			StartTime:    cur.UnixNano(),
			EndTime:      end.UnixNano(),
			Status:       model.StatusOk,
			Attributes: []model.Attribute{
				model.StringAttr("db.system", "postgresql"),
				model.IntAttr("order.item_index", int64(i+1)),
			},
		}
		if withRetry {
			s.Events = []model.SpanEvent{{
				Timestamp: cur.Add(140 * time.Millisecond).UnixNano(),
				Name:      "lock_wait_retry",
				Attributes: []model.Attribute{
					model.IntAttr("retry.attempt", 1),
				},
			}}
		}
		children = append(children, s)
		cur = end
	}

	// 3. charge_card (16ms)
	chargeEnd := cur.Add(16 * time.Millisecond)
	children = append(children, model.Span{
		TraceID:      tid,
		SpanID:       newDemoSpanID(),
		ParentSpanID: rootID,
		ServiceName:  "payments",
		Name:         "charge_card",
		Kind:         model.SpanKindClient,
		StartTime:    cur.UnixNano(),
		EndTime:      chargeEnd.UnixNano(),
		Status:       model.StatusOk,
		Attributes: []model.Attribute{
			model.StringAttr("payment.provider", "stripe"),
		},
	})
	cur = chargeEnd.Add(2 * time.Millisecond) // 2ms response serialization

	root := model.Span{
		TraceID:     tid,
		SpanID:      rootID,
		ServiceName: "web",
		Name:        "POST /checkout",
		Kind:        model.SpanKindServer,
		StartTime:   start.UnixNano(),
		EndTime:     cur.UnixNano(),
		Status:      model.StatusOk,
		Attributes: []model.Attribute{
			model.StringAttr("http.method", "POST"),
			model.StringAttr("http.route", "/checkout"),
			model.IntAttr("http.status_code", 200),
		},
	}

	out := make([]model.Span, 0, len(children)+1)
	out = append(out, root)
	out = append(out, children...)
	return out
}

func newDemoTraceID() model.TraceID {
	var id model.TraceID
	for id.IsZero() {
		_, _ = rand.Read(id[:])
	}
	return id
}

func newDemoSpanID() model.SpanID {
	var id model.SpanID
	for id.IsZero() {
		_, _ = rand.Read(id[:])
	}
	return id
}
