package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/pranav718/sabi/internal/relay"
	"github.com/spf13/cobra"
)

type shareOptions struct {
	shareURL string
	against  string
	service  string
	since    time.Duration
	dryRun   bool
	jsonOut  bool
}

func newShareCmd() *cobra.Command {
	var opts shareOptions
	cmd := &cobra.Command{
		Use:   "share [trace-id]",
		Short: "Redact and upload a trace + explanation to get a shareable waterfall link",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("against") && strings.TrimSpace(opts.against) == "" {
				return errors.New("invalid --against trace ID: expected a nonzero 32-digit hexadecimal trace ID")
			}
			client := clientFor(cmd)
			var traceID string
			if len(args) == 1 {
				traceID = args[0]
			} else {
				var err error
				traceID, err = pickSlowestTraceID(cmd.Context(), client, opts.since, opts.service)
				if err != nil {
					return err
				}
			}
			return runShare(cmd.Context(), cmd.OutOrStdout(), client, traceID, opts)
		},
	}
	addClientFlags(cmd)
	f := cmd.Flags()
	f.StringVar(&opts.shareURL, "share-url", "", "Share service base URL (defaults to SABI_SHARE_URL or "+relay.DefaultShareURL+")")
	f.StringVar(&opts.against, "against", "", "Reference trace ID for the shared explanation")
	f.DurationVar(&opts.since, "since", 15*time.Minute, "Lookback window when trace-id is omitted")
	f.StringVar(&opts.service, "service", "", "Filter by service when trace-id is omitted")
	f.BoolVar(&opts.dryRun, "dry-run", false, "Print the locally redacted bundle JSON without uploading")
	f.BoolVar(&opts.jsonOut, "json", false, "Print raw JSON response from the share endpoint")
	return cmd
}

func runShare(ctx context.Context, out io.Writer, client apiClient, traceID string, opts shareOptions) error {
	tid, err := parseNonzeroTraceID(traceID, "trace ID")
	if err != nil {
		return err
	}
	traceRaw, err := client.fetch(ctx, "/api/traces/"+tid.String()+"?logs=1")
	if err != nil {
		return err
	}

	explainPath := "/api/traces/" + tid.String() + "/explain"
	if opts.against != "" {
		ref, err := parseNonzeroTraceID(opts.against, "--against trace ID")
		if err != nil {
			return err
		}
		explainPath += "?against=" + ref.String()
	}
	// Explain can fail on incomplete traces; still allow sharing the raw waterfall if so.
	explainRaw, explainErr := client.fetch(ctx, explainPath)
	if explainErr != nil {
		explainRaw = nil
	}

	bundle := relay.ShareBundle{
		Version:   1,
		CreatedAt: time.Now().UTC(),
		Trace:     json.RawMessage(traceRaw),
	}
	if len(explainRaw) > 0 {
		bundle.Explain = json.RawMessage(explainRaw)
	}
	encoded, err := json.Marshal(bundle)
	if err != nil {
		return err
	}
	redacted, err := relay.RedactShareJSON(encoded)
	if err != nil {
		return fmt.Errorf("redact share payload: %w", err)
	}
	if len(redacted) > relay.MaxShareBytes {
		return fmt.Errorf("redacted trace is %d bytes, exceeding the %d byte share limit", len(redacted), relay.MaxShareBytes)
	}
	if opts.dryRun {
		return writeIndentedJSON(out, redacted)
	}

	baseURL := strings.TrimRight(cmp.Or(strings.TrimSpace(opts.shareURL), strings.TrimSpace(os.Getenv("SABI_SHARE_URL")), relay.DefaultShareURL), "/")
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return errors.New("invalid --share-url: expected an HTTP or HTTPS base URL without credentials")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/share", bytes.NewReader(redacted))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	httpClient := &http.Client{Timeout: 15 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("upload shared trace: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("share endpoint returned HTTP %d: %s", resp.StatusCode, terminalText(strings.TrimSpace(string(respBody))))
	}
	if opts.jsonOut {
		return writeIndentedJSON(out, respBody)
	}
	var res relay.ShareResponse
	if err := json.Unmarshal(respBody, &res); err != nil || res.URL == "" {
		return errors.New("invalid response from share endpoint")
	}
	_, err = fmt.Fprintf(out, "%s (expires %s)\n", terminalText(res.URL), res.ExpiresAt.UTC().Format("2006-01-02"))
	return err
}
