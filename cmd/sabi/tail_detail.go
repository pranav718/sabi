package main

import (
	"bytes"
	"context"
	"strings"
)

func loadTailDetail(ctx context.Context, client apiClient, id string) []string {
	var traceOut bytes.Buffer
	if err := runTrace(ctx, &traceOut, client, id, false, false); err != nil {
		return []string{"trace error: " + safeDetailError(client, err)}
	}
	lines := append([]string{"Waterfall"}, splitDetailLines(traceOut.String())...)

	var explainOut bytes.Buffer
	lines = append(lines, "", "Explanation")
	if err := runExplain(ctx, &explainOut, client, id, "", false); err != nil {
		return append(lines, "explain error: "+safeDetailError(client, err))
	}
	return append(lines, splitDetailLines(explainOut.String())...)
}

func splitDetailLines(s string) []string {
	s = strings.TrimRight(s, "\r\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func safeDetailError(client apiClient, err error) string {
	return terminalText(client.redact(err.Error()))
}
