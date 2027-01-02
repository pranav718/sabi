package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultBaseDomain   = "sabi.knightkun.codes"
	DefaultRelayHost    = "relay.sabi.knightkun.codes"
	DefaultIngestDomain = "ingest.sabi.knightkun.codes"
	DefaultShareURL     = "https://" + DefaultBaseDomain
	DefaultTunnelURL    = "wss://" + DefaultRelayHost + "/v1/tunnel"

	MaxShareBytes       = 512 << 10 // 512 KiB per shared trace bundle
	MaxTunnelBodyBytes  = 4 << 20   // 4 MiB per OTLP ingest request
	MaxTunnelFrameBytes = 6 << 20   // 6 MiB WebSocket frame limit (body + JSON/base64 overhead)
	DefaultShareTTL     = 14 * 24 * time.Hour
)

const (
	MsgHello    = "hello"
	MsgRequest  = "request"
	MsgResponse = "response"
)

// TunnelMessage is the JSON envelope exchanged over the Sabi relay WebSocket.
type TunnelMessage struct {
	Type string `json:"type"`

	// Hello fields (relay -> client).
	Subdomain string `json:"subdomain,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	Token     string `json:"token,omitempty"`

	// Request/Response fields.
	RequestID       string `json:"request_id,omitempty"`
	Method          string `json:"method,omitempty"`
	Path            string `json:"path,omitempty"`
	ContentType     string `json:"content_type,omitempty"`
	ContentEncoding string `json:"content_encoding,omitempty"`
	Status          int    `json:"status,omitempty"`
	Body            []byte `json:"body,omitempty"`
}

// ShareBundle is the redacted JSON payload uploaded by `sabi share`.
type ShareBundle struct {
	Version   int             `json:"version"`
	CreatedAt time.Time       `json:"created_at,omitempty"`
	Trace     json.RawMessage `json:"trace"`
	Explain   json.RawMessage `json:"explain,omitempty"`
}

// ShareResponse is returned by POST /api/share.
type ShareResponse struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

var (
	secretKeyPattern = regexp.MustCompile(`(?i)(?:^|[._-])(authorization|password|passwd|secret|token|api[_-]?key|cookie|set[_-]?cookie|credential|private[_-]?key|access[_-]?key|session[_-]?id)(?:$|[._-])`)
	secretValPattern = regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+\S+|(?:password|passwd|secret|token|api[_-]?key|authorization|cookie)\s*[:=]\s*\S+|\b(?:sk-[a-z0-9_-]{12,}|gh[pousr]_[a-z0-9]{16,}|akia[0-9a-z]{16})\b`)
	emailPattern     = regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b`)
)

// RedactShareJSON recursively scrubs sensitive keys and credential-like values
// from a ShareBundle JSON payload before upload or storage.
func RedactShareJSON(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty share payload")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	scrubbed := redactValue("", doc)
	return json.Marshal(scrubbed)
}

func redactValue(key string, v any) any {
	if key != "" && secretKeyPattern.MatchString(key) {
		return "[redacted]"
	}
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		// Handle OTel-style {"key": "...", "value": ...} attribute pairs cleanly.
		if attrKey, ok := x["key"].(string); ok && secretKeyPattern.MatchString(attrKey) {
			for k, val := range x {
				if k == "key" {
					out[k] = val
				} else {
					out[k] = "[redacted]"
				}
			}
			return out
		}
		for k, val := range x {
			out[k] = redactValue(k, val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = redactValue("", item)
		}
		return out
	case string:
		return redactString(x)
	default:
		return v
	}
}

func redactString(s string) string {
	if s == "" {
		return s
	}
	s = secretValPattern.ReplaceAllString(s, "[redacted]")
	s = emailPattern.ReplaceAllString(s, "[redacted-email]")
	return strings.TrimSpace(s)
}

// AllowedOTLPPath returns true only for standard OTLP/HTTP signal ingest paths.
func AllowedOTLPPath(path string) bool {
	switch path {
	case "/v1/traces", "/v1/logs", "/v1/metrics":
		return true
	default:
		return false
	}
}
