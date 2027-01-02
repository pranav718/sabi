package relay

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/time/rate"
)

type TunnelHubConfig struct {
	BaseDomain       string
	RelayHost        string
	IngestDomain     string
	Scheme           string // "https" in production, "http" in local tests
	AuthToken        string // optional operator token required to open tunnels
	MaxTunnels       int
	MaxTunnelsPerIP  int
	MaxBodyBytes     int
	ForwardTimeout   time.Duration
	RequestsPerSec   rate.Limit
	RequestsBurst    int
}

type TunnelHub struct {
	baseDomain      string
	relayHost       string
	ingestDomain    string
	scheme          string
	authToken       string
	maxTunnels      int
	maxTunnelsPerIP int
	maxBodyBytes    int
	forwardTimeout  time.Duration
	reqRate         rate.Limit
	reqBurst        int

	mu      sync.RWMutex
	tunnels map[string]*activeTunnel
	perIP   map[string]int
}

type activeTunnel struct {
	subdomain string
	token     string
	clientIP  string
	conn      *websocket.Conn
	limiter   *rate.Limiter

	writeMu sync.Mutex
	pendMu  sync.Mutex
	pending map[string]chan TunnelMessage
	closed  chan struct{}
}

func NewTunnelHub(cfg TunnelHubConfig) *TunnelHub {
	base := strings.ToLower(strings.TrimSpace(cfg.BaseDomain))
	if base == "" {
		base = DefaultBaseDomain
	}
	relayHost := strings.ToLower(strings.TrimSpace(cfg.RelayHost))
	if relayHost == "" {
		relayHost = DefaultRelayHost
	}
	ingestDomain := strings.ToLower(strings.TrimSpace(cfg.IngestDomain))
	if ingestDomain == "" {
		ingestDomain = DefaultIngestDomain
	}
	scheme := strings.TrimSpace(cfg.Scheme)
	if scheme == "" {
		scheme = "https"
	}
	maxTunnels := cfg.MaxTunnels
	if maxTunnels <= 0 {
		maxTunnels = 256
	}
	maxPerIP := cfg.MaxTunnelsPerIP
	if maxPerIP <= 0 {
		maxPerIP = 4
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = MaxTunnelBodyBytes
	}
	fwdTimeout := cfg.ForwardTimeout
	if fwdTimeout <= 0 {
		fwdTimeout = 20 * time.Second
	}
	reqRate := cfg.RequestsPerSec
	if reqRate <= 0 {
		reqRate = 30
	}
	reqBurst := cfg.RequestsBurst
	if reqBurst <= 0 {
		reqBurst = 60
	}
	return &TunnelHub{
		baseDomain:      base,
		relayHost:       relayHost,
		ingestDomain:    ingestDomain,
		scheme:          scheme,
		authToken:       cfg.AuthToken,
		maxTunnels:      maxTunnels,
		maxTunnelsPerIP: maxPerIP,
		maxBodyBytes:    maxBody,
		forwardTimeout:  fwdTimeout,
		reqRate:         reqRate,
		reqBurst:        reqBurst,
		tunnels:         make(map[string]*activeTunnel),
		perIP:           make(map[string]int),
	}
}

// CheckTLS answers Caddy's on_demand_tls `ask` endpoint.
// Only the static base/relay hosts and currently connected ingest subdomains are approved.
func (h *TunnelHub) CheckTLS(host string) bool {
	host = strings.ToLower(strings.TrimSpace(stripPort(host)))
	if host == "" {
		return false
	}
	if host == h.baseDomain || host == h.relayHost {
		return true
	}
	sub, ok := h.extractSubdomain(host)
	if !ok {
		return false
	}
	h.mu.RLock()
	_, exists := h.tunnels[sub]
	h.mu.RUnlock()
	return exists
}

func (h *TunnelHub) HandleTLSCheck(w http.ResponseWriter, r *http.Request) {
	domain := r.URL.Query().Get("domain")
	if !h.CheckTLS(domain) {
		http.Error(w, "unknown domain", http.StatusForbidden)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *TunnelHub) extractSubdomain(host string) (string, bool) {
	host = strings.ToLower(stripPort(host))
	suffix := "." + h.ingestDomain
	if !strings.HasSuffix(host, suffix) {
		return "", false
	}
	sub := strings.TrimSuffix(host, suffix)
	if len(sub) != 8 || strings.Contains(sub, ".") {
		return "", false
	}
	for i := range len(sub) {
		c := sub[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return "", false
		}
	}
	return sub, true
}

// HandleControl accepts an outbound WebSocket tunnel registration from `sabi serve --tunnel`.
func (h *TunnelHub) HandleControl(w http.ResponseWriter, r *http.Request) {
	if h.authToken != "" {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(h.authToken)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	ip := clientIP(r)
	h.mu.Lock()
	if len(h.tunnels) >= h.maxTunnels || h.perIP[ip] >= h.maxTunnelsPerIP {
		h.mu.Unlock()
		http.Error(w, "tunnel capacity reached", http.StatusTooManyRequests)
		return
	}
	sub, err := h.allocateSubdomainLocked()
	if err != nil {
		h.mu.Unlock()
		http.Error(w, "allocation failed", http.StatusInternalServerError)
		return
	}
	token, err := randomHex(24)
	if err != nil {
		h.mu.Unlock()
		http.Error(w, "allocation failed", http.StatusInternalServerError)
		return
	}
	at := &activeTunnel{
		subdomain: sub,
		token:     token,
		clientIP:  ip,
		limiter:   rate.NewLimiter(h.reqRate, h.reqBurst),
		pending:   make(map[string]chan TunnelMessage),
		closed:    make(chan struct{}),
	}
	h.tunnels[sub] = at
	h.perIP[ip]++
	h.mu.Unlock()

	defer func() {
		close(at.closed)
		h.mu.Lock()
		delete(h.tunnels, sub)
		if h.perIP[ip] <= 1 {
			delete(h.perIP, ip)
		} else {
			h.perIP[ip]--
		}
		h.mu.Unlock()
	}()

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true, // CLI WebSocket clients do not send browser Origin headers
	})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(MaxTunnelFrameBytes)
	at.conn = conn

	endpoint := fmt.Sprintf("%s://%s.%s", h.scheme, sub, h.ingestDomain)
	if err := at.writeMessage(r.Context(), TunnelMessage{
		Type:      MsgHello,
		Subdomain: sub,
		Endpoint:  endpoint,
		Token:     token,
	}); err != nil {
		return
	}

	// Keepalive pings detect dead laptops promptly and free subdomains.
	pingStop := make(chan struct{})
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(25 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-pingStop:
				return
			case <-ticker.C:
				pctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
				err := conn.Ping(pctx)
				cancel()
				if err != nil {
					conn.Close(websocket.StatusGoingAway, "ping timeout")
					return
				}
			}
		}
	}()

	for {
		_, data, err := conn.Read(r.Context())
		if err != nil {
			break
		}
		var msg TunnelMessage
		if json.Unmarshal(data, &msg) != nil {
			continue
		}
		if msg.Type == MsgResponse && msg.RequestID != "" {
			at.deliverResponse(msg)
		}
	}
	close(pingStop)
	<-pingDone
}

// HandleIngest forwards bearer-authenticated OTLP/HTTP POST requests to the matching tunnel.
func (h *TunnelHub) HandleIngest(w http.ResponseWriter, r *http.Request) {
	sub, ok := h.extractSubdomain(r.Host)
	if !ok {
		http.Error(w, "unknown ingest host", http.StatusNotFound)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "only OTLP POST requests are allowed", http.StatusMethodNotAllowed)
		return
	}
	if !AllowedOTLPPath(r.URL.Path) {
		http.Error(w, "only OTLP /v1/traces, /v1/logs, and /v1/metrics paths are allowed", http.StatusNotFound)
		return
	}

	h.mu.RLock()
	at := h.tunnels[sub]
	h.mu.RUnlock()
	if at == nil || at.conn == nil {
		http.Error(w, "tunnel offline", http.StatusBadGateway)
		return
	}

	authHeader := r.Header.Get("Authorization")
	if !strings.HasPrefix(authHeader, "Bearer ") ||
		subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(authHeader, "Bearer ")), []byte(at.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !at.limiter.Allow() {
		http.Error(w, "tunnel rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.maxBodyBytes)+1))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	if len(body) > h.maxBodyBytes {
		http.Error(w, "OTLP payload exceeds tunnel limit", http.StatusRequestEntityTooLarge)
		return
	}

	reqID, err := randomHex(8)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	ch := at.registerPending(reqID)
	defer at.unregisterPending(reqID)

	fwdCtx, cancel := context.WithTimeout(r.Context(), h.forwardTimeout)
	defer cancel()

	err = at.writeMessage(fwdCtx, TunnelMessage{
		Type:            MsgRequest,
		RequestID:       reqID,
		Method:          http.MethodPost,
		Path:            r.URL.Path,
		ContentType:     r.Header.Get("Content-Type"),
		ContentEncoding: r.Header.Get("Content-Encoding"),
		Body:            body,
	})
	if err != nil {
		http.Error(w, "tunnel disconnected", http.StatusBadGateway)
		return
	}

	select {
	case resp := <-ch:
		if resp.ContentType != "" {
			w.Header().Set("Content-Type", resp.ContentType)
		}
		status := resp.Status
		if status < 100 || status > 599 {
			status = http.StatusBadGateway
		}
		w.WriteHeader(status)
		_, _ = w.Write(resp.Body)
	case <-at.closed:
		http.Error(w, "tunnel disconnected", http.StatusBadGateway)
	case <-fwdCtx.Done():
		http.Error(w, "tunnel upstream timeout", http.StatusGatewayTimeout)
	}
}

func (at *activeTunnel) writeMessage(ctx context.Context, msg TunnelMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	at.writeMu.Lock()
	defer at.writeMu.Unlock()
	return at.conn.Write(ctx, websocket.MessageText, data)
}

func (at *activeTunnel) registerPending(id string) chan TunnelMessage {
	ch := make(chan TunnelMessage, 1)
	at.pendMu.Lock()
	at.pending[id] = ch
	at.pendMu.Unlock()
	return ch
}

func (at *activeTunnel) unregisterPending(id string) {
	at.pendMu.Lock()
	delete(at.pending, id)
	at.pendMu.Unlock()
}

func (at *activeTunnel) deliverResponse(msg TunnelMessage) {
	at.pendMu.Lock()
	ch, ok := at.pending[msg.RequestID]
	if ok {
		delete(at.pending, msg.RequestID)
	}
	at.pendMu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

func (h *TunnelHub) allocateSubdomainLocked() (string, error) {
	for range 16 {
		id, err := randomID(8)
		if err != nil {
			return "", err
		}
		if _, exists := h.tunnels[id]; !exists {
			return id, nil
		}
	}
	return "", errors.New("could not allocate unique subdomain")
}

func randomHex(nBytes int) (string, error) {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func stripPort(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}

func clientIP(r *http.Request) string {
	// Trust X-Forwarded-For only from loopback reverse proxies (e.g. local Caddy).
	remote := stripPort(r.RemoteAddr)
	if ip := net.ParseIP(remote); ip != nil && ip.IsLoopback() {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			first, _, _ := strings.Cut(xff, ",")
			if trimmed := strings.TrimSpace(first); trimmed != "" {
				return trimmed
			}
		}
	}
	return remote
}
