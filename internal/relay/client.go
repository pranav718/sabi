package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

type TunnelClientConfig struct {
	URL       string
	AuthToken string
	OnReady   func(hello TunnelMessage)
	OnError   func(err error)
}

// RunTunnelClient maintains an outbound WebSocket tunnel to a Sabi relay,
// dispatching incoming OTLP/HTTP requests directly into localOTLPHandler.
func RunTunnelClient(ctx context.Context, cfg TunnelClientConfig, localOTLPHandler http.Handler) error {
	targetURL := strings.TrimSpace(cfg.URL)
	if targetURL == "" {
		targetURL = DefaultTunnelURL
	}
	u, err := url.Parse(targetURL)
	if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Hostname() == "" || u.User != nil {
		return errors.New("invalid --tunnel-url: expected a ws:// or wss:// URL with a host")
	}

	backoff := time.Second
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		connectedAt := time.Now()
		err := runTunnelSession(ctx, targetURL, cfg.AuthToken, localOTLPHandler, cfg.OnReady)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil && cfg.OnError != nil {
			cfg.OnError(err)
		}
		if time.Since(connectedAt) > 30*time.Second {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func runTunnelSession(ctx context.Context, targetURL, authToken string, localOTLP http.Handler, onReady func(TunnelMessage)) error {
	var dialOpts *websocket.DialOptions
	if authToken != "" {
		dialOpts = &websocket.DialOptions{
			HTTPHeader: http.Header{"Authorization": {"Bearer " + authToken}},
		}
	}
	conn, resp, err := websocket.Dial(ctx, targetURL, dialOpts)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return fmt.Errorf("connect tunnel relay: %w", err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(MaxTunnelFrameBytes)

	_, helloRaw, err := conn.Read(ctx)
	if err != nil {
		return fmt.Errorf("read tunnel hello: %w", err)
	}
	var hello TunnelMessage
	if err := json.Unmarshal(helloRaw, &hello); err != nil || hello.Type != MsgHello || hello.Endpoint == "" || hello.Token == "" {
		return errors.New("invalid tunnel hello from relay")
	}
	if onReady != nil {
		onReady(hello)
	}

	var writeMu sync.Mutex
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		var msg TunnelMessage
		if json.Unmarshal(data, &msg) != nil || msg.Type != MsgRequest || msg.RequestID == "" {
			continue
		}
		wg.Add(1)
		go func(reqMsg TunnelMessage) {
			defer wg.Done()
			respMsg := dispatchLocalOTLP(ctx, localOTLP, reqMsg)
			out, err := json.Marshal(respMsg)
			if err != nil {
				return
			}
			writeMu.Lock()
			_ = conn.Write(ctx, websocket.MessageText, out)
			writeMu.Unlock()
		}(msg)
	}
}

func dispatchLocalOTLP(ctx context.Context, handler http.Handler, msg TunnelMessage) TunnelMessage {
	if msg.Method != http.MethodPost || !AllowedOTLPPath(msg.Path) {
		return TunnelMessage{
			Type:        MsgResponse,
			RequestID:   msg.RequestID,
			Status:      http.StatusNotFound,
			ContentType: "text/plain",
			Body:        []byte("unsupported path"),
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://sabi.local"+msg.Path, bytes.NewReader(msg.Body))
	if err != nil {
		return TunnelMessage{
			Type:      MsgResponse,
			RequestID: msg.RequestID,
			Status:    http.StatusBadRequest,
		}
	}
	if msg.ContentType != "" {
		req.Header.Set("Content-Type", msg.ContentType)
	}
	if msg.ContentEncoding != "" {
		req.Header.Set("Content-Encoding", msg.ContentEncoding)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	res := rec.Result()
	defer res.Body.Close()
	return TunnelMessage{
		Type:        MsgResponse,
		RequestID:   msg.RequestID,
		Status:      res.StatusCode,
		ContentType: res.Header.Get("Content-Type"),
		Body:        rec.Body.Bytes(),
	}
}
