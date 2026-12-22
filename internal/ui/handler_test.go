package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestUIHandler(t *testing.T) {
	h := Handler()

	for _, p := range []string{"/", "/trace", "/topology"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status %d", p, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Fatalf("GET %s: Content-Type = %q", p, ct)
		}
		if !strings.Contains(rec.Body.String(), "<title>Sabi</title>") {
			t.Fatalf("GET %s: missing index title", p)
		}
	}

	cssRec := httptest.NewRecorder()
	h.ServeHTTP(cssRec, httptest.NewRequest(http.MethodGet, "/styles.css", nil))
	if cssRec.Code != http.StatusOK || !strings.Contains(cssRec.Header().Get("Content-Type"), "css") {
		t.Fatalf("GET /styles.css: status=%d ct=%q", cssRec.Code, cssRec.Header().Get("Content-Type"))
	}

	jsRec := httptest.NewRecorder()
	h.ServeHTTP(jsRec, httptest.NewRequest(http.MethodGet, "/app.js", nil))
	if jsRec.Code != http.StatusOK || !strings.Contains(jsRec.Body.String(), "/api/traces/") || !strings.Contains(jsRec.Body.String(), "/api/alerts") || !strings.Contains(jsRec.Body.String(), "/api/logs") || !strings.Contains(jsRec.Body.String(), "/api/metrics") {
		t.Fatalf("GET /app.js: status=%d ct=%q", jsRec.Code, jsRec.Header().Get("Content-Type"))
	}

	missRec := httptest.NewRecorder()
	h.ServeHTTP(missRec, httptest.NewRequest(http.MethodGet, "/missing.js", nil))
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("GET /missing.js: status=%d, want 404", missRec.Code)
	}
}
