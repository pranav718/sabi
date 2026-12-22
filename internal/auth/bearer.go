// Package auth verifies the shared bearer credential for Sabi's listeners.
package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

// Bearer's zero value disables authentication.
type Bearer struct {
	enabled bool
	digest  [sha256.Size]byte
}

func NewBearer(token string) Bearer {
	if token == "" {
		return Bearer{}
	}
	return Bearer{enabled: true, digest: sha256.Sum256([]byte(token))}
}

// Valid requires a single, unambiguous Authorization header.
func (b Bearer) Valid(values []string) bool {
	if !b.enabled {
		return true
	}
	if len(values) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	// Compare fixed-length digests even when the supplied token has a different length.
	got := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(got[:], b.digest[:]) == 1
}

func (b Bearer) Protect(next http.Handler) http.Handler {
	if !b.enabled {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !b.Valid(r.Header.Values("Authorization")) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
