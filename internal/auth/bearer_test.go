package auth

import "testing"

func TestBearer(t *testing.T) {
	b := NewBearer("secret")
	for _, tt := range []struct {
		headers []string
		want    bool
	}{
		{nil, false},
		{[]string{"secret"}, false},
		{[]string{"Basic secret"}, false},
		{[]string{"Bearer "}, false},
		{[]string{"Bearer SECRET"}, false},
		{[]string{"Bearer secret", "Bearer secret"}, false},
		{[]string{"Bearer secret"}, true},
		{[]string{"bearer secret"}, true},
	} {
		if b.Valid(tt.headers) != tt.want {
			t.Errorf("Valid(%q) want %v", tt.headers, tt.want)
		}
		if !NewBearer("").Valid(tt.headers) {
			t.Errorf("disabled auth rejected %q", tt.headers)
		}
	}
}
