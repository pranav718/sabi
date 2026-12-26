package changes

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/pranav718/sabi/internal/model"
)

func TestErrorPattern(t *testing.T) {
	s := model.Span{Status: model.StatusError, StatusMsg: "HTTP 503 for order 19 (deadbeef) token=secret"}
	first := errorPattern(&s)
	s.StatusMsg = "HTTP 503 for order 21 (66d6656e-87ba-423a-a379-8c76fee5ee9f) token=other"
	if got := errorPattern(&s); got != first || strings.Contains(got, "secret") {
		t.Fatalf("patterns %q and %q", first, got)
	}
	s.StatusMsg = strings.Replace(s.StatusMsg, "503", "404", 1)
	if errorPattern(&s) == first {
		t.Fatal("merged different status codes")
	}
	s.StatusMsg = strings.Repeat("界", 10000)
	if got := errorPattern(&s); len(got) > 128 || !utf8.ValidString(got) {
		t.Fatalf("long pattern: %.150q", got)
	}
	s.Events = []model.SpanEvent{{Name: "exception", Attributes: []model.Attribute{model.StringAttr("exception.type", "Timeout")}}}
	if got := errorPattern(&s); got != "Timeout" {
		t.Fatal(got)
	}
}

func TestErrorPatternRedactsCredentials(t *testing.T) {
	for _, msg := range []string{
		"login failed password: sensitive", "failed with passwd=sensitive", "X-API-Key: sensitive",
		"access_token = sensitive", "Authorization: Bearer sensitive", "client_secret=sensitive",
		"failed password sensitive",
	} {
		got := errorPattern(&model.Span{Status: model.StatusError, StatusMsg: msg})
		if strings.Contains(got, "sensitive") {
			t.Errorf("unredacted pattern %q", got)
		}
	}
}
