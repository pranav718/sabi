package changes

import (
	"cmp"
	"regexp"
	"strings"

	"github.com/pranav718/sabi/internal/model"
)

var (
	privateValue = regexp.MustCompile(`(?i)\S+@\S+|"(?:\\.|[^"\\])*(?:"|$)|'[^']*(?:'|$)|\b(?:bearer|basic)\s+\S+|(?:password|passwd|secret|token|api[_-]?key|authorization|cookie)(?:\s*[:=]|\s+).*$`)
	statusPrefix = regexp.MustCompile(`(?i)^(?:http(?:/\d\.\d)?\s+|status[ =:]+)?[45]\d\d\b`)
	variableID   = regexp.MustCompile(`(?i)[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}|(?:0x)?[a-f0-9]{8,}|\d+`)
)

func errorPattern(s *model.Span) string {
	if s.Status != model.StatusError {
		return ""
	}
	attr := func(attrs []model.Attribute, key string) string {
		a, ok := model.FindAttr(attrs, key)
		if !ok || a.Type != model.AttrString {
			return ""
		}
		return errorLine(a.StrVal)
	}
	var eventType, message string
	for _, ev := range s.Events {
		if ev.Name != "exception" {
			continue
		}
		eventType = cmp.Or(eventType, attr(ev.Attributes, "exception.type"))
		message = cmp.Or(message, attr(ev.Attributes, "exception.message"))
		if eventType != "" {
			break
		}
	}
	raw := cmp.Or(
		attr(s.Attributes, "error.type"), attr(s.Attributes, "exception.type"), eventType,
		errorLine(s.StatusMsg), message, "error",
	)
	raw = privateValue.ReplaceAllString(raw, "?")
	prefix := statusPrefix.FindString(raw)
	raw = prefix + variableID.ReplaceAllString(raw[len(prefix):], "#")
	return cmp.Or(strings.ToValidUTF8(raw[:min(len(raw), 128)], ""), "error")
}

func errorLine(s string) string {
	s = s[:min(len(s), 512)]
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = s[:i]
	}
	return strings.Join(strings.Fields(s), " ")
}
