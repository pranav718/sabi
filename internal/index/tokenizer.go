package index

import (
	"strings"
	"unicode"
)

func NormalizeTerm(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func Tokenize(s string) []string {
	if s == "" {
		return nil
	}

	var tokens []string
	var seen map[string]struct{}
	var b strings.Builder

	flush := func() {
		if b.Len() == 0 {
			return
		}
		tok := b.String()
		b.Reset()

		if seen != nil {
			if _, ok := seen[tok]; ok {
				return
			}
			seen[tok] = struct{}{}
			tokens = append(tokens, tok)
			return
		}
		for _, existing := range tokens {
			if existing == tok {
				return
			}
		}
		tokens = append(tokens, tok)
		if len(tokens) == 16 {
			seen = make(map[string]struct{}, 32)
			for _, existing := range tokens {
				seen[existing] = struct{}{}
			}
		}
	}

	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			b.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return tokens
}
