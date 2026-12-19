package index

import (
	"slices"
	"strings"
	"unicode"
)

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

func isASCIITokenChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func NormalizeTerm(s string) string {
	start := 0
	end := len(s)
	for start < end && isASCIISpace(s[start]) {
		start++
	}
	for end > start && isASCIISpace(s[end-1]) {
		end--
	}
	if start == end {
		return ""
	}
	hasUpper := false
	for i := start; i < end; i++ {
		c := s[i]
		if c >= 0x80 {
			return strings.ToLower(strings.TrimSpace(s))
		}
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return s[start:end]
	}
	buf := make([]byte, end-start)
	for i := start; i < end; i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i-start] = c
	}
	return string(buf)
}

func Tokenize(s string) []string {
	return tokenize(s, nil)
}

func ContainsText(target, query string) bool {
	var wanted [16]string
	return ContainsTokens(target, tokenize(query, wanted[:]))
}

func ContainsTokens(target string, need []string) bool {
	var available [16]string
	if len(need) == 0 {
		return true
	}
	have := tokenize(target, available[:])
	for _, tok := range need {
		if !slices.Contains(have, tok) {
			return false
		}
	}
	return true
}

func tokenize(s string, scratch []string) []string {
	if s == "" {
		return nil
	}
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			ascii = false
			break
		}
	}
	if ascii {
		return tokenizeASCII(s, scratch[:0])
	}
	return tokenizeUnicode(s, scratch[:0])
}

func tokenizeASCII(s string, tokens []string) []string {
	var seen map[string]struct{}

	addTok := func(tok string) {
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

	i := 0
	for i < len(s) {
		for i < len(s) && !isASCIITokenChar(s[i]) {
			i++
		}
		if i >= len(s) {
			break
		}
		start := i
		hasUpper := false
		for i < len(s) && isASCIITokenChar(s[i]) {
			if s[i] >= 'A' && s[i] <= 'Z' {
				hasUpper = true
			}
			i++
		}
		if !hasUpper {
			addTok(s[start:i])
			continue
		}
		buf := make([]byte, i-start)
		for j := start; j < i; j++ {
			c := s[j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[j-start] = c
		}
		addTok(string(buf))
	}
	return tokens
}

func tokenizeUnicode(s string, tokens []string) []string {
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
