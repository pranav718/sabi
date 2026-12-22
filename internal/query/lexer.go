package query

import (
	"fmt"
	"strings"
	"time"
)

type TokenKind uint8

const (
	TokenEOF TokenKind = iota
	TokenIdent
	TokenString
	TokenNumber
	TokenDuration
	TokenEq
	TokenNeq
	TokenContains
	TokenGt
	TokenGte
	TokenLt
	TokenLte
	TokenPipe
	TokenLParen
	TokenRParen
	TokenComma
)

type Token struct {
	Kind TokenKind
	Text string
	Pos  int
}

func Lex(input string) ([]Token, error) {
	var tokens []Token
	i := 0
	n := len(input)

	for i < n {
		c := input[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}

		pos := i + 1
		switch c {
		case '=':
			tokens = append(tokens, Token{Kind: TokenEq, Text: "=", Pos: pos})
			i++
		case '~':
			tokens = append(tokens, Token{Kind: TokenContains, Text: "~", Pos: pos})
			i++
		case '|':
			tokens = append(tokens, Token{Kind: TokenPipe, Text: "|", Pos: pos})
			i++
		case '(':
			tokens = append(tokens, Token{Kind: TokenLParen, Text: "(", Pos: pos})
			i++
		case ')':
			tokens = append(tokens, Token{Kind: TokenRParen, Text: ")", Pos: pos})
			i++
		case ',':
			tokens = append(tokens, Token{Kind: TokenComma, Text: ",", Pos: pos})
			i++
		case '!':
			if i+1 < n && input[i+1] == '=' {
				tokens = append(tokens, Token{Kind: TokenNeq, Text: "!=", Pos: pos})
				i += 2
			} else {
				return nil, &SyntaxError{Pos: pos, Msg: "unexpected '!', expected '!='"}
			}
		case '>':
			if i+1 < n && input[i+1] == '=' {
				tokens = append(tokens, Token{Kind: TokenGte, Text: ">=", Pos: pos})
				i += 2
			} else {
				tokens = append(tokens, Token{Kind: TokenGt, Text: ">", Pos: pos})
				i++
			}
		case '<':
			if i+1 < n && input[i+1] == '=' {
				tokens = append(tokens, Token{Kind: TokenLte, Text: "<=", Pos: pos})
				i += 2
			} else {
				tokens = append(tokens, Token{Kind: TokenLt, Text: "<", Pos: pos})
				i++
			}
		case '"', '\'':
			s, next, err := lexString(input, i)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, Token{Kind: TokenString, Text: s, Pos: pos})
			i = next
		default:
			if isDigit(c) || (c == '-' && i+1 < n && isDigit(input[i+1])) {
				tok, next := lexNumberOrIdent(input, i)
				tokens = append(tokens, tok)
				i = next
			} else if isIdentStart(c) {
				start := i
				for i < n && isIdentCont(input[i]) {
					i++
				}
				tokens = append(tokens, Token{Kind: TokenIdent, Text: input[start:i], Pos: pos})
			} else {
				return nil, &SyntaxError{Pos: pos, Msg: fmt.Sprintf("unexpected character %q", c)}
			}
		}
	}

	tokens = append(tokens, Token{Kind: TokenEOF, Pos: n + 1})
	return tokens, nil
}

func lexString(input string, start int) (string, int, error) {
	quote := input[start]
	pos := start + 1
	i := start + 1
	n := len(input)
	var b strings.Builder

	for i < n {
		c := input[i]
		if c == quote {
			return b.String(), i + 1, nil
		}
		if c == '\\' {
			if i+1 >= n {
				return "", 0, &SyntaxError{Pos: pos, Msg: "unterminated escape sequence"}
			}
			i++
			switch input[i] {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case '\\':
				b.WriteByte('\\')
			case '"':
				b.WriteByte('"')
			case '\'':
				b.WriteByte('\'')
			default:
				b.WriteByte(input[i])
			}
			i++
			continue
		}
		b.WriteByte(c)
		i++
	}
	return "", 0, &SyntaxError{Pos: pos, Msg: "unterminated string literal"}
}

func lexNumberOrIdent(input string, start int) (Token, int) {
	pos := start + 1
	n := len(input)
	i := start

	if i < n && input[i] == '-' {
		i++
	}
	for i < n && isDigit(input[i]) {
		i++
	}
	if i < n && input[i] == '.' && i+1 < n && isDigit(input[i+1]) {
		i++
		for i < n && isDigit(input[i]) {
			i++
		}
	}
	numEnd := i

	for i < n && isIdentCont(input[i]) {
		i++
	}

	if i == numEnd {
		return Token{Kind: TokenNumber, Text: input[start:i], Pos: pos}, i
	}

	suffix := input[numEnd:i]
	if isDurationUnit(suffix) {
		return Token{Kind: TokenDuration, Text: input[start:i], Pos: pos}, i
	}
	if _, err := time.ParseDuration(input[start:i]); err == nil {
		return Token{Kind: TokenDuration, Text: input[start:i], Pos: pos}, i
	}
	return Token{Kind: TokenIdent, Text: input[start:i], Pos: pos}, i
}

func isDurationUnit(s string) bool {
	switch s {
	case "ns", "us", "ms", "s", "m", "h":
		return true
	default:
		return false
	}
}

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '/'
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || isDigit(c) || c == '.' || c == '-' || c == ':'
}
