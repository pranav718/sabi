package query

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	maxParseDepth  = 64
	maxFilterNodes = 256
)

type parser struct {
	tokens []Token
	pos    int
	depth  int
	nodes  int
}

func (p *parser) addNode(pos int) error {
	p.nodes++
	if p.nodes > maxFilterNodes {
		return &SyntaxError{Pos: pos, Msg: "filter expression exceeds node limit"}
	}
	return nil
}

func Parse(input string) (*Query, error) {
	tokens, err := Lex(input)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	return p.parseQuery()
}

func (p *parser) cur() Token {
	if p.pos >= len(p.tokens) {
		return Token{Kind: TokenEOF}
	}
	return p.tokens[p.pos]
}

func (p *parser) advance() Token {
	tok := p.cur()
	if p.pos < len(p.tokens) {
		p.pos++
	}
	return tok
}

func (p *parser) isKeyword(kw string) bool {
	tok := p.cur()
	return tok.Kind == TokenIdent && strings.EqualFold(tok.Text, kw)
}

func (p *parser) parseQuery() (*Query, error) {
	q := &Query{}

	if p.cur().Kind != TokenEOF && p.cur().Kind != TokenPipe {
		filter, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		q.Filter = filter
	}

	for p.cur().Kind == TokenPipe {
		p.advance()
		if err := p.parsePipeStage(q); err != nil {
			return nil, err
		}
	}

	if p.cur().Kind != TokenEOF {
		tok := p.cur()
		return nil, &SyntaxError{Pos: tok.Pos, Msg: fmt.Sprintf("unexpected token %q", tok.Text)}
	}
	return q, nil
}

func (p *parser) parseOr() (FilterNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.isKeyword("OR") {
		opTok := p.advance()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		if err := p.addNode(opTok.Pos); err != nil {
			return nil, err
		}
		left = &BinaryExpr{Kind: FilterOr, Left: left, Right: right, Pos: opTok.Pos}
	}
	return left, nil
}

func (p *parser) parseAnd() (FilterNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for {
		if p.isKeyword("AND") {
			opTok := p.advance()
			right, err := p.parseNot()
			if err != nil {
				return nil, err
			}
			if err := p.addNode(opTok.Pos); err != nil {
				return nil, err
			}
			left = &BinaryExpr{Kind: FilterAnd, Left: left, Right: right, Pos: opTok.Pos}
			continue
		}
		if p.canStartPrimary() && !p.isKeyword("OR") {
			pos := p.cur().Pos
			right, err := p.parseNot()
			if err != nil {
				return nil, err
			}
			if err := p.addNode(pos); err != nil {
				return nil, err
			}
			left = &BinaryExpr{Kind: FilterAnd, Left: left, Right: right, Pos: pos}
			continue
		}
		break
	}
	return left, nil
}

func (p *parser) canStartPrimary() bool {
	k := p.cur().Kind
	return k == TokenLParen || k == TokenIdent
}

func (p *parser) parseNot() (FilterNode, error) {
	if p.isKeyword("NOT") {
		tok := p.advance()
		p.depth++
		if p.depth > maxParseDepth {
			return nil, &SyntaxError{Pos: tok.Pos, Msg: "expression nesting exceeds limit"}
		}
		child, err := p.parseNot()
		p.depth--
		if err != nil {
			return nil, err
		}
		if err := p.addNode(tok.Pos); err != nil {
			return nil, err
		}
		return &NotExpr{Child: child, Pos: tok.Pos}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (FilterNode, error) {
	tok := p.cur()
	if tok.Kind == TokenLParen {
		p.advance()
		p.depth++
		if p.depth > maxParseDepth {
			return nil, &SyntaxError{Pos: tok.Pos, Msg: "expression nesting exceeds limit"}
		}
		expr, err := p.parseOr()
		p.depth--
		if err != nil {
			return nil, err
		}
		if p.cur().Kind != TokenRParen {
			return nil, &SyntaxError{Pos: p.cur().Pos, Msg: "expected ')'"}
		}
		p.advance()
		return expr, nil
	}
	return p.parseComparison()
}

func (p *parser) parseComparison() (FilterNode, error) {
	fieldTok := p.cur()
	if fieldTok.Kind != TokenIdent {
		return nil, &SyntaxError{Pos: fieldTok.Pos, Msg: "expected field name"}
	}
	if strings.EqualFold(fieldTok.Text, "AND") || strings.EqualFold(fieldTok.Text, "OR") || strings.EqualFold(fieldTok.Text, "NOT") {
		return nil, &SyntaxError{Pos: fieldTok.Pos, Msg: fmt.Sprintf("unexpected keyword %q", fieldTok.Text)}
	}
	p.advance()

	opTok := p.cur()
	var op CompareOp
	switch opTok.Kind {
	case TokenEq:
		op = OpEq
	case TokenNeq:
		op = OpNeq
	case TokenContains:
		op = OpContains
	case TokenGt:
		op = OpGt
	case TokenGte:
		op = OpGte
	case TokenLt:
		op = OpLt
	case TokenLte:
		op = OpLte
	default:
		return nil, &SyntaxError{Pos: opTok.Pos, Msg: fmt.Sprintf("expected comparison operator after %q", fieldTok.Text)}
	}
	p.advance()

	val, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	if err := p.addNode(fieldTok.Pos); err != nil {
		return nil, err
	}
	return &CompareExpr{
		Field: fieldTok.Text,
		Op:    op,
		Value: val,
		Pos:   fieldTok.Pos,
	}, nil
}

func (p *parser) parseValue() (Value, error) {
	tok := p.cur()
	switch tok.Kind {
	case TokenString, TokenIdent:
		p.advance()
		return Value{Kind: ValString, Str: tok.Text}, nil
	case TokenNumber:
		p.advance()
		num, err := strconv.ParseFloat(tok.Text, 64)
		if err != nil {
			return Value{}, &SyntaxError{Pos: tok.Pos, Msg: fmt.Sprintf("invalid number %q", tok.Text)}
		}
		return Value{Kind: ValNumber, Str: tok.Text, Num: num}, nil
	case TokenDuration:
		p.advance()
		d, err := time.ParseDuration(tok.Text)
		if err != nil {
			return Value{}, &SyntaxError{Pos: tok.Pos, Msg: fmt.Sprintf("invalid duration %q", tok.Text)}
		}
		return Value{Kind: ValDuration, Str: tok.Text, Duration: d}, nil
	default:
		return Value{}, &SyntaxError{Pos: tok.Pos, Msg: "expected value"}
	}
}

func (p *parser) parsePipeStage(q *Query) error {
	tok := p.cur()
	if tok.Kind != TokenIdent {
		return &SyntaxError{Pos: tok.Pos, Msg: "expected pipe stage (bucket, aggregation, limit, or join)"}
	}

	if p.isKeyword("join") {
		if q.Agg != nil {
			return &SyntaxError{Pos: tok.Pos, Msg: "join requires spans before aggregation"}
		}
		p.advance()
		for _, keyword := range []string{"logs", "on", "trace_id"} {
			if !p.isKeyword(keyword) {
				return &SyntaxError{Pos: p.cur().Pos, Msg: "expected join logs on trace_id"}
			}
			p.advance()
		}
		if p.cur().Kind != TokenEOF {
			return &SyntaxError{Pos: p.cur().Pos, Msg: "join must be the last stage"}
		}
		q.JoinLogs = true
		return nil
	}

	if strings.EqualFold(tok.Text, "limit") {
		if q.Limit > 0 {
			return &SyntaxError{Pos: tok.Pos, Msg: "multiple limit stages are not supported"}
		}
		p.advance()
		numTok := p.cur()
		if numTok.Kind != TokenNumber {
			return &SyntaxError{Pos: numTok.Pos, Msg: "expected integer after limit"}
		}
		n, err := strconv.Atoi(numTok.Text)
		if err != nil || n <= 0 {
			return &SyntaxError{Pos: numTok.Pos, Msg: "limit must be a positive integer"}
		}
		p.advance()
		q.Limit = n
		return nil
	}

	if q.Limit > 0 {
		return &SyntaxError{Pos: tok.Pos, Msg: "aggregation stage cannot follow limit"}
	}
	if q.Agg != nil {
		return &SyntaxError{Pos: tok.Pos, Msg: "multiple aggregation stages are not supported"}
	}

	if strings.EqualFold(tok.Text, "bucket") {
		p.advance()
		if p.cur().Kind != TokenLParen {
			return &SyntaxError{Pos: p.cur().Pos, Msg: "expected '(' after bucket"}
		}
		p.advance()

		pos := p.cur().Pos
		interval, err := p.parseValue()
		if err != nil || interval.Duration <= 0 {
			return &SyntaxError{Pos: pos, Msg: "bucket interval must be a positive duration"}
		}
		if p.cur().Kind != TokenRParen {
			return &SyntaxError{Pos: p.cur().Pos, Msg: "expected ')' after bucket interval"}
		}
		p.advance()
		q.Bucket = interval.Duration
		tok = p.cur()
	}

	fn, ok := parseAggFunc(tok.Text)
	if !ok || tok.Kind != TokenIdent {
		if q.Bucket > 0 {
			return &SyntaxError{Pos: tok.Pos, Msg: fmt.Sprintf("expected aggregation after bucket, got %q", tok.Text)}
		}
		return &SyntaxError{Pos: tok.Pos, Msg: fmt.Sprintf("unknown pipe stage %q", tok.Text)}
	}
	p.advance()

	if p.cur().Kind != TokenLParen {
		return &SyntaxError{Pos: p.cur().Pos, Msg: fmt.Sprintf("expected '(' after %s", tok.Text)}
	}
	p.advance()

	var field string
	if p.cur().Kind == TokenRParen {
		if fn != AggCount {
			return &SyntaxError{Pos: p.cur().Pos, Msg: fmt.Sprintf("%s requires a field argument", fn.String())}
		}
		p.advance()
	} else {
		argTok := p.cur()
		if argTok.Kind != TokenIdent {
			return &SyntaxError{Pos: argTok.Pos, Msg: "expected field name inside aggregation"}
		}
		field = argTok.Text
		p.advance()
		if p.cur().Kind != TokenRParen {
			return &SyntaxError{Pos: p.cur().Pos, Msg: "expected ')'"}
		}
		p.advance()
	}

	var groupBy string
	if p.isKeyword("by") {
		p.advance()
		grpTok := p.cur()
		if grpTok.Kind != TokenIdent {
			return &SyntaxError{Pos: grpTok.Pos, Msg: "expected field name after 'by'"}
		}
		groupBy = grpTok.Text
		p.advance()
	}

	q.Agg = &AggStage{
		Func:    fn,
		Field:   field,
		GroupBy: groupBy,
		Pos:     tok.Pos,
	}
	return nil
}

func parseAggFunc(name string) (AggFunc, bool) {
	switch strings.ToLower(name) {
	case "count":
		return AggCount, true
	case "sum":
		return AggSum, true
	case "avg":
		return AggAvg, true
	case "min":
		return AggMin, true
	case "max":
		return AggMax, true
	case "p50":
		return AggP50, true
	case "p90":
		return AggP90, true
	case "p95":
		return AggP95, true
	case "p99":
		return AggP99, true
	default:
		return 0, false
	}
}
