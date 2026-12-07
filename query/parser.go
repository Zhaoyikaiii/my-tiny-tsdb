package query

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"my-tiny-tsdb/storage"
)

// Expr 表示解析后的 PromQL 抽象语法树节点。
type Expr interface {
	exprNode()
}

// NumberLiteral 表示数值字面量。
type NumberLiteral struct {
	Val float64
}

func (*NumberLiteral) exprNode() {}

// VectorSelector 表示即时向量选择器，如 http_requests_total{method="GET"}。
type VectorSelector struct {
	Filters []storage.TagFilter
}

func (*VectorSelector) exprNode() {}

// MatrixSelector 表示区间向量选择器，如 http_requests_total{method="GET"}[5m]。
type MatrixSelector struct {
	Selector *VectorSelector
	Range    time.Duration
}

func (*MatrixSelector) exprNode() {}

// CallExpr 表示函数调用表达式，如 rate(http_requests_total[5m])。
type CallExpr struct {
	Func string
	Args []Expr
}

func (*CallExpr) exprNode() {}

// AggregateExpr 表示聚合表达式，如 sum by (host) (cpu_usage)。
type AggregateExpr struct {
	Op       string
	Param    Expr
	Expr     Expr
	Grouping []string
	Without  bool
}

func (*AggregateExpr) exprNode() {}

// UnaryExpr 表示一元正负号表达式。
type UnaryExpr struct {
	Op   string
	Expr Expr
}

func (*UnaryExpr) exprNode() {}

// BinaryExpr 表示二元算术或比较表达式。
type BinaryExpr struct {
	Op    string
	Left  Expr
	Right Expr
}

func (*BinaryExpr) exprNode() {}

type tokenType int

const (
	tokEOF tokenType = iota
	tokIdent
	tokNumber
	tokDuration
	tokString
	tokLParen
	tokRParen
	tokLBrace
	tokRBrace
	tokLBracket
	tokRBracket
	tokComma
	tokAssign
	tokEqual
	tokNotEqual
	tokMatchRegex
	tokNotMatchRegex
	tokGT
	tokGTE
	tokLT
	tokLTE
	tokPlus
	tokMinus
	tokMul
	tokDiv
	tokMod
)

type token struct {
	kind tokenType
	val  string
	pos  int
}

var aggregationOps = map[string]bool{
	"sum":     true,
	"avg":     true,
	"min":     true,
	"max":     true,
	"count":   true,
	"topk":    true,
	"bottomk": true,
}

// ParseExpr 解析完整的 PromQL 表达式为 AST。
func ParseExpr(input string) (Expr, error) {
	tokens, err := tokenize(input)
	if err != nil {
		return nil, err
	}
	ps := &parser{tokens: tokens}
	expr, err := ps.parseExpr()
	if err != nil {
		return nil, err
	}
	if ps.peek().kind != tokEOF {
		return nil, fmt.Errorf("unexpected token %q at pos %d", ps.peek().val, ps.peek().pos)
	}
	return expr, nil
}

// ParseMetricSelector 解析单个时间线选择器（如 metric{a="1",b=~"x.*"} 或 {job="api"}），返回 TagFilter 列表。
func ParseMetricSelector(input string) ([]storage.TagFilter, error) {
	expr, err := ParseExpr(input)
	if err != nil {
		return nil, err
	}
	sel, ok := expr.(*VectorSelector)
	if !ok {
		return nil, fmt.Errorf("expected metric selector, got %T", expr)
	}
	return sel.Filters, nil
}

// ParseDuration 解析 PromQL 风格时长字符串（支持 ms、s、m、h、d、w、y 及组合如 1h30m）。
func ParseDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty duration")
	}
	idx := 0
	var total time.Duration
	for idx < len(raw) {
		numStart := idx
		for idx < len(raw) && raw[idx] >= '0' && raw[idx] <= '9' {
			idx++
		}
		if idx == numStart {
			return 0, fmt.Errorf("invalid duration %q", raw)
		}
		amount, err := strconv.ParseInt(raw[numStart:idx], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration number in %q: %w", raw, err)
		}
		unitStart := idx
		for idx < len(raw) && raw[idx] >= 'a' && raw[idx] <= 'z' {
			idx++
		}
		unit := raw[unitStart:idx]
		var unitDur time.Duration
		switch unit {
		case "ms":
			unitDur = time.Millisecond
		case "s":
			unitDur = time.Second
		case "m":
			unitDur = time.Minute
		case "h":
			unitDur = time.Hour
		case "d":
			unitDur = 24 * time.Hour
		case "w":
			unitDur = 7 * 24 * time.Hour
		case "y":
			unitDur = 365 * 24 * time.Hour
		default:
			return 0, fmt.Errorf("unknown duration unit %q in %q", unit, raw)
		}
		total += time.Duration(amount) * unitDur
	}
	return total, nil
}

func tokenize(input string) ([]token, error) {
	var tokens []token
	idx := 0
	length := len(input)
	for idx < length {
		ch := input[idx]
		if unicode.IsSpace(rune(ch)) {
			idx++
			continue
		}
		start := idx
		switch ch {
		case '(':
			tokens = append(tokens, token{kind: tokLParen, val: "(", pos: start})
			idx++
		case ')':
			tokens = append(tokens, token{kind: tokRParen, val: ")", pos: start})
			idx++
		case '{':
			tokens = append(tokens, token{kind: tokLBrace, val: "{", pos: start})
			idx++
		case '}':
			tokens = append(tokens, token{kind: tokRBrace, val: "}", pos: start})
			idx++
		case '[':
			tokens = append(tokens, token{kind: tokLBracket, val: "[", pos: start})
			idx++
		case ']':
			tokens = append(tokens, token{kind: tokRBracket, val: "]", pos: start})
			idx++
		case ',':
			tokens = append(tokens, token{kind: tokComma, val: ",", pos: start})
			idx++
		case '+':
			tokens = append(tokens, token{kind: tokPlus, val: "+", pos: start})
			idx++
		case '-':
			tokens = append(tokens, token{kind: tokMinus, val: "-", pos: start})
			idx++
		case '*':
			tokens = append(tokens, token{kind: tokMul, val: "*", pos: start})
			idx++
		case '/':
			tokens = append(tokens, token{kind: tokDiv, val: "/", pos: start})
			idx++
		case '%':
			tokens = append(tokens, token{kind: tokMod, val: "%", pos: start})
			idx++
		case '=':
			if idx+1 < length && input[idx+1] == '=' {
				tokens = append(tokens, token{kind: tokEqual, val: "==", pos: start})
				idx += 2
			} else if idx+1 < length && input[idx+1] == '~' {
				tokens = append(tokens, token{kind: tokMatchRegex, val: "=~", pos: start})
				idx += 2
			} else {
				tokens = append(tokens, token{kind: tokAssign, val: "=", pos: start})
				idx++
			}
		case '!':
			if idx+1 < length && input[idx+1] == '=' {
				tokens = append(tokens, token{kind: tokNotEqual, val: "!=", pos: start})
				idx += 2
			} else if idx+1 < length && input[idx+1] == '~' {
				tokens = append(tokens, token{kind: tokNotMatchRegex, val: "!~", pos: start})
				idx += 2
			} else {
				return nil, fmt.Errorf("unexpected '!' at pos %d", start)
			}
		case '>':
			if idx+1 < length && input[idx+1] == '=' {
				tokens = append(tokens, token{kind: tokGTE, val: ">=", pos: start})
				idx += 2
			} else {
				tokens = append(tokens, token{kind: tokGT, val: ">", pos: start})
				idx++
			}
		case '<':
			if idx+1 < length && input[idx+1] == '=' {
				tokens = append(tokens, token{kind: tokLTE, val: "<=", pos: start})
				idx += 2
			} else {
				tokens = append(tokens, token{kind: tokLT, val: "<", pos: start})
				idx++
			}
		case '"', '\'', '`':
			strVal, nextIdx, err := lexString(input, idx)
			if err != nil {
				return nil, err
			}
			tokens = append(tokens, token{kind: tokString, val: strVal, pos: start})
			idx = nextIdx
		default:
			if isDigit(ch) || (ch == '.' && idx+1 < length && isDigit(input[idx+1])) {
				tok, nextIdx, err := lexNumberOrDuration(input, idx)
				if err != nil {
					return nil, err
				}
				tokens = append(tokens, tok)
				idx = nextIdx
			} else if isIdentStart(ch) {
				for idx < length && isIdentPart(input[idx]) {
					idx++
				}
				tokens = append(tokens, token{kind: tokIdent, val: input[start:idx], pos: start})
			} else {
				return nil, fmt.Errorf("unexpected character %q at pos %d", ch, start)
			}
		}
	}
	tokens = append(tokens, token{kind: tokEOF, pos: length})
	return tokens, nil
}

func lexString(input string, start int) (string, int, error) {
	quote := input[start]
	idx := start + 1
	if quote == '`' {
		for idx < len(input) && input[idx] != '`' {
			idx++
		}
		if idx >= len(input) {
			return "", 0, fmt.Errorf("unterminated raw string at pos %d", start)
		}
		return input[start+1 : idx], idx + 1, nil
	}
	var builder strings.Builder
	for idx < len(input) {
		ch := input[idx]
		if ch == quote {
			return builder.String(), idx + 1, nil
		}
		if ch == '\\' {
			idx++
			if idx >= len(input) {
				return "", 0, fmt.Errorf("unterminated escape in string at pos %d", start)
			}
			switch input[idx] {
			case 'n':
				builder.WriteByte('\n')
			case 't':
				builder.WriteByte('\t')
			case 'r':
				builder.WriteByte('\r')
			case '\\':
				builder.WriteByte('\\')
			case '"':
				builder.WriteByte('"')
			case '\'':
				builder.WriteByte('\'')
			default:
				builder.WriteByte('\\')
				builder.WriteByte(input[idx])
			}
			idx++
			continue
		}
		builder.WriteByte(ch)
		idx++
	}
	return "", 0, fmt.Errorf("unterminated string at pos %d", start)
}

func lexNumberOrDuration(input string, start int) (token, int, error) {
	idx := start
	length := len(input)
	hasDot := false
	hasExp := false
	for idx < length && isDigit(input[idx]) {
		idx++
	}
	// 检查是否为 PromQL 时长（整数后紧跟时间单位如 5m、1h30m、500ms）。
	if idx > start && idx < length && isDurationUnitStart(input[idx]) && input[idx] != 'e' && input[idx] != 'E' {
		durEnd := idx
		for durEnd < length && (isDigit(input[durEnd]) || (input[durEnd] >= 'a' && input[durEnd] <= 'z')) {
			durEnd++
		}
		rawDur := input[start:durEnd]
		if _, err := ParseDuration(rawDur); err == nil {
			return token{kind: tokDuration, val: rawDur, pos: start}, durEnd, nil
		}
	}
	if idx < length && input[idx] == '.' {
		hasDot = true
		idx++
		for idx < length && isDigit(input[idx]) {
			idx++
		}
	}
	if idx < length && (input[idx] == 'e' || input[idx] == 'E') {
		hasExp = true
		idx++
		if idx < length && (input[idx] == '+' || input[idx] == '-') {
			idx++
		}
		expStart := idx
		for idx < length && isDigit(input[idx]) {
			idx++
		}
		if idx == expStart {
			return token{}, 0, fmt.Errorf("invalid exponent in number at pos %d", start)
		}
	}
	_ = hasDot
	_ = hasExp
	return token{kind: tokNumber, val: input[start:idx], pos: start}, idx, nil
}

func isDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

func isDurationUnitStart(ch byte) bool {
	switch ch {
	case 'm', 's', 'h', 'd', 'w', 'y':
		return true
	default:
		return false
	}
}

func isIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == ':'
}

func isIdentPart(ch byte) bool {
	return isIdentStart(ch) || isDigit(ch)
}

type parser struct {
	tokens []token
	pos    int
}

func (ps *parser) peek() token {
	if ps.pos >= len(ps.tokens) {
		return token{kind: tokEOF}
	}
	return ps.tokens[ps.pos]
}

func (ps *parser) peekNext() token {
	if ps.pos+1 >= len(ps.tokens) {
		return token{kind: tokEOF}
	}
	return ps.tokens[ps.pos+1]
}

func (ps *parser) consume() token {
	tok := ps.peek()
	if ps.pos < len(ps.tokens) {
		ps.pos++
	}
	return tok
}

func (ps *parser) expect(kind tokenType) (token, error) {
	tok := ps.peek()
	if tok.kind != kind {
		return token{}, fmt.Errorf("unexpected token %q at pos %d", tok.val, tok.pos)
	}
	ps.pos++
	return tok, nil
}

func (ps *parser) parseExpr() (Expr, error) {
	return ps.parseComparison()
}

func (ps *parser) parseComparison() (Expr, error) {
	left, err := ps.parseAdditive()
	if err != nil {
		return nil, err
	}
	for {
		kind := ps.peek().kind
		if kind != tokEqual && kind != tokNotEqual && kind != tokGT && kind != tokGTE && kind != tokLT && kind != tokLTE {
			break
		}
		op := ps.consume().val
		right, err := ps.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (ps *parser) parseAdditive() (Expr, error) {
	left, err := ps.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for ps.peek().kind == tokPlus || ps.peek().kind == tokMinus {
		op := ps.consume().val
		right, err := ps.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (ps *parser) parseMultiplicative() (Expr, error) {
	left, err := ps.parseUnary()
	if err != nil {
		return nil, err
	}
	for ps.peek().kind == tokMul || ps.peek().kind == tokDiv || ps.peek().kind == tokMod {
		op := ps.consume().val
		right, err := ps.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (ps *parser) parseUnary() (Expr, error) {
	if ps.peek().kind == tokPlus || ps.peek().kind == tokMinus {
		op := ps.consume().val
		inner, err := ps.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: op, Expr: inner}, nil
	}
	return ps.parsePrimary()
}

func (ps *parser) parsePrimary() (Expr, error) {
	tok := ps.peek()
	switch tok.kind {
	case tokNumber:
		ps.consume()
		val, err := strconv.ParseFloat(tok.val, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number %q: %w", tok.val, err)
		}
		return &NumberLiteral{Val: val}, nil
	case tokLParen:
		ps.consume()
		inner, err := ps.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := ps.expect(tokRParen); err != nil {
			return nil, err
		}
		return inner, nil
	case tokLBrace:
		return ps.parseSelector("")
	case tokIdent:
		lower := strings.ToLower(tok.val)
		next := ps.peekNext()
		if aggregationOps[lower] && (next.kind == tokLParen || isGroupingModifier(next)) {
			return ps.parseAggregation()
		}
		if next.kind == tokLParen {
			return ps.parseCall()
		}
		ps.consume()
		return ps.parseSelector(tok.val)
	default:
		return nil, fmt.Errorf("unexpected token %q at pos %d", tok.val, tok.pos)
	}
}

func isGroupingModifier(tok token) bool {
	if tok.kind != tokIdent {
		return false
	}
	lower := strings.ToLower(tok.val)
	return lower == "by" || lower == "without"
}

func (ps *parser) parseGroupingClause() (labels []string, without bool, present bool, err error) {
	if !isGroupingModifier(ps.peek()) {
		return nil, false, false, nil
	}
	mod := strings.ToLower(ps.consume().val)
	without = mod == "without"
	if _, err := ps.expect(tokLParen); err != nil {
		return nil, false, false, err
	}
	for ps.peek().kind != tokRParen {
		labelTok, err := ps.expect(tokIdent)
		if err != nil {
			return nil, false, false, err
		}
		labels = append(labels, labelTok.val)
		if ps.peek().kind == tokComma {
			ps.consume()
		} else {
			break
		}
	}
	if _, err := ps.expect(tokRParen); err != nil {
		return nil, false, false, err
	}
	return labels, without, true, nil
}

func (ps *parser) parseAggregation() (Expr, error) {
	op := strings.ToLower(ps.consume().val)
	grouping, without, hasPrefixGrouping, err := ps.parseGroupingClause()
	if err != nil {
		return nil, err
	}
	if _, err := ps.expect(tokLParen); err != nil {
		return nil, err
	}
	var param Expr
	if op == "topk" || op == "bottomk" {
		param, err = ps.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := ps.expect(tokComma); err != nil {
			return nil, err
		}
	}
	body, err := ps.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := ps.expect(tokRParen); err != nil {
		return nil, err
	}
	if !hasPrefixGrouping {
		grouping, without, _, err = ps.parseGroupingClause()
		if err != nil {
			return nil, err
		}
	}
	return &AggregateExpr{
		Op:       op,
		Param:    param,
		Expr:     body,
		Grouping: grouping,
		Without:  without,
	}, nil
}

func (ps *parser) parseCall() (Expr, error) {
	name := strings.ToLower(ps.consume().val)
	if _, err := ps.expect(tokLParen); err != nil {
		return nil, err
	}
	var args []Expr
	for ps.peek().kind != tokRParen {
		arg, err := ps.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
		if ps.peek().kind == tokComma {
			ps.consume()
		} else {
			break
		}
	}
	if _, err := ps.expect(tokRParen); err != nil {
		return nil, err
	}
	return &CallExpr{Func: name, Args: args}, nil
}

func (ps *parser) parseSelector(metricName string) (Expr, error) {
	var filters []storage.TagFilter
	if metricName != "" {
		filters = append(filters, storage.TagFilter{Key: "__name__", Value: metricName})
	}
	if ps.peek().kind == tokLBrace {
		ps.consume()
		for ps.peek().kind != tokRBrace {
			keyTok, err := ps.expect(tokIdent)
			if err != nil {
				return nil, err
			}
			opTok := ps.consume()
			var tf storage.TagFilter
			tf.Key = keyTok.val
			switch opTok.kind {
			case tokAssign:
			case tokNotEqual:
				tf.IsNegative = true
			case tokMatchRegex:
				tf.IsRegexp = true
			case tokNotMatchRegex:
				tf.IsRegexp = true
				tf.IsNegative = true
			default:
				return nil, fmt.Errorf("expected label matcher operator, got %q at pos %d", opTok.val, opTok.pos)
			}
			valTok, err := ps.expect(tokString)
			if err != nil {
				return nil, err
			}
			tf.Value = valTok.val
			filters = append(filters, tf)
			if ps.peek().kind == tokComma {
				ps.consume()
			} else {
				break
			}
		}
		if _, err := ps.expect(tokRBrace); err != nil {
			return nil, err
		}
	}
	sel := &VectorSelector{Filters: filters}
	if ps.peek().kind == tokLBracket {
		ps.consume()
		durTok, err := ps.expect(tokDuration)
		if err != nil {
			return nil, fmt.Errorf("expected range duration inside [...]: %w", err)
		}
		dur, err := ParseDuration(durTok.val)
		if err != nil {
			return nil, err
		}
		if _, err := ps.expect(tokRBracket); err != nil {
			return nil, err
		}
		return &MatrixSelector{Selector: sel, Range: dur}, nil
	}
	return sel, nil
}
