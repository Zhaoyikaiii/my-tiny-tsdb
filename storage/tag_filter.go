package storage

import (
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"
)

// TagFilter 描述单个标签匹配条件（支持 =、!=、=~、!~）。
// Key 为空字符串或 "__name__" 时匹配指标名 MetricGroup。
type TagFilter struct {
	Key        string
	Value      string
	IsNegative bool
	IsRegexp   bool
}

type compiledTagFilter struct {
	key          string
	value        string
	isNegative   bool
	isRegexp     bool
	re           *regexp.Regexp
	rePrefix     string
	matchesEmpty bool
}

func compileTagFilter(tf TagFilter) (*compiledTagFilter, error) {
	key := tf.Key
	if key == "__name__" {
		key = ""
	}
	if !tf.IsRegexp {
		return &compiledTagFilter{
			key:          key,
			value:        tf.Value,
			isNegative:   tf.IsNegative,
			isRegexp:     false,
			matchesEmpty: tf.Value == "",
		}, nil
	}

	anchoredPattern := "^(?:" + tf.Value + ")$"
	re, err := regexp.Compile(anchoredPattern)
	if err != nil {
		return nil, fmt.Errorf("invalid regexp %q for label %q: %w", tf.Value, tf.Key, err)
	}
	prefix, isExact := extractRegexpLiteralPrefix(tf.Value)
	if isExact {
		return &compiledTagFilter{
			key:          key,
			value:        prefix,
			isNegative:   tf.IsNegative,
			isRegexp:     false,
			matchesEmpty: prefix == "",
		}, nil
	}
	return &compiledTagFilter{
		key:          key,
		value:        tf.Value,
		isNegative:   tf.IsNegative,
		isRegexp:     true,
		re:           re,
		rePrefix:     prefix,
		matchesEmpty: re.MatchString(""),
	}, nil
}

// isPositiveSelective 判断该过滤条件是否要求标签必须存在且满足特定非空模式，可直接从倒排索引收窄候选集。
func (cf *compiledTagFilter) isPositiveSelective() bool {
	if !cf.isRegexp {
		if !cf.isNegative {
			return cf.value != ""
		}
		return cf.value == ""
	}
	if !cf.isNegative {
		return !cf.matchesEmpty
	}
	return cf.matchesEmpty
}

// matchValue 判断给定标签值（空字符串表示标签缺失）是否满足过滤条件。
func (cf *compiledTagFilter) matchValue(val string) bool {
	var matched bool
	if cf.isRegexp {
		matched = cf.re.MatchString(val)
	} else {
		matched = val == cf.value
	}
	if cf.isNegative {
		return !matched
	}
	return matched
}

// extractRegexpLiteralPrefix 提取正则表达式的必然字面前缀，用于加速 mergeset 前缀扫描。
func extractRegexpLiteralPrefix(pattern string) (prefix string, isExact bool) {
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	return literalPrefixFromSyntax(parsed.Simplify())
}

func literalPrefixFromSyntax(node *syntax.Regexp) (string, bool) {
	switch node.Op {
	case syntax.OpCapture:
		if len(node.Sub) == 1 {
			return literalPrefixFromSyntax(node.Sub[0])
		}
		return "", false
	case syntax.OpEmptyMatch:
		return "", true
	case syntax.OpLiteral:
		if node.Flags&syntax.FoldCase != 0 {
			return "", false
		}
		return string(node.Rune), true
	case syntax.OpConcat:
		var builder strings.Builder
		exact := true
		for _, sub := range node.Sub {
			if sub.Op == syntax.OpBeginText || sub.Op == syntax.OpEndText || sub.Op == syntax.OpEmptyMatch {
				continue
			}
			subPrefix, subExact := literalPrefixFromSyntax(sub)
			builder.WriteString(subPrefix)
			if !subExact {
				exact = false
				break
			}
		}
		return builder.String(), exact
	case syntax.OpAlternate:
		if len(node.Sub) == 0 {
			return "", false
		}
		commonPrefix, _ := literalPrefixFromSyntax(node.Sub[0])
		if commonPrefix == "" {
			return "", false
		}
		for _, sub := range node.Sub[1:] {
			subPrefix, _ := literalPrefixFromSyntax(sub)
			commonPrefix = commonStringPrefix(commonPrefix, subPrefix)
			if commonPrefix == "" {
				return "", false
			}
		}
		return commonPrefix, false
	default:
		return "", false
	}
}

func commonStringPrefix(left, right string) string {
	limit := len(left)
	if len(right) < limit {
		limit = len(right)
	}
	idx := 0
	for idx < limit && left[idx] == right[idx] {
		idx++
	}
	return left[:idx]
}
