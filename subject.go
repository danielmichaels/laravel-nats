package laravelnats

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/nats-io/nats-server/v2/server"
)

// Params supplies named string or integer tokens to [Subject].
type Params map[string]any

type capture struct {
	name  string
	index int
}

type subjectPattern struct {
	original, filter string
	params           []capture
	anonymous        bool
}

var paramName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func compilePattern(pattern string) (*subjectPattern, error) {
	p := &subjectPattern{original: pattern, filter: pattern}
	parts := strings.Split(pattern, ".")
	for i, v := range parts {
		if v == "*" || v == ">" {
			p.anonymous = true
			continue
		}
		if !strings.ContainsAny(v, "{}") {
			if !validToken(v) {
				return nil, fmt.Errorf("laravelnats: invalid literal in %q", pattern)
			}
			continue
		}
		if len(v) < 3 || v[0] != '{' || v[len(v)-1] != '}' || !paramName.MatchString(v[1:len(v)-1]) {
			return nil, fmt.Errorf("laravelnats: invalid parameter %q in %q", v, pattern)
		}
		name := v[1 : len(v)-1]
		for _, c := range p.params {
			if c.name == name {
				return nil, fmt.Errorf("laravelnats: duplicate parameter %q in %q", name, pattern)
			}
		}
		p.params = append(p.params, capture{name, i})
		parts[i] = "*"
	}
	if len(p.params) > 0 {
		p.filter = strings.Join(parts, ".")
	}
	if !server.IsValidSubject(p.filter) {
		return nil, fmt.Errorf("laravelnats: invalid pattern %q", pattern)
	}
	return p, nil
}

func subscriptionFor(subject string) Subscription {
	s := Subscription{subject: subject, concurrency: 1}
	if strings.ContainsAny(subject, "{}") {
		s.pattern, s.patternErr = compilePattern(subject)
		if s.patternErr == nil {
			s.subject = s.pattern.filter
		}
	}
	return s
}

type patternKey struct{}

func (s Subscription) withMessage(ctx context.Context, m Message) context.Context {
	if s.pattern != nil {
		ctx = context.WithValue(ctx, patternKey{}, s.pattern)
	}
	return context.WithValue(ctx, messageKey{}, m)
}

func (c capture) token(subject string) string {
	for range c.index {
		_, subject, _ = strings.Cut(subject, ".")
	}
	v, _, _ := strings.Cut(subject, ".")
	return v
}

// Param reads a raw {name} token in middleware or a handler. It returns
// an empty string outside a matching delivery. A token proves no identity.
func Param(ctx context.Context, name string) string {
	p, _ := ctx.Value(patternKey{}).(*subjectPattern)
	if p != nil {
		for _, c := range p.params {
			if c.name == name {
				m, _ := MessageFrom(ctx)
				return c.token(m.Subject)
			}
		}
	}
	return ""
}

func validToken(v string) bool {
	return v != "" && utf8.ValidString(v) && !strings.ContainsAny(v, ".*>{}") && strings.IndexFunc(v, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}

func formatField(v reflect.Value) (string, error) {
	switch v.Kind() {
	case reflect.String:
		return v.String(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10), nil
	}
	return "", fmt.Errorf("expected string or integer, got %s", v.Kind())
}

func (p *subjectPattern) build(value func(int, string) (reflect.Value, error)) (string, error) {
	if p.anonymous {
		return "", fmt.Errorf("laravelnats: can't publish a wildcard pattern %q", p.original)
	}
	if len(p.params) == 0 {
		return p.filter, nil
	}
	var b strings.Builder
	b.Grow(len(p.original))
	rest := p.filter
	for i, c := range p.params {
		v, err := value(i, c.name)
		if err != nil {
			return "", err
		}
		text, err := formatField(v)
		if err != nil {
			return "", fmt.Errorf("laravelnats: %s: %w", c.name, err)
		}
		if !validToken(text) {
			return "", fmt.Errorf("laravelnats: %s needs a single subject token", c.name)
		}
		before, after, _ := strings.Cut(rest, "*")
		b.WriteString(before)
		b.WriteString(text)
		rest = after
	}
	b.WriteString(rest)
	return b.String(), nil
}

// Subject builds a concrete subject from a pattern such as "billing.{account}"
// and either one [Params] map or alternating names and values. Each parameter
// needs exactly one string or integer value that fits in one subject token.
func Subject(pattern string, args ...any) (string, error) {
	p, err := compilePattern(pattern)
	if err != nil {
		return "", err
	}
	var values Params
	if len(args) == 1 {
		var ok bool
		values, ok = args[0].(Params)
		if !ok {
			return "", fmt.Errorf("laravelnats: supply Params or name/value pairs")
		}
	} else {
		if len(args)%2 != 0 {
			return "", fmt.Errorf("laravelnats: expected name/value pairs")
		}
		values = make(Params, len(args)/2)
		for i := 0; i < len(args); i += 2 {
			name, ok := args[i].(string)
			if !ok {
				return "", fmt.Errorf("laravelnats: expected parameter name")
			}
			if _, exists := values[name]; exists {
				return "", fmt.Errorf("laravelnats: duplicate parameter %q", name)
			}
			values[name] = args[i+1]
		}
	}
	if len(values) != len(p.params) {
		return "", fmt.Errorf("laravelnats: %q needs %d parameters", pattern, len(p.params))
	}
	return p.build(func(_ int, name string) (reflect.Value, error) {
		v, ok := values[name]
		if !ok {
			return reflect.Value{}, fmt.Errorf("laravelnats: missing %s", name)
		}
		return reflect.ValueOf(v), nil
	})
}
