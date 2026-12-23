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
	"github.com/nats-io/nats.go"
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

func subscriptionFor(subject string) subscription {
	s := subscription{subject: subject, concurrency: 1}
	if strings.ContainsAny(subject, "{}") {
		s.pattern, s.err = compilePattern(subject)
		if s.err == nil {
			s.subject = s.pattern.filter
		}
	}
	return s
}

type patternKey struct{}

func (s subscription) withMessage(ctx context.Context, m Message) context.Context {
	if s.pattern != nil && server.SubjectMatchesFilter(m.Subject, s.pattern.filter) {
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

// expandSubject fills each {name} in subject from the field of v tagged
// nats:"name". Its errors wrap nats.ErrBadSubject.
func expandSubject(subject string, v any) (string, error) {
	if !strings.ContainsAny(subject, "{}") {
		return subject, checkSubject(subject)
	}
	p, err := compilePattern(subject)
	var expanded string
	if err == nil {
		expanded, err = p.build(func(_ int, name string) (reflect.Value, error) { return taggedField(v, name) })
	}
	if err != nil {
		return "", fmt.Errorf("%w, so %T can't be published to %q: %w", err, v, subject, nats.ErrBadSubject)
	}

	return expanded, checkSubject(expanded)
}

func taggedField(v any, name string) (reflect.Value, error) {
	s := reflect.ValueOf(v)
	for s.Kind() == reflect.Pointer {
		s = s.Elem()
	}
	var index []int
	if s.Kind() == reflect.Struct {
		for _, f := range reflect.VisibleFields(s.Type()) {
			if !f.IsExported() || f.Tag.Get("nats") != name {
				continue
			}
			if index != nil {
				return reflect.Value{}, fmt.Errorf("laravelnats: two fields have the tag nats:%q", name)
			}
			index = f.Index
		}
	}
	if index == nil {
		return reflect.Value{}, fmt.Errorf("laravelnats: no exported field has the tag nats:%q", name)
	}
	f, err := s.FieldByIndexErr(index)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("laravelnats: %s: %w", name, err)
	}

	return f, nil
}

// Pattern binds named subject tokens to a struct. Construct it with [NewPattern]
// or [MustPattern] and share it between callers and listeners.
type Pattern[T any] struct {
	p      *subjectPattern
	fields []int
}

// NewPattern requires one exported string or integer field per named token,
// tagged with its name, such as `nats:"account"`. It rejects anonymous wildcards.
func NewPattern[T any](pattern string) (Pattern[T], error) {
	var zero Pattern[T]
	p, err := compilePattern(pattern)
	if err != nil {
		return zero, err
	}
	if p.anonymous {
		return zero, fmt.Errorf("laravelnats: typed subjects require named wildcards")
	}
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct || t.NumField() != len(p.params) {
		return zero, fmt.Errorf("laravelnats: %q needs a struct with %d tagged fields", pattern, len(p.params))
	}
	fields := make([]int, len(p.params))
	for i, c := range p.params {
		found := false
		for j := range t.NumField() {
			f := t.Field(j)
			if f.Tag.Get("nats") != c.name {
				continue
			}
			if !f.IsExported() || f.Anonymous {
				return zero, fmt.Errorf("laravelnats: invalid field %s", f.Name)
			}
			if _, err := formatField(reflect.Zero(f.Type)); err != nil {
				return zero, fmt.Errorf("laravelnats: %s: %w", f.Name, err)
			}
			fields[i] = j
			found = true
			break
		}
		if !found {
			return zero, fmt.Errorf("laravelnats: missing field for %s", c.name)
		}
	}
	return Pattern[T]{p, fields}, nil
}

// MustPattern is like [NewPattern] but panics on an invalid declaration.
func MustPattern[T any](pattern string) Pattern[T] {
	p, err := NewPattern[T](pattern)
	if err != nil {
		panic(err)
	}
	return p
}

// String returns the original pattern for registration with a listener.
func (p Pattern[T]) String() string { return p.p.original }

// Build substitutes params to form a concrete subject for a request or publish.
func (p Pattern[T]) Build(params T) (string, error) {
	v := reflect.ValueOf(params)
	return p.p.build(func(i int, _ string) (reflect.Value, error) { return v.Field(p.fields[i]), nil })
}

// Params reads a delivery registered with this pattern. Integer tokens must
// fit the field and match its canonical decimal representation. Return the
// error from the handler: an invalid token is already marked with [Reject], but
// a subscription to a different pattern is not.
func (p Pattern[T]) Params(ctx context.Context) (T, error) {
	var dst, zero T
	actual, _ := ctx.Value(patternKey{}).(*subjectPattern)
	m, ok := MessageFrom(ctx)
	if !ok || (actual == nil && p.p.original != m.Subject) || (actual != nil && actual.original != p.p.original) {
		return zero, fmt.Errorf("laravelnats: expected delivery for %q", p.p.original)
	}
	v := reflect.ValueOf(&dst).Elem()
	for i, c := range p.p.params {
		token := c.token(m.Subject)
		f := v.Field(p.fields[i])
		valid := validToken(token)
		switch f.Kind() {
		case reflect.String:
			f.SetString(token)
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			n, e := strconv.ParseInt(token, 10, f.Type().Bits())
			valid = valid && e == nil && strconv.FormatInt(n, 10) == token
			f.SetInt(n)
		default:
			n, e := strconv.ParseUint(token, 10, f.Type().Bits())
			valid = valid && e == nil && strconv.FormatUint(n, 10) == token
			f.SetUint(n)
		}
		if !valid {
			return zero, Reject(fmt.Errorf("laravelnats: invalid %s", c.name))
		}
	}
	return dst, nil
}
