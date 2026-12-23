package laravelnats

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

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
	if s.Kind() != reflect.Struct {
		return reflect.Value{}, fmt.Errorf("laravelnats: %s needs a struct with a field tagged nats:%q", name, name)
	}
	index, err := fieldIndex(s.Type(), name)
	if err != nil {
		return reflect.Value{}, err
	}
	f, err := s.FieldByIndexErr(index)
	if err != nil {
		return reflect.Value{}, fmt.Errorf("laravelnats: %s: %w", name, err)
	}

	return f, nil
}

// Go field names can shadow each other without hiding a NATS tag.
func taggedFields(t reflect.Type) []reflect.StructField {
	var fields []reflect.StructField
	var walk func(reflect.Type, []int, []reflect.Type)
	walk = func(t reflect.Type, path []int, parents []reflect.Type) {
		if slices.Contains(parents, t) {
			return
		}
		parents = append(parents, t)
		for i := range t.NumField() {
			f := t.Field(i)
			if _, ok := f.Tag.Lookup("nats"); ok {
				f.Index = slices.Concat(path, f.Index)
				fields = append(fields, f)
			}
			if !f.Anonymous {
				continue
			}
			embedded := f.Type
			if embedded.Kind() == reflect.Pointer {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				walk(embedded, append(path, i), parents)
			}
		}
	}
	walk(t, nil, nil)
	return fields
}

func fieldIndex(t reflect.Type, name string) ([]int, error) {
	var index []int
	for _, f := range taggedFields(t) {
		if !f.IsExported() || f.Tag.Get("nats") != name {
			continue
		}
		if index != nil {
			return nil, fmt.Errorf("laravelnats: two fields of %s have the tag nats:%q", t, name)
		}
		index = f.Index
	}
	if index == nil {
		return nil, fmt.Errorf("laravelnats: no exported field of %s has the tag nats:%q", t, name)
	}

	return index, nil
}

// Pattern binds named subject tokens to the tagged fields of a struct.
// Construct it with [MustPattern] and share it between callers
// and listeners. T can be a message, so an event checks its own tags when the
// application starts:
//
//	type Shipped struct {
//		ID    string `json:"id" nats:"id"`
//		Grams int    `json:"grams"`
//	}
//
//	var shipped = laravelnats.MustPattern[Shipped]("orders.{id}.shipped")
//
//	func (Shipped) PublishOn() string { return shipped.String() }
type Pattern[T any] struct {
	p      *subjectPattern
	fields [][]int
}

func newPattern[T any](pattern string) (Pattern[T], error) {
	var zero Pattern[T]
	p, err := compilePattern(pattern)
	if err != nil {
		return zero, err
	}
	if p.anonymous {
		return zero, fmt.Errorf("laravelnats: typed subjects require named wildcards")
	}
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		return zero, fmt.Errorf("laravelnats: %q needs a struct, not %s", pattern, t)
	}
	fields := make([][]int, len(p.params))
	for i, c := range p.params {
		if fields[i], err = fieldIndex(t, c.name); err != nil {
			return zero, fmt.Errorf("%w, which %q needs", err, pattern)
		}
		f, err := reflect.Zero(t).FieldByIndexErr(fields[i])
		if err == nil {
			_, err = formatField(f)
		}
		if err != nil {
			return zero, fmt.Errorf("laravelnats: %s: %w", c.name, err)
		}
	}
	for _, f := range taggedFields(t) {
		name := f.Tag.Get("nats")
		if !slices.ContainsFunc(p.params, func(c capture) bool { return c.name == name }) {
			return zero, fmt.Errorf("laravelnats: %q doesn't name %q, the tag of %s.%s", pattern, name, t, f.Name)
		}
	}
	return Pattern[T]{p, fields}, nil
}

// MustPattern returns the [Pattern] of T, and panics when it's invalid, so
// declare it in a package variable. T needs one exported string or integer
// field per named token, tagged with its name, such as `nats:"account"`.
// Fields without the tag are allowed. A pattern can't have anonymous
// wildcards, and a tag must name one of its tokens.
func MustPattern[T any](pattern string) Pattern[T] {
	p, err := newPattern[T](pattern)
	if err != nil {
		panic(err)
	}
	return p
}

// String returns the original pattern, to register with a listener or to
// publish a T to, which fills the tokens.
func (p Pattern[T]) String() string { return p.p.original }

// Build substitutes the tagged fields of params to form a concrete subject, for
// a request, or for a publish whose message doesn't hold the values.
func (p Pattern[T]) Build(params T) (string, error) {
	v := reflect.ValueOf(params)
	return p.p.build(func(i int, _ string) (reflect.Value, error) { return v.FieldByIndex(p.fields[i]), nil })
}

// Params reads the tagged fields from the subject of a delivery registered with
// this pattern, and leaves other fields zero. Integer tokens must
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
		f := v.FieldByIndex(p.fields[i])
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
