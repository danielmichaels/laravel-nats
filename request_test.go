package laravelnats

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
	"go.laravel.com/tracing"
	"go.laravel.com/web"
)

type quoteRequest struct {
	Items int `json:"items"`
}

type quote struct {
	Cents int `json:"cents"`
}

func TestRequestsRejectInvalidSubjectsAndOptionsBeforeConnecting(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	ctx := client.Context()
	if _, err := Request[int](ctx, "prices.*", 1); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("Request: got %v, want bad subject", err)
	}
	if _, err := RequestMany[int](ctx, "prices.*", 1); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("RequestMany: got %v, want bad subject", err)
	}
	if _, err := Request[int](ctx, "prices.{sku}", 1); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("Request: got %v, want an unexpanded pattern refused", err)
	}
	if err := Publish(ctx, "prices.{sku}", 1); !errors.Is(err, nats.ErrBadSubject) {
		t.Errorf("Publish: got %v, want an unexpanded pattern refused", err)
	}
	for _, opt := range []RequestManyOption{MaxReplies(0), Stall(0), Sentinel(nil)} {
		if _, err := RequestMany[int](ctx, "prices", 1, opt); !errors.Is(err, nats.ErrInvalidArg) {
			t.Errorf("got %v, want invalid argument", err)
		}
	}
	if n := s.NumClients(); n != 0 {
		t.Fatalf("got %d connections, want none", n)
	}
}

func TestRequestManyDeadlineOnlyFailsAnUnfinishedStream(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, Reply("prices", func(context.Context, int) (int, error) { return 42, nil }))
	for _, stream := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(client.Context(), 250*time.Millisecond)
		t.Cleanup(cancel)
		opts := []RequestManyOption{Stall(time.Second)}
		if stream {
			opts = append(opts, UntilEmpty())
		}
		replies, err := RequestMany[int](ctx, "prices", 1, opts...)
		if err != nil {
			t.Fatal(err)
		}
		var got int
		var final error
		for r, err := range replies {
			if err != nil {
				final = err
			} else {
				got = r.Value
			}
		}
		if got != 42 || (stream && !errors.Is(final, context.DeadlineExceeded)) || (!stream && final != nil) {
			t.Fatalf("stream=%v: got %d, %v", stream, got, final)
		}
	}
}

func TestCodeOnlyServiceErrorIsNotAnEndMarker(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nc.Subscribe("prices", func(m *nats.Msg) {
		out := nats.NewMsg(m.Reply)
		out.Header.Set("Nats-Service-Error-Code", "503")
		m.RespondMsg(out)
		m.Respond(nil)
	}); err != nil {
		t.Fatal(err)
	}
	replies, err := RequestMany[int](client.Context(), "prices", 1, UntilEmpty())
	if err != nil {
		t.Fatal(err)
	}
	var final error
	for _, err := range replies {
		final = err
	}
	if se, ok := errors.AsType[*ServiceError](final); !ok || se.Code != "503" {
		t.Fatalf("got %v, want a 503 service error", final)
	}
}

func TestReplyManyEndsEmptySuccessfulAndFailedStreams(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, ReplyMany("prices", func(ctx context.Context, n int) iter.Seq2[int, error] {
		if n == -1 {
			t.Error("ReplyMany invoked for a publish without a reply inbox")
		}
		return func(yield func(int, error) bool) {
			for i := range n {
				if i == 2 {
					ReplyHeaders(ctx).Set("Retry-After", "5")
					yield(0, &ReplyError{Code: "sold_out", Description: "product unavailable"})
					return
				}
				if !yield(125+i, nil) {
					return
				}
			}
		}
	}))
	if err := Publish(client.Context(), "prices", -1); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 2, 3} {
		ctx, cancel := context.WithTimeout(client.Context(), time.Second)
		t.Cleanup(cancel)
		replies, err := RequestMany[int](ctx, "prices", n, UntilEmpty())
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for r, err := range replies {
			price := r.Value
			if count == 2 {
				if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "sold_out" || se.Header.Get("Retry-After") != "5" {
					t.Fatalf("want rejection, got %v", err)
				}
			} else if price != 125+count || err != nil {
				t.Fatalf("unexpected price %d, %v", price, err)
			}
			count++
		}
		if count != n || ctx.Err() != nil {
			t.Fatalf("got %d replies, context %v; want %d followed by the end marker", count, ctx.Err(), n)
		}
	}

	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	inbox := nc.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.PublishRequest("prices", inbox, []byte("3")); err != nil {
		t.Fatal(err)
	}
	for i, data := range []string{"125", "126", "", ""} {
		msg, err := sub.NextMsg(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if string(msg.Data) != data {
			t.Fatalf("reply %d: got %q, want %q", i, msg.Data, data)
		}
		if i == 2 {
			if msg.Header.Get("Nats-Service-Error-Code") != "sold_out" || msg.Header.Get("Nats-Service-Error") != "product unavailable" || msg.Header.Get("Retry-After") != "5" {
				t.Fatalf("missing rejection headers: %v", msg.Header)
			}
		} else if len(msg.Header) != 0 {
			t.Fatalf("reply %d: unexpected headers %v", i, msg.Header)
		}
	}
	client.AssertNothingReported()
}

func TestRequestHeadersRoundTrip(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, Reply("echo", func(ctx context.Context, fail bool) (string, error) {
		m, _ := MessageFrom(ctx)
		got := m.Header.Get("X-Request") + " " + m.Subject
		ReplyHeaders(ctx).Set("X-Reply", got)
		if fail {
			return "", Reject(errors.New("failed"))
		}
		return got, nil
	}))
	r, err := Request[string](client.Context(), "echo", false, WithHeader("X-Request", "one"))
	if err != nil || r.Value != "one echo" || r.Header.Get("X-Reply") != "one echo" {
		t.Fatalf("got %+v, %v", r, err)
	}
	r, err = Request[string](client.Context(), "echo", true, WithHeader("X-Request", "two"))
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Header.Get("X-Reply") != "two echo" || r.Header.Get("X-Reply") != "two echo" {
		t.Fatalf("got %v, want a service error with headers", err)
	}
	if bad, err := Request[int](client.Context(), "echo", false, WithHeader("X-Request", "bad")); err == nil || bad.Header.Get("X-Reply") != "bad echo" {
		t.Fatalf("got %+v, %v, want a decoding error with headers", bad, err)
	}
	replies, err := RequestMany[string](client.Context(), "echo", false, WithHeaders(nats.Header{"X-Request": {"three"}}), MaxReplies(1))
	if err != nil {
		t.Fatal(err)
	}
	for r, err := range replies {
		if err != nil || r.Value != "three echo" || r.Header.Get("X-Reply") != "three echo" {
			t.Fatalf("got %+v, %v", r, err)
		}
	}
}

func TestRequestManyCollectsFanoutReplies(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client,
		Reply("pricing.quote", func(_ context.Context, req quoteRequest) (quote, error) {
			return quote{Cents: req.Items * 125}, nil
		}).Fanout(),
		Reply("pricing.quote", func(context.Context, quoteRequest) (quote, error) {
			return quote{}, Reject(errors.New("sold out"))
		}).Fanout(),
	)
	ctx, cancel := context.WithTimeout(client.Context(), 2*time.Second)
	defer cancel()
	replies, err := RequestMany[quote](ctx, "pricing.quote", quoteRequest{Items: 3}, Stall(50*time.Millisecond), UntilEmpty())
	if err != nil {
		t.Fatal(err)
	}
	var prices, rejected int
	for r, err := range replies {
		q := r.Value
		if err == nil && q.Cents == 375 {
			prices++
		} else if se, ok := errors.AsType[*ServiceError](err); ok && se.Code == "400" && se.Description == "request rejected" {
			rejected++
		} else {
			t.Fatalf("unexpected reply: %+v, %v", q, err)
		}
	}
	if prices != 1 || rejected != 1 || ctx.Err() != nil {
		t.Fatalf("got %d prices, %d rejections, context %v; want one of each before the deadline", prices, rejected, ctx.Err())
	}
}

func TestRequestManyDistinguishesCancellationFromNoResponders(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, Reply("prices", func(context.Context, int) (int, error) { return 125, nil }))
	for subject, want := range map[string]error{"prices": context.Canceled, "missing": nats.ErrNoResponders} {
		ctx, cancel := context.WithCancel(client.Context())
		t.Cleanup(cancel)
		replies, err := RequestMany[int](ctx, subject, 1, Stall(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var final error
		for _, err := range replies {
			if err == nil {
				cancel()
			}
			final = err
		}
		if !errors.Is(final, want) {
			t.Fatalf("%s ended with %v, want %v", subject, final, want)
		}
	}
}

func TestRequestManyStopsAndReleasesItsInbox(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = nc.Subscribe("prices", func(m *nats.Msg) {
		for _, data := range []string{"125", "bad", "250", "end", "500"} {
			m.Respond([]byte(data))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	before := nc.NumSubscriptions()
	for _, tc := range []struct {
		name string
		opt  RequestManyOption
		want int
	}{
		{"limit", MaxReplies(2), 2},
		{"sentinel", Sentinel(func(m *nats.Msg) bool { return string(m.Data) == "end" }), 3},
		{"break", MaxReplies(5), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replies, err := RequestMany[int](client.Context(), "prices", nil, tc.opt)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for r, err := range replies {
				price := r.Value
				n++
				if n > tc.want || (err != nil) != (n == 2) || price != []int{125, 0, 250}[n-1] {
					t.Fatalf("unexpected reply %d: %d, %v", n, price, err)
				}
				if tc.name == "break" {
					break
				}
			}
			if n != tc.want || nc.NumSubscriptions() != before {
				t.Fatalf("got %d replies and %d subscriptions, want %d and %d", n, nc.NumSubscriptions(), tc.want, before)
			}
		})
	}
}

func TestARequestGetsTheReplyOrTheServiceError(t *testing.T) {
	written := &logs{}
	defaultLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(written, nil)))
	t.Cleanup(func() { slog.SetDefault(defaultLogger) })
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	price := func(_ context.Context, req quoteRequest) (quote, error) {
		if req.Items < 0 {
			return quote{}, errors.New("no price for negative items")
		}
		if req.Items > 100 {
			return quote{}, Reject(errors.New("at most 100 items"))
		}
		return quote{Cents: req.Items * 125}, nil
	}
	listen(t, s, client, Reply("pricing.quote", price), Reply("pricing.strict", price).Strict())
	ctx := client.Context()
	extra := map[string]any{"items": 3, "currency": "AUD"}

	if got, err := Request[quote](ctx, "pricing.quote", extra); err != nil || got.Value.Cents != 375 {
		t.Errorf("Request returned %+v, %v, want 375 cents", got, err)
	}
	_, err := Request[quote](ctx, "pricing.strict", extra)
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" || se.Description != "invalid request" {
		t.Errorf("Request returned %v, want code 400 from a strict reply for a request with an unknown field", err)
	}
	client.AssertNothingReported()
	_, err = Request[quote](ctx, "pricing.quote", quoteRequest{Items: -1})
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "500" || se.Description != "internal service error" {
		t.Errorf("Request returned %v, want a generic 500", err)
	}
	_, err = Request[quote](ctx, "pricing.quote", quoteRequest{Items: 101})
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" || se.Description != "request rejected" {
		t.Errorf("Request returned %v, want a generic rejection", err)
	}
	_, err = Request[quote](ctx, "pricing.quote", "not an object")
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" {
		t.Errorf("Request returned %v, want code 400 for a request that doesn't decode", err)
	}
	for _, want := range []string{"level=WARN", "subject=pricing.strict", "currency", "subject=pricing.quote", "at most 100 items"} {
		if !strings.Contains(written.String(), want) {
			t.Errorf("the log is %q, want it to give %q for a rejected request", written.String(), want)
		}
	}
	start := time.Now()
	if _, err := Request[quote](ctx, "nobody.listens", quoteRequest{}); !errors.Is(err, nats.ErrNoResponders) || time.Since(start) > time.Second {
		t.Errorf("Request returned %v after %s, want no responders at once", err, time.Since(start))
	}
}

func TestReplyManyTracesTheWholeStreamWithoutRecordingPrivateDetails(t *testing.T) {
	s := runServer(t)
	recorder := tracetest.NewSpanRecorder()
	var reported trace.SpanContext
	client := laraveltest.New(t, laravel.Options{
		Packages:       []laravel.Package{Install(publishInTests)},
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)),
		Errors: web.Errors{Report: func(ctx context.Context, err error) {
			reported = trace.SpanContextFromContext(ctx)
		}},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	prices := ReplyMany("prices.*", func(ctx context.Context, _ int) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			if yield(42, nil) {
				_, child := tracing.Start(ctx, "calculate")
				child.End()
				yield(0, errors.New("private failure"))
			}
		}
	})
	stop := listenWith(t, client, nil, []Service{{Name: "pricing", Subscriptions: []Subscription{prices}}})
	replies, err := RequestMany[int](client.Context(), "prices.private", 1, UntilEmpty())
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for r, err := range replies {
		count++
		if count == 1 {
			if err != nil || r.Value != 42 {
				t.Fatalf("first reply: %v, %v", r, err)
			}
		} else if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "500" || se.Description != "internal service error" {
			t.Fatalf("unexpected stream error: %v", err)
		}
	}
	if count != 2 {
		t.Fatalf("got %d replies, want a value and an error", count)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].Name() != "calculate" || spans[1].Name() != "nats.reply" {
		t.Fatalf("want a child span followed by one reply span, got %v", spans)
	}
	reply := spans[1]
	if !reported.IsValid() || !reported.Equal(reply.SpanContext()) || !spans[0].Parent().Equal(reported) || reply.Status().Code != codes.Error {
		t.Fatalf("expected one failed span shared by the handler and report: %v, %v", reported, reply.Status())
	}
	if strings.Contains(fmt.Sprint(reply.Attributes(), reply.Status(), reply.Events()), "private") {
		t.Fatal("the trace includes the concrete subject or error text")
	}
}

// traceApps runs a caller and a responder as separate applications with
// their own tracers on s. The responder answers prices. An observer sees the
// headers of each request that reaches the server.
func traceApps(t *testing.T, s *server.Server, env map[string]string) (caller *laraveltest.Client, callerSpans, responderSpans *tracetest.SpanRecorder, observed *nats.Subscription, stop func() error) {
	t.Helper()
	env["NATS_URL"] = s.ClientURL()
	app := func() (*laraveltest.Client, *tracetest.SpanRecorder) {
		recorder := tracetest.NewSpanRecorder()
		return laraveltest.New(t, laravel.Options{
			Packages:       []laravel.Package{Install(publishInTests)},
			TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)),
		}, laraveltest.Env(env)), recorder
	}
	caller, callerSpans = app()
	responder, responderSpans := app()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if observed, err = nc.SubscribeSync("prices"); err != nil {
		t.Fatal(err)
	}
	stop = listen(t, s, responder, Reply("prices", func(context.Context, int) (int, error) { return 1, nil }))
	return caller, callerSpans, responderSpans, observed, stop
}

// tracedRequest sends a request from inside a span whose remote parent has
// tracestate, with baggage in its context, and returns the span.
func tracedRequest(t *testing.T, caller *laraveltest.Client, opts ...RequestOption) trace.SpanContext {
	t.Helper()
	state, _ := trace.ParseTraceState("vendor=private")
	ctx := trace.ContextWithRemoteSpanContext(caller.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled, TraceState: state, Remote: true,
	}))
	member, _ := baggage.NewMember("user", "private")
	b, _ := baggage.New(member)
	ctx, span := tracing.Start(baggage.ContextWithBaggage(ctx, b), "http")
	defer span.End()
	if _, err := Request[int](ctx, "prices", 1, opts...); err != nil {
		t.Fatal(err)
	}
	return span.SpanContext()
}

func TestTraceContextStaysInTheApplicationByDefault(t *testing.T) {
	s := runServer(t)
	caller, callerSpans, responderSpans, observed, stop := traceApps(t, s, map[string]string{})
	http := tracedRequest(t, caller)
	if msg, err := observed.NextMsg(time.Second); err != nil || len(msg.Header) != 0 {
		t.Fatalf("the request carries headers %v, %v", msg.Header, err)
	}
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	remote := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00"
	if _, err := nc.RequestMsg(&nats.Msg{Subject: "prices", Data: []byte("1"), Header: nats.Header{"traceparent": {remote}}}, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if spans := callerSpans.Ended(); len(spans) != 2 || spans[0].Name() != "nats.request" || !spans[0].Parent().Equal(http) || spans[1].Name() != "http" {
		t.Fatalf("the caller recorded %v, want a local request under HTTP", spans)
	}
	spans := responderSpans.Ended()
	if len(spans) != 2 {
		t.Fatalf("the responder recorded %d spans, want 2", len(spans))
	}
	for _, span := range spans {
		if span.Parent().IsValid() {
			t.Fatalf("the reply span continues %v", span.Parent())
		}
	}
}

func TestNamedReplyTracesMiddlewareAndNestedRequests(t *testing.T) {
	s := runServer(t)
	recorder := tracetest.NewSpanRecorder()
	app := func() *laraveltest.Client {
		return laraveltest.New(t, laravel.Options{
			Packages:       []laravel.Package{Install(publishInTests)},
			TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)),
		}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL(), "NATS_PROPAGATE_TRACES": "true"}))
	}
	webApp, billing, tax := app(), app(), app()
	stopTax := listen(t, s, tax, Reply("tax.quote", func(ctx context.Context, n int) (int, error) { return n / 10, nil }))
	check := func(ctx context.Context, next func(context.Context) error) error {
		if Param(ctx, "account") != "7123" || Param(ctx, "actor") != "5342" {
			return errors.New("missing parameters")
		}
		if Param(ctx, "kind") != "user" {
			return &ReplyError{Code: "denied", Description: "Access denied"}
		}
		ctx, span := tracing.Start(ctx, "check")
		defer span.End()
		return next(ctx)
	}
	sub := Reply(credit.String(), func(ctx context.Context, n int) (int, error) {
		if fields, err := credit.Params(ctx); err != nil || fields != example {
			return 0, errors.New("wrong credit parameters")
		}
		reply, err := Request[int](ctx, "tax.quote", n)
		return reply.Value, err
	})
	stopBilling := listenWith(t, billing, nil, []Service{{Name: "billing", Middleware: []Middleware{check}, Subscriptions: []Subscription{sub}}})
	ctx, root := tracing.Start(webApp.Context(), "http")
	got, err := Request[int](ctx, wire, 70)
	if err != nil || got.Value != 7 {
		t.Fatalf("tax: %v, %v", got, err)
	}
	_, err = Request[int](ctx, "billing.7123.credit.service.5342", "wrong type")
	if failure, ok := errors.AsType[*ServiceError](err); !ok || failure.Code != "denied" {
		t.Fatalf("expected denial before decoding, got %v", err)
	}
	root.End()
	if err := errors.Join(stopBilling(), stopTax()); err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 8 {
		t.Fatalf("got %d spans, want 8", len(spans))
	}
	byID := make(map[trace.SpanID]sdktrace.ReadOnlySpan)
	var quote, denial sdktrace.ReadOnlySpan
	for _, span := range spans {
		byID[span.SpanContext().SpanID()] = span
		data := fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Status())
		if strings.Contains(data, "7123") || strings.Contains(data, "5342") || span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatalf("private token or unrelated trace: %s", data)
		}
		if span.Name() != "nats.reply" {
			continue
		}
		if strings.Contains(data, "tax.quote") {
			quote = span
		} else if !strings.Contains(data, creditPattern) {
			t.Fatalf("missing named template: %s", data)
		} else if span.Status().Code == codes.Error {
			denial = span
		}
	}
	checkParents := func(span sdktrace.ReadOnlySpan, names ...string) {
		t.Helper()
		for _, name := range names {
			if span == nil || span.Name() != name {
				t.Fatalf("expected %s in %v", name, names)
			}
			span = byID[span.Parent().SpanID()]
		}
	}
	checkParents(quote, "nats.reply", "nats.request", "check", "nats.reply", "nats.request", "http")
	checkParents(denial, "nats.reply", "nats.request", "http")
}

func TestTraceParentDoesNotPushARequestOverMaxPayload(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.MaxPayload = 4096 })
	caller, _, _, observed, _ := traceApps(t, s, map[string]string{"NATS_PROPAGATE_TRACES": "true"})
	value := strings.Repeat("a", 4050)
	tracedRequest(t, caller, WithHeader("X-Data", value))
	msg, err := observed.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msg.Header) != 1 || msg.Header.Get("X-Data") != value {
		t.Fatal("expected only the caller's header")
	}
}

func TestPropagateTracesJoinsARequestToItsReply(t *testing.T) {
	s := runServer(t)
	caller, callerSpans, responderSpans, observed, stop := traceApps(t, s, map[string]string{"NATS_PROPAGATE_TRACES": "true"})
	http := tracedRequest(t, caller)
	msg, err := observed.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msg.Header) != 1 || len(msg.Header["traceparent"]) != 1 {
		t.Fatalf("got headers %v, want only traceparent", msg.Header)
	}
	own := "00-11111111111111111111111111111111-2222222222222222-01"
	tracedRequest(t, caller, WithHeader("Traceparent", own))
	if msg, err := observed.NextMsg(time.Second); err != nil || len(msg.Header) != 1 || msg.Header.Get("Traceparent") != own {
		t.Fatalf("got headers %v, %v, want the caller's traceparent unchanged", msg.Header, err)
	}

	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	parent := func(id byte, flags string) string {
		return fmt.Sprintf("00-%032x-%016x-%s", id, id, flags)
	}
	for _, h := range []nats.Header{
		{"TraceParent": {parent(3, "01")}},
		{"traceparent": {parent(4, "00")}},
		{"traceparent": {parent(5, "01")}, "Traceparent": {parent(5, "01")}},
		{"traceparent": {"00-00000000000000000000000000000006-0000000000000006-01x"}},
	} {
		if _, err := nc.RequestMsg(&nats.Msg{Subject: "prices", Data: []byte("1"), Header: h}, time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}

	var request trace.SpanContext
	for _, span := range callerSpans.Ended() {
		if span.Name() == "nats.request" && span.Parent().Equal(http) {
			request = span.SpanContext()
		}
	}
	if !request.IsValid() {
		t.Fatalf("no request span is a child of the caller's span: %v", callerSpans.Ended())
	}
	continued := map[trace.TraceID]trace.SpanContext{}
	for _, span := range responderSpans.Ended() {
		if span.Parent().IsValid() {
			continued[span.Parent().TraceID()] = span.Parent()
		}
	}
	ownID, _ := trace.TraceIDFromHex(strings.Repeat("1", 32))
	if len(continued) != 3 || !continued[http.TraceID()].IsRemote() || continued[http.TraceID()].SpanID() != request.SpanID() ||
		!continued[ownID].IsValid() || continued[trace.TraceID{15: 3}].SpanID() != (trace.SpanID{7: 3}) {
		t.Fatalf("got remote parents %v, want the request span, the caller's own traceparent and the one valid plain traceparent", continued)
	}
	if n := len(responderSpans.Ended()); n != 5 {
		t.Fatalf("the responder recorded %d spans, want 5 without the unsampled request", n)
	}
}

func TestReplyReportsTheCauseWithoutForwardingPrivateDetails(t *testing.T) {
	s := runServer(t)
	var reports []error
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Errors: web.Errors{Report: func(ctx context.Context, err error) {
			reports = append(reports, err)
			if e, ok := errors.AsType[*ReplyError](err); ok {
				e.Description = "diagnostic detail"
			}
			ReplyHeaders(ctx).Set("X-Diagnostic", "local only")
		}},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	cause := errors.New("private database address")
	public := &ReplyError{Code: "pricing_unavailable", Description: "Try again later.", Cause: cause}
	stop := listen(t, s, client, Reply("prices", func(ctx context.Context, _ int) (int, error) {
		ReplyHeaders(ctx).Set("Nats-Service-Error", "private override")
		ReplyHeaders(ctx).Set("Nats-Service-Error-Code", "wrong")
		return 0, fmt.Errorf("private wrapper: %w", public)
	}))
	_, err := Request[int](client.Context(), "prices", 1)
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "pricing_unavailable" || se.Description != "Try again later." || se.Header.Get("X-Diagnostic") != "" {
		t.Fatalf("unexpected reply: %v", err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 || !errors.Is(reports[0], cause) || !errors.Is(reports[0], public) || strings.Contains(reports[0].Error(), "private") {
		t.Fatalf("want one safe report with the original cause, got %v", reports)
	}
}

type unencodableReply struct{ err error }

func (r unencodableReply) MarshalJSON() ([]byte, error) { return nil, r.err }

func TestReplyEncodingFailureStaysPrivate(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	cause := &ReplyError{Code: "encoder_error", Description: "private encoder detail"}
	listen(t, s, client, Reply("encode", func(context.Context, int) (unencodableReply, error) {
		return unencodableReply{cause}, nil
	}))
	_, err := Request[int](client.Context(), "encode", 1)
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "500" || se.Description != "internal service error" {
		t.Fatalf("unexpected encoding error: %v", err)
	}
	client.AssertReported(cause)
}

func TestOnlyAnExplicitReplyErrorPublishesItsDescription(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	private := &ReplyError{Code: "private", Description: "private detail"}
	cause := errors.New("private database address")
	listen(t, s, client,
		Reply("upstream", func(context.Context, int) (int, error) { return 0, private }),
		Reply("gateway", func(ctx context.Context, which string) (int, error) {
			switch which {
			case "panic":
				panic(private)
			case "join":
				return 0, errors.Join(private, errors.New("other failure"))
			case "invalid":
				return 0, &ReplyError{Code: "403", Description: "private\r\nX-Extra: value", Cause: cause}
			case "reject":
				return 0, Reject(errors.New("private reason"))
			case "reject join":
				return 0, Reject(errors.Join(private, errors.New("other failure")))
			case "reject public":
				return 0, Reject(fmt.Errorf("private wrapper: %w", &ReplyError{Code: "sold_out", Description: "Choose another product."}))
			default:
				_, err := Request[int](ctx, "upstream", 1)
				return 0, err
			}
		}),
	)
	for _, which := range []string{"reject", "reject join", "reject public", "panic", "join", "invalid", "upstream"} {
		_, err := Request[int](client.Context(), "gateway", which)
		code, description := "500", "internal service error"
		if strings.HasPrefix(which, "reject") {
			client.AssertNothingReported()
			code, description = "400", "request rejected"
		}
		if which == "reject public" {
			code, description = "sold_out", "Choose another product."
		}
		if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != code || se.Description != description {
			t.Errorf("%s: got %v, want %s %s", which, err, code, description)
		}
	}
	client.AssertReported(cause)
}

func TestReplyManyDoesNotEndAStreamWhoseErrorWasNotSent(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.MaxPayload = 4096 })
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, ReplyMany("prices", func(ctx context.Context, n int) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			if yield(n, nil) {
				yield(0, &ReplyError{Code: "400", Description: strings.Repeat("x", 5000)})
			}
		}
	}))
	ctx, cancel := context.WithTimeout(client.Context(), time.Second)
	defer cancel()
	replies, err := RequestMany[int](ctx, "prices", 1, UntilEmpty())
	if err != nil {
		t.Fatal(err)
	}
	var final error
	for _, err := range replies {
		final = err
	}
	if !errors.Is(final, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the stream to stay open", final)
	}
}

// A caller must not wait for its deadline when the server refuses the reply.
func TestAReplyThatIsTooLargeGetsAnError(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.MaxPayload = 4096 })
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	large := strings.Repeat("x", 5000)
	pass := func(ctx context.Context, next func(context.Context) error) error { return next(ctx) }
	listenWith(t, client, []Subscription{
		Reply("large.value", func(context.Context, int) (string, error) { return large, nil }),
		Reply("large.header", func(ctx context.Context, _ int) (string, error) {
			ReplyHeaders(ctx).Set("X-Large", large)
			return "ok", nil
		}),
	}, []Service{{Name: "large", Middleware: []Middleware{pass}, Subscriptions: []Subscription{
		Reply("large.service", func(context.Context, int) (string, error) { return large, nil }),
	}}})
	for _, subject := range []string{"large.value", "large.header", "large.service"} {
		_, err := Request[string](client.Context(), subject, 1)
		if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "500" || se.Description != "internal service error" {
			t.Errorf("%s: got %v, want a generic 500", subject, err)
		}
	}
	client.AssertReported(nats.ErrMaxPayload)
}

// fieldErrors is an error that Go can't compare with ==.
type fieldErrors []string

func (e fieldErrors) Error() string { return "invalid " + strings.Join(e, ", ") }

// A late middleware failure replaces a held Reply value. The caller gets one
// message, without the handler's headers, under both nats:listen roles.
func TestServiceMiddlewareHoldsAReplyUntilItFinishes(t *testing.T) {
	s := runServer(t)
	for _, args := range [][]string{nil, {"--service=pricing"}} {
		recorder := tracetest.NewSpanRecorder()
		var reports reportLog
		client := laraveltest.New(t, laravel.Options{
			Packages:       []laravel.Package{Install(publishInTests)},
			TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)),
			Errors:         web.Errors{Report: reports.add},
		}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
		late := errors.New("private audit failure")
		audit := func(ctx context.Context, next func(context.Context) error) error {
			ReplyHeaders(ctx).Set("X-Request-Id", "r1")
			_, span := tracing.Start(ctx, "audit")
			defer span.End()
			err := next(ctx)
			if m, _ := MessageFrom(ctx); m.Subject == "quote.late" {
				return late
			}
			return err
		}
		price := Reply("quote.*", func(ctx context.Context, n int) (int, error) {
			ReplyHeaders(ctx).Set("X-Carrier", "express")
			return 42, nil
		})
		stop := listenWith(t, client, nil, []Service{{Name: "pricing", Middleware: []Middleware{audit}, Subscriptions: []Subscription{price}}}, args...)

		got, err := Request[int](client.Context(), "quote.ok", 1)
		if err != nil || got.Value != 42 || got.Header.Get("X-Carrier") != "express" || got.Header.Get("X-Request-Id") != "r1" {
			t.Fatalf("%v: got %+v, %v, want 42 with both headers", args, got, err)
		}
		nc, err := nats.Connect(s.ClientURL())
		if err != nil {
			t.Fatal(err)
		}
		defer nc.Close()
		inbox := nats.NewInbox()
		replies, err := nc.SubscribeSync(inbox)
		if err != nil {
			t.Fatal(err)
		}
		if err := nc.PublishRequest("quote.late", inbox, []byte("1")); err != nil {
			t.Fatal(err)
		}
		first, err := replies.NextMsg(time.Second)
		if err != nil || len(first.Data) != 0 || first.Header.Get("Nats-Service-Error-Code") != "500" ||
			first.Header.Get("X-Carrier") != "" || first.Header.Get("X-Request-Id") != "r1" {
			t.Fatalf("%v: got %v, %v, want one 500 with only the middleware's header", args, first, err)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		if second, err := replies.NextMsg(250 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
			t.Fatalf("%v: one request got a second reply %v, %v", args, second, err)
		}
		if all := reports.all(); len(all) != 1 || !errors.Is(all[0], late) {
			t.Fatalf("%v: got reports %v, want the late failure once", args, all)
		}
		var audits, delivered []sdktrace.ReadOnlySpan
		for _, span := range recorder.Ended() {
			switch span.Name() {
			case "audit":
				audits = append(audits, span)
			case "nats.reply":
				delivered = append(delivered, span)
			}
		}
		if len(audits) != 2 || len(delivered) != 2 {
			t.Fatalf("%v: got %d audit and %d reply spans, want 2 of each", args, len(audits), len(delivered))
		}
		for i, span := range delivered {
			if !audits[i].Parent().Equal(span.SpanContext()) || audits[i].EndTime().After(span.EndTime()) {
				t.Fatalf("%v: the reply span doesn't cover the middleware", args)
			}
			if strings.Contains(fmt.Sprint(span.Attributes(), span.Status(), span.Events()), "private") {
				t.Fatalf("%v: the trace includes the private failure", args)
			}
		}
		if delivered[0].Status().Code == codes.Error || delivered[1].Status().Code != codes.Error {
			t.Fatalf("%v: got statuses %v and %v, want only the late reply failed", args, delivered[0].Status(), delivered[1].Status())
		}
	}
}

// A stream sends each value at once and ends a late failure with one error
// and the marker. Stopping the listener waits for the active middleware.
func TestServiceMiddlewareEndsAStreamWithOneError(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	pause := make(chan struct{})
	var closed atomic.Bool
	flush := func(ctx context.Context, next func(context.Context) error) error {
		err := next(ctx)
		if !closed.Load() {
			t.Error("the middleware returned before the iterator's cleanup ran")
		}
		if err == nil {
			err = errors.New("private flush failure")
		}
		return err
	}
	prices := ReplyMany("prices", func(_ context.Context, n int) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			defer closed.Store(true)
			if yield(n, nil) {
				<-pause
				yield(n+1, nil)
			}
		}
	})
	stop := listenWith(t, client, nil, []Service{{Name: "pricing", Middleware: []Middleware{flush}, Subscriptions: []Subscription{prices}}})
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	inbox := nats.NewInbox()
	replies, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.PublishRequest("prices", inbox, []byte("1")); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	for i, want := range []string{"1", "2", "500", "end"} {
		m, err := replies.NextMsg(time.Second)
		if err != nil {
			t.Fatalf("reply %d: %v", i, err)
		}
		got := string(m.Data)
		if got == "" {
			got = m.Header.Get("Nats-Service-Error-Code")
			if len(m.Header) == 0 {
				got = "end"
			}
		}
		if got != want {
			t.Fatalf("reply %d is %q, want %q", i, got, want)
		}
		if i == 0 {
			go func() { stopped <- stop() }()
			time.Sleep(100 * time.Millisecond)
			if len(stopped) != 0 {
				t.Fatal("nats:listen stopped while the middleware ran")
			}
			close(pause)
		}
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if m, err := replies.NextMsg(250 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("got another reply %v, %v", m, err)
	}
}

// The listener keeps the handler's failure, rejects misuse of next, and
// recovers a middleware's panic.
func TestServiceMiddlewareKeepsTheFirstFailure(t *testing.T) {
	s := runServer(t)
	var reports reportLog
	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(publishInTests)},
		Errors:   web.Errors{Report: reports.add},
	}, laraveltest.Env(map[string]string{"NATS_URL": s.ClientURL()}))
	var mu sync.Mutex
	var order []string
	step := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, s)
	}
	replaced := errors.New("private replacement")
	outer := func(ctx context.Context, next func(context.Context) error) error {
		step("outer")
		err := next(ctx)
		step("outer done")
		m, _ := MessageFrom(ctx)
		switch m.Subject {
		case "ops.swallow":
			return nil
		case "ops.replace":
			return replaced
		case "ops.join":
			return errors.Join(err, errors.New("audit write failed"))
		case "ops.late":
			return &ReplyError{Code: "audit_failed", Description: "Check the order status."}
		}
		return err
	}
	inner := func(ctx context.Context, next func(context.Context) error) error {
		step("inner")
		m, _ := MessageFrom(ctx)
		switch m.Subject {
		case "ops.skip":
			return nil
		case "ops.panic":
			panic("private panic")
		case "ops.twice":
			if err := next(ctx); err != nil {
				return err
			}
			return next(ctx)
		}
		return next(ctx)
	}
	var calls atomic.Int64
	ops := Reply("ops.*", func(ctx context.Context, n int) (int, error) {
		step("handler")
		calls.Add(1)
		if n == 0 {
			return 0, &ReplyError{Code: "sold_out", Description: "Choose another product."}
		}
		switch m, _ := MessageFrom(ctx); m.Subject {
		case "ops.fields":
			return 0, fieldErrors{"quantity"}
		case "ops.reject":
			return 0, Reject(fieldErrors{"rejected field"})
		}
		return n, nil
	})
	listenWith(t, client, nil, []Service{{Name: "ops", Middleware: []Middleware{outer, inner}, Subscriptions: []Subscription{ops}}})
	for _, c := range []struct {
		subject, code string
		calls         int64
	}{{"ops.ok", "", 1}, {"ops.swallow", "sold_out", 1}, {"ops.replace", "sold_out", 1}, {"ops.join", "sold_out", 1}, {"ops.skip", "500", 0}, {"ops.panic", "500", 0}, {"ops.twice", "500", 1}, {"ops.late", "audit_failed", 1}, {"ops.fields", "500", 1}, {"ops.reject", "400", 1}} {
		calls.Store(0)
		n := 1
		if c.code == "sold_out" {
			n = 0
		}
		_, err := Request[int](client.Context(), c.subject, n)
		se, _ := errors.AsType[*ServiceError](err)
		if code := ""; se != nil {
			code = se.Code
			if code != c.code {
				t.Errorf("%s: got %v, want code %q", c.subject, err, c.code)
			}
		} else if err != nil || c.code != "" {
			t.Errorf("%s: got %v, want code %q", c.subject, err, c.code)
		}
		if calls.Load() != c.calls {
			t.Errorf("%s: the handler ran %d times, want %d", c.subject, calls.Load(), c.calls)
		}
	}
	mu.Lock()
	first := strings.Join(order[:4], ", ")
	mu.Unlock()
	if first != "outer, inner, handler, outer done" {
		t.Errorf("ran %s, want the first middleware outermost", first)
	}
	var reported []string
	for _, err := range reports.all() {
		reported = append(reported, err.Error())
	}
	text := strings.Join(reported, "\n")
	if len(reported) != 7 || !strings.Contains(text, "invalid quantity") || strings.Contains(text, "rejected field") || !strings.Contains(text, "audit write failed") || strings.Contains(text, "sold_out") ||
		!strings.Contains(text, "audit_failed") || !strings.Contains(text, "private replacement") || !strings.Contains(text, "private panic") ||
		!strings.Contains(text, errNextSkipped.Error()) || !strings.Contains(text, errNextUsed.Error()) {
		t.Errorf("got reports:\n%s\nwant the replacement, the skip, the panic, the second call, both audit failures and the invalid quantity once each", text)
	}
}

// The bytes on the wire are what a client in another language sends and gets.
func TestRawBodiesCrossTheWireUnchanged(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	ctx := client.Context()
	var empty Raw
	listen(t, s, client,
		Reply("echo", func(_ context.Context, body Raw) (Raw, error) { return body, nil }),
		Reply("nothing", func(context.Context, Raw) (Raw, error) { return empty, nil }),
		ReplyMany("lines", func(_ context.Context, body Raw) iter.Seq2[Raw, error] {
			return func(yield func(Raw, error) bool) {
				for line := range strings.Lines(string(body)) {
					if !yield(Raw(line), nil) {
						return
					}
				}
			}
		}))

	got := subscribe(t, s, "sensors.7")
	if err := Publish(ctx, "sensors.7", Raw("\x00\xff")); err != nil {
		t.Fatal(err)
	}
	if msg := <-got; string(msg.Data) != "\x00\xff" {
		t.Errorf("published %q", msg.Data)
	}

	msg, err := connect(t, s).Request("echo", []byte("not json"), time.Second)
	if err != nil || string(msg.Data) != "not json" {
		t.Errorf("a native client got %v, %v", msg, err)
	}
	for subject, want := range map[string]string{"echo": "ping\xff", "nothing": ""} {
		reply, err := Request[Raw](ctx, subject, Raw("ping\xff"))
		if err != nil || string(reply.Value) != want {
			t.Errorf("%s answered %q, %v, want %q", subject, reply.Value, err, want)
		}
	}

	replies, err := RequestMany[Raw](ctx, "lines", Raw("a\nb\n"), UntilEmpty())
	if err != nil {
		t.Fatal(err)
	}
	var lines string
	for r, err := range replies {
		if err != nil {
			t.Fatal(err)
		}
		lines += string(r.Value) + "|"
	}
	if lines != "a\n|b\n|" {
		t.Errorf("got the lines %q", lines)
	}
}
