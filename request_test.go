package laravelnats

import (
	"context"
	"errors"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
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
	for _, opt := range []RequestOption{MaxReplies(2), Sentinel(nil)} {
		if _, err := Request[int](ctx, "prices", 1, opt); !errors.Is(err, nats.ErrInvalidArg) {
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
		opts := []RequestOption{Stall(time.Second)}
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
					yield(0, Reject(errors.New("sold out")))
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
				if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" {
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
		} else if se, ok := errors.AsType[*ServiceError](err); ok && se.Code == "400" && se.Description == "sold out" {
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
		opt  RequestOption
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
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" {
		t.Errorf("Request returned %v, want code 400 from a strict reply for a request with an unknown field", err)
	}
	_, err = Request[quote](ctx, "pricing.quote", quoteRequest{Items: -1})
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "500" || se.Description != "no price for negative items" {
		t.Errorf("Request returned %v, want the handler's error with code 500", err)
	}
	_, err = Request[quote](ctx, "pricing.quote", quoteRequest{Items: 101})
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" || se.Description != "at most 100 items" {
		t.Errorf("Request returned %v, want the rejected error with code 400", err)
	}
	_, err = Request[quote](ctx, "pricing.quote", "not an object")
	if se, ok := errors.AsType[*ServiceError](err); !ok || se.Code != "400" {
		t.Errorf("Request returned %v, want code 400 for a request that doesn't decode", err)
	}
	start := time.Now()
	if _, err := Request[quote](ctx, "nobody.listens", quoteRequest{}); !errors.Is(err, nats.ErrNoResponders) || time.Since(start) > time.Second {
		t.Errorf("Request returned %v after %s, want no responders at once", err, time.Since(start))
	}
}

func TestReplyManyDoesNotEndAStreamWhoseErrorWasNotSent(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.MaxPayload = 4096 })
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, publishInTests)
	listen(t, s, client, ReplyMany("prices", func(ctx context.Context, n int) iter.Seq2[int, error] {
		return func(yield func(int, error) bool) {
			if yield(n, nil) {
				yield(0, Reject(errors.New(strings.Repeat("x", 5000))))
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
