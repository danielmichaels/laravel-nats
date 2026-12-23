package laravelnats

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	laravel "go.laravel.com"
	"go.laravel.com/tracing"
)

// ServiceError carries the description from Nats-Service-Error and the code
// from Nats-Service-Error-Code. Either header alone indicates an error.
// Returning a received ServiceError from a handler does not forward it.
// Use [ReplyError] to choose what the next caller may see.
type ServiceError struct {
	Subject     string
	Code        string
	Description string
	Header      nats.Header
}

func (e *ServiceError) Error() string {
	return fmt.Sprintf("laravelnats: %s answered %s: %s", e.Subject, e.Code, e.Description)
}

// ReplyError lets a [Reply] or [ReplyMany] handler publish a service error.
// Code and Description must be nonempty single lines without control characters
// or surrounding whitespace. A non-nil Cause makes Laravel report the error.
// The report can unwrap Cause, but neither Error nor the reply includes it.
// A durable subscription tries a message again after a ReplyError, unless
// [Reject] wraps it.
type ReplyError struct {
	Code        string
	Description string
	Cause       error
	// reason is why the listener refused the request. It is logged as a
	// warning, not reported, so bad input can't flood the error reports.
	reason error
}

func (e *ReplyError) Error() string { return e.Code + ": " + e.Description }
func (e *ReplyError) Unwrap() error { return e.Cause }

func internalReplyError(cause error) *ReplyError {
	return &ReplyError{Code: "500", Description: "internal service error", Cause: cause}
}

// Only follow single-error wrappers. A joined error doesn't say which
// failure the handler intended to publish. [Reject] keeps the code of a
// [ReplyError] that it wraps.
func handlerError(err error) error {
	rejected := false
	for current := err; current != nil; current = errors.Unwrap(current) {
		switch e := current.(type) {
		case permanent:
			rejected = true
		case *ReplyError:
			if e == nil || !validReplyField(e.Code) || !validReplyField(e.Description) {
				invalid := errors.New("laravelnats: invalid ReplyError code or description")
				if e != nil && e.Cause != nil {
					return fmt.Errorf("%w: %w", invalid, e.Cause)
				}
				return invalid
			}
			return e
		}
	}
	if rejected {
		return &ReplyError{Code: "400", Description: "request rejected", reason: err}
	}
	return err
}

func validReplyField(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && utf8.ValidString(s) &&
		!strings.ContainsFunc(s, unicode.IsControl) && !strings.ContainsAny(s, "\u2028\u2029")
}

// Response holds one reply from [Request] or [RequestMany]. Treat Header
// as read-only. It is available even on service and decoding errors.
type Response[T any] struct {
	Value  T
	Header nats.Header
}

// Request sends the JSON encoding of req to subject and returns the
// decoded reply and its headers. Use [Raw] for a request or reply that isn't
// JSON. It waits until ctx ends, or 5
// seconds when ctx has no deadline. When nothing listens on subject, it
// fails at once with an error that wraps nats.ErrNoResponders. When the
// service answers with an error, Request returns a [*ServiceError]. When
// the application runs its tests, Request returns an error, unless the test
// uses natstest, which is recommended, or Config.PublishInTests is set.
// Laravel tracing records a nats.request span.
// Config.PropagateTraces also sends its W3C traceparent header.
func Request[T any](ctx context.Context, subject string, req any, opts ...RequestOption) (Response[T], error) {
	var resp Response[T]
	var o requestOptions
	nc, msg, err := o.prepare(ctx, subject, req, opts)
	if err != nil {
		return resp, err
	}
	ctx, span := tracing.Start(ctx, "nats.request", "messaging.system", "nats")
	defer span.End()
	if o.propagateTraces {
		sendTrace(span.SpanContext(), msg, nc.MaxPayload())
	}
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ended := ctx.Err()
	reply, err := nc.RequestMsgWithContext(ctx, msg)
	// The request left the client if it got an answer, or if ctx ended while
	// it waited for one.
	if o.sent != nil && (err == nil || errors.Is(err, nats.ErrNoResponders) ||
		ended == nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))) {
		o.sent(msg)
	}
	if err != nil {
		span.SetStatus(codes.Error, "request failed")
		return resp, fmt.Errorf("laravelnats: request %s: %w", subject, err)
	}
	resp, err = decodeReply[T](subject, reply)
	if err != nil {
		span.SetStatus(codes.Error, "request failed")
	}
	return resp, err
}

// sendTrace adds the traceparent of sc to msg. It sends no tracestate or
// baggage, and keeps trace context headers that the caller set.
func sendTrace(sc trace.SpanContext, msg *nats.Msg, maxPayload int64) {
	for key := range msg.Header {
		if strings.EqualFold(key, "traceparent") || strings.EqualFold(key, "tracestate") {
			return
		}
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(context.Background(), sc), carrier)
	if v := carrier.Get("traceparent"); v != "" {
		msg.Header["traceparent"] = []string{v}
		if int64(msg.Size()-len(msg.Subject)-len(msg.Reply)) > maxPayload {
			delete(msg.Header, "traceparent")
		}
	}
}

// continueTrace returns ctx with the remote parent from h. It ignores a
// missing, invalid or repeated traceparent, in any letter case.
func continueTrace(ctx context.Context, h nats.Header) context.Context {
	var parents []string
	for key, values := range h {
		if strings.EqualFold(key, "traceparent") {
			parents = append(parents, values...)
		}
	}
	if len(parents) != 1 {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parents[0]})
}

type requestOptions struct {
	many            bool
	propagateTraces bool
	sent            func(*nats.Msg)
	header          nats.Header
	max             int
	stall           time.Duration
	sentinel        func(*nats.Msg) bool
}

// RequestOption configures [Request] or [RequestMany]. Only [RequestMany]
// accepts stopping conditions: [MaxReplies], [Stall], [UntilEmpty] and [Sentinel].
type RequestOption interface {
	applyRequest(*requestOptions) error
}

type requestOption func(*requestOptions) error

func (opt requestOption) applyRequest(o *requestOptions) error { return opt(o) }

type replyHeadersKey struct{}

// ReplyHeaders returns the headers a reply handler can set on its response.
// In [ReplyMany], values persist across replies until changed or deleted.
// The end marker carries no headers.
// Outside a reply handler it returns empty headers that nothing sends.
func ReplyHeaders(ctx context.Context) nats.Header {
	if h, ok := ctx.Value(replyHeadersKey{}).(nats.Header); ok {
		return h
	}
	return nats.Header{}
}

// UntilEmpty stops [RequestMany] at the empty end marker sent by [ReplyMany].
// An empty reply carrying a service error is still yielded.
func UntilEmpty() RequestOption {
	return Sentinel(func(m *nats.Msg) bool {
		return len(m.Data) == 0 && !hasServiceError(m.Header)
	})
}

func hasServiceError(h nats.Header) bool {
	return h.Get(micro.ErrorHeader) != "" || h.Get(micro.ErrorCodeHeader) != ""
}

// MaxReplies stops after n replies, including service and decoding errors.
func MaxReplies(n int) RequestOption {
	return requestOption(func(o *requestOptions) error {
		if n <= 0 {
			return fmt.Errorf("laravelnats: MaxReplies needs a positive count: %w", nats.ErrInvalidArg)
		}
		o.max = n
		return nil
	})
}

// Stall limits how long to wait for each reply after the first.
func Stall(d time.Duration) RequestOption {
	return requestOption(func(o *requestOptions) error {
		if d <= 0 {
			return fmt.Errorf("laravelnats: Stall needs a positive duration: %w", nats.ErrInvalidArg)
		}
		o.stall = d
		return nil
	})
}

// Sentinel stops before decoding or yielding the first message that matches.
func Sentinel(match func(*nats.Msg) bool) RequestOption {
	return requestOption(func(o *requestOptions) error {
		if match == nil {
			return fmt.Errorf("laravelnats: Sentinel needs a predicate: %w", nats.ErrInvalidArg)
		}
		o.sentinel = match
		return nil
	})
}

// RequestMany sends one request, in JSON or as a [Raw], and returns a
// single-use iterator over replies in arrival order. In tests, it sends only
// when [Request] does. A service or decoding error affects only that reply. Cancellation
// and transport errors (including nats.ErrNoResponders) yield a final error.
// [MaxReplies], [Stall] and [Sentinel] end iteration without an error. The
// deadline (5 seconds by default) ends iteration normally unless waiting for
// a sentinel, in which case it yields context.DeadlineExceeded.
func RequestMany[T any](ctx context.Context, subject string, req any, opts ...RequestOption) (iter.Seq2[Response[T], error], error) {
	o := requestOptions{many: true}
	nc, msg, err := o.prepare(ctx, subject, req, opts)
	if err != nil {
		return nil, err
	}
	inbox := nc.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return nil, fmt.Errorf("laravelnats: subscribe for replies to %s: %w", subject, err)
	}
	msg.Reply = inbox
	if err := nc.PublishMsg(msg); err != nil {
		sub.Unsubscribe()
		return nil, fmt.Errorf("laravelnats: request %s: %w", subject, err)
	}
	if o.sent != nil {
		o.sent(msg)
	}
	ctx, cancel := requestContext(ctx)
	// Release the inbox even if the caller never starts the iterator.
	stop := context.AfterFunc(ctx, func() { sub.Unsubscribe() })
	return func(yield func(Response[T], error) bool) {
		stop()
		defer cancel()
		defer sub.Unsubscribe()
		for count := 0; o.max == 0 || count < o.max; count++ {
			var reply *nats.Msg
			var err error
			if count > 0 && o.stall > 0 {
				wait, done := context.WithTimeoutCause(ctx, o.stall, errStalled)
				reply, err = sub.NextMsgWithContext(wait)
				done()
				if err != nil && context.Cause(wait) == errStalled {
					return
				}
			} else {
				reply, err = sub.NextMsgWithContext(ctx)
			}
			if err != nil {
				if o.sentinel != nil || !errors.Is(err, context.DeadlineExceeded) {
					yield(Response[T]{}, fmt.Errorf("laravelnats: request %s: %w", subject, err))
				}
				return
			}
			if o.sentinel != nil && o.sentinel(reply) {
				return
			}
			if !yield(decodeReply[T](subject, reply)) {
				return
			}
		}
	}, nil
}

var errStalled = errors.New("laravelnats: no further replies")

func (o *requestOptions) prepare(ctx context.Context, subject string, req any, opts []RequestOption) (*nats.Conn, *nats.Msg, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("laravelnats: request %s: %w", subject, err)
	}
	msg := nats.NewMsg(subject)
	o.header = msg.Header
	for _, opt := range opts {
		if err := opt.applyRequest(o); err != nil {
			return nil, nil, err
		}
	}
	if !o.many && (o.max != 0 || o.stall != 0 || o.sentinel != nil) {
		return nil, nil, fmt.Errorf("laravelnats: stopping conditions require RequestMany: %w", nats.ErrInvalidArg)
	}
	c := laravel.ServicesOf[*conn](ctx)
	if c.muted {
		return nil, nil, fmt.Errorf("laravelnats: the request to %s doesn't run in tests: use natstest to send it", subject)
	}
	if err := checkSubject(subject); err != nil {
		return nil, nil, err
	}
	data, err := encodeBody(req)
	if err != nil {
		return nil, nil, fmt.Errorf("laravelnats: encode the request to %s: %w", subject, err)
	}
	o.propagateTraces = c.propagateTraces
	nc, err := c.get()
	msg.Data = data
	o.sent = c.sent
	return nc, msg, err
}

func requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, requestTimeout)
}

func decodeReply[T any](subject string, reply *nats.Msg) (Response[T], error) {
	resp := Response[T]{Header: reply.Header}
	if hasServiceError(reply.Header) {
		return resp, &ServiceError{Subject: subject, Code: reply.Header.Get(micro.ErrorCodeHeader), Description: reply.Header.Get(micro.ErrorHeader), Header: reply.Header}
	}
	var err error
	if resp.Value, err = decodeBody[T](reply.Data, false); err != nil {
		return resp, fmt.Errorf("laravelnats: read the reply from %s: %w", subject, err)
	}

	return resp, nil
}

// Reply returns a [Subscription] that answers each request on subject. It
// decodes the request from JSON into a Req, calls handle, and replies with
// the JSON encoding of its result. Return a *[ReplyError] for a public code
// and description. A request that doesn't decode, or a [Reject] of another
// error, gets a generic 400, and its reason is logged as a warning. Other errors and panics are
// reported and get a generic 500.
// By default, requests are shared with all responders in the NATS micro group "q".
// Use [ReplySubscription.Fanout] for one reply per listener.
func Reply[Req, Resp any](subject string, handle func(ctx context.Context, req Req) (Resp, error)) ReplySubscription {
	return ReplySubscription{reply(subject, func(ctx context.Context, req Req) iter.Seq2[Resp, error] {
		return func(yield func(Resp, error) bool) {
			yield(handle(ctx, req))
		}
	})}
}

// ReplyMany sends each value from handle as a separate reply, in JSON or as
// a [Raw]. The first error ends the stream with a service error. An empty message follows even
// an empty or failed stream. Use [UntilEmpty] to stop reading at that marker.
// Like [Reply], it defaults to the NATS micro group "q".
// The caller's cancellation doesn't stop the handler.
func ReplyMany[Req, Resp any](subject string, handle func(context.Context, Req) iter.Seq2[Resp, error]) ReplySubscription {
	s := reply(subject, handle)
	s.streaming = true
	return ReplySubscription{s}
}

func reply[Req, Resp any](subject string, handle func(context.Context, Req) iter.Seq2[Resp, error]) subscription {
	s := subscriptionFor(subject)
	s.reply = func(ctx context.Context, msg *nats.Msg, strict bool, send func([]byte) error) error {
		req, err := decodeBody[Req](msg.Data, strict)
		if err != nil {
			return &ReplyError{Code: "400", Description: "invalid request", reason: err}
		}
		var failure error
		for value, err := range handle(ctx, req) {
			if err != nil {
				failure = err
				break
			}
			data, err := encodeBody(value)
			if err != nil {
				return internalReplyError(fmt.Errorf("encode the reply: %w", err))
			}
			if err := send(data); err != nil {
				return err
			}
		}
		// The iterator's deferred work has run.
		return failure
	}
	return s
}

// respond answers msg with the reply of s, or with the error it returns.
// It sends a ReplyMany value at once, but holds a Reply value until the
// middleware returns, so a later failure replaces it. A failure returns
// the *ReplyError that the caller got, joined with any send error.
func respond(ctx context.Context, s subscription, msg *nats.Msg) error {
	out := nats.NewMsg(msg.Reply)
	ctx = s.withMessage(ctx, Message{Subject: msg.Subject, Header: msg.Header})
	handlerCtx := context.WithValue(ctx, replyHeadersKey{}, out.Header)
	report := func(err error) {
		laravel.Report(logContext(ctx), fmt.Errorf("laravelnats: answer a request on %s: %w", msg.Subject, err))
	}
	// before and staged hold the headers when the handler starts and when
	// it returns a Reply value.
	var pending []byte
	var before, staged nats.Header
	send := func(data []byte) error {
		if !s.streaming {
			pending = data
			if len(s.middleware) > 0 {
				staged = cloneHeader(out.Header)
			}
			return nil
		}
		if msg.Reply == "" {
			return nil
		}
		return msg.RespondMsg(&nats.Msg{Data: data, Header: out.Header})
	}
	err := run(handlerCtx, s.middleware, func(ctx context.Context) error {
		if !s.streaming && len(s.middleware) > 0 {
			before = cloneHeader(out.Header)
		}
		return s.reply(ctx, msg, s.strict, send)
	}, report)
	// Validate the public error after the middleware returns.
	cleanup, _ := err.(*cleanupError)
	err = handlerError(err)
	if err == nil && pending != nil && msg.Reply != "" {
		if err = msg.RespondMsg(&nats.Msg{Data: pending, Header: out.Header}); err != nil {
			// The value or its headers may exceed max_payload, so answer
			// with an error that has neither.
			pending = nil
			clear(out.Header)
		}
	}
	if err != nil {
		if pending != nil {
			// A middleware failed after the handler succeeded.
			withoutStaged(out.Header, before, staged)
		}
		public, ok := err.(*ReplyError)
		if !ok {
			public = internalReplyError(err)
		}
		out.Header.Set(micro.ErrorHeader, public.Description)
		out.Header.Set(micro.ErrorCodeHeader, public.Code)
		if cleanup != nil {
			report(cleanup)
		} else if public.Cause != nil {
			report(err)
		} else if public.reason != nil {
			slog.WarnContext(logContext(ctx), "a NATS request was rejected", "subject", msg.Subject, "error", public.reason)
		}
		err = public
		if msg.Reply == "" {
			return err
		}
		if sendErr := msg.RespondMsg(out); sendErr != nil {
			// Without the error, an end marker would tell the caller that
			// the stream succeeded.
			report(sendErr)
			return errors.Join(err, sendErr)
		}
	}
	if s.streaming {
		if sendErr := msg.Respond(nil); sendErr != nil {
			report(sendErr)
			return errors.Join(err, sendErr)
		}
	}
	return err
}

func cloneHeader(h nats.Header) nats.Header {
	c := make(nats.Header, len(h))
	for key, values := range h {
		c[key] = slices.Clone(values)
	}
	return c
}

// withoutStaged undoes in h each change that the handler made from before
// to staged, unless a middleware changed that header again later.
func withoutStaged(h, before, staged nats.Header) {
	for key, values := range before {
		if _, ok := staged[key]; !ok {
			if _, ok := h[key]; !ok {
				h[key] = values
			}
		}
	}
	for key, values := range staged {
		if slices.Equal(values, before[key]) || !slices.Equal(h[key], values) {
			continue
		}
		if old, ok := before[key]; ok {
			h[key] = old
		} else {
			delete(h, key)
		}
	}
}
