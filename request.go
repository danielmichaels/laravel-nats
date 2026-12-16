package laravelnats

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"

	laravel "go.laravel.com"
)

// ServiceError is the error that a service answered a request with, in the
// Nats-Service-Error and Nats-Service-Error-Code headers that NATS service
// frameworks use. A [Reply] handler answers with code 400 for a request
// that doesn't decode or an error made with [Reject], and 500 for another
// error it returns.
type ServiceError struct {
	Subject     string
	Code        string
	Description string
}

func (e *ServiceError) Error() string {
	return fmt.Sprintf("laravelnats: %s answered %s: %s", e.Subject, e.Code, e.Description)
}

// Request sends the JSON encoding of req to subject, waits for one reply,
// and decodes the reply from JSON into a T. It waits until ctx ends, or 5
// seconds when ctx has no deadline. When nothing listens on subject, it
// fails at once with an error that wraps nats.ErrNoResponders. When the
// service answers with an error, Request returns a [*ServiceError]. When
// the application runs its tests, Request returns an error, unless
// Config.PublishInTests is set.
func Request[T any](ctx context.Context, subject string, req any) (T, error) {
	var resp T
	c := laravel.ServicesOf[*conn](ctx)
	if c.muted {
		return resp, fmt.Errorf("laravelnats: the request to %s doesn't run in tests: set Config.PublishInTests to send it", subject)
	}
	data, err := json.Marshal(req)
	if err != nil {
		return resp, fmt.Errorf("laravelnats: encode the request to %s: %w", subject, err)
	}
	nc, err := c.get()
	if err != nil {
		return resp, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, requestTimeout)
		defer cancel()
	}
	msg := nats.NewMsg(subject)
	msg.Data = data
	reply, err := nc.RequestMsgWithContext(ctx, msg)
	if err != nil {
		return resp, fmt.Errorf("laravelnats: request %s: %w", subject, err)
	}
	if description := reply.Header.Get("Nats-Service-Error"); description != "" {
		return resp, &ServiceError{Subject: subject, Code: reply.Header.Get("Nats-Service-Error-Code"), Description: description}
	}
	if err := json.Unmarshal(reply.Data, &resp); err != nil {
		return resp, fmt.Errorf("laravelnats: decode the reply from %s into %T: %w", subject, resp, err)
	}

	return resp, nil
}

// Reply returns a [Subscription] that answers each request on subject. It
// decodes the request from JSON into a Req, calls handle, and replies with
// the JSON encoding of its result. When handle returns an error or panics,
// the reply carries the error in the Nats-Service-Error header with code
// 500, and the error is reported. A request that doesn't decode, or whose
// handler returns an error made with [Reject], gets code 400 and isn't
// reported. The application's nats:listen processes share the requests, so a
// reply can't fan out or be durable.
func Reply[Req, Resp any](subject string, handle func(ctx context.Context, req Req) (Resp, error)) Subscription {
	return Subscription{
		subject:     subject,
		concurrency: 1,
		reply: func(ctx context.Context, data []byte, strict bool) ([]byte, error) {
			var req Req
			if err := json.Unmarshal(data, &req, json.RejectUnknownMembers(strict)); err != nil {
				return nil, permanent{fmt.Errorf("decode the request into %T: %w", req, err)}
			}
			resp, err := handle(ctx, req)
			if err != nil {
				return nil, err
			}
			return json.Marshal(resp)
		},
	}
}

// respond answers msg with the reply of s, or with the error it returns.
func respond(ctx context.Context, s Subscription, msg *nats.Msg) {
	var data []byte
	err := recovered(func() (err error) {
		data, err = s.reply(ctx, msg.Data, s.strict)
		return err
	})
	if msg.Reply == "" {
		if err != nil {
			laravel.Report(ctx, fmt.Errorf("laravelnats: answer a request on %s: %w", msg.Subject, err))
		}
		return
	}
	out := nats.NewMsg(msg.Reply)
	out.Data = data
	if err != nil {
		code := "500"
		if errors.As(err, new(permanent)) {
			code = "400"
		} else {
			laravel.Report(ctx, fmt.Errorf("laravelnats: answer a request on %s: %w", msg.Subject, err))
		}
		out.Header.Set("Nats-Service-Error", err.Error())
		out.Header.Set("Nats-Service-Error-Code", code)
	}
	if err := msg.RespondMsg(out); err != nil {
		laravel.Report(ctx, fmt.Errorf("laravelnats: answer a request on %s: %w", msg.Subject, err))
	}
}
