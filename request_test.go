package laravelnats

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type quoteRequest struct {
	Items int `json:"items"`
}

type quote struct {
	Cents int `json:"cents"`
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
