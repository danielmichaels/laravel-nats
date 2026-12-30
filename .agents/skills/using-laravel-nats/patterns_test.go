package patterns

import (
	"context"
	"testing"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats/natstest"
	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
)

func TestOrderCreated(t *testing.T) {
	opts := Receiver(func(context.Context, PriceChanged) error { return nil })
	opts.Listeners = []laravel.Listener{
		laravel.Listen(func(ctx context.Context, order OrderCreated) error {
			if order.OrderID != 42 {
				t.Errorf("received order %d, want 42", order.OrderID)
			}
			return nil
		}),
	}
	client := laraveltest.New(t, opts)
	server := natstest.New(t, client)
	server.Listen()
	if err := laravelnats.Publish(client.Context(), "orders.created", laravelnats.Raw(`{"order_id":42}`)); err != nil {
		t.Fatal(err)
	}
	server.AssertHandled("orders.created")
}
