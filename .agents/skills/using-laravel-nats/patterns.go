package patterns

import (
	"context"
	"time"

	laravelnats "github.com/danielmichaels/laravel-nats"
	laravel "go.laravel.com"
	"go.laravel.com/cache"
)

type PriceChanged struct {
	Cents int `json:"cents"`
}

func Send(ctx context.Context, price PriceChanged) error {
	return laravelnats.Publish(ctx, "prices.changed", price)
}

type OrderCreated struct {
	ID int `json:"id"`
}

var _ laravelnats.Publishable = OrderCreated{}

func (OrderCreated) PublishOn() string { return "orders.created" }

func Receiver(update func(context.Context, PriceChanged) error) laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			laravelnats.Install(func(cfg *laravelnats.Config) {
				cfg.Subscriptions = []laravelnats.Subscription{
					laravelnats.Subscribe("prices.changed", update).Queue("catalog"),
					laravelnats.Event[OrderCreated]("orders.created"),
				}
			}),
		},
	}
}

func WithLock(ctx context.Context, run func(context.Context) error) (bool, error) {
	return cache.Use("nats").Lock("report", time.Minute).Run(ctx, run)
}
