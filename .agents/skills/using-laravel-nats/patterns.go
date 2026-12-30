package patterns

import (
	"context"
	"time"

	laravelnats "github.com/danielmichaels/laravel-nats"
	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/db"
)

type PriceChanged struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

func Send(ctx context.Context, price PriceChanged) error {
	return laravelnats.Publish(ctx, "prices.changed", price)
}

type OrderCreated struct {
	OrderID int64 `json:"order_id"`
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

type PaymentReceived struct {
	OrderID int64 `json:"order_id"`
	Cents   int64 `json:"cents"`
}

func Payments(record func(context.Context, PaymentReceived) error) laravel.Package {
	return laravelnats.Install(func(cfg *laravelnats.Config) {
		cfg.EventsStream.Subjects = []string{"payments.>"}
		cfg.Subscriptions = []laravelnats.Subscription{
			laravelnats.Subscribe("payments.received", record).Durable("payments"),
		}
	})
}

func PublishPayment(ctx context.Context, payment PaymentReceived) error {
	return laravelnats.PublishDurable(ctx, "payments.received", payment)
}

// Set NATS_OUTBOX=true and run go run . migrate before accepting payments.
func SavePayment(ctx context.Context, payment PaymentReceived) error {
	return db.Transaction(ctx, func(ctx context.Context) error {
		if err := db.Table("payments").Insert(ctx, db.Values{"order_id": payment.OrderID, "cents": payment.Cents}); err != nil {
			return err
		}
		return PublishPayment(ctx, payment)
	})
}

type PriceRequest struct {
	SKU string `json:"sku"`
}

type PriceQuote struct {
	SKU   string `json:"sku"`
	Cents int64  `json:"cents"`
}

func Pricing(lookup func(context.Context, string) (int64, error)) laravelnats.Subscription {
	return laravelnats.Reply("pricing.quote", func(ctx context.Context, req PriceRequest) (PriceQuote, error) {
		if req.SKU == "" {
			return PriceQuote{}, &laravelnats.ReplyError{Code: "missing_sku", Description: "Provide a SKU."}
		}
		cents, err := lookup(ctx, req.SKU)
		return PriceQuote{SKU: req.SKU, Cents: cents}, err
	})
}

func RequestPrice(ctx context.Context, sku string) (PriceQuote, error) {
	reply, err := laravelnats.Request[PriceQuote](ctx, "pricing.quote", PriceRequest{SKU: sku})
	return reply.Value, err
}
