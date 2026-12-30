# Look up an invoice over HTTP and NATS

Advanced architecture guide: start here for reads. For writes, see [credit an invoice](application-writes.md).

Keep an operation local until another process needs it or you want to scale it separately. You can use the NATS drivers without any application subjects or listeners.

Suppose `GET /invoices/42` returns `{"id":42,"cents":1250}`. A trusted warehouse client needs the same lookup. HTTP can call Go directly while the warehouse uses NATS, or the web process can call the service and give up access to the billing database. Choose separately for each operation. These are alternatives, not required migration steps.

## Scope the lookup in one place

In this example, the caller can read every invoice in one customer account. `FindInvoice` takes the customer ID from the database. Keep it separate from the caller's JSON. Select only public columns. A missing invoice and an invoice belonging to another customer both return `not_found`.

```go
type InvoiceQuery struct {
	ID int64 `json:"id"`
}

type Invoice struct {
	ID    int64 `json:"id"`
	Cents int64 `json:"cents"`
}

var errInvalid = errors.New("invalid invoice query")

func FindInvoice(ctx context.Context, account int64, q InvoiceQuery) (Invoice, error) {
	if account <= 0 || q.ID <= 0 {
		return Invoice{}, errInvalid
	}
	return db.Table("invoices").Select("id", "cents").
		WhereEq("account_id", account).WhereEq("id", q.ID).First[Invoice](ctx)
}
```

`FindInvoice` uses `go.laravel.com/db`. It needs neither an HTTP request nor a NATS message. If access depends on the individual user, check that permission here using a verified identity. The account-level policy in this example is insufficient for that case.

## Start with a local HTTP route

In your authenticated Laravel route, get `account` from the signed-in user's verified membership. Never take it from an arbitrary header or query parameter. Pass `FindInvoice` as the lookup: `return ShowInvoice(r, account, FindInvoice)`.

```go
type Lookup func(context.Context, int64, InvoiceQuery) (Invoice, error)

func ShowInvoice(r *web.Request, account int64, lookup Lookup) *web.Response {
	id, err := strconv.ParseInt(r.PathValue("invoice"), 10, 64)
	if err != nil || id <= 0 {
		return web.Abort(400)
	}
	invoice, err := lookup(r, account, InvoiceQuery{ID: id})
	if err != nil {
		return invoiceFailure(err)
	}
	return web.JSON(invoice)
}
```

The error mapping below handles both local and remote lookups. The route stays the same when you switch.

## Let a native client call billing

This example assumes a trusted internal client. For an external client, [protect the reply path](production.md#protect-request-and-reply-subjects) with a separate NATS account and a service import. A subject permission limits which customer the client may request. It does not verify a browser user's identity or constrain the reply address.

Use `billing.<account>.invoice` as the subject and `{"id":42}` as the request. **Restrict publication before deploying this handler.** For example, give the warehouse client for account 7 permission to publish only to `billing.7.invoice` and read only its own reply inboxes. Only the billing service should answer. Review wildcard permissions, imports and mappings too. If the client can publish to `billing.8.invoice`, it can read account 8's invoices.

The middle token of `billing.<account>.invoice` identifies the tenant's NATS account. In this example it equals the customer ID, so `7` maps to customer 7. `.Strict()` rejects an extra `account_id` in the body. A header such as `Actor: admin` grants nothing.

```go
type InvoiceParams struct {
	Account string `nats:"account"`
}

var invoiceSubject = laravelnats.MustPattern[InvoiceParams]("billing.{account}.invoice")

func ReplyInvoice(ctx context.Context, q InvoiceQuery) (Invoice, error) {
	token := laravelnats.Param(ctx, "account")
	account, err := CustomerForAccount(ctx, token)
	if err != nil {
		return Invoice{}, laravelnats.Reject(err)
	}
	invoice, err := FindInvoice(ctx, account, q)
	switch {
	case errors.Is(err, errInvalid):
		return Invoice{}, laravelnats.Reject(err)
	case db.IsNotFound(err):
		return Invoice{}, &laravelnats.ReplyError{Code: "not_found", Description: "Invoice not found"}
	default:
		return invoice, err
	}
}

// CustomerForAccount returns the customer of the NATS account in a subject token.
func CustomerForAccount(ctx context.Context, token string) (int64, error) {
	id, err := strconv.ParseInt(token, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != token {
		return 0, errInvalid
	}
	return id, nil
}

// AccountForCustomer returns the NATS account token of a customer.
func AccountForCustomer(ctx context.Context, customer int64) (string, error) {
	return strconv.FormatInt(customer, 10), nil
}
```

Only these two functions parse or format the account token. The shared embedded server uses one NATS account on loopback, so this identity mapping is enough for routing there. It does not isolate tenants. In operator mode, store each account's public key in a unique `customers.nats_account` column and change only these two functions to look it up. Never reuse an account value: old permissions and stored messages may still refer to it.

Register the handler in the `laravelnats.Install` callback in `bootstrap/app.go`:

```go
cfg.Services = []laravelnats.Service{{
	Name: "billing",
	Subscriptions: []laravelnats.Subscription{
		laravelnats.Reply(invoiceSubject.String(), ReplyInvoice).Strict(),
	},
}}
```

Run `go run . nats:listen --service=billing` with the billing credentials and database. With the NATS CLI configured as the warehouse client, run `nats request billing.7.invoice '{"id":42}'`. The reply is the same JSON as HTTP. On failure, inspect `Nats-Service-Error-Code`. A service name selects a process role. It grants no permissions.

## Move the HTTP lookup to billing

Change the call in the route to `return ShowInvoice(r, account, RequestInvoice)`. The web process now needs permission to request invoices for the accounts it serves. The gateway is responsible for verifying each browser user's membership before selecting a subject. A shared gateway connection identifies the application, not the browser user.

```go
func RequestInvoice(ctx context.Context, account int64, q InvoiceQuery) (Invoice, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	token, err := AccountForCustomer(ctx, account)
	if err != nil {
		return Invoice{}, err
	}
	subject, err := invoiceSubject.Build(InvoiceParams{Account: token})
	if err != nil {
		return Invoice{}, err
	}
	reply, err := laravelnats.Request[Invoice](ctx, subject, q)
	return reply.Value, err
}

func invoiceFailure(err error) *web.Response {
	var service *laravelnats.ServiceError
	switch {
	case errors.Is(err, errInvalid):
		return web.Abort(400)
	case db.IsNotFound(err):
		return web.Abort(404)
	case errors.As(err, &service):
		switch service.Code {
		case "400":
			return web.Abort(400)
		case "not_found":
			return web.Abort(404)
		default:
			return web.Abort(502)
		}
	case errors.Is(err, nats.ErrNoResponders), errors.Is(err, nats.ErrNoServers):
		return web.Abort(503)
	case errors.Is(err, context.DeadlineExceeded):
		return web.Abort(504)
	default:
		return web.Fail(err)
	}
}
```

Pass the incoming context through each call. The one-second budget limits the caller's wait. It does not cancel work already running in billing. Never silently retry a write or fall back to a second implementation after a timeout.

## Roll out one operation at a time

1. Start the listener while HTTP still uses `FindInvoice`. Compare the HTTP and native replies for an allowed invoice, a missing invoice and another account's invoice. Verify that the server denies the warehouse client permission to publish to another account's subject.
2. Switch the route to `RequestInvoice`. Check the response with the listener offline. A wildcard observer can turn a no-responder error into a timeout. Restore the local call if necessary while the web process still has database access.
3. Remove billing database access from the web process once rollback no longer requires it. Keep the billing listeners in the same reply group when [scaling the service](messaging.md#run-services-separately).

[Next: credit an invoice](application-writes.md) · [Back to laravel-nats](../README.md)
