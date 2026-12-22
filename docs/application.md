# Call the same operation from HTTP and NATS

Keep an operation local until another process needs it or you want to scale it separately. You can use the NATS drivers without any application subjects or listeners. This guide needs laravel-nats v0.8.0 or later.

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
const invoiceSubject = "billing.{account}.invoice"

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
		laravelnats.Reply(invoiceSubject, ReplyInvoice).Strict(),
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
	subject, err := laravelnats.Subject(invoiceSubject, "account", token)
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
3. Remove billing database access from the web process once rollback no longer requires it. Keep the billing listeners' `APP_NAME` and queue group stable when [scaling the service](messaging.md#run-services-separately).

## Protect a write

A write needs more than a lookup. Billing must know who asks, survive a repeated request and tell other services after it commits. In this example, a finance user credits part of invoice 42. A credit lowers the balance that the customer owes. No money moves.

The example uses `tax.quote` to show how one service calls another before committing a write. Laravel NATS does not require a tax service. If billing owns the calculation, call a local Go function instead. Either way, billing writes the credit and an `InvoiceCredited` event in one transaction.

The same operation runs in three layouts. Each section below stands alone:

1. A local Laravel route calls the operation in the web process.
2. A native NATS client, such as a finance desk tool, sends the request to billing.
3. A thin HTTP ingress authenticates the user and sends the request to billing.

### Keep broker permissions and user identity apart

This example trusts the web process to identify the user. NATS checks which subjects a connection can publish to. Laravel authenticates the user, and billing checks the actor's role. The subject carries the account and the actor: `billing.<account>.credit.user.<id>` or `billing.<account>.credit.service.<name>`. Billing cannot independently verify the browser user's identity.

| Question | Who answers | How |
| --- | --- | --- |
| May this connection send a credit request for account 7? | The NATS server | Publish permissions on the subject. A denied publish never reaches billing. |
| Which person asks? | The web app | Laravel authentication, such as a session or an API token. |
| May this connection speak for a user? | The NATS server | Only the web connection may publish `billing.*.credit.user.*`. |
| May this user or service credit invoices in account 7? | Billing | A `finance` role in billing's own data. |

These permissions illustrate the test setup for trusted internal clients. Narrow the remaining wildcards to the [operations the process needs](production.md#protect-request-and-reply-subjects) before deployment:

| Connection | Publish | Subscribe |
| --- | --- | --- |
| Web with the local route | `tax.quote`, `billing.events.>` | `_INBOX.web.>` |
| Web ingress | `billing.*.invoice`, `billing.*.credit.user.*` | `_INBOX.web.>` |
| Finance desk for account 7 | `billing.7.credit.service.finance` | `_INBOX.finance.>` |
| Billing | `tax.quote`, `billing.events.>`, `$JS.API.STREAM.INFO.LARAVEL_EVENTS`, `$JS.API.STREAM.CREATE.LARAVEL_EVENTS`, `$JS.API.STREAM.UPDATE.LARAVEL_EVENTS`, responses | `billing.>`, `_INBOX.billing.>` |
| Tax | responses | `tax.quote` |
| Ledger | `$JS.API.STREAM.NAMES`, `$JS.API.CONSUMER.INFO.LARAVEL_EVENTS.ledger_credits`, `$JS.API.CONSUMER.CREATE.LARAVEL_EVENTS.ledger_credits.billing.events.credited`, `$JS.API.CONSUMER.MSG.NEXT.LARAVEL_EVENTS.ledger_credits`, `$JS.ACK.LARAVEL_EVENTS.ledger_credits.>` | `_INBOX.ledger.>` |

The web process needs both web rows while it moves from the local route to the ingress. Any other consumer, such as receipts, needs the ledger's permissions with its own consumer name.

Billing sets up the stream, so leave `ConfigureEvents` out of the web process. If you run only the local route, without a billing listener, set `ConfigureEvents` in the web process and give it billing's three `$JS.API.STREAM` permissions.

Set the matching inbox prefix on each connection, such as `nats.CustomInboxPrefix("_INBOX.web")` in `cfg.NATSOptions`. Without separate prefixes, a connection that can read `_INBOX.>` can read the replies of other connections.

A broker permission is necessary but not sufficient. A connection that may publish `billing.7.credit.service.warehouse` still gets `access_denied` until billing grants `service:warehouse` a role.

**`user.5` is a claim by the publisher.** NATS does not check that user 5 sent the request. Billing can trust the claim only when the web connection authenticates the user and every route to user subjects is limited to trusted gateways. Check publish permissions, imports, exports and subject mappings. An account export with `account_token_position` checks only the account token, not the user token. The web connection may speak for every user, so protect its credentials as you protect the web server. A header such as `Actor: admin` or `User-ID: 5` proves nothing, because any connection that may publish the subject can set it.

### Make the write safe to repeat

A caller that times out cannot tell whether billing committed. It must send the same request again with the same idempotency key. Billing stores the key with the credit. A unique index lets only one request with that key commit, even when two callers send it at the same time:

```go
func createInvoiceCreditsTable(ctx context.Context) error {
	return schema.Create(ctx, "invoice_credits", func(table *schema.Blueprint) {
		table.ID()
		table.BigInteger("account_id")
		table.String("idempotency_key").Length(100)
		table.BigInteger("invoice_id")
		table.BigInteger("cents")
		table.BigInteger("tax_cents")
		table.String("reason")
		table.String("actor")
		table.Unique("account_id", "idempotency_key")
	})
}
```

The key belongs to the account, not to the caller. A browser can time out through the ingress and send the request again through the finance desk. Billing returns the first credit and writes nothing new. The same key with a different invoice, amount or reason gets `idempotency_conflict`. Billing stores no failed request, so a caller can use the key again after a denial or a rejected amount.

```go
type CreditCommand struct {
	InvoiceID      int64  `json:"invoice_id"`
	Cents          int64  `json:"cents"`
	Reason         string `json:"reason"`
	IdempotencyKey string `json:"idempotency_key"`
}

type Credit struct {
	ID        int64  `json:"id"`
	InvoiceID int64  `json:"invoice_id"`
	Cents     int64  `json:"cents"`
	TaxCents  int64  `json:"tax_cents"`
	Reason    string `json:"reason"`
}

type Actor struct{ Kind, ID string }

func (a Actor) String() string { return a.Kind + ":" + a.ID }

type CreditError string

func (e CreditError) Error() string { return string(e) }

const (
	ErrInvalidCredit   CreditError = "invalid_credit"
	ErrAccessDenied    CreditError = "access_denied"
	ErrInvoiceNotFound CreditError = "not_found"
	ErrKeyReused       CreditError = "idempotency_conflict"
	ErrExceedsBalance  CreditError = "exceeds_balance"
	ErrTaxUnavailable  CreditError = "tax_unavailable"
)

type InvoiceCredited struct {
	CreditID  int64 `json:"credit_id"`
	AccountID int64 `json:"account_id"`
	InvoiceID int64 `json:"invoice_id"`
	Cents     int64 `json:"cents"`
	TaxCents  int64 `json:"tax_cents"`
}

func (InvoiceCredited) PublishDurableOn() string { return "billing.events.credited" }

func (e InvoiceCredited) MessageID() string {
	return "invoice-credit-" + strconv.FormatInt(e.CreditID, 10)
}
```

`CreditInvoice` checks the actor's role before it reads anything else. So a denied caller learns nothing about invoices or keys. It asks for tax only for a new credit. If the balance looks too low, it looks up the key again, because the same request may have just committed and lowered the balance. It does the same when the tax request fails. It writes the credit and the event first, then lowers the balance only if the balance still covers the credit and its tax. When the balance is too low, the transaction rolls back the credit and the event too.

```go
type openInvoice struct {
	Country      string
	BalanceCents int64
}

func CreditInvoice(ctx context.Context, actor Actor, account int64, cmd CreditCommand) (Credit, error) {
	if account <= 0 || cmd.InvoiceID <= 0 || cmd.Cents <= 0 ||
		cmd.Reason == "" || len(cmd.Reason) > 255 ||
		cmd.IdempotencyKey == "" || len(cmd.IdempotencyKey) > 100 {
		return Credit{}, ErrInvalidCredit
	}
	allowed, err := db.Table("billing_roles").WhereEq("account_id", account).
		WhereEq("actor", actor.String()).WhereEq("role", "finance").Exists(ctx)
	if err != nil {
		return Credit{}, err
	}
	if !allowed {
		return Credit{}, ErrAccessDenied
	}
	if credit, err := previousCredit(ctx, account, cmd); !db.IsNotFound(err) {
		return credit, err
	}
	invoice, err := db.Table("invoices").Select("country", "balance_cents").
		WhereEq("account_id", account).WhereEq("id", cmd.InvoiceID).First[openInvoice](ctx)
	if db.IsNotFound(err) {
		return Credit{}, ErrInvoiceNotFound
	}
	if err != nil {
		return Credit{}, err
	}
	if cmd.Cents > invoice.BalanceCents {
		if credit, err := previousCredit(ctx, account, cmd); !db.IsNotFound(err) {
			return credit, err
		}
		return Credit{}, ErrExceedsBalance
	}
	tax, err := quoteTax(ctx, invoice.Country, cmd.Cents)
	if err != nil {
		laravel.Report(ctx, err)
		if credit, err := previousCredit(ctx, account, cmd); !db.IsNotFound(err) {
			return credit, err
		}
		return Credit{}, ErrTaxUnavailable
	}
	credit, err := db.TransactionValue(ctx, func(ctx context.Context) (Credit, error) {
		id, err := db.Table("invoice_credits").InsertGetID(ctx, db.Values{
			"account_id": account, "idempotency_key": cmd.IdempotencyKey,
			"invoice_id": cmd.InvoiceID, "cents": cmd.Cents, "tax_cents": tax,
			"reason": cmd.Reason, "actor": actor.String(),
		})
		if err != nil {
			return Credit{}, err
		}
		err = event.Dispatch(ctx, InvoiceCredited{id, account, cmd.InvoiceID, cmd.Cents, tax})
		if err != nil {
			return Credit{}, err
		}
		lowered, err := db.Table("invoices").WhereEq("account_id", account).
			WhereEq("id", cmd.InvoiceID).Where("balance_cents", ">=", cmd.Cents+tax).
			Decrement(ctx, "balance_cents", cmd.Cents+tax)
		if err == nil && lowered == 0 {
			err = ErrExceedsBalance
		}
		return Credit{id, cmd.InvoiceID, cmd.Cents, tax, cmd.Reason}, err
	})
	if db.IsUniqueViolation(err) {
		return previousCredit(ctx, account, cmd)
	}
	return credit, err
}

func previousCredit(ctx context.Context, account int64, cmd CreditCommand) (Credit, error) {
	credit, err := db.Table("invoice_credits").Select("id", "invoice_id", "cents", "tax_cents", "reason").
		WhereEq("account_id", account).WhereEq("idempotency_key", cmd.IdempotencyKey).First[Credit](ctx)
	if err == nil && (credit.InvoiceID != cmd.InvoiceID || credit.Cents != cmd.Cents || credit.Reason != cmd.Reason) {
		return Credit{}, ErrKeyReused
	}
	return credit, err
}
```

### Ask the tax service with a shorter budget

Billing gives `tax.quote` one second of the gateway's two-second budget. That second includes time waiting for a free handler. By default, each listener handles one request at a time per subscription. If independent quotes can run in parallel, set `Concurrency` on the tax subscription to match the capacity of the tax service.

An explicit `{"tax_cents":0}` is a valid quote. A missing or null amount is not. Decode into a pointer so billing can tell the difference before it writes anything:

```go
type TaxQuote struct {
	TaxCents *int64 `json:"tax_cents"`
}

func quoteTax(ctx context.Context, country string, cents int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	reply, err := laravelnats.Request[TaxQuote](ctx, "tax.quote", map[string]any{"country": country, "cents": cents})
	if err != nil {
		return 0, err
	}
	if reply.Value.TaxCents == nil {
		return 0, errors.New("tax.quote returned no tax amount")
	}
	tax := *reply.Value.TaxCents
	if tax < 0 || tax > math.MaxInt64-cents {
		return 0, fmt.Errorf("tax.quote answered %d cents", tax)
	}
	return tax, nil
}
```

`CreditInvoice` reports the tax failure. It returns `tax_unavailable` unless the same request has already committed. It does not forward the tax service's code or description to its own callers. The tax service sees the account's country and an amount, never the user or the reason.

### Layout 1: call the operation from a local route

The web process has billing's database. Put the route behind your authentication middleware, such as `auth.Via` with an API token guard. Pass `CreditInvoice`: `route.Middleware(auth.Via(apitokens.User)).Post("/accounts/{account}/invoices/{invoice}/credits", func(r *web.Request) *web.Response { return CreateCredit(r, CreditInvoice) })`.

```go
type Crediter func(context.Context, Actor, int64, CreditCommand) (Credit, error)

type CreditBody struct {
	Cents  int64  `json:"cents"`
	Reason string `json:"reason"`
}

func CreateCredit(r *web.Request, credit Crediter) *web.Response {
	account, accountErr := r.PathInt("account")
	invoice, invoiceErr := r.PathInt("invoice")
	body, bodyErr := r.JSON[CreditBody]()
	if accountErr != nil || invoiceErr != nil || bodyErr != nil {
		return web.Abort(400)
	}
	actor := Actor{"user", strconv.FormatInt(r.User[User]().ID, 10)}
	result, err := credit(r, actor, account, CreditCommand{
		InvoiceID: invoice, Cents: body.Cents, Reason: body.Reason,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		return creditFailure(err)
	}
	return web.JSON(result)
}

var creditStatus = map[string]int{
	"400": 400, "invalid_credit": 422, "access_denied": 403, "not_found": 404,
	"idempotency_conflict": 409, "exceeds_balance": 422, "tax_unavailable": 503,
}

func creditFailure(err error) *web.Response {
	var local CreditError
	var remote *laravelnats.ServiceError
	code := ""
	switch {
	case errors.As(err, &local):
		code = string(local)
	case errors.As(err, &remote):
		code = remote.Code
	case errors.Is(err, nats.ErrNoResponders), errors.Is(err, nats.ErrNoServers):
		return web.Abort(503)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return web.Abort(504)
	default:
		return web.Fail(err)
	}
	if status, ok := creditStatus[code]; ok {
		return web.Abort(status)
	}
	return web.Abort(502)
}
```

The route takes the account from the path. That is safe here because `CreditInvoice` checks the user's role in that account. The local route needs NATS only for the tax request and to publish events. Enable the [outbox](outbox.md) in the web process too, so a credit that commits while NATS is down still publishes later.

### Layout 2: let a native client call billing

Register the credit handler next to the lookup. The lookup uses [named parameters](messaging.md#name-subject-tokens). For the credit, share a typed pattern between the gateway and billing. Keep the account token as a string until `CustomerForAccount` resolves it. The broker permissions above decide which connection can publish which actor:

```go
type CreditParams struct {
	Account string `nats:"account"`
	Kind    string `nats:"kind"`
	Actor   string `nats:"actor"`
}

var creditSubject = laravelnats.MustPattern[CreditParams]("billing.{account}.credit.{kind}.{actor}")

func ReplyCredit(ctx context.Context, cmd CreditCommand) (Credit, error) {
	params, err := creditSubject.Params(ctx)
	if err != nil {
		return Credit{}, err
	}
	if params.Kind != "user" && params.Kind != "service" {
		return Credit{}, laravelnats.Reject(ErrInvalidCredit)
	}
	account, err := CustomerForAccount(ctx, params.Account)
	if err != nil {
		return Credit{}, laravelnats.Reject(err)
	}
	credit, err := CreditInvoice(ctx, Actor{params.Kind, params.Actor}, account, cmd)
	var public CreditError
	if errors.As(err, &public) {
		return Credit{}, &laravelnats.ReplyError{Code: string(public), Description: http.StatusText(creditStatus[string(public)])}
	}
	return credit, err
}
```

```go
cfg.Outbox = true
cfg.NATSOptions = append(cfg.NATSOptions, nats.CustomInboxPrefix("_INBOX.billing"))
cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
	s.Subjects = []string{"billing.events.>"}
}
cfg.Services = []laravelnats.Service{{
	Name: "billing",
	Subscriptions: []laravelnats.Subscription{
		laravelnats.Reply(invoiceSubject, ReplyInvoice).Strict(),
		laravelnats.Reply(creditSubject.String(), ReplyCredit).Strict().Concurrency(4),
	},
}}
```

With the NATS CLI configured as the finance desk, run:

```sh
nats request billing.7.credit.service.finance '{"invoice_id":42,"cents":100,"reason":"damaged","idempotency_key":"desk-2026-0042"}'
```

The reply is the same JSON as the HTTP route. On failure, read `Nats-Service-Error-Code`. Codes such as `access_denied` and `exceeds_balance` tell the caller what to do. A `500` tells it nothing, so check billing's reports. When the broker denies the publish, billing never sees the request and the client gets a permissions error from its own connection.

### Layout 3: send the route to billing through a thin ingress

The web process keeps its users and authentication, but not billing's database. Change the route to `CreateCredit(r, RequestCredit)`. The ingress names the authenticated user in the subject and maps billing's codes with the same `creditFailure`:

```go
func RequestCredit(ctx context.Context, actor Actor, account int64, cmd CreditCommand) (Credit, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	token, err := AccountForCustomer(ctx, account)
	if err != nil {
		return Credit{}, err
	}
	subject, err := creditSubject.Build(CreditParams{Account: token, Kind: actor.Kind, Actor: actor.ID})
	if err != nil {
		return Credit{}, err
	}
	reply, err := laravelnats.Request[Credit](ctx, subject, cmd)
	return reply.Value, err
}
```

`creditFailure` answers `504` when the ingress's budget ends or the HTTP request's own context ends first. Laravel can end a request context with `context.Canceled` even when a deadline caused it.

**A `504` means the outcome is unknown.** Billing may still be working. During an outage, the NATS client can buffer the request and deliver it on reconnect, even after the gateway returned `504`. Billing can then commit without any retry. Repeat the same request with the same `Idempotency-Key`. Never switch to a new key or fall back to a local write after a timeout.

### Consume the event in other services

The outbox stores `InvoiceCredited` with the credit. After commit, billing publishes it to `LARAVEL_EVENTS` in the background with the message ID `invoice-credit-<id>`. A successful reply confirms the credit, but the ledger may not have received the event yet. Each service that must see every credit uses its own durable consumer. For example, a ledger application named `ledger` records each credit once:

```go
func RecordCredit(ctx context.Context, e InvoiceCredited) error {
	msg, _ := laravelnats.MessageFrom(ctx)
	if e.CreditID <= 0 || msg.Header.Get(nats.MsgIdHdr) != e.MessageID() {
		return laravelnats.Reject(errors.New("the message is not a credit from billing's outbox"))
	}
	_, err := db.Table("ledger_entries").InsertOrIgnore(ctx, db.Values{
		"credit_id": e.CreditID, "account_id": e.AccountID, "cents": -(e.Cents + e.TaxCents),
	})
	return err
}
```

```go
cfg.Subscriptions = []laravelnats.Subscription{
	laravelnats.Subscribe("billing.events.credited", RecordCredit).Durable("credits").ReplayAll(),
}
```

The consumer is named `ledger_credits`. A receipts application with `APP_NAME=receipts` and the same subscription gets `receipts_credits` and its own copy of every message. One consumer's retries and downtime do not affect the other. JetStream delivers at least once, so a handler can see a credit again after it wrote it, such as when the acknowledgement is lost. Make each write idempotent, as `InsertOrIgnore` on a unique `credit_id` does here. See [Retries](messaging.md#retries) for the retry schedule.

**Reject redirected replies in every consumer.** The requester chooses the reply subject. Billing can publish to `billing.events.>`, so JetStream can store a reply addressed to `billing.events.credited`. The reply has no `Nats-Msg-Id`. Both ledger and receipts must reject messages without a positive credit ID and the matching outbox message ID. This check does not authenticate the publisher. Restrict publication to trusted producers and [isolate external callers](production.md#protect-request-and-reply-subjects).

### What each caller sees

| Case | Local route | Thin ingress | Native client code | Written |
| --- | --- | --- | --- | --- |
| Credit created or repeated with the same key and body | `200` | `200` | none | Once |
| No credentials | `401` | `401` | Broker denies the publish | No |
| No `finance` role in the account | `403` | `403` | `access_denied` | No |
| Another account's subject or a user subject from a service | Not possible | Not possible | Broker denies the publish | No |
| Invalid amount, reason or key | `422` | `422` | `invalid_credit` | No |
| Unknown field in the request | Ignored | Ignored | `400` | No |
| Invoice of another account or missing | `404` | `404` | `not_found` | No |
| Same key with a different body | `409` | `409` | `idempotency_conflict` | No |
| Credit and tax exceed the balance | `422` | `422` | `exceeds_balance` | No, rolled back |
| Tax service fails, returns an invalid quote or times out | `503` | `503` | `tax_unavailable` | Not by this request. An earlier one with the same key may still commit. |
| Billing offline | Not applicable | `503` | No responders | No |
| Cannot connect to NATS on the first request | `503` if tax needs NATS | `503` | No servers | No |
| Caller stops waiting | Not applicable | `504` | Timeout | Maybe. Retry with the same key. |

## Roll out a write

1. Deploy the migration and the roles before any caller can reach the new code. Grant `finance` only to the users and services that need it.
2. Start billing first. Ledger and receipts need the `LARAVEL_EVENTS` stream that billing creates. With [`ReplayAll`](messaging.md#replay), each new consumer reads credits the stream still retains, including those published before its first start. An existing consumer resumes from its saved position.
3. Open the route with `CreditInvoice`. Test each row of the table above with a native client, including a publish that the broker must deny.
4. Switch the route to `RequestCredit`. Send the same key through the local route, the ingress and the native client, and check that billing returns one credit.
5. After rollback no longer needs it, turn off the outbox in the web process, then remove its billing database access and the permissions of the local route. With the outbox on, the web process keeps trying to read `nats_outbox` and reports an error each time. Keep at least one billing process that runs `serve`, `queue:work` or `nats:listen` with the outbox enabled. It publishes the committed events that missed the first publish, including those from the web process.
