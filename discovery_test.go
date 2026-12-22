package laravelnats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
)

// The statistics count each request once it finishes, with the error that
// its caller got, however the request failed.
func TestDiscoveryCountsFinishedRequestsAndTheirErrors(t *testing.T) {
	s := runServer(t)
	var started atomic.Int64
	release := make(chan struct{})
	quote := func(ctx context.Context, o order) (order, error) {
		if o.N == 0 {
			return o, nil
		}
		started.Add(1)
		<-release
		if o.N%2 == 1 {
			return o, &ReplyError{Code: "pricing_unavailable", Description: "Try again later.", Cause: errors.New("the price database is down")}
		}
		return o, nil
	}
	cleanup := func(ctx context.Context, next func(context.Context) error) error {
		err := next(ctx)
		if m, _ := MessageFrom(ctx); m.Header.Get("X-Late") != "" {
			return errors.New("the audit log is full")
		}
		return err
	}
	listenWith(t, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}), nil, []Service{{
		Name: "pricing", Version: "1.0.0", Middleware: []Middleware{cleanup},
		Subscriptions: []Subscription{Reply("pricing.quote", quote).Concurrency(4)},
	}})
	nc := connect(t, s)

	replies := make([]*nats.Msg, 4)
	var wg sync.WaitGroup
	for i := range replies {
		wg.Go(func() {
			reply, err := nc.Request("pricing.quote", fmt.Appendf(nil, `{"n":%d}`, i+1), 5*time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			replies[i] = reply
		})
	}
	waitFor(t, func() bool { return started.Load() == 4 })
	time.Sleep(100 * time.Millisecond)
	if e := endpointStats(t, nc, "pricing"); e.NumRequests != 0 {
		t.Errorf("STATS counted %d requests while they ran, want 0", e.NumRequests)
	}
	close(release)
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	e := endpointStats(t, nc, "pricing")
	if e.NumRequests != 4 || e.NumErrors != 2 || e.AverageProcessingTime < 100*time.Millisecond || e.LastError != callerError(replies[0]) {
		t.Errorf("STATS gave %d requests, %d errors, an average of %v and the last error %q, want 4, 2, at least 100ms and %q",
			e.NumRequests, e.NumErrors, e.AverageProcessingTime, e.LastError, callerError(replies[0]))
	}

	for _, request := range []*nats.Msg{
		{Subject: "pricing.quote", Data: []byte(`{"n":0}`), Header: nats.Header{"X-Late": {"1"}}},
		{Subject: "pricing.quote", Data: []byte(`{`)},
	} {
		reply, err := nc.RequestMsg(request, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if e := endpointStats(t, nc, "pricing"); e.LastError != callerError(reply) || e.LastError == "" {
			t.Errorf("after %s, STATS gave the last error %q, want the caller's %q", request.Data, e.LastError, callerError(reply))
		}
	}
	if e := endpointStats(t, nc, "pricing"); e.NumRequests != 6 || e.NumErrors != 4 {
		t.Errorf("STATS gave %d requests and %d errors, want 6 and 4", e.NumRequests, e.NumErrors)
	}

	send(t, s, "pricing.quote", `{`)
	waitFor(t, func() bool { return endpointStats(t, nc, "pricing").NumRequests == 7 })
	if e := endpointStats(t, nc, "pricing"); e.NumErrors != 4 || e.LastError != "400:invalid request" {
		t.Errorf("a bad message without a caller gave %d errors and the last error %q, want 4 and 400:invalid request", e.NumErrors, e.LastError)
	}
}

func TestDiscoverySharesTheResponseAllowanceAcrossServices(t *testing.T) {
	s := runServer(t, func(o *server.Options) {
		o.Users = []*server.User{
			{Username: "listener", Password: "secret", Permissions: &server.Permissions{
				Publish:  &server.SubjectPermission{Allow: []string{}},
				Response: &server.ResponsePermission{MaxMsgs: 2, Expires: 2 * time.Second},
			}},
			{Username: "operator", Password: "secret"},
		}
	})
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_USER": "listener", "NATS_PASSWORD": "secret"})
	echo := func(_ context.Context, n int) (int, error) { return n, nil }
	listenWith(t, client, nil, []Service{
		{Name: "billing", Version: "1.0.0", Subscriptions: []Subscription{Reply("billing.quote", echo)}},
		{Name: "pricing", Version: "1.0.0", Subscriptions: []Subscription{Reply("pricing.quote", echo)}},
	})
	nc, err := nats.Connect(s.ClientURL(), nats.UserInfo("operator", "secret"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	for _, verb := range []string{"PING", "INFO", "STATS"} {
		answers := discover[micro.ServiceIdentity](t, nc, "$SRV."+verb)
		if len(answers) != 2 || answers[0].Name == answers[1].Name {
			t.Errorf("%s returned %v, want both services", verb, answers)
		}
	}
}

// Each process is one instance of each service it runs that has a
// version, and only the replies of those services are endpoints.
func TestDiscoveryAdvertisesEachProcessThatRunsAService(t *testing.T) {
	s := runServer(t)
	echo := func(_ context.Context, o order) (order, error) { return o, nil }
	history := func(context.Context, order) iter.Seq2[order, error] { return func(func(order, error) bool) {} }
	services := []Service{
		{Name: "billing", Version: "1.0.0", Description: "Invoices", Metadata: map[string]string{"team": "finance"}, Subscriptions: []Subscription{
			Reply("billing.quote", echo).Queue("east"),
			Reply("billing.tax", echo).Queue("another-app"),
			Reply("billing.{account}.invoice", echo),
			ReplyMany("billing.history", history),
			Reply("billing_quote", echo),
			Reply("billing.quote", echo).Fanout(),
			Reply("billing.*.refund", echo),
			Reply("billing.quote", echo),
			Subscribe("billing.paid", func(context.Context, order) error { return nil }),
		}},
		{Name: "pricing", Version: "2.1.0", Subscriptions: []Subscription{Reply("pricing.quote", echo)}},
		{Name: "shipping", Subscriptions: []Subscription{Reply("shipping.quote", echo)}},
	}
	standalone := []Subscription{Reply("misc.echo", echo)}
	env := map[string]string{"NATS_URL": s.ClientURL(), "APP_NAME": "pizza"}
	listenWith(t, newApp(t, env), standalone, services)
	listenWith(t, newApp(t, env), standalone, services, "--service=billing")
	nc := connect(t, s)

	instances := map[string]int{}
	for _, ping := range discover[micro.Ping](t, nc, "$SRV.PING") {
		instances[ping.Name+" "+ping.Version]++
	}
	if fmt.Sprint(instances) != "map[billing 1.0.0:2 pricing 2.1.0:1]" {
		t.Errorf("PING found the instances %v, want 2 of billing 1.0.0 and 1 of pricing 2.1.0", instances)
	}
	infos := discover[micro.Info](t, nc, "$SRV.INFO.billing")
	if len(infos) != 2 {
		t.Fatalf("INFO found %d instances of billing, want 2", len(infos))
	}
	var endpoints []string
	for _, e := range infos[0].Endpoints {
		endpoints = append(endpoints, fmt.Sprintf("%s %s queue=%s %s", e.Name, e.Subject, e.QueueGroup, e.Metadata["kind"]))
	}
	slices.Sort(endpoints)
	want := []string{
		"billing_account_invoice billing.*.invoice queue=pizza reply",
		"billing_any_refund billing.*.refund queue=pizza reply",
		"billing_history billing.history queue=pizza stream",
		"billing_quote billing.quote queue=pizza reply",
		"billing_quote_2 billing_quote queue=pizza reply",
		"billing_quote_east billing.quote queue=east reply",
		"billing_quote_fanout billing.quote queue= reply",
		"billing_tax_another-app billing.tax queue=another-app reply",
	}
	if !slices.Equal(endpoints, want) || infos[0].Description != "Invoices" || infos[0].Metadata["team"] != "finance" {
		t.Errorf("INFO gave %+v with the endpoints %q, want the description, the metadata and %q", infos[0], endpoints, want)
	}
	if pricing := discover[map[string]any](t, nc, "$SRV.INFO.pricing"); len(pricing) != 1 || pricing[0]["metadata"] == nil {
		t.Errorf("INFO of pricing gave %v, want metadata {} as micro services send", pricing)
	}

	reordered := slices.Clone(services[0].Subscriptions)
	slices.Reverse(reordered)
	l, err := newListen(nil, "another-app", nil, []Service{{Name: "billing", Version: "1.0.0", Subscriptions: reordered}})
	if err != nil {
		t.Fatal(err)
	}
	var renamed []string
	for _, sub := range l.subscriptions {
		if sub.endpoint != "" {
			renamed = append(renamed, sub.endpoint+" "+sub.subject)
		}
	}
	slices.Sort(renamed)
	var wantNames []string
	for _, w := range want {
		name, rest, _ := strings.Cut(w, " ")
		subject, _, _ := strings.Cut(rest, " ")
		wantNames = append(wantNames, name+" "+subject)
	}
	if !slices.Equal(renamed, wantNames) {
		t.Errorf("another APP_NAME and order named the endpoints %q, want %q", renamed, wantNames)
	}
}

// A stopping process leaves discovery at once, then finishes the running
// and the waiting request.
func TestDiscoveryEndsBeforeTheListenerDrains(t *testing.T) {
	s := runServer(t)
	var started atomic.Int64
	release := make(chan struct{})
	stop := listenWith(t, newApp(t, map[string]string{"NATS_URL": s.ClientURL()}), nil, []Service{{
		Name: "slow", Version: "1.0.0",
		Subscriptions: []Subscription{Reply("slow.work", func(_ context.Context, o order) (order, error) {
			started.Add(1)
			<-release
			return o, nil
		})},
	}})
	nc := connect(t, s)
	if _, err := nc.Request("$SRV.PING.slow", nil, time.Second); err != nil {
		t.Fatal(err)
	}

	replies := make(chan error, 2)
	for i := range 2 {
		go func() {
			_, err := nc.Request("slow.work", fmt.Appendf(nil, `{"n":%d}`, i), 5*time.Second)
			replies <- err
		}()
	}
	waitFor(t, func() bool { return started.Load() == 1 })
	time.Sleep(50 * time.Millisecond)
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	waitFor(t, func() bool {
		_, err := nc.Request("$SRV.PING.slow", nil, time.Second)
		return errors.Is(err, nats.ErrNoResponders)
	})
	close(release)
	for range 2 {
		if err := <-replies; err != nil {
			t.Errorf("a request got %v, want its reply", err)
		}
	}
	if err := <-stopped; err != nil {
		t.Error(err)
	}
}

func connect(t *testing.T, s interface{ ClientURL() string }) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	return nc
}

// discover sends a discovery request and decodes every answer that
// arrives within 200ms.
func discover[T any](t *testing.T, nc *nats.Conn, subject string) []T {
	t.Helper()
	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := nc.PublishRequest(subject, inbox, nil); err != nil {
		t.Fatal(err)
	}
	var answers []T
	for {
		msg, err := sub.NextMsg(200 * time.Millisecond)
		if err != nil {
			return answers
		}
		var answer T
		if err := json.Unmarshal(msg.Data, &answer); err != nil {
			t.Fatal(err)
		}
		answers = append(answers, answer)
	}
}

// endpointStats returns the statistics of the only endpoint of the only
// instance of service.
func endpointStats(t *testing.T, nc *nats.Conn, service string) *micro.EndpointStats {
	t.Helper()
	stats := discover[micro.Stats](t, nc, "$SRV.STATS."+service)
	if len(stats) != 1 || len(stats[0].Endpoints) != 1 {
		t.Fatalf("STATS gave %+v, want one instance with one endpoint", stats)
	}

	return stats[0].Endpoints[0]
}

// callerError is the service error of reply as micro services report it.
func callerError(reply *nats.Msg) string {
	return reply.Header.Get(micro.ErrorCodeHeader) + ":" + reply.Header.Get(micro.ErrorHeader)
}
