package laravelnats

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/console"
	"go.laravel.com/feature"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

// TestEachWayToAuthenticateRunsAJob starts a server that requires one way to
// authenticate, then checks that the package's settings for it get a job
// through a worker, and that the server rejects an app without them.
func TestEachWayToAuthenticateRunsAJob(t *testing.T) {
	dir := t.TempDir()
	tls := makeCerts(t, dir)

	nkey, _ := nkeys.CreateUser()
	nkeyPub, _ := nkey.PublicKey()
	nkeySeed, _ := nkey.Seed()
	nkeyFile := write(t, dir, "user.nk", nkeySeed)

	operator := newOperator(t)
	userJWT, userSeed := operator.user(t)
	creds, err := jwt.FormatUserConfig(userJWT, userSeed)
	if err != nil {
		t.Fatal(err)
	}
	credsFile := write(t, dir, "user.creds", creds)

	tlsServer := func(handshakeFirst bool) func(o *server.Options) {
		return func(o *server.Options) {
			cfg, err := server.GenTLSConfig(&server.TLSConfigOpts{
				CertFile: tls.serverCert, KeyFile: tls.serverKey, CaFile: tls.ca,
				Verify: true, Map: true, HandshakeFirst: handshakeFirst,
			})
			if err != nil {
				t.Fatal(err)
			}
			o.TLSConfig, o.TLSVerify, o.TLSMap, o.TLSHandshakeFirst = cfg, true, true, handshakeFirst
			o.Users = []*server.User{{Username: "CN=laravel"}}
		}
	}

	for _, c := range []struct {
		name     string
		server   func(o *server.Options)
		tls      bool
		env      map[string]string
		rejected map[string]string
	}{{
		name:     "token",
		server:   func(o *server.Options) { o.Authorization = "s3cret" },
		env:      map[string]string{"NATS_TOKEN": "s3cret"},
		rejected: map[string]string{"NATS_TOKEN": "wrong"},
	}, {
		name:     "user and password",
		server:   func(o *server.Options) { o.Users = []*server.User{{Username: "laravel", Password: "s3cret"}} },
		env:      map[string]string{"NATS_USER": "laravel", "NATS_PASSWORD": "s3cret"},
		rejected: map[string]string{"NATS_USER": "laravel", "NATS_PASSWORD": "wrong"},
	}, {
		name: "user and password with only the documented permissions",
		server: func(o *server.Options) {
			o.Users = []*server.User{{Username: "laravel", Password: "s3cret", Permissions: &server.Permissions{
				Publish: &server.SubjectPermission{Allow: []string{
					"laravel.queues.>", "$KV.LARAVEL_LEASES.>", "$JS.ACK.LARAVEL_QUEUES.>",
					"$JS.API.INFO", "$JS.API.STREAM.*.LARAVEL_QUEUES", "$JS.API.STREAM.*.KV_LARAVEL_LEASES",
					"$JS.API.STREAM.MSG.GET.LARAVEL_QUEUES", "$JS.API.CONSUMER.*.LARAVEL_QUEUES.>",
					"$JS.API.CONSUMER.MSG.NEXT.LARAVEL_QUEUES.*",
					"$JS.API.DIRECT.GET.KV_LARAVEL_LEASES.>",
				}},
				Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>", "laravel.queues.jobs.>"}},
			}}}
		},
		env:      map[string]string{"NATS_USER": "laravel", "NATS_PASSWORD": "s3cret", "NATS_QUEUE_BLOCK_FOR": "1"},
		rejected: map[string]string{},
	}, {
		name:     "NKey",
		server:   func(o *server.Options) { o.Nkeys = []*server.NkeyUser{{Nkey: nkeyPub}} },
		env:      map[string]string{"NATS_NKEY_SEED": nkeyFile},
		rejected: map[string]string{},
	}, {
		name:     "decentralized JWT with a credentials file",
		server:   operator.configure,
		env:      map[string]string{"NATS_CREDS": credsFile},
		rejected: map[string]string{},
	}, {
		name:     "decentralized JWT given directly",
		server:   operator.configure,
		env:      map[string]string{"NATS_USER_JWT": userJWT, "NATS_USER_SEED": string(userSeed)},
		rejected: map[string]string{},
	}, {
		name:     "TLS client certificate mapped to a user",
		server:   tlsServer(false),
		tls:      true,
		env:      map[string]string{"NATS_TLS_CA": tls.ca, "NATS_TLS_CERT": tls.clientCert, "NATS_TLS_KEY": tls.clientKey},
		rejected: map[string]string{"NATS_TLS_CA": tls.ca},
	}, {
		name:   "TLS handshake first",
		server: tlsServer(true),
		tls:    true,
		env: map[string]string{
			"NATS_TLS_CA": tls.ca, "NATS_TLS_CERT": tls.clientCert, "NATS_TLS_KEY": tls.clientKey,
			"NATS_TLS_HANDSHAKE_FIRST": "true",
		},
		rejected: map[string]string{"NATS_TLS_CA": tls.ca, "NATS_TLS_CERT": tls.clientCert, "NATS_TLS_KEY": tls.clientKey},
	}} {
		t.Run(c.name, func(t *testing.T) {
			s := runServer(t, c.server)
			url := s.ClientURL()
			if c.tls {
				url = fmt.Sprintf("tls://127.0.0.1:%d", s.Addr().(*net.TCPAddr).Port)
			}
			with := func(env map[string]string) map[string]string {
				all := map[string]string{"NATS_URL": url}
				for k, v := range env {
					all[k] = v
				}
				return all
			}

			client := newApp(t, with(c.env))
			assertWorkerRuns(t, client)
			if _, _, err := queue.From(client.Context()).Sizes(client.Context(), "nats", ""); err != nil {
				t.Errorf("Sizes returned %v", err)
			}
			if _, err := queue.From(client.Context()).Clear(client.Context(), "nats", ""); err != nil {
				t.Errorf("Clear returned %v", err)
			}

			rejected := newApp(t, with(c.rejected))
			if _, err := queue.Dispatch(rejected.Context(), recordJob{Key: t.Name() + ":rejected"}); err == nil {
				t.Error("the server took a job without the credentials, want it to refuse the connection")
			}
		})
	}
}

// An account that requires max bytes, as some hosted accounts do, refuses
// a resource without a limit, and takes each limit the callbacks set.
func TestAnAccountThatRequiresMaxBytesTakesTheConfiguredLimits(t *testing.T) {
	operator := newOperator(t, func(a *jwt.AccountClaims) { a.Limits.MaxBytesRequired = true })
	userJWT, userSeed := operator.user(t)
	s := runServer(t, operator.configure)
	env := map[string]string{
		"NATS_URL": s.ClientURL(), "NATS_USER_JWT": userJWT, "NATS_USER_SEED": string(userSeed),
		"CACHE_STORE": "nats", "SESSION_DRIVER": "nats", "FEATURE_STORE": "nats",
	}
	limits := map[string]int64{
		"LARAVEL_QUEUES": 1 << 20, "KV_LARAVEL_LEASES": 2 << 20, "LARAVEL_EVENTS": 3 << 20,
		"KV_LARAVEL_CACHE": 4 << 20, "KV_LARAVEL_SESSIONS": 5 << 20, "KV_LARAVEL_FEATURES": 6 << 20,
		"KV_LARAVEL_LOCKS": 7 << 20,
	}
	limit := func(name string) func(*jetstream.StreamConfig) {
		return func(cfg *jetstream.StreamConfig) { cfg.MaxBytes = limits[name] }
	}
	limited := func(cfg *Config) {
		cfg.PublishInTests = true
		cfg.Queues.ConfigureStream = limit("LARAVEL_QUEUES")
		cfg.Queues.ConfigureLeases = func(kv *jetstream.KeyValueConfig) { kv.MaxBytes = limits["KV_LARAVEL_LEASES"] }
		cfg.ConfigureEvents = func(s *jetstream.StreamConfig) {
			s.Subjects = []string{"payments.>"}
			s.MaxBytes = limits[s.Name]
			s.NoAck, s.Sealed = true, true
		}
		cfg.ConfigureCache = limit("KV_LARAVEL_CACHE")
		cfg.ConfigureLocks = limit("KV_LARAVEL_LOCKS")
		cfg.ConfigureSessions = limit("KV_LARAVEL_SESSIONS")
		cfg.ConfigureFeatures = limit("KV_LARAVEL_FEATURES")
	}

	for name, unlimited := range map[string]func(*Config){
		"the stream": func(cfg *Config) { cfg.Queues.ConfigureStream = nil },
		"the leases": func(cfg *Config) { cfg.Queues.ConfigureLeases = nil },
	} {
		client := newApp(t, env, limited, unlimited)
		_, err := queue.Dispatch(client.Context(), recordJob{Key: t.Name() + ":" + name})
		if apiErr, ok := errors.AsType[*jetstream.APIError](err); !ok || apiErr.ErrorCode != jetstream.ErrorCode(server.JSStreamMaxBytesRequired) {
			t.Errorf("a dispatch without a limit on %s returned %v, want the max bytes required error", name, err)
		}
	}

	client := laraveltest.New(t, laravel.Options{
		Packages: []laravel.Package{Install(limited)},
		Jobs:     []any{recordJob{}},
		Features: []feature.Definition{newCheckout},
		Routes: laravel.Routes{Web: func(route *routing.Router, _ *config.Config) {
			route.Get("/visit", func(r *web.Request) *web.Response {
				r.Session().Put("visited", true)
				return web.Text("ok")
			})
		}},
	}, laraveltest.Env(env), laraveltest.Queue("nats"))
	assertWorkerRuns(t, client)
	ctx := client.Context()
	if err := PublishDurable(ctx, "payments.received", order{N: 1}); err != nil {
		t.Errorf("PublishDurable returned %v", err)
	}
	if err := cache.Put(ctx, "k", 1, time.Minute); err != nil {
		t.Errorf("cache.Put returned %v", err)
	}
	if ok, err := cache.Lock("k", time.Minute).Acquire(ctx); !ok || err != nil {
		t.Errorf("acquiring the lock returned %v, %v", ok, err)
	}
	if res := client.Get("/visit"); res.Status != 200 {
		t.Errorf("a visit that writes the session returned %d: %v", res.Status, res.Cause)
	}
	if active, err := feature.Active(ctx, newCheckout); !active || err != nil {
		t.Errorf("the feature is active %v: %v", active, err)
	}
	nc, err := Connection(ctx)
	if err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range limits {
		stream, err := js.Stream(t.Context(), name)
		if err != nil {
			t.Errorf("look up %s: %v", name, err)
			continue
		}
		if got := stream.CachedInfo().Config.MaxBytes; got != want {
			t.Errorf("%s has max bytes %d, want %d", name, got, want)
		}
	}
}

// While credentials rotate, a server can reject them more than once.
func TestTheListenerRecoversAfterTheServerRejectsItsCredentials(t *testing.T) {
	port := freePort(t)
	start := func(password string) *server.Server {
		return runServer(t, func(o *server.Options) { o.Port, o.Username, o.Password = port, "app", password })
	}
	s := start("right")
	var rejected atomic.Int64
	client := newApp(t, map[string]string{"NATS_URL": s.Addr().String(), "NATS_USER": "app", "NATS_PASSWORD": "right"}, func(cfg *Config) {
		cfg.NATSOptions = append(cfg.NATSOptions, nats.ReconnectWait(20*time.Millisecond), nats.ReconnectErrHandler(func(_ *nats.Conn, err error) {
			if errors.Is(err, nats.ErrAuthorization) {
				rejected.Add(1)
			}
		}))
	})
	var got atomic.Int64
	listen(t, s, client, Subscribe("prices.changed", func(context.Context, order) error { got.Add(1); return nil }))
	s.Shutdown()
	s.WaitForShutdown()

	s = start("rotated")
	waitFor(t, func() bool { return rejected.Load() >= 3 })
	s.Shutdown()
	s.WaitForShutdown()

	start("right")
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		return nc.Publish("prices.changed", []byte(`{"n":1}`)) == nil && got.Load() > 0
	})
}

func TestTheListenerFailsWhenItsConnectionCloses(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL()}, eventSubjects("prices.>"))
	handle := func(context.Context, order) error { return nil }
	l, err := newListen(laravel.ServicesOf[*conn](client.Context()), []Subscription{
		Subscribe("prices.changed", handle), Subscribe("prices.changed", handle).Durable("prices"),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(client.Context(), 5*time.Second)
	defer cancel()
	ready := &readyWriter{ready: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx, console.New(nil, io.Discard, ready)) }()
	select {
	case <-ready.ready:
	case err := <-done:
		t.Fatalf("nats:listen stopped before it listened: %v", err)
	}
	nc.Close()
	if err := <-done; !errors.Is(err, nats.ErrConnectionClosed) {
		t.Errorf("nats:listen returned %v after its connection closed, want an error", err)
	}
}

func TestAnEmbeddedServerNeedsNoNetwork(t *testing.T) {
	s := runServer(t, func(o *server.Options) { o.DontListen = true })
	assertWorkerRuns(t, newApp(t, nil, func(cfg *Config) { cfg.Embedded = s }))
}

func TestReplyInboxesUseTheProcessPrefix(t *testing.T) {
	s := runServer(t)
	client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_INBOX_PREFIX": "_INBOX.billing"})
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	if inbox := nc.NewInbox(); !strings.HasPrefix(inbox, "_INBOX.billing.") {
		t.Errorf("got %q, want a billing inbox", inbox)
	}
}

func TestIncompleteOrConflictingSettingsStopTheApp(t *testing.T) {
	seed := write(t, t.TempDir(), "user.nk", []byte("seed"))
	for _, c := range []struct {
		cfg  Config
		want string
	}{
		{Config{Token: "t", User: "u", Password: "p"}, "only one way"},
		{Config{User: "u"}, "both NATS_USER and NATS_PASSWORD"},
		{Config{UserJWT: "jwt"}, "both NATS_USER_JWT and NATS_USER_SEED"},
		{Config{TLSCert: seed}, "both NATS_TLS_CERT and NATS_TLS_KEY"},
		{Config{Credentials: "/missing.creds"}, "NATS_CREDS"},
		{Config{InboxPrefix: "_INBOX.>"}, "NATS_INBOX_PREFIX"},
	} {
		if _, err := c.cfg.options(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("options() for %+v returned %v, want an error about %s", c.cfg, err, c.want)
		}
	}
}

type operator struct {
	claims   *jwt.OperatorClaims
	account  nkeys.KeyPair
	pub, jwt string
	// system is the system account, which JetStream needs in operator mode.
	systemPub, systemJWT string
}

// newOperator makes an operator and an account with JetStream for
// decentralized JWT authentication, after configure changes the account.
func newOperator(t *testing.T, configure ...func(*jwt.AccountClaims)) *operator {
	t.Helper()
	okp, _ := nkeys.CreateOperator()
	opub, _ := okp.PublicKey()
	claims := jwt.NewOperatorClaims(opub)
	if _, err := claims.Encode(okp); err != nil {
		t.Fatal(err)
	}
	akp, _ := nkeys.CreateAccount()
	apub, _ := akp.PublicKey()
	account := jwt.NewAccountClaims(apub)
	account.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	for _, change := range configure {
		change(account)
	}
	ajwt, err := account.Encode(okp)
	if err != nil {
		t.Fatal(err)
	}

	skp, _ := nkeys.CreateAccount()
	spub, _ := skp.PublicKey()
	sjwt, err := jwt.NewAccountClaims(spub).Encode(okp)
	if err != nil {
		t.Fatal(err)
	}

	return &operator{claims: claims, account: akp, pub: apub, jwt: ajwt, systemPub: spub, systemJWT: sjwt}
}

func (o *operator) configure(opts *server.Options) {
	resolver := &server.MemAccResolver{}
	_ = resolver.Store(o.pub, o.jwt)
	_ = resolver.Store(o.systemPub, o.systemJWT)
	opts.SystemAccount = o.systemPub
	opts.TrustedOperators = []*jwt.OperatorClaims{o.claims}
	opts.AccountResolver = resolver
}

// user returns a user JWT that the account signed, and the user's seed.
func (o *operator) user(t *testing.T) (string, []byte) {
	t.Helper()
	ukp, _ := nkeys.CreateUser()
	upub, _ := ukp.PublicKey()
	ujwt, err := jwt.NewUserClaims(upub).Encode(o.account)
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := ukp.Seed()

	return ujwt, seed
}

type certs struct{ ca, serverCert, serverKey, clientCert, clientKey string }

// makeCerts writes a CA, a server certificate for 127.0.0.1, and a client
// certificate for CN=laravel to dir.
func makeCerts(t *testing.T, dir string) certs {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	issue := func(name string, serial int64, usage x509.ExtKeyUsage, ips []net.IP) (string, string) {
		key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			ExtKeyUsage: []x509.ExtKeyUsage{usage}, IPAddresses: ips,
		}, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, _ := x509.MarshalECPrivateKey(key)

		return write(t, dir, name+".pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
			write(t, dir, name+"-key.pem", pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	}
	c := certs{ca: write(t, dir, "ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))}
	c.serverCert, c.serverKey = issue("server", 2, x509.ExtKeyUsageServerAuth, []net.IP{net.ParseIP("127.0.0.1")})
	c.clientCert, c.clientKey = issue("laravel", 3, x509.ExtKeyUsageClientAuth, nil)

	return c
}

func write(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

// A caller and a service with only the documented permissions for Request
// and Reply get an answer, whichever way the service may answer.
func TestRequestAndReplyWorkWithOnlyTheDocumentedPermissions(t *testing.T) {
	for name, answer := range map[string]*server.Permissions{
		"publish _INBOX.>": {Publish: &server.SubjectPermission{Allow: []string{"_INBOX.>"}}},
		"allow_responses":  {Response: &server.ResponsePermission{MaxMsgs: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			answer.Subscribe = &server.SubjectPermission{Allow: []string{"pricing.quote"}}
			s := runServer(t, func(o *server.Options) {
				o.Users = []*server.User{
					{Username: "caller", Password: "s3cret", Permissions: &server.Permissions{
						Publish:   &server.SubjectPermission{Allow: []string{"pricing.quote"}},
						Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>"}},
					}},
					{Username: "service", Password: "s3cret", Permissions: answer},
				}
			})
			as := func(user string) *laraveltest.Client {
				return newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_USER": user, "NATS_PASSWORD": "s3cret"}, publishInTests)
			}
			listen(t, s, as("service"), Reply("pricing.quote", func(_ context.Context, req quoteRequest) (quote, error) {
				return quote{Cents: req.Items * 125}, nil
			}))
			caller := as("caller")
			if got, err := Request[quote](caller.Context(), "pricing.quote", quoteRequest{Items: 2}); err != nil || got.Value.Cents != 250 {
				t.Errorf("Request returned %+v, %v, want 250 cents", got, err)
			}
		})
	}
}

// An event that publishes to NATS needs its consumer and stream for each
// message, so a missing permission must stop the listener, not every message.
func TestAnEventWithoutItsPermissionsStopsTheListenerAtStartup(t *testing.T) {
	consumerInfo, streamInfo := "$JS.API.CONSUMER.INFO.REGIONS.>", "$JS.API.STREAM.INFO.REGIONS"
	event := Event[regionMoved]("regions.*.planned").Durable("moves").Stream("REGIONS")
	for name, c := range map[string]struct {
		sub  Subscription
		deny string
		want string
	}{
		"consumer info": {event.Fanout(), consumerInfo, "$JS.API.CONSUMER.INFO.REGIONS.<consumer>"},
		"stream info":   {Event[regionMoved]("regions.*.planned").Durable("moves"), streamInfo, streamInfo},
		"both allowed":  {event.Fanout(), "unused", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := runServer(t, func(o *server.Options) {
				o.Users = []*server.User{{Username: "admin", Password: "p"}, {Username: "laravel", Password: "p", Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{Deny: []string{c.deny}},
				}}}
			})
			nc, err := nats.Connect(s.ClientURL(), nats.UserInfo("admin", "p"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nc.Close)
			js, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "REGIONS", Subjects: []string{"regions.*.planned"}})
			if err != nil {
				t.Fatal(err)
			}
			client := newApp(t, map[string]string{"NATS_URL": s.ClientURL(), "NATS_USER": "laravel", "NATS_PASSWORD": "p"})
			if c.want == "" {
				listenWith(t, client, []Subscription{c.sub}, nil)
				return
			}
			l, err := newListen(laravel.ServicesOf[*conn](client.Context()), []Subscription{c.sub}, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(client.Context(), 3*time.Second)
			defer cancel()
			if err := l.Run(ctx, console.New(nil, io.Discard, io.Discard)); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("the listener returned %v, want an error that names %s", err, c.want)
			}
			info, err := stream.Info(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if info.State.Consumers != 0 {
				t.Errorf("the refused listener left %d consumers", info.State.Consumers)
			}
		})
	}
}

// A user with only the documented permissions for events publishes to a
// stored subject and runs a shared and a fanout durable subscription.
func TestEventsWorkWithOnlyTheDocumentedPermissions(t *testing.T) {
	s := runServer(t, func(o *server.Options) {
		o.Users = []*server.User{{Username: "laravel", Password: "s3cret", Permissions: &server.Permissions{
			Publish: &server.SubjectPermission{Allow: []string{
				"payments.>", "$JS.API.STREAM.NAMES", "$JS.API.STREAM.*.LARAVEL_EVENTS",
				"$JS.API.CONSUMER.*.LARAVEL_EVENTS.>", "$JS.API.CONSUMER.MSG.NEXT.LARAVEL_EVENTS.*", "$JS.ACK.LARAVEL_EVENTS.>",
			}},
			Subscribe: &server.SubjectPermission{Allow: []string{"_INBOX.>"}},
		}}}
	})
	client := newApp(t, map[string]string{
		"NATS_URL": s.ClientURL(), "NATS_USER": "laravel", "NATS_PASSWORD": "s3cret",
	}, publishInTests, eventSubjects("payments.>"))
	var shared, fanout atomic.Int64
	stop := listen(t, s, client,
		Subscribe("payments.received", func(context.Context, order) error { shared.Add(1); return nil }).Durable("payments"),
		Subscribe("payments.received", func(context.Context, order) error { fanout.Add(1); return nil }).Durable("audit").Fanout())

	if err := PublishDurable(client.Context(), "payments.received", order{N: 1}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return shared.Load() == 1 && fanout.Load() == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	nc, err := Connection(client.Context())
	if err != nil {
		t.Fatal(err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(t.Context(), "LARAVEL_EVENTS")
	if err != nil {
		t.Fatal(err)
	}
	if n := stream.CachedInfo().State.Consumers; n != 1 {
		t.Errorf("the stream has %d consumers after nats:listen stopped, want only the shared one", n)
	}
}
