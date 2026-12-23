// Package laravelnats adds a NATS JetStream queue connection named nats to
// a Laravel application, and publishes the application's [Publishable]
// and [DurablePublishable] events to NATS. It also adds a cache store, a
// session store, and a feature store named nats, which keep their values
// in JetStream key-value buckets. Install it in bootstrap/app.go:
//
//	Packages: []laravel.Package{laravelnats.Install()},
//
// and select the queue with QUEUE_CONNECTION=nats, the cache with
// CACHE_STORE=nats, sessions with SESSION_DRIVER=nats, and feature flags
// with FEATURE_STORE=nats. It needs nats-server 2.14 or later, and doesn't check
// the server's version, so features fail on older servers.
package laravelnats

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/web"
)

// Config is the package's settings.
type Config struct {
	// URL lists the NATS servers, separated by commas. List several servers
	// of a cluster so the driver can fail over between them. NATS_URL sets
	// it. When it is empty, the application's processes share an embedded
	// server instead.
	URL string
	// EmbeddedPort is the loopback port of the shared embedded server.
	// NATS_EMBEDDED_PORT sets it, and it defaults to 4222.
	EmbeddedPort int
	// EmbeddedDir is where the shared embedded server keeps its jobs.
	// NATS_EMBEDDED_DIR sets it, and it defaults to storage/nats.
	EmbeddedDir string
	// Embedded is a server in this process, such as a *server.Server from
	// github.com/nats-io/nats-server/v2. When set, the driver connects to it
	// without a network connection and ignores URL.
	Embedded nats.InProcessConnProvider
	// Queue is the connection's default queue. NATS_QUEUE sets it, and it
	// defaults to default.
	Queue string
	// InboxPrefix sets the connection's reply inbox prefix. NATS_INBOX_PREFIX
	// sets it. An empty value keeps the NATS client's default.
	InboxPrefix string
	// JetStreamDomain selects the JetStream domain that every feature uses,
	// such as hub from a leaf node. NATS_JETSTREAM_DOMAIN sets it.
	JetStreamDomain string
	// JetStreamAPIPrefix replaces $JS.API, for a JetStream API imported from
	// another account. NATS_JETSTREAM_API_PREFIX sets it. Set it or
	// JetStreamDomain, not both.
	JetStreamAPIPrefix string

	// Token authenticates with a token. NATS_TOKEN sets it.
	Token string
	// User and Password authenticate with a user name and password.
	// NATS_USER and NATS_PASSWORD set them.
	User, Password string
	// NKeySeed is the path of a file with a user NKey seed. NATS_NKEY_SEED
	// sets it.
	NKeySeed string
	// Credentials is the path of a credentials file with a user JWT and
	// seed, for decentralized JWT authentication. NATS_CREDS sets it.
	Credentials string
	// UserJWT and UserSeed are a user JWT and its NKey seed given directly
	// rather than in a file. NATS_USER_JWT and NATS_USER_SEED set them.
	UserJWT, UserSeed string

	// TLSCA is the path of the CA certificates that verify the servers.
	// NATS_TLS_CA sets it.
	TLSCA string
	// TLSCert and TLSKey are the paths of a client certificate and its key,
	// for servers that require one or map it to a user. NATS_TLS_CERT and
	// NATS_TLS_KEY set them.
	TLSCert, TLSKey string
	// TLSFirst starts the TLS handshake before the server sends its INFO,
	// for servers with handshake_first. NATS_TLS_HANDSHAKE_FIRST sets it.
	TLSFirst bool

	// Subscriptions are the subjects that the nats:listen command handles.
	Subscriptions []Subscription
	// Services are named groups of subscriptions. nats:listen runs them
	// all, with Subscriptions, and nats:listen --service=Name runs only the
	// named service. See [Service].
	Services []Service
	// Replicas is the number of replicas of each stream and bucket that the
	// package manages: the queue stream and its leases, the events stream,
	// the cache and its locks, sessions and feature flags. Zero keeps the
	// replicas of an existing stream or bucket, and gives a new one 1. Any
	// other value is applied exactly, so it can also lower them. Replicas in
	// the configuration of a stream or bucket below override it.
	Replicas int

	// EventsStream is the package's events stream, for [PublishDurable],
	// [DurablePublishable] events, and durable subscriptions. Set Subjects to
	// what it stores, with * for a token, not a {name}. Without subjects, the
	// package creates no events stream. Its Name is LARAVEL_EVENTS, and it has
	// no limits by default, as in JetStream. It can't be sealed or turn off
	// acknowledgements.
	EventsStream jetstream.StreamConfig

	// QueueStream is the stream that keeps every queue's jobs. Its Name is
	// LARAVEL_QUEUES. Its Subjects default to what QueueSubject needs. It
	// needs work queue retention, original subjects, acknowledgements,
	// purges, rollups and schedules.
	QueueStream jetstream.StreamConfig
	// QueueLeases is the bucket that keeps the reservations of jobs. The
	// package sets its Bucket and TTL, because each queue stream needs its own
	// reservations for 5 times queue.Lease. The bucket is LARAVEL_LEASES, or
	// LEASES_<stream> for a QueueStream with another name.
	QueueLeases jetstream.KeyValueConfig
	// QueueSubject prefixes the subjects of every queue. It defaults to
	// laravel.queues, so the default queue's jobs are on
	// laravel.queues.jobs.default.
	QueueSubject string
	// QueueBlockFor is how long a worker waits for a job to be pushed when no
	// job is available. Zero returns at once, and the worker sleeps instead.
	// NATS_QUEUE_BLOCK_FOR sets it in seconds.
	QueueBlockFor time.Duration

	// CacheStream is the stream behind the cache's key-value bucket. As every
	// bucket's stream, its Name is KV_ and the bucket, and the package sets its
	// Subjects. NATS_CACHE_BUCKET sets the bucket, which defaults to
	// LARAVEL_CACHE. Set Discard to DiscardOld to evict the oldest values when
	// the bucket is full. It needs one message per subject and message TTLs.
	CacheStream jetstream.StreamConfig
	// LocksStream is the stream behind the cache's lock bucket. An empty Name
	// follows the cache: LARAVEL_LOCKS, or LOCKS_<bucket> for another cache
	// bucket. It needs one message per subject, message TTLs and DiscardNew,
	// so a full bucket refuses new locks and never evicts a live one. Leave
	// MaxAge unset, because it removes locks before they expire.
	LocksStream jetstream.StreamConfig
	// SessionsStream is the stream behind the session bucket.
	// NATS_SESSION_BUCKET sets the bucket, which defaults to
	// LARAVEL_SESSIONS. It needs message TTLs, so the server expires each
	// session.
	SessionsStream jetstream.StreamConfig
	// FeaturesStream is the stream behind the feature bucket.
	// NATS_FEATURE_BUCKET sets the bucket, which defaults to
	// LARAVEL_FEATURES.
	FeaturesStream jetstream.StreamConfig

	// PublishInTests makes application tests publish and send requests to the
	// server that URL or Embedded names, and the application refuses to start
	// its tests without one. To test messaging, use the natstest package
	// instead, which gives each test its own server. Use PublishInTests for what
	// natstest can't test, such as the server's permissions. With neither,
	// publishing checks each message and sends nothing, and Request and
	// RequestMany return errors.
	PublishInTests bool
	// Outbox stores events and messages from Publish and PublishDurable in
	// nats_outbox during a database transaction. Laravel publishes them in
	// the background after commit, without a separate worker.
	// Request and RequestMany send immediately, even inside a transaction.
	// Processes that run ticks publish the rows left by a crash.
	// The package adds the table's migration. NATS_OUTBOX sets it.
	Outbox bool
	// PropagateTraces joins Laravel traces across NATS with the W3C
	// traceparent header. Request sends the caller's trace, and Reply and
	// ReplyMany subscriptions continue a trace that a request carries.
	// Enable it only when every client that can publish to the
	// application's reply subjects or read its requests is trusted.
	// NATS_PROPAGATE_TRACES sets it.
	PropagateTraces bool

	// NATSOptions are passed to nats.Connect after the ones the package
	// makes from the settings above, for other ways to authenticate, such
	// as nats.UserJWT with a signing callback.
	NATSOptions []nats.Option
}

// bucketName matches the names that a key-value bucket may have.
var bucketName = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type natsPackage struct {
	configure []func(cfg *Config)
}

// Install returns the Laravel package that registers the nats queue
// connection, cache, session and feature stores. Each configure function
// runs after the package reads the environment. The application connects
// on first use, and closes the shared connection when it closes, even if it
// uses another queue connection or replaces the one named nats.
func Install(configure ...func(cfg *Config)) laravel.Package {
	return &natsPackage{configure: configure}
}

// defaults returns the settings from env, before the application changes
// them. The embedded server keeps its data in dir unless env names another
// directory.
func defaults(env *config.Env, dir string) Config {
	return Config{
		URL:          env.String("NATS_URL", ""),
		EmbeddedPort: env.Int("NATS_EMBEDDED_PORT", nats.DefaultPort),
		EmbeddedDir:  env.String("NATS_EMBEDDED_DIR", dir),
		Queue:        env.String("NATS_QUEUE", "default"),
		InboxPrefix:  env.String("NATS_INBOX_PREFIX", ""),
		Token:        env.String("NATS_TOKEN", ""),
		User:         env.String("NATS_USER", ""),
		Password:     env.String("NATS_PASSWORD", ""),
		NKeySeed:     env.String("NATS_NKEY_SEED", ""),
		Credentials:  env.String("NATS_CREDS", ""),
		UserJWT:      env.String("NATS_USER_JWT", ""),
		UserSeed:     env.String("NATS_USER_SEED", ""),
		TLSCA:        env.String("NATS_TLS_CA", ""),
		TLSCert:      env.String("NATS_TLS_CERT", ""),
		TLSKey:       env.String("NATS_TLS_KEY", ""),
		TLSFirst:     env.Bool("NATS_TLS_HANDSHAKE_FIRST", false),
		Outbox:       env.Bool("NATS_OUTBOX", false),

		JetStreamDomain:    env.String("NATS_JETSTREAM_DOMAIN", ""),
		JetStreamAPIPrefix: env.String("NATS_JETSTREAM_API_PREFIX", ""),

		PropagateTraces: env.Bool("NATS_PROPAGATE_TRACES", false),

		EventsStream: jetstream.StreamConfig{
			Name:      "LARAVEL_EVENTS",
			Retention: jetstream.LimitsPolicy,
			Storage:   jetstream.FileStorage,
		},
		QueueStream: jetstream.StreamConfig{
			Name:              "LARAVEL_QUEUES",
			Retention:         jetstream.WorkQueuePolicy,
			Storage:           jetstream.FileStorage,
			Duplicates:        duplicateWindow,
			AllowRollup:       true,
			AllowMsgSchedules: true,
		},
		QueueLeases:    jetstream.KeyValueConfig{TTL: 5 * queue.Lease, Storage: jetstream.FileStorage},
		QueueSubject:   "laravel.queues",
		QueueBlockFor:  time.Duration(env.Int("NATS_QUEUE_BLOCK_FOR", 0)) * time.Second,
		CacheStream:    storeStream(env.String("NATS_CACHE_BUCKET", "LARAVEL_CACHE")),
		LocksStream:    storeStream(""),
		SessionsStream: storeStream(env.String("NATS_SESSION_BUCKET", "LARAVEL_SESSIONS")),
		FeaturesStream: storeStream(env.String("NATS_FEATURE_BUCKET", "LARAVEL_FEATURES")),
	}
}

func (p *natsPackage) Register(app *laravel.Registrar) error {
	cfg := defaults(app.Env(), app.Config().App.StoragePath("nats"))
	for _, change := range p.configure {
		change(&cfg)
	}
	if err := cfg.complete(); err != nil {
		return err
	}

	options, err := cfg.options()
	if err != nil {
		return err
	}
	apiPrefix, err := cfg.apiPrefix()
	if err != nil {
		return err
	}
	url := cfg.URL
	shared := cfg.URL == "" && cfg.Embedded == nil
	var e *embedded
	if cfg.PublishInTests && !cfg.namesServer() && app.Config().App.Env == config.Testing {
		return errors.New("laravelnats: Config.PublishInTests needs a server, or tests could publish to a development server: remove it and use natstest, or set Config.Embedded, or NATS_URL with a host in each address")
	}
	if shared {
		if cfg.authenticates() {
			return errors.New("laravelnats: the embedded NATS server takes no credentials or TLS: set NATS_URL to use them")
		}
		e = &embedded{dir: cfg.EmbeddedDir, port: cfg.EmbeddedPort}
		url = e.url()
		options = append(options, nats.SetCustomDialer(e))
	}
	c := dial(url, options...)
	c.shared = e
	c.apiPrefix = apiPrefix
	c.muted = app.Config().App.Env == config.Testing && !cfg.PublishInTests
	c.outbox = cfg.Outbox
	c.propagateTraces = cfg.PropagateTraces
	c.events = cfg.EventsStream
	d := newDriver(c, cfg)
	d.embedded = shared || cfg.Embedded != nil
	d.production = app.Config().App.Env == config.Production
	app.QueueConnection("nats", queue.Connection{Driver: d, Queue: cfg.Queue})
	// Laravel closes only the drivers of queue connections, each once, and an
	// application can replace nats. This one keeps the driver registered, so
	// the shared connection always closes.
	app.QueueConnection("nats-shutdown", queue.Connection{Driver: d, Queue: cfg.Queue})
	app.CacheStore("nats", newCacheStore(c, app.Config().Cache.Prefix, cfg.CacheStream, cfg.LocksStream))
	store := newSessionStore(c, cfg.SessionsStream, app.Config().Session.Lifetime)
	app.SessionStore("nats", store)
	if app.Config().Session.Driver == "nats" {
		app.Middleware(func(m *laravel.Middleware) {
			m.Web.Prepend(web.MiddlewareFunc(store.trackRevision))
		})
	}
	app.FeatureStore("nats", newFeatureStore(c, cfg.FeaturesStream))
	app.Services(c)
	app.Listeners(laravel.ListenAtDispatch(c.publishEvent), laravel.ListenAtDispatch(c.publishDurableEvent))
	if cfg.Outbox {
		app.Migrations(outboxMigration, outboxHeadersMigration, outboxBase64Migration)
		app.Ticks(c.outboxTick())
	}
	listen, err := newListen(c, cfg.Subscriptions, cfg.Services)
	if err != nil {
		return err
	}
	c.listen = listen
	app.Commands(listen)

	return nil
}

// complete fills in the names, subjects and replicas that follow from other
// settings, and refuses streams that the package can't work with.
func (cfg *Config) complete() error {
	leases, locks := "LEASES_"+cfg.QueueStream.Name, "KV_LOCKS_"+strings.TrimPrefix(cfg.CacheStream.Name, "KV_")
	if cfg.QueueStream.Name == "LARAVEL_QUEUES" {
		leases = "LARAVEL_LEASES"
	}
	if cfg.CacheStream.Name == "KV_LARAVEL_CACHE" {
		locks = "KV_LARAVEL_LOCKS"
	}
	cfg.QueueLeases.Bucket = cmp.Or(cfg.QueueLeases.Bucket, leases)
	cfg.LocksStream.Name = cmp.Or(cfg.LocksStream.Name, locks)
	if cfg.QueueStream.Subjects == nil {
		cfg.QueueStream.Subjects = []string{cfg.QueueSubject + ".>"}
	}
	for _, replicas := range []*int{
		&cfg.EventsStream.Replicas, &cfg.QueueStream.Replicas, &cfg.QueueLeases.Replicas, &cfg.CacheStream.Replicas,
		&cfg.LocksStream.Replicas, &cfg.SessionsStream.Replicas, &cfg.FeaturesStream.Replicas,
	} {
		*replicas = cmp.Or(*replicas, cfg.Replicas)
	}

	for _, subject := range cfg.EventsStream.Subjects {
		if strings.ContainsAny(subject, "{}") {
			return fmt.Errorf("laravelnats: the events stream %s can't store %q: use * for a token, not a {name}", cfg.EventsStream.Name, subject)
		}
	}
	q, l := cfg.QueueStream, cfg.QueueLeases
	errs := []error{
		acknowledges(cfg.EventsStream),
		writable(q),
		require(q.Name, "Retention", q.Retention, jetstream.WorkQueuePolicy),
		require(q.Name, "AllowMsgSchedules", q.AllowMsgSchedules, true),
		require(q.Name, "AllowRollup", q.AllowRollup, true),
		require(l.Bucket, "Bucket", l.Bucket, leases),
		require(l.Bucket, "TTL", l.TTL, 5*queue.Lease),
		require(cfg.LocksStream.Name, "Discard", cfg.LocksStream.Discard, jetstream.DiscardNew),
	}
	used := map[string]string{}
	for _, s := range []struct {
		setting string
		stream  jetstream.StreamConfig
	}{
		{"EventsStream", cfg.EventsStream},
		{"QueueStream", q},
		{"QueueLeases", jetstream.StreamConfig{Name: "KV_" + l.Bucket}},
		{"CacheStream (NATS_CACHE_BUCKET)", cfg.CacheStream},
		{"LocksStream", cfg.LocksStream},
		{"SessionsStream (NATS_SESSION_BUCKET)", cfg.SessionsStream},
		{"FeaturesStream (NATS_FEATURE_BUCKET)", cfg.FeaturesStream},
	} {
		if other, ok := used[s.stream.Name]; ok {
			errs = append(errs, fmt.Errorf("laravelnats: %s and %s both use the stream %q: give each its own", other, s.setting, s.stream.Name))
		}
		used[s.stream.Name] = s.setting
	}
	for i, s := range []jetstream.StreamConfig{cfg.CacheStream, cfg.LocksStream, cfg.SessionsStream, cfg.FeaturesStream} {
		if name, ok := strings.CutPrefix(s.Name, "KV_"); !ok || !bucketName.MatchString(name) {
			errs = append(errs, fmt.Errorf("laravelnats: %q can't be the stream of a bucket: use KV_ and a name of letters, digits, - and _", s.Name))
		}
		if s.Subjects != nil {
			errs = append(errs, fmt.Errorf("laravelnats: the package sets the subjects of the stream %s: leave Subjects empty", s.Name))
		}
		errs = append(errs, writable(s), require(s.Name, "Retention", s.Retention, jetstream.LimitsPolicy))
		if i < 2 {
			errs = append(errs, require(s.Name, "MaxMsgsPerSubject", s.MaxMsgsPerSubject, 1))
		}
		if i < 3 {
			errs = append(errs, require(s.Name, "AllowMsgTTL", s.AllowMsgTTL, true))
		}
	}

	return errors.Join(errs...)
}

// require returns an error unless a stream's field has the value that the
// package needs.
func require[T comparable](stream, field string, got, want T) error {
	if got == want {
		return nil
	}

	return fmt.Errorf("laravelnats: %s needs %s to be %v, not %v", stream, field, want, got)
}

func acknowledges(s jetstream.StreamConfig) error {
	return errors.Join(require(s.Name, "NoAck", s.NoAck, false), require(s.Name, "Sealed", s.Sealed, false))
}

func writable(s jetstream.StreamConfig) error {
	return errors.Join(
		acknowledges(s),
		require(s.Name, "SubjectTransform", s.SubjectTransform, nil),
		require(s.Name, "DenyPurge", s.DenyPurge, false),
		require(s.Name, "DiscardNewPerSubject", s.DiscardNewPerSubject, false),
	)
}

// apiPrefix returns the prefix of the JetStream API without a trailing dot,
// or "" for the default.
func (cfg Config) apiPrefix() (string, error) {
	prefix := strings.TrimSuffix(cfg.JetStreamAPIPrefix, ".")
	if prefix == "$JS.API" {
		prefix = ""
	}
	switch {
	case cfg.JetStreamDomain != "" && prefix != "":
		return "", errors.New("laravelnats: set NATS_JETSTREAM_DOMAIN or NATS_JETSTREAM_API_PREFIX, not both")
	case cfg.JetStreamDomain != "":
		if !validToken(cfg.JetStreamDomain) {
			return "", fmt.Errorf("laravelnats: NATS_JETSTREAM_DOMAIN is %q: use one subject token", cfg.JetStreamDomain)
		}
		return "$JS." + cfg.JetStreamDomain + ".API", nil
	case prefix != "":
		if err := checkSubject(prefix); err != nil {
			return "", fmt.Errorf("laravelnats: NATS_JETSTREAM_API_PREFIX: %w", err)
		}
	}

	return prefix, nil
}

// namesServer reports whether cfg names each server that the client can
// connect to. For an address without a host, and for a list with only blank
// entries, the client connects to this machine, on port 4222 by default.
func (cfg Config) namesServer() bool {
	if cfg.Embedded != nil {
		return true
	}
	named := false
	for address := range strings.SplitSeq(cfg.URL, ",") {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if !strings.Contains(address, "://") {
			address = "nats://" + address
		}
		// The client refuses an address that doesn't parse.
		if u, err := url.Parse(address); err == nil && u.Hostname() == "" {
			return false
		}
		named = true
	}

	return named
}

// authenticates reports whether cfg sets credentials or TLS.
func (cfg Config) authenticates() bool {
	return cfg.Token != "" || cfg.User != "" || cfg.Password != "" || cfg.NKeySeed != "" ||
		cfg.Credentials != "" || cfg.UserJWT != "" || cfg.UserSeed != "" ||
		cfg.TLSCA != "" || cfg.TLSCert != "" || cfg.TLSKey != "" || cfg.TLSFirst
}

// options returns the connection options for the settings, or an error
// that names the settings to fix.
func (cfg Config) options() ([]nats.Option, error) {
	var ways []string
	for way, set := range map[string]bool{
		"NATS_TOKEN":                       cfg.Token != "",
		"NATS_USER and NATS_PASSWORD":      cfg.User != "" || cfg.Password != "",
		"NATS_NKEY_SEED":                   cfg.NKeySeed != "",
		"NATS_CREDS":                       cfg.Credentials != "",
		"NATS_USER_JWT and NATS_USER_SEED": cfg.UserJWT != "" || cfg.UserSeed != "",
	} {
		if set {
			ways = append(ways, way)
		}
	}
	slices.Sort(ways)
	switch {
	case len(ways) > 1:
		return nil, fmt.Errorf("laravelnats: set only one way to authenticate, not %q", ways)
	case (cfg.User == "") != (cfg.Password == ""):
		return nil, errors.New("laravelnats: set both NATS_USER and NATS_PASSWORD")
	case (cfg.UserJWT == "") != (cfg.UserSeed == ""):
		return nil, errors.New("laravelnats: set both NATS_USER_JWT and NATS_USER_SEED")
	case (cfg.TLSCert == "") != (cfg.TLSKey == ""):
		return nil, errors.New("laravelnats: set both NATS_TLS_CERT and NATS_TLS_KEY")
	}
	for name, path := range map[string]string{
		"NATS_CREDS":     cfg.Credentials,
		"NATS_NKEY_SEED": cfg.NKeySeed,
		"NATS_TLS_CA":    cfg.TLSCA,
		"NATS_TLS_CERT":  cfg.TLSCert,
		"NATS_TLS_KEY":   cfg.TLSKey,
	} {
		if path == "" {
			continue
		}
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("laravelnats: %s: %w", name, err)
		}
	}

	options := []nats.Option{nats.Name("laravel"), nats.ErrorHandler(warn), nats.DisconnectErrHandler(disconnected), nats.ReconnectHandler(reconnected), nats.ReconnectErrHandler(refused)}
	if cfg.InboxPrefix != "" {
		if err := checkSubject(cfg.InboxPrefix); err != nil {
			return nil, fmt.Errorf("laravelnats: NATS_INBOX_PREFIX: %w", err)
		}
		options = append(options, nats.CustomInboxPrefix(cfg.InboxPrefix))
	}
	if cfg.Embedded != nil {
		options = append(options, nats.InProcessServer(cfg.Embedded))
	}
	switch {
	case cfg.Token != "":
		options = append(options, nats.Token(cfg.Token))
	case cfg.User != "":
		options = append(options, nats.UserInfo(cfg.User, cfg.Password))
	case cfg.NKeySeed != "":
		option, err := nats.NkeyOptionFromSeed(cfg.NKeySeed)
		if err != nil {
			return nil, fmt.Errorf("laravelnats: NATS_NKEY_SEED: %w", err)
		}
		options = append(options, option)
	case cfg.Credentials != "":
		options = append(options, nats.UserCredentials(cfg.Credentials))
	case cfg.UserJWT != "":
		options = append(options, nats.UserJWTAndSeed(cfg.UserJWT, cfg.UserSeed))
	}
	if cfg.TLSCA != "" {
		options = append(options, nats.RootCAs(cfg.TLSCA))
	}
	if cfg.TLSCert != "" {
		options = append(options, nats.ClientCert(cfg.TLSCert, cfg.TLSKey))
	}
	if cfg.TLSFirst {
		options = append(options, nats.TLSHandshakeFirst())
	}

	return append(options, cfg.NATSOptions...), nil
}

// disconnected logs a lost connection. The error is nil when the application
// closes the connection itself.
func disconnected(_ *nats.Conn, err error) {
	if err != nil {
		slog.Warn("the NATS connection was lost, and the client is reconnecting", "error", err)
	}
}

func reconnected(nc *nats.Conn) {
	slog.Info("the NATS connection is back", "server", nc.ConnectedUrlRedacted())
}

// refused logs that another application took the embedded server's port. The
// client drops the errors of its attempts to reconnect, and the others are
// logged by warn or end when the server is back.
func refused(_ *nats.Conn, err error) {
	if errors.Is(err, errForeign) {
		slog.Warn("the NATS client can't reconnect", "error", err)
	}
}

// warn logs an error that the connection reports outside a call, such as
// a subscription whose handler fell behind and lost messages.
func warn(_ *nats.Conn, sub *nats.Subscription, err error) {
	if sub == nil {
		slog.Warn("NATS reported an error", "error", err)
		return
	}
	if errors.Is(err, nats.ErrSlowConsumer) {
		dropped, _ := sub.Dropped()
		slog.Warn("a NATS subscription fell behind and dropped messages: raise its Concurrency, run more nats:listen processes, or make it Durable",
			"subject", sub.Subject, "dropped", dropped)
		return
	}
	slog.Warn("NATS reported an error for a subscription", "subject", sub.Subject, "error", err)
}
