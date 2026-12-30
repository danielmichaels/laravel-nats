---
name: using-laravel-nats
description: Configures NATS drivers and messaging in Laravel for Go apps. Use for laravel-nats, NATS-backed queues, cache, locks, sessions or features, NATS subjects, JetStream delivery and Laravel event bridges.
---

# Using laravel-nats

Run `go list -m -f '{{.Dir}} {{.Version}}' github.com/danielmichaels/laravel-nats` in the app. Read the relevant guide in that directory before coding. The installed module takes precedence over this copy. After an upgrade, refresh the skill from the module's README. Go omits `examples/` because each app is a separate module. For a tagged release, use `https://github.com/danielmichaels/laravel-nats/tree/<version>/examples` with the version from `go list`.

Read [patterns.go](patterns.go) for call sites. In `bootstrap/app.go`, register `laravelnats.Install()` once in `laravel.Options.Packages`. Merge settings and subscriptions into that call. Point separate apps at the same `NATS_URL`.

- Keep Laravel's APIs. Change only the requested drivers in `.env`. For a single lock, select `cache.Use("nats")` at the call site.
- Run `go run . queue:work` for Laravel jobs. For `Publish` and `Subscribe`, start `go run . nats:listen` in the receiver before publishing. Neither `laravel dev` nor a worker starts it. Use the same `.Queue` group on replicas to share live messages. Leave it off for fan-out.
- Match the producer's JSON names and types. Missing fields decode to zero even with `Strict()`. Test a nonzero value through the receiver with [natstest](patterns_test.go). In testing, a successful publish alone proves no delivery.
- For existing events, keep the sender's dispatch and add `PublishOn` instead of also publishing. Use `Event[T]` to run existing Laravel listeners in the receiver.
- For catch-up, check stream coverage, storage acknowledgements and durable consumers. Make handlers safe to repeat. For a database change and message that must commit together, enable the outbox, run its migration and publish with the transaction context.

## Guides in the installed module

- Setup and upgrades: `docs/configuration.md`, `docs/upgrading.md`.
- Jobs, workflows and retries: `docs/queues.md`.
- Cache, locks and rate limits: `docs/cache.md`.
- Sessions and flags: `docs/sessions.md`, `docs/feature-flags.md`.
- Publish, subscribe, request/reply and durable delivery: `docs/messaging.md`.
- Laravel event bridge: `docs/events.md`.
- Transactional publishing and relay failures: `docs/outbox.md`.
- Tests and assertions: `docs/testing.md`.
- Deployment, credentials and permissions: `docs/production.md`.
- Shared HTTP and NATS operations: `docs/application.md` for reads, `docs/application-writes.md` for writes.
- Missing work, unexpected duplicates or connection errors: `docs/troubleshooting.md`.
