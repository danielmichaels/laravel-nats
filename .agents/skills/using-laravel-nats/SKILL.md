---
name: using-laravel-nats
description: Configures NATS drivers and messaging in Laravel for Go apps. Use for laravel-nats, NATS-backed queues, cache, locks, sessions or features, NATS subjects, JetStream delivery and Laravel event bridges.
---

# Using laravel-nats

Run `go list -m -f '{{.Dir}}' github.com/danielmichaels/laravel-nats` in the app. Read the relevant `docs/` file there before coding. The installed module takes precedence over this copy and examples on main. After a module upgrade, refresh this skill from that module's README instructions.

Read [patterns.go](patterns.go) for the call sites. In `bootstrap/app.go`, add `laravelnats.Install()` once to `laravel.Options.Packages`. Merge subscriptions into that registration. Point separate apps at the same `NATS_URL` (see `docs/configuration.md`).

- **Laravel drivers:** Keep Laravel's APIs. Select only the requested driver in `.env` (see `docs/configuration.md`). For a single lock, select the store at the call site instead of moving all cache values (`docs/cache.md`). Laravel jobs run under `go run . queue:work`.
- **Messages:** Start with `Publish` and `Subscribe`. Run `go run . nats:listen` in the receiver before publishing. Neither `laravel dev` nor a queue worker starts it. Use the same `.Queue` group on replicas to share live messages. Leave it off for fan-out. Keep Laravel's queue settings unchanged.
- **Existing Laravel events:** Keep the sender's dispatch and add `PublishOn` instead of also publishing. Use `Event[T]` on the receiver to run existing Laravel listeners (`docs/events.md`).

Live delivery misses offline subscribers. For catch-up, check stream coverage, storage acknowledgements and durable consumers in `docs/messaging.md`. For a database write and message that must survive a crash together, read `docs/outbox.md`.
