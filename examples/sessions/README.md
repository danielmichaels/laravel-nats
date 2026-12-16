# Share sessions and feature flags

![Two web servers and a shell. One session counts its visits on both servers, both servers agree on the visitor's checkout, and a logout on one server ends the session on the other.](demo/demo.gif)

[This example](main.go) keeps its sessions and feature flags in NATS. Its [.env](.env) sets `SESSION_DRIVER=nats` and `FEATURE_STORE=nats`, and an `APP_KEY`, because the servers encrypt the session cookie and must share the key. The key is for this example only. For your app, make your own with `go run . key:generate`. From this directory, run two web servers, as two servers behind a load balancer would:

```shell
go run . serve
SERVER_PORT=8001 go run . serve
```

Visit both servers with one cookie jar. They count the visits of one session, so the servers need no sticky sessions. The `new_checkout` feature gives half the visitors the new checkout. Each visitor draws once, on their first visit, and both servers read the stored result:

```shell
curl -b jar -c jar localhost:8000/visit
curl -b jar -c jar localhost:8001/visit
curl -b jar -c jar localhost:8000/visit
```

`feature:purge` removes the stored checkout of every visitor, so the next visit draws again. Fetch the session's CSRF token and send it with the logout POST. The other server then starts a new session:

```shell
go run . feature:purge new_checkout
curl -b jar -c jar localhost:8001/visit
token=$(curl -fsS -b jar -c jar localhost:8001/csrf-token)
curl -b jar -c jar -d "_token=$token" localhost:8001/logout
curl -b jar -c jar localhost:8000/visit
```

This example uses the session ID as the feature scope so it needs no user database. **Feature values outlive the session.** Logout and expiry leave a stored value for each old session until you purge the feature. In a real app, use a stable user ID for a persistent assignment, or keep a session-only choice in the session itself.
