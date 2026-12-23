# laravel-nats

Go package that adds NATS drivers to Laravel for Go. The root module is the package. Each directory under `examples/` is a separate Go module.

## Checks

Run the same checks as CI. Each command ends on its own.

| Check | Command | Time |
|---|---|---|
| Full test suite | `go test -race -count=1 ./...` | About 2m40s. Most of it is tests that wait on NATS servers and timeouts, so a larger orb does not make it much faster. |
| One test | `go test -race -count=1 -run '^TestName$' ./...` | A few seconds after the build is cached. |
| Vet | `go vet ./...` | A few seconds. |
| Vet the examples | `(cd examples/<name> && go vet ./...)` | Run it in each example directory you change. |
| Format | `gofmt -l .` | Must print nothing. |

Always pass `-race`, as CI does. Orb setup builds the dependencies with and without the race detector, so `go test -race`, `go vet`, and `go build` start warm.

The outbox tests also run against Postgres, MySQL and MariaDB when `LARAVEL_NATS_TEST_POSTGRES_URL`, `LARAVEL_NATS_TEST_MYSQL_URL` and `LARAVEL_NATS_TEST_MARIADB_URL` are set. Without them, those subtests skip and only SQLite runs. CI sets all three.
