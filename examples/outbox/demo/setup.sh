# Sourced by .github/demos/demos.sh to lay out the demo.
pane "nats-server" 16
pane "web server" 20
pane "nats:listen" 24
pane "you"
run 0 "go run github.com/nats-io/nats-server/v2 -a 127.0.0.1 -js -sd storage/nats"
wait_for 0 "Server is ready"
run 3 "go run . migrate"
wait_for 3 "migrations? ran"
run 1 "go run . serve"
wait_for 1 "Server running"
run 2 "go run . nats:listen"
wait_for 2 "Listening to"
