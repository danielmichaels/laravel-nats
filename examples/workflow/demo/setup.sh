# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server" 15
pane "worker" 35
pane "scheduler" 12
pane "you"
run 3 "go run . migrate"
wait_for 3 "migrations? ran"
run 0 "go run . serve"
wait_for 0 "Server running"
run 1 "go run . queue:work nats --queue=workflows,default"
wait_for 1 "queue connection is ready"
# The scheduler starts its 30-second tasks at the start of a minute, and the
# tape takes about 40 seconds before it waits for the digest. So the
# scheduler starts 20 seconds into a minute, and its first digest comes
# during the tape.
sleep $(((80 - 10#$(date +%S)) % 60))
run 2 "go run . schedule:work"
wait_for 2 "Running scheduled tasks"
run 3 "clear"
