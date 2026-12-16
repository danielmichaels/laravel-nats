# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server" 25
pane "worker" 45
pane "you"
run 0 "go run . serve"
wait_for 0 "Server running"
run 1 "go run . queue:work"
wait_for 1 "queue connection is ready"
