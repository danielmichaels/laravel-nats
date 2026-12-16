# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server on port 8000" 30
pane "web server on port 8001" 30
pane "you"
run 0 "go run . serve"
wait_for 0 "Server running"
run 1 "SERVER_PORT=8001 go run . serve"
wait_for 1 "Server running"
