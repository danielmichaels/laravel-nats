# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server on port 8000" 15
pane "web server on port 8001" 15
pane "scheduler" 9
pane "scheduler" 9
pane "you"
run 0 "go run . serve"
wait_for 0 "Server running"
run 1 "SERVER_PORT=8001 go run . serve"
wait_for 1 "Server running"
# The digest runs at the start of each minute, and the tape takes about 30
# seconds before it waits for it. So the schedulers start 20 seconds into a
# minute, and their first digest comes during the tape.
sleep $(((80 - 10#$(date +%S)) % 60))
run 2 "go run . schedule:work"
run 3 "go run . schedule:work"
wait_for 2 "Running scheduled tasks"
wait_for 3 "Running scheduled tasks"
