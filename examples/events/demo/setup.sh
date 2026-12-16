# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server" 20
pane "nats:listen" 30
pane "service.py" 18
pane "you"
run 0 "go run . serve"
wait_for 0 "Server running"
run 3 "curl 'localhost:8000/price?sku=mug&cents=1200'"
wait_for 3 "published the price"
run 1 "go run . nats:listen"
wait_for 1 "Listening to"
run 2 "uv run service.py"
wait_for 2 "listening on orders.created"
