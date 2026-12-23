# Sourced by .github/demos/demos.sh to lay out the demo.
pane "web server" 10
pane "nats:listen, process 1" 33
pane "nats:listen, process 2" 33
pane "you"
run 0 "go run . serve"
wait_for 0 "Server running"
run 3 "curl 'localhost:8000/price?sku=mug&cents=1200'"
wait_for 3 "stored the price of mug"
# The start time leaves out the prices older than a minute before nats:listen
# starts, so the first price must be older than that.
run 3 "# a minute later"
sleep 62
run 3 "curl 'localhost:8000/price?sku=mug&cents=1300'"
sleep 1
run 3 "curl 'localhost:8000/price?sku=pen&cents=250'"
wait_for 3 "stored the price of pen"
prefill 1 "go run . nats:listen"
prefill 2 "go run . nats:listen"
