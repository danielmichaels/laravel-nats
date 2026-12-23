Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1300
Set Height 940
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

Sleep 1s
Type "curl 'localhost:8000/order?ref=A1&sku=mug'"
Enter
Wait+Screen@10s /shipping the order.*order_id=1/
Sleep 1.5s
Type "curl localhost:8000/outbox"
Enter
Wait+Screen@10s /messages in the outbox: 0/
Sleep 2s

# Stop NATS, and place another order.
Ctrl+B
Up
Ctrl+B
Up
Ctrl+B
Up
Ctrl+C
Wait+Screen@10s /Server Exiting/
Sleep 1s
Ctrl+B
Down
Ctrl+B
Down
Ctrl+B
Down
Type "curl 'localhost:8000/order?ref=A2&sku=pen'"
Enter
Wait+Screen@15s /placed order 2/
Sleep 1.5s
Type "curl localhost:8000/outbox"
Enter
Wait+Screen@10s /messages in the outbox: 1/
Sleep 3s

# Stop the web server, as if it crashed, and start NATS again. The outbox
# relay in nats:listen publishes the order within 10 seconds.
Ctrl+B
Up
Ctrl+B
Up
Ctrl+C
Sleep 1.5s
Ctrl+B
Up
Up
Enter
Wait+Screen@30s /shipping the order.*order_id=2/
Sleep 4s

# nats-server reloads its configuration on the SIGHUP that ends the tmux
# session, so it keeps running and holds port 4222 unless the tape stops it.
Hide
Ctrl+C
Wait+Screen@10s /Server Exiting/
