Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1300
Set Height 900
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

Sleep 1s
Type "curl 'localhost:8000/order?id=42'"
Enter
Wait+Screen@10s /the app quoted/
Sleep 2s
Type "curl 'localhost:8000/price?sku=mug&cents=1200'"
Enter
Wait+Screen@10s /forgot the cached price/
Sleep 1.5s
Type "curl 'localhost:8000/quote?items=3'"
Enter
Wait+Screen@10s /shipping 3 items costs/
Sleep 2s

# Stop nats:listen, and place another order.
Ctrl+B
Up
Ctrl+B
Up
Ctrl+C
Wait+Screen@20s /\^C\$/
Sleep 1s
Ctrl+B
Down
Ctrl+B
Down
Type "curl 'localhost:8000/order?id=43'"
Enter
Wait+Screen@10s /no nats:listen answers/
Sleep 2s

# Start nats:listen again. It gets the stored payment.
Ctrl+B
Up
Ctrl+B
Up
Up
Enter
Wait+Screen@30s /payment received.*order_id=43/
Sleep 3s
