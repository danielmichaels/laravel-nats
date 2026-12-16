Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1300
Set Height 1000
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

# Start nats:listen in one pane, and then in the other.
Sleep 1.5s
Ctrl+B
Up
Ctrl+B
Up
Enter
Wait+Screen@30s /Listening to 3/
Sleep 3s
Ctrl+B
Down
Enter
Wait+Screen@30s /(?s)Listening to 3.*Listening to 3/
Sleep 3s

# Change a price, and send catalog snapshots faster than they load.
Ctrl+B
Down
Type "curl 'localhost:8000/price?sku=mug&cents=1400'"
Enter
Wait+Screen@10s /(?s)(cents=1400.*){3}/
Sleep 2.5s
Type "curl 'localhost:8000/catalog?count=100'"
Enter
Wait+Screen@30s /(?s)fell behind.*fell behind/
Sleep 4s
