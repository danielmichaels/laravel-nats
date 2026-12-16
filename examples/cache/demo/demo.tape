Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1300
Set Height 780
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

Sleep 1s
Type "curl localhost:8000/stats"
Enter
Wait+Screen@10s /served by process \d+ in/
Sleep 1s
Type "curl localhost:8001/stats"
Enter
Sleep 2s
Type "curl localhost:8000/report & curl localhost:8001/report"
Enter
Wait+Screen@15s /report generated/
Sleep 1.5s
Type "for i in 1 2 3 4 5 6; do curl localhost:800$((i % 2))/ping; done"
Enter
Wait+Screen@10s /too many pings/
Wait+Screen@70s /(?s)digest (sent|skipped).*digest (sent|skipped)/
Sleep 3s
