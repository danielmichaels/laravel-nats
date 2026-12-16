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
Type "curl 'localhost:8000/expenses?cents=4200'"
Enter
Wait+Screen@15s /asked the manager.*expense=1/
Sleep 1.5s
Type "curl 'localhost:8000/expenses?cents=900'"
Enter
Wait+Screen@15s /asked the manager.*expense=2/
Sleep 1.5s
Type "curl 'localhost:8000/decide?expense=2&decision=rejected'"
Enter
Wait+Screen@15s /expense rejected.*expense=2/
Sleep 1.5s
Type "curl 'localhost:8000/decide?expense=1&decision=approved'"
Enter
Sleep 2s
Type "curl 'localhost:8000/expense?id=1'"
Enter
Wait+Screen@10s /cooling-off period/
Sleep 1s

# The run sleeps for 15 seconds, as a delayed job on NATS, and then pays.
Wait+Screen@40s /expense paid.*expense=1/
Sleep 1.5s
Type "clear; curl 'localhost:8000/expense?id=1'"
Enter
Wait+Screen@10s /step "pay out": completed/
Sleep 1s
Wait+Screen@60s /digest sent/
Sleep 4s
