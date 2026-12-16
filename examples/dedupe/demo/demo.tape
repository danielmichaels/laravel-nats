Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1300
Set Height 640
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

Sleep 1s
Type "curl 'localhost:8000/ship?order=42'"
Enter
Sleep 1s
Type "curl 'localhost:8000/ship?order=42'"
Enter
Sleep 1s
Type "curl 'localhost:8000/ship?order=42'"
Enter
Sleep 1s
Type "curl 'localhost:8000/ship?order=43'"
Enter
Wait+Screen@15s /order shipped.*order=43/
Sleep 4s
