Output demo.gif
Set Shell bash
Set FontSize 14
Set Width 1200
Set Height 640
Set Padding 12
Set TypingSpeed 35ms

Hide
Type "tmux -L demo attach"
Enter
Sleep 1s
Show

Sleep 1s
Type "curl 'localhost:8000/dispatch?message=hello'"
Enter
Wait+Screen@15s /greet ran.*hello/
Sleep 1.5s
Type "curl 'localhost:8000/dispatch?message=later&delay=5s'"
Enter
Wait+Screen@20s /greet ran.*later/
Sleep 3s
