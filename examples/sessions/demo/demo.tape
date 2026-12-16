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
Type "curl -b jar -c jar localhost:8000/visit"
Enter
Wait+Screen@10s /port 8000: visit 1 of/
Sleep 1s
Type "curl -b jar -c jar localhost:8001/visit"
Enter
Wait+Screen@10s /port 8001: visit 2 of/
Sleep 1s
Type "curl -b jar -c jar localhost:8000/visit"
Enter
Wait+Screen@10s /port 8000: visit 3 of/
Sleep 2s
Type "go run . feature:purge new_checkout"
Enter
Wait+Screen@60s /new_checkout` purged/
Sleep 1s
Type "curl -b jar -c jar localhost:8001/visit"
Enter
Wait+Screen@10s /port 8001: visit 4 of/
Sleep 1s
Type "token=$(curl -fsS -b jar -c jar localhost:8001/csrf-token)"
Enter
Wait+Screen@10s /200 +\/csrf-token/
Type 'curl -b jar -c jar -d "_token=$token" localhost:8001/logout'
Enter
Wait+Screen@10s /logged out/
Sleep 1s
Type "curl -b jar -c jar localhost:8000/visit"
Enter
Wait+Screen@10s /(?s)logged out.*port 8000: visit 1 of/
Sleep 3s
