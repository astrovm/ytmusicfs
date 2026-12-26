set -x; mkdir -p shots; python3 try-demo.py
cargo test -p ytmusicfs-gui --test demo --no-run 2>&1 | tail -3
D=$(cargo test -p ytmusicfs-gui --test demo --no-run 2>&1 | sed -n 's/.*(\(.*\))$/\1/p' | tail -1)
(cd gui; ../$D >../shots/demo.log 2>&1 &) ; sleep 8
js() { osascript -l JavaScript try.js "$@"; }
n=0; shot() { n=$((n+1)); js windows >shots/$n-$1.txt; screencapture -x shots/$n-$1.png; }
sw_vers; shot start
read -r X Y < <(js windows | python3 -c '
import sys,json
for l in sys.stdin:
    if " 0 YTMusicFS {" in l or " 0 undefined {" in l or " 0  {" in l:
        b=json.loads(l[l.index("{"):]); print(int(b["X"]),int(b["Y"])); break')
echo "at $X $Y"
at() { js "$1" $((X+$2)) $((Y+$3)); sleep 1.2; }
at click 20 15; shot menu
at click 90 285; shot skins
js key 53; sleep 0.5; shot escape
at click 20 15; at click 90 380; shot options
at click 90 170; shot double
at click 20 15; js key 125; js key 125; sleep 0.4; shot keyboard; js key 53
js key 37; sleep 1.5; shot search
for k in 31 45 14; do js key $k; done; js key 36; sleep 3; js key 48; js key 48; js key 36; sleep 3; shot playing
js key 13 cmd; sleep 1; js key 35 cmd; sleep 2; shot settings; js key 13 cmd; sleep 1
js drag $((X+60)) $((Y+8)) $((X+160)) $((Y+58)); sleep 1; shot moved
js key 4 cmd; sleep 1; shot hidden
js key 12 cmd; sleep 1; shot quit; pgrep -fl ytmusicfs-gui; cat shots/demo.log
