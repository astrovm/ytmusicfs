# Stands in for `ytmusicfs player`: answers each line, from the files beside it.
chosen() {
    browser=brave
    [ ! -e "$here/browser" ] || read -r browser <"$here/browser" || true
}
chosen
mine=$browser
while read -r line; do
    id=$(expr "$line" : '.*"id":\([0-9]*\)')
    what=$(expr "$line" : '.*"do":"\([a-z]*\)"')
    # Each command starts with this, whatever someone wants from it.
    [ "$what" = browser ] || echo "$line" >>"$here/requests"
    # The network can hang, also only for the pictures of a video. Its start is asked for with a
    # much larger size than they have here.
    file=$(expr "$line" : '.*"file":\([0-9]*\)')
    part=$(expr "$line" : '.*"size":\([0-9]\{1,5\}\)[^0-9]')
    [ -n "$part" ] && [ -e "$here/video.$file" ] && part=pictures || part=$what
    while [ -e "$here/$what.wait" ] || [ -e "$here/$part.wait" ]; do sleep 0.01; done
    chosen
    if [ "$browser" != "$mine" ] && [ "$what" != read ]; then
        # Only the next command has the new browser.
        printf '{"id":%s,"error":"The browser has changed"}\n' "$id"
    elif [ "$what" = browser ]; then
        printf '{"id":%s,"ok":"%s"}\n' "$id" "$mine"
    elif [ -e "$here/$what.error" ]; then
        printf '{"id":%s,"error":"%s"}\n' "$id" "$(cat "$here/$what.error")"
    elif [ "$what" = read ]; then
        offset=$(expr "$line" : '.*"offset":\([0-9]*\)')
        size=$(expr "$line" : '.*"size":\([0-9]*\)')
        # The real one does not send everything at once either.
        [ ! -e "$here/most" ] || [ "$size" -le "$(cat "$here/most")" ] || size=$(cat "$here/most")
        [ -e "$here/video.$file" ] && file=$here/video || file=$here/song
        tail -c "+$((offset + 1))" "$file" | head -c "$size" >"$here/piece"
        printf '{"id":%s,"ok":{"bytes":%s,"size":%s}}\n' \
            "$id" "$(wc -c <"$here/piece")" "$(wc -c <"$file")"
        cat "$here/piece"
    elif [ -e "$here/$what.json" ]; then
        answer=$here/$what.json
        if [ "$what" = video ]; then
            # The number of this request is that of the video from now on.
            : >"$here/video.$id"
            song=$(expr "$line" : '.*"song":"\([a-z]*\)"')
            [ ! -e "$here/$song.json" ] || answer=$here/$song.json
        fi
        printf '{"id":%s,"ok":%s}\n' "$id" "$(cat "$answer")"
    elif [ "$what" = search ]; then
        echo "The browser is missing" >&2
        exit 1
    else
        printf '{"id":%s,"ok":null}\n' "$id"
    fi
done
