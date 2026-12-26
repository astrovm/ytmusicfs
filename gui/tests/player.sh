# Stands in for `ytmusicfs player`: answers each line, from the files beside it.
while read -r line; do
    echo "$line" >>"$here/requests"
    id=$(expr "$line" : '.*"id":\([0-9]*\)')
    what=$(expr "$line" : '.*"do":"\([a-z]*\)"')
    if [ -e "$here/$what.error" ]; then
        printf '{"id":%s,"error":"%s"}\n' "$id" "$(cat "$here/$what.error")"
    elif [ "$what" = read ]; then
        offset=$(expr "$line" : '.*"offset":\([0-9]*\)')
        size=$(expr "$line" : '.*"size":\([0-9]*\)')
        tail -c "+$((offset + 1))" "$here/song" | head -c "$size" >"$here/piece"
        printf '{"id":%s,"ok":{"bytes":%s,"size":%s}}\n' \
            "$id" "$(wc -c <"$here/piece")" "$(wc -c <"$here/song")"
        cat "$here/piece"
    elif [ -e "$here/$what.json" ]; then
        printf '{"id":%s,"ok":%s}\n' "$id" "$(cat "$here/$what.json")"
    elif [ "$what" = search ]; then
        echo "The browser is missing" >&2
        exit 1
    else
        printf '{"id":%s,"ok":null}\n' "$id"
    fi
done
