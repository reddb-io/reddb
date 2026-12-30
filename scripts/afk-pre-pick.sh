#!/usr/bin/env bash
set -u
ctx=""
if [ ! -t 0 ]; then
    ctx=$(cat || true)
fi
if ! candidates=$(printf '%s' "$ctx" | jq -c '.candidates // []' 2>/dev/null); then
    printf 'afk-pre-pick: could not parse .candidates; passing through\n' >&2
    printf '%s' "$ctx"
    exit 0
fi
if [ -z "$candidates" ] || [ "$candidates" = "null" ] || [ "$candidates" = "[]" ]; then
    printf '%s' "$ctx"
    exit 0
fi
if ! filtered=$(printf '%s' "$ctx" | jq -c --argjson c "$candidates" '
    ($c
     | map(
         . as $cand
         | (.labels // [])
           | map(ascii_downcase) as $lbl
         | ($lbl | any(. == "do-not-pick")
                  or any(startswith("blocked:external"))) as $banned
         | ($lbl | any(startswith("size:")))     as $has_size
         | ($lbl | any(startswith("priority:"))) as $has_prio
         | select($banned | not)
         | select($has_size and $has_prio)
         | $cand
       )
     | sort_by(
         (.labels // [])
         | map(select(. | ascii_downcase | startswith("priority:")))[0]
         // "priority:none"
         | ascii_downcase
         | sub("^priority:"; "")
         | {"urgent": 0, "high": 1, "low": 8}[.] // 9
       )
    ) as $filtered
    | .candidates = $filtered
'); then
    printf 'afk-pre-pick: jq pass failed; passing queue through untouched\n' >&2
    printf '%s' "$ctx"
    exit 0
fi
printf '%s' "$filtered"
exit 0
