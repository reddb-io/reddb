# show.sh FILE [NOTES]: failures, the threads of a test that hung, and the notes of the saves
{ grep -E -A12 "FAILED|panicked at|test result|^error|BY HAND" "$1" || true; } | cut -c1-400 | head -150
{ grep -E -A700 "still at .* after" "$1" || true; } | cut -c1-220 | grep -vE "^$|Cannot access memory|warning:" | head -1500
if [ -n "${2:-}" ] && [ -e "$2" ]; then echo "--- saves"; cut -c1-330 "$2" | head -700; fi
