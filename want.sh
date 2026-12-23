# . want.sh; want PASS|FAIL <log of nextest> <test>...   Notes in /tmp/wrong when a test has any other result, or did not run.
want() {
  local W=$1 L=$2 t R
  shift 2
  for t in "$@"; do
    R=$(sed 's/\x1b\[[0-9;]*m//g' "$L" | awk -v t="$t" '$1 ~ /^(PASS|FAIL|TIMEOUT|SIGABRT|SIGSEGV)$/ { n = split($NF, p, "::"); if (p[n] == t) print $1 }' | sort -u | paste -sd, -)
    echo "WANT $W GOT ${R:-NOT RUN} $t"
    [ "$R" = "$W" ] || touch /tmp/wrong
  done
}
# Why the tests failed: the first lines of each panic.
why() { sed 's/\x1b\[[0-9;]*m//g' "$1" | grep -A3 "panicked at" | sort -u | cut -c1-400 | head -40; }
