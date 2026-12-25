#!/usr/bin/env bash
# show.sh <file>: only the lines that say what happened.
{ grep -E -A12 "FAILED|panicked at|longest wait|test result|^error" "$1" || true; } | cut -c1-300 | head -90
