#!/bin/sh
# Every Markdown file under docs/ starts with a level-1 heading
# and has at least one non-blank line below it.
set -eu
fail=0
for f in docs/*.md; do
  [ -e "$f" ] || continue
  if ! head -n 1 "$f" | grep -q '^# '; then
    echo "missing '# ' heading: $f"; fail=1
  elif ! tail -n +2 "$f" | grep -q '[^[:space:]]'; then
    echo "empty doc: $f"; fail=1
  fi
done
[ "$fail" = 0 ] && echo "docs check ok"
exit "$fail"
