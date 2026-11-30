#!/bin/sh
# Every Markdown file under docs/ starts with a level-1 heading.
set -eu
fail=0
for f in docs/*.md; do
  [ -e "$f" ] || continue
  head -n 1 "$f" | grep -q '^# ' || { echo "missing '# ' heading: $f"; fail=1; }
done
[ "$fail" = 0 ] && echo "docs check ok"
exit "$fail"
