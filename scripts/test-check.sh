#!/bin/sh
# Runs scripts/check.sh against fixture docs/ dirs and asserts exit status and output.
set -u
check="$(cd "$(dirname "$0")" && pwd)/check.sh"
fails=0
t() { # name, file content, expected status, expected output substring
  d=$(mktemp -d); mkdir "$d/docs"; printf '%s' "$2" > "$d/docs/x.md"
  out=$(cd "$d" && sh "$check" 2>&1); st=$?
  if [ "$st" = "$3" ] && printf '%s' "$out" | grep -qF "$4"; then echo "ok: $1"
  else echo "FAIL: $1 (status $st, output: $out)"; fails=1; fi
  rm -rf "$d"
}
t stub        '# Title
'        1 'empty doc: docs/x.md'
t blank-body  '# Title


  
'        1 'empty doc: docs/x.md'
t valid       '# Title

Body.
'        0 'docs check ok'
t no-heading  'Body only
'        1 "missing '# ' heading: docs/x.md"
exit "$fails"
