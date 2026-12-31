#!/usr/bin/env bash
# Checks that the pages show what is run and what is in the repository:
#
# - every command in a ```bash block of the pages is a line of quickstart.sh,
#   in the same order. Lines are compared whole, after joining lines continued
#   with `\`, squeezing spaces and writing `${NAME}` as `$NAME`;
# - every ```rust block follows a comment `<!-- <file>:<first>-<last> -->` and
#   equals those lines of that file.
#
#   site/tests/check-commands.sh [<page>...]    default: the two tested pages
#
# Runs none of the commands. Prints one line per page; exits 1 on any
# difference.
set -euo pipefail

cd "$(dirname "$0")/../.."
SCRIPT="${QUICKSTART_SCRIPT:-site/tests/quickstart.sh}"
if [ $# -eq 0 ]; then
  set -- site/content/quickstart.md site/content/first-agent.md
fi

# One command per line, normalised; blank lines and comments are left out.
normalise() {
  awk '
    { line = held $0; held = "" }
    line ~ /\\$/ { held = substr(line, 1, length(line) - 1) " "; next }
    {
      gsub(/[ \t]+/, " ", line)
      sub(/^ /, "", line)
      sub(/ $/, "", line)
      while (match(line, /\$\{[A-Za-z_][A-Za-z_0-9]*\}/))
        line = substr(line, 1, RSTART) substr(line, RSTART + 2, RLENGTH - 3) \
          substr(line, RSTART + RLENGTH)
      if (line != "" && line !~ /^#/) print line
    }'
}

# The lines inside the ```bash blocks of page $1.
bash_blocks() {
  awk '/^```/ { inside = ($0 == "```bash"); next } inside' "$1"
}

# Compares the commands of page $1 with the script; prints what differs.
check_commands() {
  awk -v page="$1" '
    NR == FNR { script[NR] = $0; known[$0] = 1; lines = NR; next }
    {
      count++
      for (i = at + 1; i <= lines && script[i] != $0; i++) {}
      if (i <= lines) { at = i; next }
      bad = 1
      print page ": " (($0 in known) ? "out of order" : "not in the script") ": " $0
    }
    END {
      if (!count) { print page ": no commands found"; exit 1 }
      exit bad
    }' <(normalise <"$SCRIPT") <(bash_blocks "$1" | normalise)
}

# Compares each quoted ```rust block of page $1 with the file it names.
check_quotes() {
  local page="$1" bad=0 line number=0 source="" block="" inside=false file first last
  while IFS= read -r line || [ -n "$line" ]; do
    number=$((number + 1))
    if $inside; then
      if [ "$line" != '```' ]; then
        block="$block$line"$'\n'
        continue
      fi
      inside=false
      if [[ "$source" =~ ^\<!--\ ([^:\ ]+):([0-9]+)-([0-9]+)\ --\>$ ]]; then
        file="${BASH_REMATCH[1]}" first="${BASH_REMATCH[2]}" last="${BASH_REMATCH[3]}"
        if [ ! -f "$file" ]; then
          echo "$page:$number: no file $file"
          bad=1
        elif [ "$block" != "$(sed -n "${first},${last}p" "$file")"$'\n' ]; then
          echo "$page:$number: the block above differs from $file:$first-$last"
          bad=1
        fi
      else
        echo "$page:$number: the block above does not name its source"
        bad=1
      fi
      source=""
    elif [[ "$line" == '```rust'* ]]; then
      inside=true
      block=""
    else
      # Only the line right before a block counts.
      source="$line"
    fi
  done <"$page"
  return "$bad"
}

status=0
for page in "$@"; do
  result=0
  check_commands "$page" || result=1
  check_quotes "$page" || result=1
  if [ "$result" = 0 ]; then
    echo "PASS  $page: $(bash_blocks "$page" | normalise | wc -l | tr -d ' ') commands, $(grep -c '^```rust' "$page" || true) quotes"
  else
    echo "FAIL  $page"
    status=1
  fi
done
exit "$status"
