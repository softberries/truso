#!/usr/bin/env bash
# Checks that the pages show what is run and what is in the repository:
#
# - every command in a ```bash block of the pages is a line of quickstart.sh,
#   in the same order;
# - every command in a `{ ... }` group of quickstart.sh is in the pages, as
#   many times as in the script, unless the line ends with `# script only`;
# - a block of the pages is ```bash, ```text or ```rust: a command in any other
#   one would go unchecked;
# - every ```rust block follows a comment `<!-- <file>:<first>-<last> -->` and
#   equals those lines of that file.
#
# Commands are compared as whole lines, after joining lines continued with
# `\`, squeezing spaces and writing `${NAME}` as `$NAME`.
#
#   site/tests/check-commands.sh [<directory with the pages>]
#
# The default directory is site/content. Runs none of the commands. Exits 1 on
# any difference.
set -euo pipefail

PAGES="$(cd "${1:-$(dirname "$0")/../content}" && pwd)"
cd "$(dirname "$0")/../.."
SCRIPT="${QUICKSTART_SCRIPT:-site/tests/quickstart.sh}"
NAMES="quickstart.md first-agent.md"
# In a variable, because bash and the C library read a quoted or escaped `<`
# in a pattern in different ways.
SOURCE_PATTERN='^<!-- ([^: ]+):([0-9]+)-([0-9]+) -->$'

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

# The lines of the script's groups that the pages must have.
groups() {
  awk '
    /^ *\{$/ { inside = 1; next }
    /^ *\}( *>.*)?$/ { inside = 0 }
    inside && !/# script only$/' "$SCRIPT"
}

# Prints the blocks of page $1 that are none of bash, text and rust.
check_fences() {
  awk -v page="$2" '
    /^[ \t]*(```|~~~)/ {
      if (open) { open = 0; next }
      open = 1
      if ($0 !~ /^```(bash|text|rust)$/) {
        print page ":" NR ": only ```bash, ```text and ```rust blocks are checked: " $0
        bad = 1
      }
    }
    END { exit bad }' "$1"
}

# Compares the commands of page $1, named $2, with the script.
check_commands() {
  awk -v page="$2" '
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

# Compares the commands of the script's groups with those of all pages.
check_script() {
  awk '
    NR == FNR { shown[$0]++; next }
    { ran[$0]++; count++ }
    END {
      if (!count) { print "script: no commands found"; exit 1 }
      for (line in ran)
        if (ran[line] != shown[line] + 0) {
          print "script: " ran[line] " times in the script, " shown[line] + 0 " in the pages: " line
          bad = 1
        }
      exit bad
    }' <(for name in $NAMES; do bash_blocks "$PAGES/$name"; done | normalise) <(groups | normalise)
}

# Compares each quoted ```rust block of page $1, named $2, with its source.
check_quotes() {
  local page="$2" bad=0 line number=0 source="" block="" inside=false file first last
  while IFS= read -r line || [ -n "$line" ]; do
    number=$((number + 1))
    if $inside; then
      if [ "$line" != '```' ]; then
        block="$block$line"$'\n'
        continue
      fi
      inside=false
      if [[ "$source" =~ $SOURCE_PATTERN ]]; then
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
  done <"$1"
  return "$bad"
}

status=0
for name in $NAMES; do
  page="$PAGES/$name"
  result=0
  check_fences "$page" "$name" || result=1
  check_commands "$page" "$name" || result=1
  check_quotes "$page" "$name" || result=1
  if [ "$result" = 0 ]; then
    echo "PASS  $name: $(bash_blocks "$page" | normalise | wc -l | tr -d ' ') commands, $(grep -c '^```rust' "$page" || true) quotes"
  else
    echo "FAIL  $name"
    status=1
  fi
done
if check_script; then
  echo "PASS  script: the pages show its $(groups | normalise | wc -l | tr -d ' ') commands"
else
  echo "FAIL  script"
  status=1
fi
exit "$status"
