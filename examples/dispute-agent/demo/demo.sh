#!/usr/bin/env bash
# The dispute demo. Needs Docker with Compose 2.20 or later, and nothing else.
#
#   ./demo.sh <kafka|postgres> [--auto] [--llm scripted|anthropic|openai] [--big] [--keep]
#   ./demo.sh down
#
# A run builds the images, makes its tokens, starts the stack, runs the driver
# and removes everything it created but the images, the build cache and the
# timeline of act 7 in out/, which holds no cardholder data. The exit code is
# the driver's. It refuses to start over an earlier run's leftovers.
#
# The model is scripted unless --llm says otherwise. TRUSO_LLM in the caller's
# environment is ignored: a real model costs money, so only --llm chooses one.
#
# --llm anthropic needs ANTHROPIC_API_KEY; TRUSO_MODEL replaces the app's
# default model. --llm openai needs OPENAI_API_KEY, OPENAI_BASE_URL (such as
# https://api.openai.com/v1, as seen from a container) and TRUSO_MODEL. They
# are read from the environment and passed to the nodes by name. The demo
# prints none of the values but the model, and writes the key to no file of its
# own. Docker keeps it, though: it is part of the node containers' settings,
# on Docker's disk and in "docker inspect", until the containers are removed,
# which is at the end of the run, or with --keep at "./demo.sh down".
# The calls are billed to the key's owner.
#
# An LLM call without an answer after DEMO_LLM_TIMEOUT_S seconds, retries
# included, has failed, and its case is left to a person: 60 with a real LLM,
# 20 with the scripted one.
#
# For developing the demo: DEMO_SCRIPT=smoke.py runs that driver script instead;
# DEMO_LLM_MIXED=1 has the scripted LLM give some answers the app cannot use.

set -euo pipefail
# An inherited value could start both backends, or call a real, billed model.
unset COMPOSE_PROFILES TRUSO_LLM

here=$(cd "$(dirname "$0")" && pwd)
readonly here
readonly project=truso-demo
readonly label="label=com.docker.compose.project=$project"

usage() {
  echo "usage: $0 <kafka|postgres> [--auto] [--llm scripted|anthropic|openai] [--big] [--keep]" >&2
  echo "       $0 down" >&2
  exit 2
}

compose() {
  docker compose --project-name "$project" --file "$here/compose.yml" "$@"
}

# What exists of the project, one "kind name" per line.
leftovers() {
  docker ps --all --filter "$label" --format 'container {{.Names}}'
  docker volume ls --filter "$label" --format 'volume {{.Name}}'
  docker network ls --filter "$label" --format 'network {{.Name}}'
}

# Removes the project's containers, volumes and networks, and nothing else.
remove() {
  compose --progress quiet --profile kafka --profile postgres --profile v2 --profile driver \
    down --volumes --remove-orphans --timeout 10 || true
  # What compose.yml no longer describes is still found by the project's label.
  local id
  for id in $(docker ps --all --quiet --filter "$label"); do
    docker rm --force --volumes "$id" >/dev/null
  done
  for id in $(docker volume ls --quiet --filter "$label"); do
    docker volume rm "$id" >/dev/null
  done
  for id in $(docker network ls --quiet --filter "$label"); do
    docker network rm "$id" >/dev/null
  done
}

# Stops the run if anything of the project exists: nothing is reused.
refuse_leftovers() {
  local left
  left=$(leftovers)
  [ -z "$left" ] || {
    echo "demo: the compose project $project already exists, from an earlier run or one still running:"
    printf '%s\n' "$left" | sed 's/^/  /'
    echo "demo: nothing of it is reused. Remove it with:  $0 down"
    exit 1
  } >&2
}

need_docker() {
  command -v docker >/dev/null || { echo "demo: docker is not installed" >&2; exit 1; }
  docker info >/dev/null 2>&1 || { echo "demo: the Docker daemon does not answer" >&2; exit 1; }
  local version
  version=$(docker compose version --short 2>/dev/null) || version=
  if ! [[ ${version#v} =~ ^([0-9]+)\.([0-9]+) ]] ||
    ((BASH_REMATCH[1] < 2 || (BASH_REMATCH[1] == 2 && BASH_REMATCH[2] < 20))); then
    echo "demo: Docker Compose 2.20 or later is needed, found: ${version:-none}" >&2
    exit 1
  fi
}

# Stops the run if one of the variables is unset or empty. Names them all, and
# never expands to a value, so that not even "bash -x" shows one.
require() {
  local name missing=()
  for name in "$@"; do
    [ -n "${!name:+set}" ] || missing+=("$name")
  done
  [ ${#missing[@]} -eq 0 ] || {
    echo "demo: --llm $llm needs ${missing[*]} in the environment; nothing was started" >&2
    exit 1
  }
}

[ $# -ge 1 ] || usage
command=$1
shift

case $command in
  down)
    [ $# -eq 0 ] || usage
    need_docker
    remove
    left=$(leftovers)
    if [ -n "$left" ]; then
      printf 'demo: still there:\n%s\n' "$left" >&2
      exit 1
    fi
    echo "demo: nothing of the project $project is left"
    exit 0
    ;;
  kafka | postgres) ;;
  *) usage ;;
esac
backend=$command

auto=0
big=0
keep=0
llm=scripted
while [ $# -gt 0 ]; do
  case $1 in
    --auto) auto=1 ;;
    --big) big=1 ;;
    --keep) keep=1 ;;
    --llm)
      [ $# -ge 2 ] || usage
      llm=$2
      shift
      ;;
    *) usage ;;
  esac
  shift
done
case $llm in
  scripted | anthropic | openai) ;;
  *) usage ;;
esac
case $llm in
  scripted) ;;
  anthropic) require ANTHROPIC_API_KEY ;;
  openai)
    require OPENAI_API_KEY OPENAI_BASE_URL TRUSO_MODEL
    # A node refuses such a URL too, but may quote it in its log.
    if ! [[ $OPENAI_BASE_URL =~ ^https?://[^][:space:]@?#/]+(/[^][:space:]@?#]*)?$ ]]; then
      echo "demo: OPENAI_BASE_URL must be an http or https URL without credentials, query or" \
        "fragment (its value is not shown); nothing was started" >&2
      exit 1
    fi
    ;;
esac
# The nodes get the chosen provider's key and no other.
[ "$llm" = anthropic ] || unset ANTHROPIC_API_KEY
[ "$llm" = openai ] || unset OPENAI_API_KEY OPENAI_BASE_URL
case ${DEMO_LLM_MIXED:-0} in
  0) unset DEMO_LLM_MIXED ;;
  1)
    [ "$llm" = scripted ] || {
      echo "demo: DEMO_LLM_MIXED is for the scripted LLM only; nothing was started" >&2
      exit 1
    }
    echo "demo: a test run: the scripted LLM gives some answers the app cannot use"
    ;;
  *)
    echo "demo: DEMO_LLM_MIXED must be 1 or 0; nothing was started" >&2
    exit 1
    ;;
esac
if [ "$llm" = scripted ]; then
  # Short with late answers on purpose, so that no case has to wait for them.
  [ -z "${DEMO_LLM_MIXED:-}" ] || export DEMO_LLM_TIMEOUT_S=${DEMO_LLM_TIMEOUT_S:-10}
  export DEMO_LLM_TIMEOUT_S=${DEMO_LLM_TIMEOUT_S:-20}
else
  export DEMO_LLM_TIMEOUT_S=${DEMO_LLM_TIMEOUT_S:-60}
  # A real model takes seconds where the script takes none.
  export DEMO_TIME_FACTOR=${DEMO_TIME_FACTOR:-2}
  echo "demo: a real LLM: $llm, model ${TRUSO_MODEL:-the default of the app}"
fi
export DEMO_BACKEND=$backend
export TRUSO_LLM=$llm

need_docker
refuse_leftovers

echo "demo: building the images (the first build compiles Truso and takes several minutes)"
compose --profile "$backend" --profile driver build
# Another run may have started while this one built.
refuse_leftovers

# shellcheck disable=SC2329 # called by the EXIT trap
cleanup() {
  local status=$?
  # A second Ctrl-C must not stop the removal half way.
  trap '' INT TERM
  trap - EXIT
  if [ "$keep" -eq 1 ]; then
    echo "demo: --keep: the stack is left as it is. Remove it with:  $0 down"
    if [ "$llm" != scripted ]; then
      echo "demo: until then the API key stays in the settings of its containers"
    fi
  else
    echo "demo: removing the stack"
    # In a process group of its own (set -m): Ctrl-C does not reach it, and
    # compose would otherwise listen for it again.
    set -m
    remove </dev/null &
    wait $! || echo "demo: not all was removed; run:  $0 down" >&2
    set +m
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Made here so that it is the caller's, not root's.
mkdir -p "$here/out"
echo "demo: making this run's tokens"
compose --progress quiet run --rm --no-deps -T driver python -m demo.tokens

echo "demo: starting the stack on $backend with the $llm LLM"
compose --progress quiet --profile "$backend" up --detach \
  "$backend" world node-1 node-2 node-3 gateway tools portal
compose --progress quiet --profile "$backend" --profile v2 create node-1-v2 node-2-v2 node-3-v2

driver=(python)
if [ -n "${DEMO_SCRIPT:-}" ]; then
  driver+=("$DEMO_SCRIPT")
else
  driver+=(-m demo)
fi
driver+=(--backend "$backend" --llm "$llm")
[ "$auto" -eq 0 ] || driver+=(--auto)
[ "$big" -eq 0 ] || driver+=(--big)
[ "$keep" -eq 0 ] || driver+=(--keep)

# A terminal only when a presenter is there to press a key.
run=(run --rm --no-deps)
if [ "$auto" -eq 1 ] || [ ! -t 0 ]; then
  run+=(-T)
fi

status=0
compose --progress quiet --profile "$backend" "${run[@]}" driver "${driver[@]}" || status=$?
exit "$status"
