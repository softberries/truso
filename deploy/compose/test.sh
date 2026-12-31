#!/usr/bin/env bash
# Checks the Compose stack: builds the image of examples/starter, starts the
# stack, sends 20 commands through the gateway, kills a node with SIGKILL,
# sends 20 more, and checks that each command's output is there exactly once.
#
#   deploy/compose/test.sh <kafka|postgres>
#
# It uses the Compose project truso-deploy, as the README does, and removes it
# with its volumes at the end. So it refuses to run, changing nothing, if that
# project has containers or volumes, or if `.env`, `node.env` or `tokens.toml`
# exists.
set -euo pipefail
# A caller's `bash -x` would print the token.
set +x

usage() {
  echo "usage: $0 <kafka|postgres>" >&2
  exit 2
}
[ $# = 1 ] || usage
BACKEND="$1"
case "$BACKEND" in kafka | postgres) ;; *) usage ;; esac

cd "$(dirname "$0")/../.."
# Compose prefers the caller's variables to those of `.env`.
for var in $(compgen -v | grep -E '^(TRUSO_|COMPOSE_|POSTGRES_)'); do unset "$var"; done

PROJECT=truso-deploy
IMAGE=truso-deploy/starter:test
ENV_FILE=deploy/compose/.env
NODE_ENV_FILE=deploy/compose/node.env
TOKENS_FILE=deploy/compose/tokens.toml
LIVENESS_MS=6000
# The LLM is slow, so that the kill finds calls without an answer.
LLM_DELAY_MS=2000
AGENTS=10
OUT="$(mktemp -d)"
WROTE_FILES=false
STARTED=false

dc() { docker compose -p "$PROJECT" -f deploy/compose/compose.yml "$@"; }

# What there is of the project: containers, volumes and networks.
leftovers() {
  docker ps -a --filter "label=com.docker.compose.project=$PROJECT" --format 'container {{.Names}}'
  docker volume ls --filter "label=com.docker.compose.project=$PROJECT" --format 'volume {{.Name}}'
  docker network ls --filter "label=com.docker.compose.project=$PROJECT" --format 'network {{.Name}}'
}

die() {
  echo "error: $1" >&2
  exit 1
}

pass() { echo "PASS  $1 ($SECONDS s)"; }

# Runs on every way out: removes what this run made.
finish() {
  local status=$? left
  trap - EXIT
  trap '' INT TERM HUP
  set +e
  if $STARTED; then
    if [ "$status" -ne 0 ]; then
      dc ps -a >&2
      dc logs --no-color --tail 15 node-1 node-2 gateway >&2
    fi
    if ! dc --profile kafka --profile postgres down -v >"$OUT/down" 2>&1; then
      cat "$OUT/down" >&2
      status=1
    fi
    left="$(leftovers)"
    if [ -n "$left" ]; then
      echo "error: still there: $left" >&2
      status=1
    fi
  fi
  if $WROTE_FILES; then rm -f "$ENV_FILE" "$NODE_ENV_FILE" "$TOKENS_FILE"; fi
  rm -r "$OUT"
  if [ "$status" = 0 ]; then
    echo "OK    the Compose stack on $BACKEND ($SECONDS s)"
  else
    echo "FAIL  the Compose stack on $BACKEND ($SECONDS s)"
  fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

# ------------------------------------------------ nothing of the user's there
docker info >/dev/null 2>&1 || die "Docker does not answer; is it running?"
there="$(leftovers)"
[ -z "$there" ] || die "the project $PROJECT exists already; this test would remove it: $there"
for file in "$ENV_FILE" "$NODE_ENV_FILE" "$TOKENS_FILE"; do
  [ ! -e "$file" ] || die "$file exists; this test would overwrite it"
done
listening() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
# Not 8080, the default: other things use it.
PORT=18080
while listening "$PORT"; do PORT=$((PORT + 1)); done
URL="http://127.0.0.1:$PORT"

# ---------------------------------------------------------------- 1. the image
if ! docker build --progress=plain -f deploy/Dockerfile \
  --build-arg PACKAGE=starter --build-arg BIN=starter-node -t "$IMAGE" . >"$OUT/build" 2>&1; then
  tail -n 30 "$OUT/build" >&2
  die "the image build failed"
fi
[ "$(docker run --rm --entrypoint id "$IMAGE" -u)" = 10001 ] || die "the image does not run as uid 10001"
pass "image built, runs as uid 10001"

# ------------------------------------------------------ 2. settings and token
WROTE_FILES=true
# The log driver: the token is not to be kept in a container log.
pair="$(docker run --rm --log-driver none --entrypoint truso "$IMAGE" gateway token)"
TOKEN="$(sed -n 's/^token: //p' <<<"$pair")"
SHA256="$(sed -n 's/^sha256: //p' <<<"$pair")"
unset pair
[ -n "$TOKEN" ] && [ -n "$SHA256" ] || die "no token"
PASSWORD="$(openssl rand -hex 24)"
cat >"$TOKENS_FILE" <<EOF
[[token]]
name = "test"
sha256 = "$SHA256"
roles = ["send", "read"]
types = ["greeter"]
EOF
# The gateway, uid 10001, reads it, whatever the caller's umask.
chmod 644 "$TOKENS_FILE"
# `.env` is the shipped example, with only the values changed that this run
# needs. A variable that the example does not have, set or in a comment, is an
# error. Builtins only: the password is not to be in the process list.
(umask 077 && cp deploy/compose/.env.example "$ENV_FILE")
# setting <variable> <value>
setting() {
  local line text="" found=false
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      "$1="* | "#$1="*) line="$1=$2" found=true ;;
    esac
    text="$text$line"$'\n'
  done <"$ENV_FILE"
  $found || die ".env.example has no $1"
  printf '%s' "$text" >"$ENV_FILE"
}
setting TRUSO_IMAGE "$IMAGE"
setting TRUSO_GATEWAY_PORT "$PORT"
setting COMPOSE_PROFILES "$BACKEND"
setting TRUSO_STORAGE "$BACKEND"
setting POSTGRES_PASSWORD "$PASSWORD"
setting TRUSO_LIVENESS_TIMEOUT_MS "$LIVENESS_MS"
# The marker stands for an LLM key.
(umask 077 && cat >"$NODE_ENV_FILE") <<EOF
TRUSO_FAKE_LLM_DELAY_MS=$LLM_DELAY_MS
NODE_ONLY_MARKER=not-a-key
EOF
services="$(dc config --services | sort | xargs)"
[ "$services" = "$(printf '%s\n' gateway node-1 node-2 "$BACKEND" | sort | xargs)" ] ||
  die "unexpected services: $services"

# --------------------------------------------------------------- 3. the stack
# curl with the token, which it reads from standard input: its command line
# is in the process list. Not by way of a proxy, nor with your ~/.curlrc.
api() {
  printf 'header = "Authorization: Bearer %s"\n' "$TOKEN" | curl -q -sSf --noproxy '*' --max-time 30 --config - "$@"
}
# `<partition>  <node>  <address>` of each partition, `<node>` being the host
# name and the process id.
owners() { dc exec -T gateway truso owners greeter; }
# The partitions of node $1 in the file $2, one per line.
partitions_of() { awk -v node="$1-1" '$2 == node { print $1 }' "$2"; }

STARTED=true
dc up -d >"$OUT/up" 2>&1 || { cat "$OUT/up" >&2; die "the stack did not start"; }
deadline=$((SECONDS + 180))
until curl -q -sf --noproxy '*' -o /dev/null --max-time 5 "$URL/readyz"; do
  [ "$SECONDS" -lt "$deadline" ] || die "the gateway is not ready"
  sleep 1
done
until owners >"$OUT/owners" 2>/dev/null && [ "$(wc -l <"$OUT/owners")" -eq 6 ] &&
  [ -n "$(partitions_of node-1 "$OUT/owners")" ] && [ -n "$(partitions_of node-2 "$OUT/owners")" ]; do
  [ "$SECONDS" -lt "$deadline" ] || die "the nodes do not share the partitions: $(cat "$OUT/owners")"
  sleep 1
done
status="$(curl -q -s --noproxy '*' -o /dev/null -w '%{http_code}' --max-time 10 "$URL/v1/types/greeter/agents/agent-0/outputs")"
[ "$status" = 401 ] || die "a request without a token got $status, not 401"
pass "stack up on port $PORT; node-1 owns $(partitions_of node-1 "$OUT/owners" | wc -l | xargs) partitions, node-2 $(partitions_of node-2 "$OUT/owners" | wc -l | xargs)"

# --------------------------------------- 4. 20 commands, a kill, 20 commands
# Sends the commands $1 to $2. Command i greets `person-<i>`, a name of its
# own, and goes to agent i mod AGENTS. The key makes a repeated request
# harmless.
send() {
  local i
  for i in $(seq "$1" "$2"); do
    api --retry 5 --retry-all-errors -H 'Content-Type: application/json' -H "Idempotency-Key: person-$i" \
      -d "{\"greet\":\"person-$i\"}" "$URL/v1/types/greeter/agents/agent-$((i % AGENTS))/commands" >>"$OUT/sent"
    echo >>"$OUT/sent"
  done
}
# The outputs of all agents into the file $1, one line per output:
# `<partition> <name greeted>`.
read_outputs() {
  local a
  : >"$1"
  for a in $(seq 0 $((AGENTS - 1))); do
    api "$URL/v1/types/greeter/agents/agent-$a/outputs?limit=1000" >"$OUT/page"
    grep -q '"more":false' "$OUT/page" || die "agent-$a has more outputs than one page"
    { grep -oE '"partition":[0-9]+|"payload":\{"name":"[^"]*"' "$OUT/page" || true; } |
      sed -E 's/^"partition":([0-9]+)$/\1/; s/^"payload":\{"name":"(.*)"$/\1/' | paste -d' ' - - >>"$1"
  done
}
# How many lines of the file $1 are on a partition of node-2 as of the kill.
on_node_2() { awk 'NR == FNR { p[$1]; next } $1 in p' "$OUT/killed" "$1" | wc -l | xargs; }

send 1 20
owners >"$OUT/owners"
partitions_of node-2 "$OUT/owners" >"$OUT/killed"
victim="$(dc ps -q node-2)"
[ -n "$victim" ] || die "node-2 is not running"
docker kill "$victim" >/dev/null
KILLED=$SECONDS
read_outputs "$OUT/at-kill"
send 21 40
[ "$(grep -c '"status":"stored"' "$OUT/sent")" = 40 ] || die "not every command was stored: $(cat "$OUT/sent")"
grep -oE '"partition":[0-9]+' "$OUT/sent" | cut -d: -f2 >"$OUT/sent-to"
first="$(head -n 20 "$OUT/sent-to" >"$OUT/first" && on_node_2 "$OUT/first")"
second="$(tail -n 20 "$OUT/sent-to" >"$OUT/second" && on_node_2 "$OUT/second")"
[ "$first" -gt 0 ] && [ "$second" -gt 0 ] || die "no command went to a partition of node-2"
answered="$(on_node_2 "$OUT/at-kill")"
[ "$answered" -lt "$first" ] || die "node-2 had answered everything before it was killed"
pass "20 commands, SIGKILL of node-2, 20 commands; $first and $second of them for partitions of node-2, $answered of those answered at the kill"

# ---------------------------------------------------- 5. each output, once
deadline=$((SECONDS + 180))
while :; do
  read_outputs "$OUT/outputs"
  [ "$(cut -d' ' -f2 "$OUT/outputs" | sort -u | wc -l)" -lt 40 ] || break
  [ "$SECONDS" -lt "$deadline" ] || die "outputs missing: $(wc -l <"$OUT/outputs") lines"
  sleep 0.5
done
TAKEOVER=$((SECONDS - KILLED))
# Longer than the liveness timeout and an LLM call, for a second output of a
# command to show up.
SETTLE=10
sleep "$SETTLE"
read_outputs "$OUT/outputs"
for i in $(seq 1 40); do
  n="$(grep -cE "^[0-9]+ person-$i\$" "$OUT/outputs" || true)"
  [ "$n" = 1 ] || die "command person-$i has $n outputs, not 1"
done
[ "$(wc -l <"$OUT/outputs" | xargs)" = 40 ] || die "outputs that no command asked for: $(cat "$OUT/outputs")"
[ "$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$victim")" = "exited 137" ] ||
  die "node-2 did not end by SIGKILL, or runs again"
owners >"$OUT/owners"
[ "$(partitions_of node-1 "$OUT/owners" | wc -l | xargs)" = 6 ] || die "node-1 does not own every partition: $(cat "$OUT/owners")"
pass "40 outputs, one for each command; the last one was there $TAKEOVER s after the kill (liveness timeout $LIVENESS_MS ms); node-1 owns all 6 partitions"

# ------------------------------------------- 6. the killed node comes back
dc up -d >"$OUT/up" 2>&1 || { cat "$OUT/up" >&2; die "node-2 did not start again"; }
deadline=$((SECONDS + 60))
until owners >"$OUT/owners" 2>/dev/null && [ -n "$(partitions_of node-2 "$OUT/owners")" ]; do
  [ "$SECONDS" -lt "$deadline" ] || die "node-2 got no partition back"
  sleep 1
done
# Recovery, or an LLM call made again, may put out something late.
sleep "$SETTLE"
read_outputs "$OUT/again"
[ "$(sort "$OUT/outputs")" = "$(sort "$OUT/again")" ] || die "the outputs changed when node-2 came back"
pass "node-2 is back and owns partitions; the outputs are the same 40"

# ------------------------------------------------ 7. no secret where it shows
# Whether standard input has the token or the password. They are given to grep
# in a file descriptor, not as arguments.
has_secret() { grep -qF -f <(printf '%s\n%s\n' "$TOKEN" "$PASSWORD"); }
# The check itself: the environment is where the password has to be.
docker inspect --format '{{json .Config.Env}}' "$(dc ps -q node-1)" >"$OUT/environment"
has_secret <"$OUT/environment" || die "the search for secrets does not find the password in node-1's environment"
for service in node-1 node-2 gateway; do
  docker inspect --format '{{json .Config.Env}}' "$(dc ps -q "$service")" >"$OUT/environment"
  found=no
  if grep -q NODE_ONLY_MARKER "$OUT/environment"; then found=yes; fi
  case "$service:$found" in
    node-?:yes | gateway:no) ;;
    *) die "a variable of node.env in the environment of $service: $found" ;;
  esac
done
pass "the variables of node.env are in the environment of both nodes and not in the gateway's"
containers=0
for id in $(dc ps -aq); do
  name="$(docker inspect --format '{{.Name}}' "$id")"
  docker inspect --format '{{json .Path}} {{json .Args}} {{json .Config.Entrypoint}} {{json .Config.Cmd}}' "$id" >"$OUT/command"
  echo "      ${name#/}: $(cat "$OUT/command")"
  if has_secret <"$OUT/command"; then die "a secret in the command of $name"; fi
  docker logs "$id" >"$OUT/log" 2>&1
  if has_secret <"$OUT/log"; then die "a secret in the log of $name"; fi
  containers=$((containers + 1))
done
[ "$containers" = 4 ] || die "4 containers expected, not $containers"
docker history --no-trunc "$IMAGE" >"$OUT/history"
if has_secret <"$OUT/history"; then die "a secret in the image's history"; fi
pass "no token and no password in the command or log of the 4 containers, nor in the image's history"
