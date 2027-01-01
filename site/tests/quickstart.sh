#!/usr/bin/env bash
# Runs every command of site/content/quickstart.md and first-agent.md against
# a real backend and checks what they print.
#
#   site/tests/quickstart.sh <kafka|postgres> [--show] [--down]
#
#   --show  print the output of each block of commands, as quoted in the pages
#   --down  at the end, remove the development storage and its data
#           (without it the storage keeps running)
#
# Prints one PASS or FAIL line per step with its seconds, and exits 0 only if
# every step passed. The steps have the numbers of the quickstart's sections.
#
# The commands in the `{ ... } >"$OUT/..."` groups are the pages' commands,
# letter for letter and in the same order: check-commands.sh compares them, in
# both directions. A line in a group that the pages do not have ends with
# `# script only`.
set -euo pipefail

usage() {
  echo "usage: $0 <kafka|postgres> [--show] [--down]" >&2
  exit 2
}

BACKEND="${1:-}"
case "$BACKEND" in kafka | postgres) shift ;; *) usage ;; esac
SHOW=false
DOWN=false
for arg in "$@"; do
  case "$arg" in
    --show) SHOW=true ;;
    --down) DOWN=true ;;
    *) usage ;;
  esac
done

cd "$(dirname "$0")/../.."
# Settings of the caller's shell must not change what is tested.
for var in $(compgen -v TRUSO_); do unset "$var"; done
unset CARGO_TARGET_DIR
export NO_COLOR=1

# The script's own output, for `finish`: it may run while a block of commands
# has its output redirected.
exec 8>&1 9>&2
OUT="$(mktemp -d)"
STEP=""
STEP_START=0
WATCHDOG=""
TIMED_OUT=false
COUNTER_PID=""
ECHO_PID=""
GATEWAY_PID=""
STARTER_PID=""

# Ends the step if it takes longer than $1 seconds. Bash acts on the signal
# only between two commands, or during its own `wait`. So this stops the
# `until` loops, whose commands are short. A command that takes too long is
# not stopped: the step fails when the command has ended, and a command that
# hangs forever hangs the script. Only a few are given a limit of their own
# (`--timeout`, `--retry`, `--max-time`); `cargo`, `docker compose up` and
# `truso send`, among others, are not.
watchdog() {
  local nap
  sleep "$1" &
  nap=$!
  # shellcheck disable=SC2064 # the pid of now
  trap "kill $nap 2>/dev/null; exit 0" TERM
  wait "$nap"
  kill -USR1 $$
}

# step <number> <title> <time limit in seconds>
step() {
  STEP="$1 $2"
  STEP_START=$SECONDS
  watchdog "$3" &
  WATCHDOG=$!
}

# passed <what was checked>
passed() {
  kill "$WATCHDOG" 2>/dev/null || true
  wait "$WATCHDOG" 2>/dev/null || true
  echo "PASS  step $STEP: $1 ($((SECONDS - STEP_START)) s)"
  STEP=""
}

die() {
  echo "error: $1" >&2
  exit 1
}

# shown <block>: with --show, the block's output without the temp directory.
shown() {
  if $SHOW; then
    echo "--- $1"
    sed "s#$TRUSO_TMP#\$TRUSO_TMP#g" "$OUT/$1"
  fi
}

# same <what> <expected> <actual>
same() {
  [ "$2" = "$3" ] || die "$1: expected:
$2
got:
$3"
}

# killed <pid>: checks that this child ended by SIGKILL (128 + 9).
killed() {
  local status=0
  wait "$1" 2>/dev/null || status=$?
  [ "$status" = 137 ] || die "process $1 ended with status $status, not by SIGKILL"
}

# Runs on every way out: stops what this script started (its own children,
# by pid) and removes its temporary files.
finish() {
  local status=$? pid pids
  trap - EXIT
  trap '' INT TERM HUP USR1
  set +e
  exec 1>&8 2>&9
  if [ -n "$STEP" ]; then
    [ "$status" -ne 0 ] || status=1
    $TIMED_OUT && echo "error: the step took too long" >&2
    echo "FAIL  step $STEP ($((SECONDS - STEP_START)) s)"
    for file in "$OUT/${STEP%% *}"-* "${TRUSO_TMP:-$OUT}"/*.log; do
      if [ -s "$file" ]; then
        echo "--- end of $(basename "$file")" >&2
        tail -n 5 "$file" >&2
      fi
    done
  fi
  pids="$(jobs -pr)"
  for pid in $pids; do kill "$pid" 2>/dev/null; done
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    [ -z "$(jobs -pr)" ] && break
    sleep 1
  done
  for pid in $(jobs -pr); do kill -9 "$pid" 2>/dev/null; done
  wait 2>/dev/null
  rm -r "$OUT"
  if [ -n "${TRUSO_TMP:-}" ] && [ -d "$TRUSO_TMP" ]; then rm -r "$TRUSO_TMP"; fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
trap 'TIMED_OUT=true; exit 1' USR1

listening() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

# Stops, changing nothing, if storage cannot be started without getting in
# the way of a container or process that is not ours.
preflight() {
  local container port services holder project
  if [ "$BACKEND" = kafka ]; then
    container=truso-kafka port=9092
  else
    container=truso-postgres-dev port=54329
  fi
  docker info >/dev/null 2>&1 || die "Docker does not answer; is it running?"
  services="$(docker ps -a --filter label=com.docker.compose.project=truso-dev \
    --format '{{.Label "com.docker.compose.service"}}' | grep -vxE 'kafka|postgres|redpanda' || true)"
  [ -z "$services" ] || die "the Compose project truso-dev has services that are not in deploy/docker-compose.yml: $services"
  if docker inspect "$container" >/dev/null 2>&1; then
    project="$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container")"
    [ "$project" = truso-dev ] || die "a container $container exists outside the Compose project truso-dev; see the comment at the top of deploy/docker-compose.yml"
  fi
  holder="$(docker ps --filter "publish=$port" --format '{{.Names}}')"
  if [ -n "$holder" ] && [ "$holder" != "$container" ]; then
    die "port $port is taken by the container $holder, which is not ours; stop it yourself or use the other backend"
  fi
  if [ -z "$holder" ] && listening "$port"; then
    die "port $port is taken by another program"
  fi
  if listening 8080; then die "port 8080, for the gateway, is taken"; fi
}
preflight

# ---------------------------------------------------------------- 2. storage
step 2 "start storage ($BACKEND)" 600
# shellcheck disable=SC2155 # as in the page
{
  export TRUSO_TMP="$(mktemp -d)"
  export AGENT="demo-$(date +%s)"
  export TRUSO_PARTITIONS=4
  export TRUSO_LIVENESS_TIMEOUT_MS=6000
}
if [ "$BACKEND" = kafka ]; then
  {
    docker compose -p truso-dev -f deploy/docker-compose.yml up -d
    until docker exec truso-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:9092 > /dev/null 2>&1; do sleep 1; done
    export TRUSO_STORAGE=kafka
    export TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9092
  } >"$OUT/2-storage" 2>&1
else
  {
    docker compose -p truso-dev -f deploy/docker-compose.yml up -d --wait postgres
    export TRUSO_STORAGE=postgres
    export TRUSO_POSTGRES_URL=postgres://truso:truso-dev@127.0.0.1:54329/truso
  } >"$OUT/2-storage" 2>&1
fi
shown 2-storage
passed "it answers"

# ------------------------------------------------------------------ 3. build
step 3 "build" 3600
{
  cargo build --release -p counter -p echo-llm -p starter -p truso-cli
} >"$OUT/3-build" 2>&1
shown 3-build
passed "four release binaries"

# -------------------------------------------------- 4. run the counter agent
step 4 "run the counter" 180
{
  TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
  COUNTER_PID=$!
  until ./target/release/truso owners counter > /dev/null 2>&1; do sleep 1; done
} >"$OUT/4-node" 2>&1
{
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":1}}'
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":2}}'
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":3}}'
} >"$OUT/4-send" 2>&1
{
  ./target/release/truso outputs counter --agent "$AGENT" --max 3 --timeout 60
} >"$OUT/4-outputs" 2>&1
shown 4-send
shown 4-outputs
# The outputs of a block without their journal positions: agent and payload.
payloads() { awk '{ print $1, $3 }' "$OUT/$1"; }
# The lines `<agent> {"value":<n>}` for each n given.
values() { for n in "$@"; do echo "$AGENT {\"value\":$n}"; done; }
[ "$(grep -c '^sent partition=[0-9]* offset=[0-9]*$' "$OUT/4-send")" = 3 ] || die "three sends expected"
same "outputs" "$(values 1 3 6)" "$(payloads 4-outputs)"
passed "3 commands, outputs 1, 3, 6"

# ------------------------------------------------------- 5. kill the counter
step 5 "kill -9 the counter and start it again" 240
{
  kill -9 "$COUNTER_PID"
  KILLED=$SECONDS # script only
  killed "$COUNTER_PID" # script only
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":4}}'
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":5}}'
  ./target/release/truso send counter "$AGENT" '{"Add":{"amount":6}}'
} >"$OUT/5-send" 2>&1
[ -n "$(find "$TRUSO_TMP/counter" -name state.redb)" ] ||
  die "the killed node has no local copy of its state"
{
  rm -r "$TRUSO_TMP/counter"
} >"$OUT/5-remove" 2>&1
{
  TRUSO_STATE_DIR="$TRUSO_TMP/counter" ./target/release/counter > "$TRUSO_TMP/counter.log" 2>&1 &
  COUNTER_PID=$!
  STARTED=$SECONDS # script only
  ./target/release/truso outputs counter --agent "$AGENT" --max 6 --timeout 60
  ARRIVED=$SECONDS # script only
} >"$OUT/5-outputs" 2>&1
{
  ./target/release/truso outputs counter --agent "$AGENT" --timeout 5
} >"$OUT/5-again" 2>&1
{
  ./target/release/truso journal counter "$AGENT"
} >"$OUT/5-journal" 2>&1
shown 5-send
shown 5-outputs
shown 5-again
shown 5-journal
# The node says what it rebuilt the agent's partition from: the 9 records of
# the first three commands at least, read from the journal.
partition="$(sed -n '1s/^sent partition=\([0-9]*\) .*/\1/p' "$OUT/5-send")"
recovered="$(grep "partition recovered .* partition=$partition " "$TRUSO_TMP/counter.log" | head -n 1)"
replayed="$(echo "$recovered" | sed -n 's/.* replayed=\([0-9]*\) .*/\1/p')"
[ "${replayed:-0}" -ge 9 ] || die "the partition was not rebuilt from the journal: $recovered"
[ "$(grep -c '^sent ' "$OUT/5-send")" = 3 ] || die "three sends expected"
same "outputs after the restart" "$(values 1 3 6 10 15 21)" "$(payloads 5-outputs)"
same "outputs read again" "$(cat "$OUT/5-outputs")" "$(cat "$OUT/5-again")"
same "journal" \
  "$(for i in 1 2 3 4 5 6; do echo "$((3 * i - 2)) InputReceived
$((3 * i - 1)) Event
$((3 * i)) OutputEmitted"; done)" \
  "$(awk '{ print $1, $2 }' "$OUT/5-journal")"
passed "$replayed journal records replayed; 6 outputs, none missing, none twice; the 6th $((ARRIVED - STARTED)) s after the restart, $((ARRIVED - KILLED)) s after the kill"

# --------------------------------------------------- 6. kill during LLM call
step 6 "kill -9 during an LLM call" 240
{
  export TRUSO_FAKE_LLM_DELAY_MS=3000
  TRUSO_STATE_DIR="$TRUSO_TMP/echo-llm" ./target/release/echo-llm > "$TRUSO_TMP/echo-llm.log" 2>&1 &
  ECHO_PID=$!
  until ./target/release/truso owners echo-llm > /dev/null 2>&1; do sleep 1; done
} >"$OUT/6-node" 2>&1
{
  ./target/release/truso send echo-llm "$AGENT" '{"Ask":{"text":"Are you still there?"}}'
  until ./target/release/truso journal echo-llm "$AGENT" | grep -q LlmIntent; do sleep 0.2; done
  kill -9 "$ECHO_PID"
  killed "$ECHO_PID" # script only
} >"$OUT/6-kill" 2>&1
{
  ./target/release/truso journal echo-llm "$AGENT"
} >"$OUT/6-pending" 2>&1
shown 6-kill
shown 6-pending
kinds() { awk '{ print $1, $2 }' "$OUT/$1"; }
same "journal while the call is pending" "1 InputReceived
2 LlmIntent" "$(kinds 6-pending)"
{
  TRUSO_STATE_DIR="$TRUSO_TMP/echo-llm" ./target/release/echo-llm > "$TRUSO_TMP/echo-llm.log" 2>&1 &
  ECHO_PID=$!
  STARTED=$SECONDS # script only
  ./target/release/truso outputs echo-llm --agent "$AGENT" --max 1 --timeout 60
  ARRIVED=$SECONDS # script only
} >"$OUT/6-output" 2>&1
{
  ./target/release/truso outputs echo-llm --agent "$AGENT" --timeout 5
  ./target/release/truso journal echo-llm "$AGENT"
} >"$OUT/6-journal" 2>&1
shown 6-output
shown 6-journal
same "answer" "$AGENT seq=6 {\"answer\":\"echo: Are you still there?\"}" "$(cat "$OUT/6-output")"
same "answer read again, then the journal" "$(cat "$OUT/6-output")
1 InputReceived
2 LlmIntent
3 InputReceived
4 LlmResult
5 Event
6 OutputEmitted" "$(head -n 1 "$OUT/6-journal"; tail -n +2 "$OUT/6-journal" | awk '{ print $1, $2 }')"
passed "intent without a result after the kill; then one result and one answer, $((ARRIVED - STARTED)) s after the restart"

# ------------------------------------------------------------------- 7. HTTP
step 7 "the same over HTTP" 120
{
  ./target/release/truso gateway --insecure-no-auth --types counter --listen 127.0.0.1:8080 > "$TRUSO_TMP/gateway.log" 2>&1 &
  GATEWAY_PID=$!
  curl -sf --retry 30 --retry-delay 1 --retry-connrefused -o /dev/null http://127.0.0.1:8080/readyz
} >"$OUT/7-gateway" 2>&1
{
  curl -s -w '\n' -H 'Content-Type: application/json' -d '{"Add":{"amount":7}}' "http://127.0.0.1:8080/v1/types/counter/agents/$AGENT/commands?wait=output"
} >"$OUT/7-send" 2>&1
{
  curl -s -w '\n' "http://127.0.0.1:8080/v1/types/counter/agents/$AGENT/outputs?limit=2"
} >"$OUT/7-outputs" 2>&1
shown 7-send
shown 7-outputs
grep -q '"status":"accepted".*"payload":{"value":28}' "$OUT/7-send" || die "the answer has no output 28"
numbers() { grep -oE '"value":[0-9]+' "$1" | cut -d: -f2 | xargs; }
same "first page of the outputs" "1 3" "$(numbers "$OUT/7-outputs")"
grep -q '"more":true' "$OUT/7-outputs" || die "the first page says there is no more"
curl -q -s --noproxy '*' --max-time 30 "http://127.0.0.1:8080/v1/types/counter/agents/$AGENT/outputs" >"$OUT/7-all"
same "all outputs over HTTP" "1 3 6 10 15 21 28" "$(numbers "$OUT/7-all")"
passed "sent 7, got 28; 7 outputs listed"

# ---------------------------------------------- the page first-agent.md
step 8 "first agent: test and run the starter" 1800
{
  TRUSO_TEST_STORAGE="$TRUSO_STORAGE" cargo test -p starter
} >"$OUT/8-test" 2>&1
{
  TRUSO_STATE_DIR="$TRUSO_TMP/starter" ./target/release/starter-node > "$TRUSO_TMP/starter.log" 2>&1 &
  STARTER_PID=$!
  until ./target/release/truso owners greeter > /dev/null 2>&1; do sleep 1; done
} >"$OUT/8-node" 2>&1
{
  ./target/release/truso send greeter "$AGENT" '{"greet": "ada"}'
  ./target/release/truso outputs greeter --agent "$AGENT" --max 1 --timeout 60
  ./target/release/truso journal greeter "$AGENT"
} >"$OUT/8-run" 2>&1
shown 8-test
shown 8-run
grep -q 'test result: ok. 5 passed; 0 failed; 0 ignored' "$OUT/8-test" || die "5 passed tests expected"
grep -qF "$AGENT seq=7 {\"name\":\"ada\",\"count\":1,\"greeting\":\"echo: Write a one-line greeting for ada.\"}" "$OUT/8-run" ||
  die "no greeting for ada"
{
  kill "$STARTER_PID"
} >"$OUT/8-stop" 2>&1
wait "$STARTER_PID" || die "the starter did not stop cleanly"
passed "5 tests; one greeting"

# --------------------------------------------------------------- 9. clean up
step 9 "stop the processes" 120
{
  kill "$GATEWAY_PID" "$ECHO_PID" "$COUNTER_PID"
  wait "$GATEWAY_PID" "$ECHO_PID" "$COUNTER_PID"
} >"$OUT/9-stop" 2>&1
for pid in "$GATEWAY_PID" "$ECHO_PID" "$COUNTER_PID"; do
  if kill -0 "$pid" 2>/dev/null; then die "process $pid still runs"; fi
done
for node in counter echo-llm; do
  grep -q "runner stopped" "$TRUSO_TMP/$node.log" || die "$node did not stop cleanly"
done
{
  rm -r "$TRUSO_TMP"
} >>"$OUT/9-stop" 2>&1
passed "none left; both nodes stopped cleanly"
if $DOWN; then
  step 9 "remove the storage" 120
  {
    docker compose -p truso-dev -f deploy/docker-compose.yml --profile postgres down -v
  } >"$OUT/9-down" 2>&1
  left="$(docker ps -a --filter label=com.docker.compose.project=truso-dev --format '{{.Names}}' | grep -vx truso-redpanda || true)"
  [ -z "$left" ] || die "still there: $left"
  passed "containers and data removed"
fi
echo "OK    quickstart on $BACKEND: every step passed ($SECONDS s)"
