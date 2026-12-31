#!/usr/bin/env bash
# Checks the chart on a local kind cluster: installs it with the image of
# examples/starter and a test storage, sends 20 commands through the gateway,
# kills a node with SIGKILL, sends 20 more, and checks that the other node takes
# over and that each command's output is there exactly once. Then it rolls out a
# storage that cannot be reached, and checks that a node keeps working.
#
#   deploy/helm/test.sh <kafka|postgres>
#   deploy/helm/test.sh --delete-cluster
#
# It makes the kind cluster truso-quickstart if there is none and keeps it for
# the next run; --delete-cluster removes it. Everything else is in the namespace
# truso-test, which it removes at the end. It has a kubeconfig of its own,
# test/.kubeconfig, and neither reads nor changes yours. The cluster has kind's
# default Kubernetes, or that of the node image in TRUSO_KIND_IMAGE. The chart
# refuses one before 1.34.
set -euo pipefail
# A caller's `bash -x` would print the token.
set +x

usage() {
  echo "usage: $0 <kafka|postgres> | --delete-cluster" >&2
  exit 2
}
[ $# = 1 ] || usage
case "$1" in kafka | postgres | --delete-cluster) ;; *) usage ;; esac
BACKEND="$1"

die() {
  echo "error: $1" >&2
  exit 1
}

cd "$(dirname "$0")/../.."
CLUSTER=truso-quickstart
CONTEXT=kind-truso-quickstart
# A command that lacked its flags would find no cluster but this one.
export KUBECONFIG="$PWD/deploy/helm/test/.kubeconfig"
# Helm prefers some of these to the kubeconfig.
for var in $(compgen -v | grep -E '^(HELM_KUBE|KUBE_?CONTEXT$)' || true); do
  [ "$var=${!var}" = "$var=$CONTEXT" ] || die "$var is set; this test uses the context $CONTEXT only"
done
unset HELM_NAMESPACE HELM_DRIVER KIND_CLUSTER_NAME KIND_EXPERIMENTAL_PROVIDER
# Where kind would make the cluster: DOCKER_HOST, or else the Docker context.
docker_host="${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}"
[[ "$docker_host" == unix://* ]] || die "Docker is at $docker_host; this test uses a local one, at a unix socket, only"
echo "context $CONTEXT, kubeconfig $KUBECONFIG"

if [ "$BACKEND" = --delete-cluster ]; then
  kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
  rm -f "$KUBECONFIG" "$KUBECONFIG.lock"
  exit
fi

NAMESPACE=truso-test
IMAGE=truso-deploy/starter:test
LIVENESS_MS=6000
# The LLM is slow, so that the kill finds calls without an answer.
LLM_DELAY_MS=2000
AGENTS=10
VICTIM=truso-node-1
KUBECTL=(kubectl --context "$CONTEXT" --namespace "$NAMESPACE")
HELM=(helm --kube-context "$CONTEXT" --namespace "$NAMESPACE")
OUT="$(mktemp -d)"
MADE_NAMESPACE=false
FORWARD=
FOLLOW=
CORDONED=
# Set before a failure whose diagnostics would show a secret.
QUIET=false

pass() { echo "PASS  $1 ($SECONDS s)"; }

# Ends the background process $1.
end() {
  [ -n "$1" ] || return 0
  kill "$1" 2>/dev/null || true
  wait "$1" 2>/dev/null || true
}

# Runs on every way out: removes what this run made, but the cluster.
finish() {
  local status=$?
  trap - EXIT
  trap '' INT TERM HUP
  set +e
  end "$FORWARD"
  end "$FOLLOW"
  if [ -n "$CORDONED" ]; then "${KUBECTL[@]}" uncordon "$CORDONED" >/dev/null; fi
  if $MADE_NAMESPACE; then
    if [ "$status" -ne 0 ] && ! $QUIET; then
      "${KUBECTL[@]}" get pods,pvc -o wide >&2
      "${KUBECTL[@]}" get events --sort-by=.lastTimestamp 2>&1 | tail -n 15 >&2
      for pod in $("${KUBECTL[@]}" get pods -o name); do
        echo "--- $pod" >&2
        "${KUBECTL[@]}" logs "$pod" --tail 15 >&2
      done
    fi
    "${HELM[@]}" uninstall truso --ignore-not-found --wait >"$OUT/uninstall" 2>&1 || { cat "$OUT/uninstall" >&2; status=1; }
    "${KUBECTL[@]}" delete namespace "$NAMESPACE" --timeout 120s >"$OUT/delete" 2>&1 || { cat "$OUT/delete" >&2; status=1; }
  fi
  rm -r "$OUT"
  if [ "$status" = 0 ]; then
    echo "OK    the chart on $BACKEND ($SECONDS s); the cluster stays: $0 --delete-cluster"
  else
    echo "FAIL  the chart on $BACKEND ($SECONDS s)"
  fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

# -------------------------------------------------------------- 1. the cluster
docker info >/dev/null 2>&1 || die "Docker does not answer; is it running?"
if [ -n "$(kind get nodes --name "$CLUSTER" 2>/dev/null)" ]; then
  [ "${TRUSO_KIND_IMAGE:-}" = "" ] || [ "$(docker inspect --format '{{.Config.Image}}' "$CLUSTER-control-plane")" = "$TRUSO_KIND_IMAGE" ] ||
    die "the cluster there is not of $TRUSO_KIND_IMAGE; remove it with $0 --delete-cluster"
  kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG" >"$OUT/kind" 2>&1 || { cat "$OUT/kind" >&2; die "no kubeconfig"; }
else
  kind create cluster --name "$CLUSTER" ${TRUSO_KIND_IMAGE:+--image "$TRUSO_KIND_IMAGE"} --kubeconfig "$KUBECONFIG" --wait 180s >"$OUT/kind" 2>&1 ||
    { cat "$OUT/kind" >&2; die "the cluster did not start"; }
fi
server="$(kubectl --context "$CONTEXT" config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
[[ "$server" =~ ^https://(127\.0\.0\.1|localhost):[0-9]+$ ]] || die "$CONTEXT is at $server, which is not this machine"
"${KUBECTL[@]}" wait --for=condition=Ready node --all --timeout 120s >/dev/null
if "${KUBECTL[@]}" get namespace "$NAMESPACE" >/dev/null 2>&1; then
  die "the namespace $NAMESPACE exists, from a run that was cut off; remove it with $0 --delete-cluster"
fi
pass "cluster $CLUSTER at $server, Kubernetes $("${KUBECTL[@]}" get nodes -o jsonpath='{.items[0].status.nodeInfo.kubeletVersion}')"

# Every time, so that it is of this code: Docker's cache makes it quick.
if ! docker build --progress=plain -f deploy/Dockerfile \
  --build-arg PACKAGE=starter --build-arg BIN=starter-node -t "$IMAGE" . >"$OUT/build" 2>&1; then
  tail -n 30 "$OUT/build" >&2
  die "the image build failed"
fi
kind load docker-image "$IMAGE" --name "$CLUSTER" >"$OUT/load" 2>&1 || { cat "$OUT/load" >&2; die "the image was not loaded"; }
pass "image $IMAGE built and loaded"

# --------------------------------------------------- 2. the storage, the secrets
MADE_NAMESPACE=true
"${KUBECTL[@]}" create namespace "$NAMESPACE" >/dev/null
# The log driver: the token is not to be kept in a container log.
pair="$(docker run --rm --log-driver none --entrypoint truso "$IMAGE" gateway token)"
TOKEN="$(sed -n 's/^token: //p' <<<"$pair")"
SHA256="$(sed -n 's/^sha256: //p' <<<"$pair")"
unset pair
[ -n "$TOKEN" ] && [ -n "$SHA256" ] || die "no token"
PASSWORD="$(openssl rand -hex 24)"
# On standard input, as a command line is in the process list; and `create`,
# as `apply` would keep a copy in an annotation.
"${KUBECTL[@]}" create -f - >/dev/null <<EOF
apiVersion: v1
kind: Secret
metadata: { name: storage }
stringData:
  password: "$PASSWORD"
  url: "postgres://truso:$PASSWORD@postgres:5432/truso"
---
apiVersion: v1
kind: Secret
metadata: { name: gateway-tokens }
stringData:
  tokens.toml: |
    [[token]]
    name = "test"
    sha256 = "$SHA256"
    roles = ["send", "read"]
    types = ["greeter"]
EOF
"${KUBECTL[@]}" apply -l "storage=$BACKEND" -f deploy/helm/test/kind-storage.yaml >/dev/null
"${KUBECTL[@]}" rollout status "deployment/$BACKEND" --timeout 400s >/dev/null || die "$BACKEND did not start"
pass "$BACKEND runs"

# --------------------------------------------------------------- 3. the chart
case "$BACKEND" in
kafka) storage=(--set storage.kafka.bootstrap=kafka:9092) ;;
postgres) storage=(--set storage.postgres.existingSecret=storage) ;;
esac
INSTALLED=$SECONDS
"${HELM[@]}" install truso deploy/helm/truso \
  --set "storage.kind=$BACKEND" "${storage[@]}" \
  --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
  --set node.command=starter-node --set node.partitions=6 --set node.livenessTimeoutMs="$LIVENESS_MS" \
  --set 'node.env[0].name=TRUSO_FAKE_LLM_DELAY_MS' --set-string "node.env[0].value=$LLM_DELAY_MS" \
  --set 'gateway.types={greeter}' --set gateway.tokens.existingSecret=gateway-tokens \
  --set podDisruptionBudget.enabled=true >"$OUT/notes" 2>&1 || { cat "$OUT/notes" >&2; die "helm install failed"; }
"${KUBECTL[@]}" rollout status deployment/truso-gateway --timeout 300s >/dev/null || die "the gateway is not ready"
restarts="$("${KUBECTL[@]}" get pods -l app.kubernetes.io/component=gateway -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}')"
pass "installed; the gateway was ready after $((SECONDS - INSTALLED)) s and $restarts restarts"

# `<partition>  <node>  <address>` of each partition, `<node>` being the pod's
# name and the process id, 1.
owners() { "${KUBECTL[@]}" exec deployment/truso-gateway -- truso owners greeter; }
# The partitions of node $1 in the file $2, one per line.
partitions_of() { awk -v node="$1-1" '$2 == node { print $1 }' "$2"; }
# Waits until both nodes own partitions, all 6 together.
shared() {
  local deadline=$((SECONDS + 90))
  until owners >"$OUT/owners" 2>/dev/null && [ "$(wc -l <"$OUT/owners")" -eq 6 ] &&
    [ -n "$(partitions_of truso-node-0 "$OUT/owners")" ] && [ -n "$(partitions_of truso-node-1 "$OUT/owners")" ]; do
    [ "$SECONDS" -lt "$deadline" ] || die "the nodes do not share the partitions: $(cat "$OUT/owners")"
    sleep 1
  done
}
shared

# What the pods' security settings come to, as the kernel shows it.
for target in "$VICTIM" deployment/truso-gateway; do
  # shellcheck disable=SC2016 # expanded in the container
  "${KUBECTL[@]}" exec "$target" -- bash -c '
    id -u; id -G
    awk "/^(NoNewPrivs|CapEff|CapBnd|Seccomp):/ { print \$1, \$2 }" /proc/1/status
    if touch /probe 2>/dev/null; then echo "root is writable"; else echo "root is read-only"; fi' >"$OUT/security"
  printf '%s\n' 10001 10001 'CapEff: 0000000000000000' 'CapBnd: 0000000000000000' 'NoNewPrivs: 1' 'Seccomp: 2' 'root is read-only' |
    sort >"$OUT/expected"
  sort "$OUT/security" | diff "$OUT/expected" - >&2 || die "$target does not run as it should"
done
"${KUBECTL[@]}" exec "$VICTIM" -- test -e /data/state/greeter || die "no state in /data/state"
pass "node and gateway: uid and gid 10001, no capability, no new privileges, seccomp, read-only root; state in /data/state"

# port-forward takes a free local port and says which.
"${KUBECTL[@]}" port-forward --address 127.0.0.1 service/truso-gateway :8080 >"$OUT/forward" 2>&1 &
FORWARD=$!
deadline=$((SECONDS + 30))
until PORT="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$OUT/forward")" && [ -n "$PORT" ]; do
  [ "$SECONDS" -lt "$deadline" ] || die "no port-forward: $(cat "$OUT/forward")"
  sleep 0.2
done
URL="http://127.0.0.1:$PORT"
# curl with the token, which it reads from standard input: its command line
# is in the process list. Not by way of a proxy, nor with your ~/.curlrc.
api() {
  printf 'header = "Authorization: Bearer %s"\n' "$TOKEN" | curl -q -sSf --noproxy '*' --max-time 30 --config - "$@"
}
status="$(curl -q -s --noproxy '*' -o /dev/null -w '%{http_code}' --max-time 10 "$URL/v1/types/greeter/agents/agent-0/outputs")"
[ "$status" = 401 ] || die "a request without a token got $status, not 401"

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
# How many lines of the file $1 are on a partition of the victim as of the kill.
on_victim() { awk 'NR == FNR { p[$1]; next } $1 in p' "$OUT/killed" "$1" | wc -l | xargs; }
on_node() { docker exec "$CLUSTER-control-plane" "$@"; }
uid_of() { "${KUBECTL[@]}" get pod "$1" --ignore-not-found -o jsonpath='{.metadata.uid}'; }

send 1 20
owners >"$OUT/owners"
partitions_of "$VICTIM" "$OUT/owners" >"$OUT/killed"
old="$(uid_of "$VICTIM")"
"${KUBECTL[@]}" logs --follow "$VICTIM" >"$OUT/victim-log" 2>&1 &
FOLLOW=$!
deadline=$((SECONDS + 30))
until grep -q 'partition recovered' "$OUT/victim-log"; do
  [ "$SECONDS" -lt "$deadline" ] || die "the log of $VICTIM is not followed: $(cat "$OUT/victim-log")"
  sleep 0.1
done
container="$(on_node crictl ps -q --label io.kubernetes.pod.name="$VICTIM" \
  --label io.kubernetes.pod.namespace="$NAMESPACE" --label io.kubernetes.container.name=node)"
[[ "$container" =~ ^[0-9a-f]+$ ]] || die "not one container of $VICTIM: $container"
pid="$(on_node crictl inspect "$container" | jq -r .info.pid)"
[ "$(on_node cat "/proc/$pid/comm")" = starter-node ] || die "$pid is not the node of $VICTIM"
# No new pod until the other node has taken over: it would take the partitions
# back itself.
CORDONED="$CLUSTER-control-plane"
"${KUBECTL[@]}" cordon "$CORDONED" >/dev/null
KILLED=$SECONDS
# `kubectl delete --force` alone is no kill: the kubelet still sends SIGTERM, on
# which a node leaves in good order. A SIGKILL alone has the kubelet start the
# container again at once. So the process is stopped, and does nothing more; the
# pod deleted; and the process killed, if the kubelet has not done it.
on_node kill -STOP "$pid"
"${KUBECTL[@]}" delete pod "$VICTIM" --grace-period=0 --force >"$OUT/kill" 2>&1 || die "$(cat "$OUT/kill")"
on_node kill -KILL "$pid" 2>/dev/null || true
if on_node test -e "/proc/$pid/exe"; then sleep 1; fi
if on_node test -e "/proc/$pid/exe"; then die "$VICTIM still runs"; fi
read_outputs "$OUT/at-kill"
send 21 40
[ "$(grep -c '"status":"stored"' "$OUT/sent")" = 40 ] || die "not every command was stored: $(cat "$OUT/sent")"
grep -oE '"partition":[0-9]+' "$OUT/sent" | cut -d: -f2 >"$OUT/sent-to"
first="$(head -n 20 "$OUT/sent-to" >"$OUT/first" && on_victim "$OUT/first")"
second="$(tail -n 20 "$OUT/sent-to" >"$OUT/second" && on_victim "$OUT/second")"
[ "$first" -gt 0 ] && [ "$second" -gt 0 ] || die "no command went to a partition of $VICTIM"
answered="$(on_victim "$OUT/at-kill")"
[ "$answered" -lt "$first" ] || die "$VICTIM had answered everything before it was killed"
pass "20 commands, SIGKILL of $VICTIM, 20 commands; $first and $second of them for its partitions, $answered of those answered at the kill"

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
sleep 10
read_outputs "$OUT/outputs"
for i in $(seq 1 40); do
  n="$(grep -cE "^[0-9]+ person-$i\$" "$OUT/outputs" || true)"
  [ "$n" = 1 ] || die "command person-$i has $n outputs, not 1"
done
[ "$(wc -l <"$OUT/outputs" | xargs)" = 40 ] || die "outputs that no command asked for: $(cat "$OUT/outputs")"
end "$FOLLOW"
FOLLOW=
if grep -q 'runner stopped' "$OUT/victim-log"; then die "$VICTIM stopped gracefully; it was to be killed"; fi
[ "$("${KUBECTL[@]}" get pod "$VICTIM" -o jsonpath='{.status.phase} {.spec.nodeName}')" = "Pending " ] ||
  die "$VICTIM runs again; it was not to before the takeover"
owners >"$OUT/owners"
[ "$(partitions_of truso-node-0 "$OUT/owners" | wc -l | xargs)" = 6 ] || die "truso-node-0 does not own every partition: $(cat "$OUT/owners")"
pass "40 outputs, one for each command; the last one was there $TAKEOVER s after the kill (liveness timeout $LIVENESS_MS ms); truso-node-0 owns all 6 partitions"

# ------------------------------------- 6. the StatefulSet replaced the pod
"${KUBECTL[@]}" uncordon "$CORDONED" >/dev/null
CORDONED=
"${KUBECTL[@]}" rollout status statefulset/truso-node --timeout 90s >/dev/null || die "the StatefulSet is not whole"
new="$(uid_of "$VICTIM")"
[ -n "$new" ] && [ "$new" != "$old" ] || die "$VICTIM was not replaced"
shared
# The owner map does not tell the new node from the old one, whose name it has.
"${KUBECTL[@]}" logs "$VICTIM" >"$OUT/log"
grep -q 'partition recovered' "$OUT/log" || die "the new $VICTIM took no partition"
read_outputs "$OUT/again"
[ "$(sort "$OUT/outputs")" = "$(sort "$OUT/again")" ] || die "the outputs changed when $VICTIM came back"
pass "a new $VICTIM owns partitions; the outputs are the same 40"

# ----------------------------- 7. a rollout to a storage that is not there
# Port 1 refuses connections.
case "$BACKEND" in
kafka) bad=(--set storage.kafka.bootstrap=127.0.0.1:1) ;;
postgres)
  "${KUBECTL[@]}" create secret generic nowhere --from-literal=url=postgres://127.0.0.1:1/truso >/dev/null
  bad=(--set storage.postgres.existingSecret=nowhere)
  ;;
esac
kept="$(uid_of truso-node-0)"
new="$(uid_of "$VICTIM")"
"${HELM[@]}" upgrade truso deploy/helm/truso --reuse-values "${bad[@]}" >"$OUT/upgrade" 2>&1 || { cat "$OUT/upgrade" >&2; die "helm upgrade failed"; }
# The rollout first waits until every node has run for node.minReadySeconds.
deadline=$((SECONDS + 90))
until uid="$(uid_of "$VICTIM")" && [ -n "$uid" ] && [ "$uid" != "$new" ]; do
  [ "$SECONDS" -lt "$deadline" ] || die "the rollout did not replace $VICTIM"
  sleep 1
done
# Twice the default of node.minReadySeconds.
sleep 90
[ "$(uid_of truso-node-0)" = "$kept" ] || die "the rollout went on to truso-node-0"
exits="$("${KUBECTL[@]}" get pod "$VICTIM" -o jsonpath='{.status.containerStatuses[0].restartCount}')"
[ "$exits" -gt 0 ] || die "$VICTIM did not exit"
# Through the old gateway, which stays as the new one does not get ready.
"${KUBECTL[@]}" get pod -l app.kubernetes.io/component=gateway -o name >"$OUT/gateways"
[ "$(wc -l <"$OUT/gateways" | xargs)" = 2 ] || die "2 gateway pods expected: $(cat "$OUT/gateways")"
api -H 'Content-Type: application/json' -d '{"greet":"person-41"}' \
  "$URL/v1/types/greeter/agents/agent-0/commands?wait=output" >"$OUT/during"
grep -q 'person-41' "$OUT/during" || die "no output during the rollout: $(cat "$OUT/during")"
"${HELM[@]}" rollback truso 1 >"$OUT/rollback" 2>&1 || { cat "$OUT/rollback" >&2; die "helm rollback failed"; }
# Kubernetes does not replace a pod that never became available by itself.
"${KUBECTL[@]}" delete pod "$VICTIM" --wait=false >/dev/null
"${KUBECTL[@]}" rollout status statefulset/truso-node --timeout 240s >/dev/null || die "the rollback did not end"
"${KUBECTL[@]}" rollout status deployment/truso-gateway --timeout 120s >/dev/null || die "the gateway did not come back"
shared
pass "a rollout to a storage that is not there stops at $VICTIM, which exited $exits times in 90 s; truso-node-0 still answers; helm rollback and the deletion of the pod mend it"

# ------------------------------------------------ 8. no secret where it shows
# Whether standard input has the token, its hash or the password. They are
# given to grep in a file descriptor, not as arguments.
has_secret() { grep -qF -f <(printf '%s\n%s\n%s\n' "$TOKEN" "$SHA256" "$PASSWORD"); }
# The check itself: the Secret is where the password has to be.
"${KUBECTL[@]}" get secret storage -o jsonpath='{.data.password}' | base64 -d >"$OUT/password"
has_secret <"$OUT/password" || die "the search for secrets does not find the password in its Secret"
"${KUBECTL[@]}" get statefulsets,deployments,replicasets,pods,services,configmaps,serviceaccounts,events -o yaml >"$OUT/objects"
if has_secret <"$OUT/objects"; then QUIET=true; die "a secret in an object that is not a Secret"; fi
if has_secret <"$OUT/notes"; then die "a secret in the notes"; fi
pods=0
for pod in $("${KUBECTL[@]}" get pods -l app.kubernetes.io/instance=truso -o name); do
  "${KUBECTL[@]}" logs "$pod" >"$OUT/log"
  "${KUBECTL[@]}" logs "$pod" --previous >>"$OUT/log" 2>/dev/null || true
  if has_secret <"$OUT/log"; then QUIET=true; die "a secret in the log of $pod"; fi
  pods=$((pods + 1))
done
[ "$pods" = 3 ] || die "3 pods expected, not $pods"
pass "no token, token hash or password in an object that is not a Secret, in the notes or in the log of the 3 pods"
