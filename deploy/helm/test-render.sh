#!/usr/bin/env bash
# Checks the chart without a cluster: `helm lint`, the message for each missing
# value, a render for each storage kind, and that no manifest holds a secret.
#
#   deploy/helm/test-render.sh
set -euo pipefail

cd "$(dirname "$0")"
# Nothing here asks a cluster. Should a command ever do, it finds none: the
# file does not exist unless test.sh made it, for its own cluster.
export KUBECONFIG="$PWD/test/.kubeconfig"
for var in $(compgen -v | grep '^HELM_KUBE' || true); do unset "$var"; done
OUT="$(mktemp -d)"
trap 'rm -r "$OUT"' EXIT

die() {
  echo "FAIL  $1" >&2
  exit 1
}
pass() { echo "PASS  $1"; }
render() { helm --kube-context kind-truso-quickstart template "${RELEASE:-truso}" truso --kube-version 1.34.0 "$@"; }
# The render with the options $2... fails, and its message holds $1.
refused() {
  local message="$1"
  shift
  if render "$@" >"$OUT/refused" 2>&1; then die "rendered, but '$message' was expected"; fi
  grep -qF -- "$message" "$OUT/refused" || die "'$message' was expected, not: $(cat "$OUT/refused")"
  pass "refused: $message"
}

# Each list adds the value that the one before it lacks.
kafka=(--set storage.kind=kafka --set storage.kafka.bootstrap=kafka:9092)
postgres=(--set storage.kind=postgres --set storage.postgres.existingSecret=db)
partitions=(--set node.partitions=6)
repository=(--set image.repository=my-node)
image=("${repository[@]}" --set image.tag=v1)
command=(--set node.command=starter-node)
types=(--set 'gateway.types={greeter,other}')
tokens=(--set gateway.tokens.existingSecret=tokens)
node=("${partitions[@]}" "${image[@]}" "${command[@]}")
all=("${node[@]}" "${types[@]}" "${tokens[@]}")

# ---------------------------------------------------------------- 1. missing
refused "storage.kind is required"
refused "storage.kafka.bootstrap is required" --set storage.kind=kafka
refused "storage.postgres.existingSecret is required" --set storage.kind=postgres
for storage in kafka postgres; do
  if [ "$storage" = kafka ]; then s=("${kafka[@]}"); else s=("${postgres[@]}"); fi
  refused "node.partitions is required" "${s[@]}"
  refused "image.repository is required" "${s[@]}" "${partitions[@]}"
done
refused "image.tag is required" "${kafka[@]}" "${partitions[@]}" "${repository[@]}"
refused "node.command is required" "${kafka[@]}" "${partitions[@]}" "${image[@]}"
refused "gateway.types is required" "${kafka[@]}" "${node[@]}"
refused "gateway.tokens.existingSecret is required" "${kafka[@]}" "${node[@]}" "${types[@]}"

# ------------------------------------------------------------------ 2. wrong
refused "/storage/kind" "${all[@]}" --set storage.kind=redis
refused "/node/partitions" "${kafka[@]}" "${all[@]}" --set node.partitions=0
refused "additional properties 'url' not allowed" "${postgres[@]}" "${all[@]}" \
  --set storage.postgres.url=postgres://u:made-up@db/truso
refused "node.env must not set TRUSO_POSTGRES_URL: use storage.postgres.existingSecret" \
  "${postgres[@]}" "${all[@]}" --set 'node.env[0].name=TRUSO_POSTGRES_URL' --set 'node.env[0].value=x'

for list in node.env gateway.env; do
  for name in ANTHROPIC_API_KEY SOME_TOKEN db_password; do
    refused "$list must not hold the value of $name" "${kafka[@]}" "${all[@]}" \
      --set "${list}[0].name=$name" --set "${list}[0].value=made-up"
  done
done
for secret in storage.postgres.existingSecret gateway.tokens.existingSecret; do
  refused "$secret must be the name of a Secret" "${postgres[@]}" "${all[@]}" \
    --set "$secret=postgres://u:made-up@db/truso"
  if grep -qF made-up "$OUT/refused"; then die "the message quotes what was pasted for $secret"; fi
done
refused "node.minReadySeconds must be longer than node.livenessTimeoutMs" "${postgres[@]}" "${all[@]}" \
  --set node.livenessTimeoutMs=45000
refused "chart requires kubeVersion: >=1.34.0-0" "${kafka[@]}" "${all[@]}" --kube-version 1.33.0
RELEASE=1st refused "the release name must start with a letter" "${kafka[@]}" "${all[@]}"

# --------------------------------------------------------- 3. lint and render
has() { grep -qF -- "$2" "$1" || die "no '$2' in $1: $(cat "$1")"; }
hasnt() { if grep -qF -- "$2" "$1"; then die "'$2' in $1"; fi; }
for storage in kafka postgres; do
  if [ "$storage" = kafka ]; then s=("${kafka[@]}"); else s=("${postgres[@]}"); fi
  helm --kube-context kind-truso-quickstart lint --strict truso "${s[@]}" "${all[@]}" >"$OUT/lint" 2>&1 ||
    die "helm lint: $(cat "$OUT/lint")"
  # Every optional object and field on.
  render "${s[@]}" "${all[@]}" --set podDisruptionBudget.enabled=true --set node.livenessTimeoutMs=6000000 --set node.minReadySeconds=6001 \
    --set node.livenessProbe.httpGet.path=/live --set node.agentName=greeter >"$OUT/$storage.yaml"
  for kind in StatefulSet Deployment Service ServiceAccount PodDisruptionBudget; do has "$OUT/$storage.yaml" "kind: $kind"; done
  has "$OUT/$storage.yaml" '"--types=greeter,other"'
  has "$OUT/$storage.yaml" 'value: "6000000"'
  has "$OUT/$storage.yaml" 'path: /live'
  has "$OUT/$storage.yaml" 'volumeClaimTemplates:'
  # The secrets are named, never held: no object that could hold one, and no
  # URL of a database anywhere, `command` and `args` included.
  for word in 'kind: Secret' 'kind: ConfigMap' 'postgres://' 'postgresql://' 'sha256' 'args:'; do
    hasnt "$OUT/$storage.yaml" "$word"
  done
  # Of the arguments, those of the gateway are the only ones.
  grep -E '^ +- (--|"--)' "$OUT/$storage.yaml" | sed -E 's/^ +- "?(--[a-z]+)=.*/\1/' | sort | xargs >"$OUT/options"
  [ "$(cat "$OUT/options")" = "--listen --tokens --types" ] || die "unexpected options: $(cat "$OUT/options")"
  pass "lint and render on $storage: no Secret, ConfigMap, database URL or token hash"
done
has "$OUT/kafka.yaml" 'value: "kafka:9092"'
hasnt "$OUT/kafka.yaml" TRUSO_POSTGRES
hasnt "$OUT/postgres.yaml" TRUSO_KAFKA
# Nodes and gateway, each from the Secret.
[ "$(grep -c -A1 'secretKeyRef:' "$OUT/postgres.yaml")" = 2 ] || die "the URL does not come from the Secret"
[ "$(grep -A3 'name: TRUSO_POSTGRES_URL' "$OUT/postgres.yaml" | grep -c 'secretKeyRef:')" = 2 ] ||
  die "TRUSO_POSTGRES_URL does not come from the Secret"
pass "TRUSO_POSTGRES_URL comes from the Secret, for the nodes and the gateway"

RELEASE=v1.2 render "${kafka[@]}" "${all[@]}" >"$OUT/dotted.yaml"
has "$OUT/dotted.yaml" 'name: v1-2-truso-gateway'
hasnt "$OUT/dotted.yaml" 'name: v1.2'
pass "a release name with a dot gives names without"
RELEASE=true render "${kafka[@]}" "${all[@]}" --set podDisruptionBudget.enabled=true >"$OUT/true.yaml"
has "$OUT/true.yaml" 'app.kubernetes.io/instance: "true"'
hasnt "$OUT/true.yaml" 'app.kubernetes.io/instance: true'
pass "a release named true gives labels that are strings"

# A certificate authority for PostgreSQL, and a key from a Secret.
cat >"$OUT/extra.yaml" <<'YAML'
node: &extra
  extraVolumes: [{ name: ca, secret: { secretName: postgres-ca } }]
  extraVolumeMounts: [{ name: ca, mountPath: /etc/postgres-ca, readOnly: true }]
  env: [{ name: SOME_API_KEY, valueFrom: { secretKeyRef: { name: keys, key: some } } }]
  envFrom: [{ secretRef: { name: more } }]
gateway: *extra
YAML
for persistence in true false; do
  render "${postgres[@]}" "${all[@]}" --set "node.persistence.enabled=$persistence" -f "$OUT/extra.yaml" >"$OUT/extra"
  for line in 'secretName: postgres-ca' 'mountPath: /etc/postgres-ca' 'name: SOME_API_KEY' 'name: more'; do
    [ "$(grep -cF -- "$line" "$OUT/extra")" = 2 ] || die "'$line' is not in the nodes and the gateway: $(cat "$OUT/extra")"
  done
done
pass "extra volumes, mounts and variables reach the nodes and the gateway"

render "${kafka[@]}" "${node[@]}" --set gateway.enabled=false --set node.persistence.enabled=false >"$OUT/least.yaml"
hasnt "$OUT/least.yaml" 'kind: Deployment'
hasnt "$OUT/least.yaml" 'volumeClaimTemplates:'
hasnt "$OUT/least.yaml" 'Probe:'
has "$OUT/least.yaml" 'emptyDir: {}'
pass "render without gateway and persistence: an emptyDir, no Deployment, no probe on nodes"
echo "OK    the chart renders"
