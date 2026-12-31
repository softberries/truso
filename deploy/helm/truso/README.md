# A Helm chart for Truso

Runs your node image as a StatefulSet and `truso gateway`, from the same image, as a Deployment. The storage, a Kafka
cluster or a PostgreSQL database, is yours: the chart does not install one. The commands are for the root of the
repository.

It needs Kubernetes 1.34 or later, and Helm refuses to install it on an older one: see "Rollouts".

| Object | What it is |
|---|---|
| StatefulSet `<name>-node` | Your node binary, 2 pods by default. They share the partitions of the agent type |
| Service `<name>-node` | Headless, required by the StatefulSet. It has no port: the nodes open none |
| Deployment and Service `<name>-gateway` | The HTTP gateway, plain HTTP with bearer tokens |
| ServiceAccount `<name>` | Of both, without a token: neither talks to the Kubernetes API |
| PodDisruptionBudget `<name>-node` | Only with `podDisruptionBudget.enabled` |

`<name>` is the release's name, followed by `-truso` if it does not contain `truso`.

## Install

1. Build the image and push it to a registry that the cluster can pull from. It holds your node binary and the `truso`
   CLI:

   ```sh
   docker build -f deploy/Dockerfile --build-arg PACKAGE=starter --build-arg BIN=starter-node -t <registry>/starter-node:v1 .
   docker push <registry>/starter-node:v1
   ```

2. Make a token for the gateway. This prints it, this once, and its SHA-256. The token is for the caller:

   ```sh
   docker run --rm --log-driver none <registry>/starter-node:v1 truso gateway token
   ```

   Put the hash in a file `tokens.toml`, and the file in a Secret:

   ```toml
   [[token]]
   name = "my-app"
   sha256 = "<the sha256 line>"
   roles = ["send", "read"]   # of send, read, reply, erase, admin; none includes another
   types = ["greeter"]        # or ["*"]
   ```

   ```sh
   kubectl create secret generic truso-tokens --from-file=tokens.toml
   ```

3. For PostgreSQL, put the connection URL in a Secret, from a file with the line
   `url=postgres://<user>:<password>@<host>:5432/<database>` rather than from the command line. The server has to be
   PostgreSQL 17 or later: a node refuses an older one:

   ```sh
   kubectl create secret generic truso-postgres --from-env-file=<the file>
   ```

4. Install, on Kafka:

   ```sh
   helm install truso deploy/helm/truso \
     --set image.repository=<registry>/starter-node --set image.tag=v1 \
     --set node.command=starter-node --set node.partitions=6 \
     --set storage.kind=kafka --set storage.kafka.bootstrap=<host:port> \
     --set 'gateway.types={greeter}' --set gateway.tokens.existingSecret=truso-tokens
   ```

   On PostgreSQL the storage line is
   `--set storage.kind=postgres --set storage.postgres.existingSecret=truso-postgres`.

The gateway exits until the nodes have set up every type it serves, and Kubernetes restarts it, so a few restarts at
the first installation are normal. In 20 runs of `test.sh` on Kubernetes 1.35, with the image and a running storage
already on the cluster's machine, it was ready 12 to 14 s after `helm install`, after 2 restarts; in one on 1.34, 26 s. Kubernetes waits longer before each restart, up
to 5 minutes, so it can be late if the nodes take long to start, for example to pull the image.

## Values

A missing required value fails the rendering with a message that names it. A name that the chart does not know is
refused too, and so is a release name that does not start with a letter.

| Value | Default | Meaning |
|---|---|---|
| `image.repository` | required | Your image |
| `image.tag` | required | A string: a tag of digits needs `--set-string` |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | As in a pod: `[{name: my-registry}]` |
| `node.command` | required | The node binary in the image |
| `node.replicas` | `2` | Nodes. More than there are partitions leaves some without work |
| `node.partitions` | required | Partitions of the agent type. Fixed once it is set up: a node does not start with another number |
| `node.agentName` | binary's own | The agent type's name in the storage |
| `node.persistence.enabled` | `true` | A volume claim for each pod's state directory; else an `emptyDir` |
| `node.persistence.size` | `1Gi` | Cannot be changed with `helm upgrade`, like all three: Kubernetes fixes a StatefulSet's claims |
| `node.persistence.storageClass` | cluster's default | |
| `node.env`, `node.envFrom` | `[]` | More variables, as in a container. See "Security" for keys |
| `node.extraVolumes`, `node.extraVolumeMounts` | `[]` | As a pod's `volumes` and a container's `volumeMounts` |
| `node.resources` | `{}` | |
| `node.livenessTimeoutMs` | 45 s on Kafka, 10 s on PostgreSQL | How long a node may be silent before others take over its partitions |
| `node.minReadySeconds` | `45` | How long a new pod has to run before a rollout replaces the next. See "Rollouts" |
| `node.terminationGracePeriodSeconds` | `30` | How long a node may take to leave. See "When a node dies" |
| `node.livenessProbe`, `node.readinessProbe` | `{}` | See "No probes on the nodes" |
| `storage.kind` | required | `kafka` or `postgres` |
| `storage.kafka.bootstrap` | required for `kafka` | `host:port[,host:port...]` |
| `storage.postgres.existingSecret` | required for `postgres` | The Secret with the connection URL. The chart takes the URL from nowhere else |
| `storage.postgres.urlKey` | `url` | The URL's key in it |
| `storage.postgres.schema` | `truso` | The schema of Truso's tables |
| `gateway.enabled` | `true` | |
| `gateway.replicas` | `1` | Gateways do not depend on each other |
| `gateway.types` | required with the gateway | The agent types served, by their names in the storage |
| `gateway.tokens.existingSecret` | required with the gateway | The Secret with the tokens file |
| `gateway.tokens.key` | `tokens.toml` | The file's key in it |
| `gateway.service.type`, `gateway.service.port` | `ClusterIP`, `8080` | |
| `gateway.env`, `gateway.envFrom`, `gateway.extraVolumes`, `gateway.extraVolumeMounts` | `[]` | As those of `node` |
| `gateway.resources` | `{}` | |
| `podDisruptionBudget.enabled` | `false` | At most one node pod is evicted at a time |
| `podSecurityContext`, `securityContext` | see "Security" | Of the node and gateway pods, and of their containers |

The chart sets the variables that `examples/starter/src/main.rs` reads: `TRUSO_STORAGE`, `TRUSO_KAFKA_BOOTSTRAP` or
`TRUSO_POSTGRES_URL` and `TRUSO_POSTGRES_SCHEMA`, `TRUSO_PARTITIONS`, `TRUSO_AGENT_NAME`, `TRUSO_LIVENESS_TIMEOUT_MS`
and `TRUSO_STATE_DIR` (`/data/state`). Your binary has to read them too.

## When a node dies

The other nodes take over its partitions once it has been silent for the liveness timeout, rebuild their agents and go
on. The default is 45 s on Kafka and 10 s on PostgreSQL. `node.livenessTimeoutMs` sets it: a lower value takes over
sooner, and also takes a slow node for a dead one sooner. Kafka brokers refuse less than 6000 unless
`group.min.session.timeout.ms` is changed.

In `test.sh`, with 6000 ms, a node was killed with SIGKILL while it had commands to answer, and no pod replaced it until
the other node had taken over. The last of the 40 outputs was there 10 to 13 s after the kill on Kafka (6 runs) and
8 s on PostgreSQL (4 runs), 2 s of an LLM call included.
An LLM call that was pending may be made again (more than once after several crashes or takeovers); its answer is
journaled and delivered once.

A pod that Kubernetes stops, for a rollout, a drain or `kubectl delete pod`, gets SIGTERM, and its node leaves the group
by itself, so nothing waits for the timeout. Of 36 such stops on Kafka 35 took up to 1.1 s, and one,
during a rebalance, 5.2 s. It takes longer in two cases, and `node.terminationGracePeriodSeconds` should be above both; a node that is
not done by then is killed, and its partitions wait for the timeout:

- A node that is taking over partitions finishes that first, however long the replay takes.
- A node on PostgreSQL that cannot reach the database gives up after about twice the liveness timeout.

`kubectl delete pod` can hang although the pod is long replaced. It then waits for a deletion that it has missed, as the
new pod has the old one's name; this is a race in `kubectl` (seen with 1.35) and more likely with several pods at once.
`kubectl get pods` shows the new pod: end the command, or use `--wait=false`.

Do not delete a node pod with `--force` while its machine may still run it: the StatefulSet then starts a second pod of
the same name.

## The state directory

Each node keeps a local copy of its partitions' state in `/data/state`. The truth is in the storage. A node that finds
its copy after a restart resumes from it and replays only the newer journal records. Without it, it rebuilds from the
last snapshots, if there are any, and the journal. So losing a volume costs replay time, not data, and
`node.persistence.enabled=false` is a choice of speed, not of safety. A node that takes over a partition it had no copy
of rebuilds it in the same way.

Uninstalling the chart or lowering `node.replicas` keeps the volume claims, `state-<name>-node-<n>`.

## No probes on the nodes

A node opens no port, so the chart has nothing to ask and declares no probe. Kubernetes restarts a node that exits, but
does not notice one that hangs; the storage does, and gives its partitions to another. A pod counts as ready as soon as
its container runs, whether or not the node owns partitions yet.

To have probes, serve a health endpoint in your node binary and set `node.livenessProbe` and `node.readinessProbe` to
probes as in a container.

The gateway has both: `/healthz` for liveness, which answers once it listens, and `/readyz` for readiness, which answers
200 only while the gateway follows every partition of the types it serves.

## Rollouts

`helm upgrade` replaces the node pods one after the other. It goes on to the next only once the new pod has run for
`node.minReadySeconds`, 45 s by default. That is a guard against nodes that exit, not a health check:

- It stops the rollout at the first pod if the node exits within that time: a wrong command, another number of
  partitions, a storage that cannot be reached. On Kafka a node gives up after 30 s, on PostgreSQL after the liveness
  timeout, 10 s by default. If you set `node.livenessTimeoutMs` to 45 s or more on PostgreSQL, raise
  `node.minReadySeconds` above it: the chart refuses it otherwise. The other nodes keep working.
- It does not notice a node that runs but does no work: one that hangs, does not get partitions, or fails every LLM call
  because of a wrong key. It does not notice one that exits later either. For that, add a probe.

The guard is why the chart needs Kubernetes 1.34. With pods that are managed in parallel, as here, an older one does not
wait for `minReadySeconds` in a rollout. On 1.33.7 an upgrade to a Kafka that cannot be reached replaced the second node
2 s after the first, and no node was left that worked.

After a rollout that stopped, `helm rollback` alone is not enough: Kubernetes 1.35 did not replace the failing pod within
4 minutes. Delete it: `kubectl delete pod <name>-node-<n>`.

The gateway waits 5 s after it was told to stop before it closes its port, so that the Service stops sending connections
to it. For this the image needs a `sleep` command, as that of `deploy/Dockerfile` has.

## Security

| Setting | Nodes and gateway |
|---|---|
| User and group | 10001, not root; `fsGroup` 10001 |
| Root file system | Read-only. The stock binaries need no `/tmp`; the state is on the volume |
| Privileges | No escalation, every capability dropped, seccomp `RuntimeDefault` |

If your binary writes elsewhere, for example to `/tmp`, set `securityContext.readOnlyRootFilesystem=false`.

- **Kafka is plaintext only.** The settings that Truso reads from the environment have no TLS and no SASL. Keep the
  brokers on a private network.
- **Keys are taken from Secrets only.** `node.env` and `gateway.env` refuse a `value` for a name that ends in `_KEY`,
  `_TOKEN` or `_PASSWORD`, as it would show in `helm get values` and in the pod: use `valueFrom` or `envFrom`. Under other
  names the chart does not notice a key.
- **PostgreSQL can use TLS**: add `?sslmode=verify-full` to the URL. Without it the client falls back to an unencrypted
  connection if the server offers no TLS. The client trusts the public certificate authorities built into it, and no
  others, the image's among them. For a server with a certificate of a private authority, as Amazon RDS has, mount the
  authority's certificate into the nodes and the gateway and name it in the URL,
  `?sslmode=verify-full&sslrootcert=/etc/postgres-ca/ca.crt`:

  ```yaml
  node: &ca
    extraVolumes: [{ name: ca, secret: { secretName: postgres-ca } }]
    extraVolumeMounts: [{ name: ca, mountPath: /etc/postgres-ca, readOnly: true }]
  gateway: *ca
  ```

  This was rendered, not run.
- **The gateway speaks plain HTTP.** Put TLS in front, such as an Ingress of your own, before others can reach it.
- **The gateway reads the tokens file only when it starts.** After a change of the Secret:
  `kubectl rollout restart deployment/<name>-gateway`. The nodes read the PostgreSQL URL at their start too.
- The database URL is in the environment of the containers. Who may `exec` into the pods or read Secrets in the
  namespace can read it.

## Not included

- The storage, and its backups. If it is lost, everything is.
- An Ingress, network policies, and rules on which machines the pods go to.
- Autoscaling. Change `node.replicas`; the partitions move to the new number of nodes.
- Metrics: the stock binaries have no metrics endpoint.

**Kafka with exactly two brokers does not work.** Truso creates its topics with 1 replica if the cluster shows one broker
at that moment, and with 3 otherwise. With two brokers Kafka refuses that, and the node does not start. The same happens
if only two brokers of a larger cluster are up when the topics are created.

## What was checked

`deploy/helm/test-render.sh` needs no cluster: `helm lint`, the message for each missing or refused value, a render for
each storage, and that no manifest holds a Secret, a ConfigMap, a database URL or a token hash.

`deploy/helm/test.sh <kafka|postgres>` makes a local [kind](https://kind.sigs.k8s.io) cluster with one machine, and in it
the test storage of `deploy/helm/test/kind-storage.yaml`, which is not for real use. It installs the chart with the image
of `examples/starter`, sends 20 commands through the gateway, kills a node, sends 20 more, and checks that the other
node takes over and that each of the 40 has exactly one output. The cluster stays for the next run; `deploy/helm/test.sh --delete-cluster` removes it. `TRUSO_KIND_IMAGE` chooses
another node image, and with it another Kubernetes.

| Statement | How it is known |
|---|---|
| Takeover by the other node after SIGKILL, one output for each command; then the pod is replaced and gets partitions | `test.sh`, both storages, Kubernetes 1.35 |
| A rollout to a storage that cannot be reached stops at the first pod, and the other node answers a command | `test.sh`, both storages on Kubernetes 1.35, Kafka on 1.34.3 |
| On Kubernetes 1.33.7 it does not stop, and Helm refuses to install the chart there | `test.sh` on Kafka, once with the chart before it required 1.34 and once after |
| How long a node takes to leave; `kubectl delete pod` hangs when it misses the deletion | By hand on Kafka, the second by delaying its request |
| The gateway's port during its rollout | By hand: 997 requests from another pod, none refused |
| uid and gid, capabilities, no new privileges, seccomp, read-only root file system | `test.sh`, read in the running containers |
| No token, token hash or password in an object that is not a Secret, in a log or in the notes | `test.sh` |
| The gateway reads the tokens file through `fsGroup` only | The file's mode and owner, by hand |
| A state directory that is kept is resumed from; without a volume the journal is replayed and the outputs are the same | By hand on Kafka: 0 records replayed with the volumes, all of them without |
| A node refuses another number of partitions, and the rollout stops at that pod | By hand on Kafka |
| That `fsGroup` makes the state volume writable | Not shown: kind's volumes are writable for everyone |
| Default liveness timeouts, the topics' replicas, what recovery reads, what delays a stop, PostgreSQL 17, trusted authorities | Read in the code and in librdkafka's documentation |
| Kafka's lower limit of the timeout; the delay between restarts | Kafka's and Kubernetes' documentation |
| Several machines, a real storage class, two brokers, TLS to PostgreSQL, several gateways, a custom probe | Not run |
