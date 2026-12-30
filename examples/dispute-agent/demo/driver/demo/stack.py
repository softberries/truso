"""The demo's running stack: what the driver starts, breaks and looks into.

The driver runs in a container with the host's Docker socket. It touches only containers that carry
the label of the compose project, all of which ``demo.sh`` created; it creates and removes none.
Every call has a deadline, which ``DEMO_TIME_FACTOR`` scales. Nothing here prints a token.
"""

import json
import os
import re
import secrets
import subprocess
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any, Self

import httpx
import truso

from demo.checks import EvidenceError, scaled

BACKENDS = ("kafka", "postgres")
NODES = ("node-1", "node-2", "node-3")
TYPES = ("dispute", "merchant")
VERSIONS = ("v1", "v2")
#: Partitions of each agent type (TRUSO_PARTITIONS in compose.yml).
PARTITIONS = 6
PROJECT = "truso-demo"
GATEWAY_URL = "http://gateway:8080"
WORLD_URL = "http://world:8700"
BLOB_DIR = "/data/blobs"
TOKEN_DIR = Path("/run/client-tokens")
KAFKA_BIN = "/opt/kafka/bin"
#: A field of a node's log line: ``partition=3``, ``agent_type="dispute"``.
LOG_FIELD = re.compile(r'(\w+)=("[^"]*"|\S+)')
#: The model in the line a node logs when it starts.
MODEL = re.compile(r'node starting.*?model="([^"]*)"')


class StackError(EvidenceError):
    """A step of the stack that did not happen. ``returncode`` and ``stdout`` are
    those of the command that failed, if one did; the message has no stdout."""

    def __init__(self, message: str, returncode: int | None = None, stdout: bytes = b"") -> None:
        super().__init__(message)
        self.returncode = returncode
        self.stdout = stdout


class RawRecord(bytes):
    """One stored record; ``store`` is ``journal`` or ``snapshots``."""

    store: str

    def __new__(cls, store: str, data: bytes) -> Self:
        record = super().__new__(cls, data)
        record.store = store
        return record


def _short(command: Sequence[str]) -> str:
    """The command line for a message. No argument holds a token's value."""
    line = " ".join(command)
    return line if len(line) <= 400 else line[:400] + " ..."


def json_lines(out: bytes) -> list[dict[str, Any]]:
    """The JSON lines a command printed."""
    return [json.loads(line) for line in out.decode().splitlines() if line]


def snapshot_head(record: bytes) -> tuple[int, int]:
    """The number of the first journal record a stored snapshot does not cover, and the state
    version it was written under. Both are in clear at its start: a format byte, then the first
    two fields of a Protobuf message (crates/truso-storage/src/snapshot.rs)."""
    if record[:1] != b"\x01":
        raise StackError("a snapshot record of an unknown format")
    numbers, at = [], 1
    for tag in (0x08, 0x10):
        if record[at : at + 1] != bytes([tag]):
            raise StackError("a snapshot record without its position and version")
        number = shift = 0
        while True:
            at += 1
            byte = record[at]
            number |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                break
        numbers.append(number)
        at += 1
    return numbers[0], numbers[1]


class Stack:
    """The compose project ``truso-demo`` on one backend."""

    def __init__(self, backend: str) -> None:
        if backend not in BACKENDS:
            raise ValueError(f"unknown backend {backend!r}: expected one of {BACKENDS}")
        self.backend = backend
        self._printed: dict[str, list[str]] = {"feeder": [], "portal": []}

    # Containers

    def _docker(
        self, *args: str, timeout: float = 60, env: dict[str, str] | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        """Runs ``docker``; ``env`` is added to the client's environment, so that
        ``exec -e NAME`` passes a value without putting it on a command line."""
        limit = scaled(timeout)
        try:
            done = subprocess.run(
                ["docker", *args],
                check=False,
                capture_output=True,
                timeout=limit,
                env={**os.environ, **(env or {})},
            )
        except subprocess.TimeoutExpired as expired:
            raise StackError(
                f"docker {_short(args)} took over {limit:.0f} s: "
                f"{(expired.stderr or b'').decode(errors='replace')}",
                stdout=expired.stdout or b"",
            ) from None
        if done.returncode != 0:
            raise StackError(
                f"docker {_short(args)} exited {done.returncode}: "
                f"{done.stderr.decode(errors='replace')}",
                done.returncode,
                done.stdout,
            )
        return done

    def _container(self, service: str) -> str:
        """The id of the project's container of ``service``."""
        ids = (
            self._docker(
                "ps",
                "--all",
                "--quiet",
                "--filter",
                f"label=com.docker.compose.project={PROJECT}",
                "--filter",
                f"label=com.docker.compose.service={service}",
                "--filter",
                "label=com.docker.compose.oneoff=False",
            )
            .stdout.decode()
            .split()
        )
        if len(ids) != 1:
            raise StackError(f"expected one container of {service}, found {len(ids)}")
        return ids[0]

    def _state(self, service: str) -> dict[str, Any]:
        out = self._docker("inspect", "--format", "{{json .State}}", self._container(service))
        return json.loads(out.stdout)

    def _start_service(self, service: str) -> None:
        if not self._state(service)["Running"]:
            self._docker("start", self._container(service))

    def _service(self, node: str, version: str | None = None) -> str:
        """The compose service of ``node``: of ``version``, else of the one that
        is running, else of the one that ran last."""
        if node not in NODES:
            raise ValueError(f"unknown node {node!r}")
        if version is not None:
            if version not in VERSIONS:
                raise ValueError(f"unknown version {version!r}")
            return node if version == "v1" else f"{node}-v2"
        first, second = self._state(node), self._state(f"{node}-v2")
        if first["Running"] or second["Running"]:
            return node if first["Running"] else f"{node}-v2"
        # Never-started containers have the zero time, which sorts first.
        return f"{node}-v2" if second["StartedAt"] > first["StartedAt"] else node

    def running(self, node: str) -> bool:
        """Whether the node's container runs (a paused one does)."""
        return bool(self._state(self._service(node))["Running"])

    def version(self, node: str) -> str:
        """``v1`` or ``v2``: the running container's, else the last one's."""
        return "v2" if self._service(node).endswith("-v2") else "v1"

    # Lifecycle

    def up(self, timeout: float = 180) -> None:
        """Starts whatever of the stack is not running and waits until the
        gateway is ready and the three nodes share both types' partitions."""
        self._start_service(self.backend)
        for service in ("world", "tools", "portal"):
            self._start_service(service)
        for node in NODES:
            self._start_service(self._service(node))
        self._start_service("gateway")
        self.wait_ready(timeout=timeout)

    def down(self) -> None:
        """Stops the stack's containers. ``demo.sh`` removes them."""
        services = ["gateway", "portal", *NODES, *(f"{n}-v2" for n in NODES)]
        for service in [*services, "world", "tools", self.backend]:
            state = self._state(service)
            container = self._container(service)
            if state["Paused"]:
                self._docker("unpause", container)
            if state["Running"] or state["Restarting"]:
                self._docker("stop", "--timeout", str(round(scaled(10))), container)

    def wait_ready(self, nodes: Sequence[str] = NODES, timeout: float = 120) -> None:
        """Waits until exactly ``nodes`` own the partitions of both types (the
        CLI's listing), each of them has logged the recovery of what it owns since
        it was last started, and the gateway and ``world`` answer. The listing
        alone is not enough: it names a node that left until another takes over."""

        def ready() -> str | None:
            httpx.get(f"{WORLD_URL}/ledger", timeout=scaled(5)).raise_for_status()
            httpx.get(f"{GATEWAY_URL}/readyz", timeout=scaled(5)).raise_for_status()
            recovered = {node: self.recoveries(node) for node in nodes}
            for agent_type in TYPES:
                owners = self.owners(agent_type)
                if len(owners) != PARTITIONS or set(owners.values()) != set(nodes):
                    return f"owners of {agent_type}: {owners}"
                for partition, node in owners.items():
                    if (agent_type, partition) not in recovered[node]:
                        return f"{node} has not recovered partition {partition} of {agent_type}"
            return None

        self._poll(f"{list(nodes)} to own both types", timeout, ready, logs_of=nodes)

    def _poll(
        self,
        what: str,
        timeout: float,
        attempt: Callable[[], str | None],
        logs_of: Sequence[str] = (),
    ) -> None:
        """Repeats ``attempt`` until it returns ``None``; it returns, or raises,
        what was seen instead."""
        limit = scaled(timeout)
        deadline = time.monotonic() + limit
        while True:
            try:
                seen = attempt()
            except (StackError, truso.TrusoError, httpx.HTTPError) as error:
                seen = f"{type(error).__name__}: {error}"
            if seen is None:
                return
            if time.monotonic() > deadline:
                break
            time.sleep(0.5)
        tails = ""
        for node in logs_of:
            try:
                tail = "\n".join(self.logs(node).splitlines()[-15:])
            except StackError as error:
                tail = f"(its log could not be read: {error})"
            tails += f"\n--- {node} ---\n{tail}"
        raise StackError(f"waited {limit:.0f} s for {what}; last seen: {seen}{tails}")

    # Faults

    def kill(self, node: str) -> None:
        """SIGKILL. The node stays down until :meth:`start`."""
        self._docker("kill", self._container(self._service(node)))

    def pause(self, node: str) -> None:
        """Freezes the node's processes; its connections stay open."""
        self._docker("pause", self._container(self._service(node)))

    def unpause(self, node: str) -> None:
        """Lets a paused node run on."""
        self._docker("unpause", self._container(self._service(node)))

    def stop(self, node: str) -> None:
        """SIGTERM: the node leaves its partitions and exits."""
        self._docker(
            "stop", "--timeout", str(round(scaled(30))), self._container(self._service(node))
        )

    def start(self, node: str, version: str = "v1") -> None:
        """Starts the node at ``version``; its other version must not be running.
        Does not wait: see :meth:`wait_ready`."""
        other = self._service(node, "v2" if version == "v1" else "v1")
        if self._state(other)["Running"]:
            raise StackError(f"{other} still runs: stop it before starting {node} {version}")
        self._docker("start", self._container(self._service(node, version)))

    def mend(self) -> list[str]:
        """Lets paused nodes run on and starts those that are down; returns which. Tries every
        node, then fails if one could not be mended."""
        mended, failed = [], []
        for node in NODES:
            try:
                service = self._service(node)
                state = self._state(service)
                if state["Paused"]:
                    self._docker("unpause", self._container(service))
                elif not state["Running"]:
                    self._docker("start", self._container(service))
                else:
                    continue
                mended.append(node)
            except StackError as error:
                failed.append(str(error))
        if failed:
            raise StackError("; ".join(failed))
        return mended

    def wipe_state(self, node: str) -> None:
        """Empties the state volume of a stopped node."""
        if self.running(node):
            raise StackError(f"{node} runs: stop it before wiping its state")
        self._exec("tools", "find", f"/data/wipe/{node}", "-mindepth", "1", "-delete")

    def state_files(self, node: str) -> list[str]:
        """The files in the node's state volume."""
        self._service(node)
        out = self._exec("tools", "find", f"/data/wipe/{node}", "-type", "f")
        return out.decode().split()

    # Evidence

    def _exec(
        self, service: str, *command: str, timeout: float = 60, env: dict[str, str] | None = None
    ) -> bytes:
        return self._run(service, *command, timeout=timeout, env=env).stdout

    def _run(
        self, service: str, *command: str, timeout: float = 60, env: dict[str, str] | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        passed = [flag for name in env or {} for flag in ("--env", name)]
        try:
            return self._docker(
                "exec", *passed, self._container(service), *command, timeout=timeout, env=env
            )
        except StackError as error:
            raise StackError(
                f"in {service}: {_short(command)}: {error}", error.returncode, error.stdout
            ) from None

    def _logs_of(self, service: str, since: str | None = None) -> str:
        args = ["logs"] + (["--since", since] if since else [])
        done = self._docker(*args, self._container(service))
        return (done.stdout + done.stderr).decode(errors="replace")

    def logs(self, node: str, version: str | None = None) -> str:
        """Everything the node's container has logged, over all its starts. By
        default the container that runs, or ran last. ``node`` may also be
        ``gateway`` or ``world``."""
        service = node if node in ("gateway", "world") else self._service(node, version)
        return self._logs_of(service)

    def all_logs(self) -> dict[str, str]:
        """Everything each container of the stack has logged, by service."""
        nodes = [*NODES, *(f"{node}-v2" for node in NODES)]
        services = [*nodes, "gateway", "world", "tools", "portal", self.backend]
        return {service: self._logs_of(service) for service in services}

    def printed(self) -> dict[str, str]:
        """What the feeder and the portal have printed, to stdout and stderr: they are run in a
        container that is up, so no log has it. One that has not run is left out."""
        return {f"the {name}'s output": "".join(x) for name, x in self._printed.items() if x}

    def model(self) -> str:
        """The model the nodes send their LLM requests to, from the log of one."""
        found = MODEL.findall(self.logs(NODES[0]))
        return found[-1] if found else "not known"

    def recoveries(self, node: str) -> dict[tuple[str, int], dict[str, str]]:
        """What the node logged when it first took over each partition since its
        container was last started: the fields of its "partition recovered"
        line, by agent type and partition."""
        service = self._service(node)
        found: dict[tuple[str, int], dict[str, str]] = {}
        for line in self._logs_of(service, self._state(service)["StartedAt"]).splitlines():
            if "partition recovered" in line:
                fields = {name: value.strip('"') for name, value in LOG_FIELD.findall(line)}
                found.setdefault((fields["agent_type"], int(fields["partition"])), fields)
        return found

    def metrics(self, node: str) -> dict[str, float]:
        """The running node's metrics, ``name{labels}`` to value. A counter
        that has not counted yet is absent."""
        response = httpx.get(f"http://{self._service(node)}:9464/metrics", timeout=scaled(10))
        response.raise_for_status()
        series = {}
        for line in response.text.splitlines():
            if line and not line.startswith("#"):
                name, _, value = line.rpartition(" ")
                series[name] = float(value)
        return series

    def ledger(self) -> dict[str, Any]:
        """``world``'s ledger of the calls it received."""
        response = httpx.get(f"{WORLD_URL}/ledger", timeout=scaled(10))
        response.raise_for_status()
        return response.json()

    def ask_world(self, route: str, body: dict[str, Any]) -> dict[str, Any]:
        """Asks ``world`` directly, as a tool of the app does. It is in the ledger,
        without a call id."""
        response = httpx.post(f"{WORLD_URL}/{route}", json=body, timeout=scaled(10))
        response.raise_for_status()
        return response.json()

    def control(self, name: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        """``POST /control/<name>`` on ``world``: hold, release, fail, llm,
        submit, reset."""
        response = httpx.post(f"{WORLD_URL}/control/{name}", json=body, timeout=scaled(10))
        response.raise_for_status()
        return response.json()

    def cli(self, *args: str, timeout: float = 60, blobs: bool = True) -> str:
        """The ``truso`` CLI of the image, against this backend, with the shared
        blob store unless ``blobs`` is false. ``journal`` prints decrypted
        payloads, the cardholder marker among them: do not print its output as
        it is."""
        store = [f"--blob-dir={BLOB_DIR}"] if blobs else []
        return self._exec("tools", "truso", *store, *args, timeout=timeout).decode()

    def owners(self, agent_type: str) -> dict[int, str]:
        """Partition to node id, as ``truso owners`` lists them."""
        lines = self.cli("owners", agent_type).splitlines()
        return {int(line.split()[0]): line.split()[1] for line in lines}

    def raw_records(self, agent_type: str) -> Iterator[RawRecord]:
        """The stored bytes of the type's journal and snapshot records, read with
        the backend's own tools and not through Truso: one item per record, the
        agent id (the Kafka key) and what is stored beside it, with ``store``
        saying which of the two it is. Fails if either has no record, so call it
        for a type whose agents have written enough to have a snapshot."""
        if not re.fullmatch(r"[a-z0-9_-]+", agent_type):
            raise ValueError(f"not an agent type name: {agent_type!r}")
        for store in ("journal", "snapshots"):
            if self.backend == "kafka":
                records = self._kafka_records(f"truso.{agent_type}.{store}")
            else:
                records = self._postgres_records(agent_type, store)
            if not records:
                raise StackError(f"no {store} record of {agent_type} was read")
            yield from (RawRecord(store, record) for record in records)

    def snapshots_until(self, agent_type: str, version: int) -> dict[str, int]:
        """By agent, the number of the first journal record its latest snapshot of the state
        ``version`` does not cover. PostgreSQL holds only the latest snapshot of any version; on
        Kafka the earlier ones stay in the topic until it is compacted."""
        kafka = self.backend == "kafka"
        records = (
            self._kafka_records(f"truso.{agent_type}.snapshots")
            if kafka
            else self._postgres_records(agent_type, "snapshots")
        )
        found = {}
        for record in records:
            # On Kafka the headers come first, and the value may hold any byte.
            parts = record.split(b"\t", 2 if kafka else 1)
            if parts[-1] == b"null":
                continue
            position, written_under = snapshot_head(parts[-1])
            if written_under == version:
                found[parts[-2].decode()] = position
        return found

    def _kafka_records(self, topic: str, reads: int = 6) -> list[bytes]:
        # A consumer of a topic that does not exist reads nothing: fail instead.
        self._exec(
            "kafka",
            f"{KAFKA_BIN}/kafka-topics.sh",
            "--bootstrap-server=kafka:29092",
            "--describe",
            f"--topic={topic}",
        )
        # The consumer stops after a silence, which can come before the end of
        # the topic. So it is read until two reads in a row agree.
        previous: list[bytes] | None = None
        for _ in range(reads):
            # Records are binary, so they are told apart by a separator no record holds.
            separator = f"--record-{secrets.token_hex(16)}--"
            out = self._exec(
                "kafka",
                f"{KAFKA_BIN}/kafka-console-consumer.sh",
                "--bootstrap-server=kafka:29092",
                f"--topic={topic}",
                "--from-beginning",
                f"--timeout-ms={round(scaled(5000))}",
                "--formatter-property=print.key=true",
                "--formatter-property=print.headers=true",
                f"--formatter-property=line.separator={separator}",
                timeout=120,
            )
            records = out.split(separator.encode())[:-1]
            if previous is not None and sorted(records) == sorted(previous):
                return records
            previous = records
        raise StackError(f"{reads} reads of {topic} never agreed: is it still being written?")

    def has_key(self, agent_type: str, agent_id: str) -> bool:
        """Whether the backend holds an encryption key of the agent, read with its
        own tools. On Kafka: whether the latest record of the agent in the keys
        topic is a key and not a deletion."""
        for name in (agent_type, agent_id):
            if not re.fullmatch(r"[a-z0-9_-]+", name):
                raise ValueError(f"not a name: {name!r}")
        if self.backend == "kafka":
            field = f"\t{agent_id}\t".encode()
            records = self._kafka_records(f"truso.{agent_type}.keys")
            values = [r.partition(field)[2] for r in records if field in r]
            # The consumer prints a deletion, which has no value, as "null".
            return bool(values) and values[-1] != b"null"
        out = self._exec(
            "postgres",
            *("psql", "--username=truso", "--dbname=truso", "--no-psqlrc"),
            *("--tuples-only", "--no-align", "--set=ON_ERROR_STOP=1"),
            f"--command=SELECT count(*) FROM truso.keys WHERE agent_type = '{agent_type}' "
            f"AND agent_id = '{agent_id}'",
        )
        return int(out) > 0

    def _postgres_records(self, agent_type: str, store: str) -> list[bytes]:
        column = "envelope" if store == "journal" else "record"
        query = (
            f"SELECT agent_id, encode({column}, 'hex') FROM truso.{store} "
            f"WHERE agent_type = '{agent_type}' ORDER BY partition, agent_id"
            + (', "offset"' if store == "journal" else "")
        )
        out = self._exec(
            "postgres",
            *("psql", "--username=truso", "--dbname=truso", "--no-psqlrc"),
            *("--tuples-only", "--no-align", "--field-separator=\t"),
            "--set=ON_ERROR_STOP=1",
            f"--command={query}",
            timeout=120,
        )
        records = []
        for line in out.decode().splitlines():
            agent_id, value = line.rsplit("\t", 1)
            records.append(agent_id.encode() + b"\t" + bytes.fromhex(value))
        return records

    # The gateway and its clients

    def token(self, name: str) -> str:
        """This run's token ``admin``, ``feeder`` or ``back-office``. Never print it."""
        return (TOKEN_DIR / name).read_text()

    def client(self, name: str = "admin") -> truso.Client:
        """A gateway client with the token ``name``."""
        return truso.Client(GATEWAY_URL, self.token(name))

    def outputs(self, agent_type: str, agent_id: str) -> list[dict[str, Any]]:
        """The payloads of every output the gateway lists for the agent."""
        with self.client() as client:
            return [output.payload for output in client.agent(agent_type, agent_id).outputs()]

    def wait_output(
        self, agent_type: str, agent_id: str, kind: str, timeout: float = 90
    ) -> dict[str, Any]:
        """Waits for an output of ``type`` ``kind`` in the agent's listing and
        returns its first."""
        found: list[dict[str, Any]] = []

        def listed() -> str | None:
            outputs = self.outputs(agent_type, agent_id)
            # The runtime's own wait output has no "type".
            found.extend(o for o in outputs if o.get("type") == kind)
            return None if found else f"outputs: {[o.get('type') for o in outputs]}"

        self._poll(f"'{kind}' from {agent_type}/{agent_id}", timeout, listed)
        return found[0]

    def _json_lines(
        self, name: str, service: str, command: Sequence[str], token: str, timeout: float
    ) -> list[dict[str, Any]]:
        env = {"TRUSO_TOKEN": self.token(token)}
        try:
            done = self._run(service, *command, timeout=timeout, env=env)
        except StackError as error:
            # The message has what it wrote to stderr.
            self._printed[name].append(error.stdout.decode(errors="replace") + str(error))
            tail = "\n".join(error.stdout.decode(errors="replace").splitlines()[-20:])
            raise StackError(
                f"{error}\nlast lines of its output:\n{tail}", error.returncode, error.stdout
            ) from None
        self._printed[name].append((done.stdout + done.stderr).decode(errors="replace"))
        return json_lines(done.stdout)

    def feeder(self, *args: str, timeout: float = 600) -> list[dict[str, Any]]:
        """Runs the Rust feeder with ``args`` (``--count``, ``--seed``, ...) and
        returns its lines, one per send. Fails if any send was not accepted or a
        duplicate."""
        command = ["feeder", f"--gateway={GATEWAY_URL}", "--token-env=TRUSO_TOKEN", *args]
        return self._json_lines("feeder", "tools", command, "feeder", timeout)

    def portal(
        self,
        disputes: Sequence[str],
        reply_to: int,
        decision: str = "fight",
        timeout: int = 120,
        allow_fewer: bool = False,
    ) -> list[dict[str, Any]]:
        """Runs the TypeScript merchant portal over ``disputes``: it replies to open
        waits until ``reply_to`` replies are new ones, and returns one line for each
        of those and no other. Fails if there are fewer, unless ``allow_fewer``:
        then the shorter list is returned when no other wait was open."""
        command = [
            *("node", "portal.ts", GATEWAY_URL),
            f"--reply-to={reply_to}",
            f"--decision={decision}",
            f"--timeout-s={round(scaled(timeout))}",
            *disputes,
        ]
        try:
            return self._json_lines("portal", "portal", command, "back-office", timeout + 30)
        except StackError as error:
            # The portal's exit code for "every dispute looked at, fewer replies".
            if allow_fewer and error.returncode == 3:
                return json_lines(error.stdout)
            raise
