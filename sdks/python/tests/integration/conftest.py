"""A real gateway and node, from the ``truso-sdk-env`` binary.

Build it with ``cargo build -p truso-sdk-env``, or name it in ``TRUSO_SDK_ENV``.
It needs Docker, and ``TRUSO_TEST_STORAGE`` selects the storage backend.
"""

import itertools
import json
import os
import queue
import socket
import subprocess
import tempfile
import threading
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import suppress
from pathlib import Path
from typing import IO, Any

import httpx
import pytest
import pytest_asyncio
from bounded import call, items, pages

import truso

PACKAGE = Path(__file__).resolve().parents[2]
DEFAULT_BINARY = PACKAGE.parent.parent / "target" / "debug" / "truso-sdk-env"
# The first run pulls and starts a container.
LINE_SECONDS = 300.0


_ports = itertools.count(os.getpid())


def free_port() -> int:
    """A port free now, outside the range outgoing connections are given ports from.

    A restart frees the port for a moment, and one of those could then take it. As
    ``free_address`` in ``crates/truso-testkit/src/net.rs``.
    """
    for number in itertools.islice(_ports, 20_000):
        port = 10_000 + number % 20_000
        with socket.socket() as probe, suppress(OSError):
            probe.bind(("127.0.0.1", port))
            return port
    raise AssertionError("no free port")


__all__ = ["Clients", "Env", "body_limit", "call", "items", "pages"]


def body_limit() -> int:
    """The largest body the gateway takes: the backend's record limit less its headroom."""
    postgres = os.environ.get("TRUSO_TEST_STORAGE") == "postgres"
    return (16 * 1024 * 1024 if postgres else 1_000_000) - 4_096


class Env:
    """The running environment."""

    def __init__(self, binary: Path, log: IO[str], *flags: str) -> None:
        self._log = log
        self._child = subprocess.Popen(
            [str(binary), "--listen", f"127.0.0.1:{free_port()}", *flags],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
            text=True,
        )
        self._lines: queue.Queue[str] = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()
        try:
            ready = self._line()
        except BaseException:
            self.close()
            raise
        self.base_url: str = ready["base_url"]
        self.types: dict[str, str] = ready["types"]
        self.tokens: dict[str, str] = ready["tokens"]

    def _read(self) -> None:
        assert self._child.stdout is not None
        for line in self._child.stdout:
            self._lines.put(line)
        self._lines.put("")

    def _line(self) -> dict[str, Any]:
        try:
            line = self._lines.get(timeout=LINE_SECONDS)
        except queue.Empty:
            line = ""
        if not line:
            self._log.seek(0)
            tail = self._log.read()[-4000:]
            pytest.fail(f"truso-sdk-env gave no answer; its stderr ends:\n{tail}", pytrace=False)
        answer: dict[str, Any] = json.loads(line)
        return answer

    def _tell(self, command: str, expected: str) -> None:
        assert self._child.stdin is not None
        self._child.stdin.write(f"{command}\n")
        self._child.stdin.flush()
        assert self._line() == {"event": expected}

    def stop_gateway(self) -> None:
        self._tell("stop-gateway", "gateway-stopped")

    def start_gateway(self) -> None:
        self._tell("start-gateway", "ready")

    def stop_node(self) -> None:
        self._tell("stop-node", "node-stopped")

    def start_node(self) -> None:
        self._tell("start-node", "node-started")

    def close(self) -> None:
        """The end of stdin ends the process; it is killed if that does not."""
        if self._child.stdin is not None:
            self._child.stdin.close()
        try:
            self._child.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self._child.kill()
            self._child.wait()


def running_env(*flags: str) -> Iterator[Env]:
    named = os.environ.get("TRUSO_SDK_ENV")
    binary = Path(named or DEFAULT_BINARY)
    if not binary.is_file():
        if named:
            pytest.fail(f"TRUSO_SDK_ENV names {binary}, which is not a file", pytrace=False)
        pytest.skip(f"{binary} is missing: run `cargo build -p truso-sdk-env`")
    with tempfile.TemporaryFile("w+") as log:
        running = Env(binary, log, *flags)
        try:
            yield running
        finally:
            running.close()


@pytest.fixture(scope="session")
def env() -> Iterator[Env]:
    yield from running_env()


@pytest.fixture(scope="session")
def small_env() -> Iterator[Env]:
    """One whose gateway keeps so few records that resuming a stream finds a gap."""
    yield from running_env("--window-records", "5")


class Clients:
    """Makes clients of one kind and closes them."""

    def __init__(self, kind: str, env: Env) -> None:
        self.kind = kind
        self.env = env
        self.attempts = 0
        """Requests begun by the clients made with ``counted=True``."""
        self._made: list[tuple[Any, Any]] = []

    def __call__(
        self,
        token: str | None = "all",
        *,
        counted: bool = False,
        env: Env | None = None,
        **kwargs: Any,
    ) -> Any:
        """A client with the environment's token of that name.

        An ``http`` client that is passed in is for the caller to close.
        """
        env = env or self.env
        secret = None if token is None else env.tokens[token]
        http: Any = None
        if counted:

            def count(request: object) -> None:
                self.attempts += 1

            async def count_async(request: object) -> None:
                self.attempts += 1

            if self.kind == "sync":
                http = httpx.Client(event_hooks={"request": [count]})
            else:
                http = httpx.AsyncClient(event_hooks={"request": [count_async]})
            kwargs["http"] = http
        made: Any = truso.Client if self.kind == "sync" else truso.AsyncClient
        client = made(env.base_url, secret, **kwargs)
        self._made.append((client, http))
        return client

    async def close(self) -> None:
        for client, http in self._made:
            await call(client.close)
            if http is not None:
                await call(http.close if self.kind == "sync" else http.aclose)


@pytest_asyncio.fixture(params=["sync", "async"])
async def clients(request: pytest.FixtureRequest, env: Env) -> AsyncIterator[Clients]:
    made = Clients(request.param, env)
    yield made
    await made.close()


@pytest.fixture
def agent_id() -> str:
    return uuid.uuid4().hex
