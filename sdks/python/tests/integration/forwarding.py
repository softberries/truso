"""What stands between a client and the gateway in a test, and waiting for it."""

import asyncio
import time
from contextlib import suppress
from typing import Any

import httpx
from bounded import SECONDS, call


async def until(condition: Any, seconds: float = SECONDS) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.01)


class Watch:
    """An ``http=`` client that counts its requests and the streams that were opened."""

    def __init__(self, kind: str) -> None:
        self.requests = 0
        self.streams = 0

        def request(sent: httpx.Request) -> None:
            self.requests += 1

        def response(got: httpx.Response) -> None:
            if got.headers.get("content-type", "").startswith("text/event-stream"):
                self.streams += 1

        async def request_async(sent: httpx.Request) -> None:
            request(sent)

        async def response_async(got: httpx.Response) -> None:
            response(got)

        self.http: Any
        if kind == "sync":
            self.http = httpx.Client(event_hooks={"request": [request], "response": [response]})
        else:
            self.http = httpx.AsyncClient(
                event_hooks={"request": [request_async], "response": [response_async]}
            )

    async def opened(self, count: int = 1) -> None:
        """Waits until that many streams have been answered."""
        await until(lambda: self.streams >= count)

    async def close(self) -> None:
        await call(self.http.close if isinstance(self.http, httpx.Client) else self.http.aclose)


class Tap:
    """A forwarder to the gateway that says when a client has closed its connection."""

    def __init__(self, target: str) -> None:
        url = httpx.URL(target)
        self._target = (url.host, url.port)
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._writers: list[asyncio.StreamWriter] = []
        self.url = ""
        self.opened = 0
        self.closed_by_client = 0
        self._passing = asyncio.Event()
        self._passing.set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self._server.sockets[0].getsockname()[1]}"

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self._passing.wait()
        up_reader, up_writer = await asyncio.open_connection(*self._target)
        self.opened += 1
        self._writers += [writer, up_writer]

        async def copy(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
            with suppress(OSError):
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()

        async def from_client() -> None:
            await copy(reader, up_writer)
            self.closed_by_client += 1
            up_writer.close()

        for task in (from_client(), copy(up_reader, writer)):
            running = asyncio.ensure_future(task)
            self._tasks.add(running)

    def cut(self) -> None:
        """Closes every connection; new ones are held until :meth:`restore`."""
        self._passing.clear()
        for writer in self._writers:
            writer.close()

    def restore(self) -> None:
        self._passing.set()

    async def close(self) -> None:
        for writer in self._writers:
            writer.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
