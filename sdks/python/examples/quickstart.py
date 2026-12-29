"""Sends commands to a counter agent and follows what it puts out.

``TRUSO_TOKEN`` holds a token with the ``send`` and ``read`` roles. ``TRUSO_URL``
(default ``http://127.0.0.1:18080``) is the gateway, and ``TRUSO_TYPE`` (default
``counter``) the name of its counter agent type.
"""

import asyncio
import os
import uuid

import truso

# A follow waits for new outputs, and reconnects, for as long as it is let.
SECONDS = 60.0
ADD_1 = {"Add": {"amount": 1}}


async def main() -> None:
    url = os.environ.get("TRUSO_URL", "http://127.0.0.1:18080")
    async with truso.AsyncClient(url, os.environ["TRUSO_TOKEN"]) as client:
        agent = client.agent(os.environ.get("TRUSO_TYPE", "counter"), uuid.uuid4().hex)

        outcome = await agent.send(ADD_1, wait="output")
        print(outcome)
        if not isinstance(outcome, truso.Accepted) or outcome.output is None:
            raise SystemExit("no output within the wait: is a node running the type?")
        print(outcome.output.payload)

        for _ in range(2):
            print(await agent.send(ADD_1))

        # What is stored already, then what is new.
        async with agent.follow() as outputs:
            seen = 0
            async for output in outputs:
                print(output.seq, output.payload)
                seen += 1
                if seen == 3:
                    break


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), SECONDS))
