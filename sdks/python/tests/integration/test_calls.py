"""Every call but the streams, sync and async, against a real gateway and node.

What the gateway answers is what its own tests show, in
``crates/truso-gateway/tests``.
"""

import asyncio
import base64
import os
import uuid
from typing import Any

import pytest
from conftest import Clients, Env, call, items, pages

import truso

pytestmark = pytest.mark.asyncio

ADD_2 = {"Add": {"amount": 2}}
# Waits that must not time out, on a loaded machine neither.
LONG = 120_000


def counter(clients: Clients, agent_id: str, token: str = "all") -> Any:
    return clients(token).agent(clients.env.types["counter"], agent_id)


async def processed(agent: Any, payload: Any, **kwargs: Any) -> Any:
    return await call(agent.send, payload, wait="processed", timeout_ms=LONG, **kwargs)


async def output(agent: Any, payload: Any) -> Any:
    return await call(agent.send, payload, wait="output", timeout_ms=LONG)


async def test_ready(clients: Clients) -> None:
    assert await call(clients(None).ready) is True


async def test_send_stored(clients: Clients, agent_id: str) -> None:
    outcome = await call(counter(clients, agent_id).send, ADD_2)

    assert isinstance(outcome, truso.Stored)
    assert uuid.UUID(outcome.idempotency_key or "").version == 4
    assert outcome.offset >= 0


async def test_send_processed_is_accepted_with_seq(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id)

    outcome = await processed(agent, ADD_2)

    assert isinstance(outcome, truso.Accepted)
    assert outcome.output is None
    records = await items(agent.journal())
    assert outcome.seq in [record.seq for record in records]


async def test_send_output_returns_the_output(clients: Clients, agent_id: str) -> None:
    outcome = await output(counter(clients, agent_id), ADD_2)

    assert isinstance(outcome, truso.Accepted)
    assert outcome.output is not None
    assert outcome.output.payload == {"value": 2}
    assert outcome.output.agent_id == agent_id


async def test_same_key_twice_is_duplicate(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id)
    first = await processed(agent, ADD_2, idempotency_key="key-1")

    second = await processed(agent, ADD_2, idempotency_key="key-1")

    assert isinstance(first, truso.Accepted)
    assert isinstance(second, truso.Duplicate)
    assert second.after_retry is False
    assert second.idempotency_key == "key-1"


async def test_send_to_idle_type_is_pending(clients: Clients, agent_id: str) -> None:
    agent = clients().agent(clients.env.types["idle"], agent_id)

    outcome = await call(agent.send, ADD_2, wait="processed", timeout_ms=300)

    assert isinstance(outcome, truso.Pending)
    assert outcome.seq is None


async def test_rejected_raises_with_reason(clients: Clients, agent_id: str) -> None:
    agent = clients().agent(clients.env.types["clerk"], agent_id)

    # Not a command of the clerk (tests/send.rs: rejected_command_is_422_with_its_reason).
    with pytest.raises(truso.Rejected) as raised:
        await processed(agent, {"Nope": 1})
    error = raised.value
    assert (error.status, error.reason, error.maybe_stored) == (422, "decode_failed", False)
    assert error.offset >= 0

    # A reply the agent refuses.
    asked = await output(agent, {"Ask": "sure?"})
    assert asked.output is not None
    wait = asked.output.payload["wait"]
    with pytest.raises(truso.Rejected) as raised:
        await call(agent.reply, wait, "no", wait="processed", timeout_ms=LONG)
    assert raised.value.reason == "agent"


async def test_bytes_payload_round_trips_as_base64_output_or_record(
    clients: Clients, agent_id: str
) -> None:
    # A command of the counter that is not valid JSON as a whole: the byte that
    # is not UTF-8 is in a field the counter skips. So the agent accepts it, and
    # the journal can only show it as base64.
    payload = b'{"Add":{"amount":2,"note":"\xff"}}'
    agent = counter(clients, agent_id)

    outcome = await output(agent, payload)

    assert isinstance(outcome, truso.Accepted)
    assert outcome.output is not None
    assert outcome.output.payload == {"value": 2}
    records = await items(agent.journal())
    (received,) = [record for record in records if record.kind == "InputReceived"]
    assert received.payload is None
    assert base64.b64decode(received.payload_base64 or "") == payload


async def test_reply_is_accepted_and_emits(clients: Clients, agent_id: str) -> None:
    agent = clients().agent(clients.env.types["clerk"], agent_id)
    asked = await output(agent, {"Ask": "sure?"})
    assert asked.output is not None
    wait = asked.output.payload["wait"]

    outcome = await call(agent.reply, wait, "yes", wait="output", timeout_ms=LONG)

    assert isinstance(outcome, truso.Accepted)
    assert outcome.output is not None
    assert outcome.output.payload == {"answered": "yes"}


async def test_reply_to_a_closed_wait_raises_wait_not_open(clients: Clients, agent_id: str) -> None:
    agent = clients().agent(clients.env.types["clerk"], agent_id)
    asked = await output(agent, {"Ask": "sure?"})
    assert asked.output is not None
    wait = asked.output.payload["wait"]
    await call(agent.reply, wait, "yes", wait="processed", timeout_ms=LONG)

    with pytest.raises(truso.WaitNotOpen) as raised:
        await call(agent.reply, wait, "yes", wait="processed", timeout_ms=LONG)

    assert raised.value.status == 409
    assert raised.value.after_retry is False


async def dead_letter_of(kind: Any, outcome: Any) -> Any:
    """The dead letter of the command of ``outcome``, which may take a moment."""
    where = (outcome.partition, outcome.offset)
    for _ in range(600):
        for letter in await items(kind.dead(limit=1)):
            if (letter.partition, letter.offset) == where:
                return letter
        await asyncio.sleep(0.1)
    raise AssertionError("the command is not dead-lettered")


async def test_erase_then_send_is_pending_and_dead_lettered(
    clients: Clients, agent_id: str
) -> None:
    client = clients()
    agent = client.agent(clients.env.types["sealed"], agent_id)
    await processed(agent, ADD_2)

    erased = await call(agent.erase, wait="processed", timeout_ms=LONG)
    later = await call(agent.send, ADD_2, wait="processed", timeout_ms=3_000)

    assert isinstance(erased, truso.Accepted)
    assert erased.idempotency_key is None
    assert isinstance(later, truso.Pending)
    assert later.seq is None
    await dead_letter_of(client.type(clients.env.types["sealed"]), later)


async def test_regenerate_on_a_type_without_a_view_is_rejected(
    clients: Clients, agent_id: str
) -> None:
    agent = counter(clients, agent_id)
    await processed(agent, ADD_2)

    # The counter has no conversation policy, so no generator: not `no_view`,
    # which tests/send.rs shows for a type that has one and no view yet
    # (truso-runtime, dispatch.rs: RegenError::UnknownGenerator).
    with pytest.raises(truso.Rejected) as raised:
        await call(agent.regenerate, wait="processed", timeout_ms=LONG)

    assert raised.value.reason == "unknown_generator"


async def seven_outputs(agent: Any) -> None:
    for _ in range(7):
        await output(agent, ADD_2)


async def test_outputs_pager_reads_to_the_end_in_seq_order(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id)
    await seven_outputs(agent)

    found = await items(agent.outputs(limit=2))
    read = await pages(agent.outputs(limit=2))

    assert [item.payload["value"] for item in found] == [2, 4, 6, 8, 10, 12, 14]
    assert [item.seq for item in found] == sorted(item.seq for item in found)
    assert all(len(page.items) <= 2 for page in read)
    assert [item.seq for page in read for item in page.items] == [item.seq for item in found]
    assert [page.more for page in read][-1] is False


async def test_pager_cursor_resumes_after_more_false(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id)
    await output(agent, ADD_2)
    pager = agent.outputs()
    assert pager.cursor is None
    assert len(await items(pager)) == 1
    cursor = pager.cursor
    assert cursor

    await output(agent, ADD_2)

    later = agent.outputs(cursor=cursor)
    assert [item.payload for item in await items(later)] == [{"value": 4}]
    assert later.cursor != cursor


async def test_journal_pager(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id)
    for _ in range(3):
        await output(agent, ADD_2)

    records = await items(agent.journal(limit=2))

    assert all(isinstance(record, truso.Record) for record in records)
    assert len(records) == len(await items(agent.journal()))
    assert len(records) >= 9
    assert [record.seq for record in records] == list(range(records[0].seq, records[-1].seq + 1))
    assert [record.kind for record in records].count("InputReceived") == 3


async def test_dead_letters(clients: Clients, agent_id: str) -> None:
    client = clients()
    agent = client.agent(clients.env.types["sealed"], agent_id)
    await processed(agent, ADD_2)
    await call(agent.erase, wait="processed", timeout_ms=LONG)
    sent = [await call(agent.send, ADD_2) for _ in range(2)]

    kind = client.type(clients.env.types["sealed"])
    for outcome in sent:
        letter = await dead_letter_of(kind, outcome)
        assert isinstance(letter, truso.DeadLetter)
        assert letter.reason


async def test_owners(clients: Clients) -> None:
    owners = await call(clients().type(clients.env.types["counter"]).owners)

    assert isinstance(owners, truso.Owners)
    assert owners.partitions == 4
    assert owners.owners
    assert {owner.node_id for owner in owners.owners} == {"sdk-env-node"}


@pytest.mark.parametrize("name", ["acct/1 ż?#%2F", "..", "."])
async def test_agent_id_with_slash_and_unicode_reaches_the_same_agent(
    clients: Clients, agent_id: str, name: str
) -> None:
    # Unique for each run, except for the ids that are nothing but dots.
    id = name if name in (".", "..") else f"{name}/{agent_id}"
    agent = clients().agent(clients.env.types["idle" if name in (".", "..") else "counter"], id)

    if name in (".", ".."):
        # No node runs `idle`: nothing is left behind for the other client to find.
        assert isinstance(await call(agent.send, ADD_2), truso.Stored)
        assert await items(agent.outputs()) == []
        return
    await output(agent, ADD_2)
    await output(agent, ADD_2)

    found = await items(agent.outputs())
    assert [(item.agent_id, item.payload["value"]) for item in found] == [(id, 2), (id, 4)]


async def test_no_token_is_unauthorized(clients: Clients, agent_id: str) -> None:
    agent = clients(None).agent(clients.env.types["counter"], agent_id)

    with pytest.raises(truso.Unauthorized) as sent:
        await call(agent.send, ADD_2)
    with pytest.raises(truso.Unauthorized):
        await items(agent.outputs())

    assert sent.value.status == 401


async def test_sender_token_cannot_read_is_forbidden(clients: Clients, agent_id: str) -> None:
    agent = counter(clients, agent_id, "sender")

    with pytest.raises(truso.Forbidden):
        await items(agent.outputs())


async def test_elsewhere_token_is_forbidden_or_not_found_as_the_gateway_answers(
    clients: Clients, agent_id: str
) -> None:
    # tests/send.rs, role_and_type_checks_on_every_write_route: 403, for a type
    # it is not of, served or not.
    client = clients("elsewhere")

    for type in (clients.env.types["counter"], "nothing"):
        with pytest.raises(truso.Forbidden):
            await call(client.agent(type, agent_id).send, ADD_2)
        with pytest.raises(truso.Forbidden):
            await call(client.type(type).owners)


async def test_unknown_type_is_not_found(clients: Clients, agent_id: str) -> None:
    client = clients()

    with pytest.raises(truso.NotFound):
        await call(client.agent("nothing", agent_id).send, ADD_2)
    with pytest.raises(truso.NotFound):
        await call(client.type("nothing").owners)


async def test_oversized_body_is_payload_too_large(clients: Clients, agent_id: str) -> None:
    # One byte over the backend's record limit less the gateway's headroom, as
    # in tests/send.rs: body_over_the_limit_is_413_and_nothing_is_stored. Far
    # over it, the gateway closes the connection while the body is still being
    # written, and the async client can then lose the 413.
    postgres = os.environ.get("TRUSO_TEST_STORAGE") == "postgres"
    limit = (16 * 1024 * 1024 if postgres else 1_000_000) - 4_096
    payload = bytes(limit + 1)

    with pytest.raises(truso.PayloadTooLarge) as raised:
        await call(counter(clients, agent_id).send, payload)

    assert (raised.value.status, raised.value.maybe_stored) == (413, False)


async def until(condition: Any) -> None:
    for _ in range(3_000):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("it did not happen")


async def test_not_ready_is_retried_until_the_gateway_is_back(
    clients: Clients, env: Env, agent_id: str
) -> None:
    agent = clients(counted=True, max_retries=1_000).agent(env.types["counter"], agent_id)
    await asyncio.to_thread(env.stop_gateway)
    try:
        sending = asyncio.create_task(call(agent.send, ADD_2))
        await until(lambda: clients.attempts >= 2)
        assert not sending.done()
    finally:
        await asyncio.to_thread(env.start_gateway)

    assert isinstance(await sending, truso.Stored)


async def test_connection_refused_on_erase_is_not_retried_and_says_maybe_stored(
    clients: Clients, env: Env, agent_id: str
) -> None:
    client = clients(counted=True)
    agent = client.agent(env.types["sealed"], agent_id)
    await asyncio.to_thread(env.stop_gateway)
    try:
        with pytest.raises(truso.TransportError) as raised:
            await call(agent.erase)
        assert await call(client.ready) is False
    finally:
        await asyncio.to_thread(env.start_gateway)

    assert raised.value.maybe_stored is True
    assert raised.value.cause_type == "ConnectError"
    # One attempt of the erase, and one of ``ready``.
    assert clients.attempts == 2


async def test_max_retries_zero_fails_at_once(clients: Clients, env: Env, agent_id: str) -> None:
    agent = clients(counted=True, max_retries=0).agent(env.types["counter"], agent_id)
    await asyncio.to_thread(env.stop_gateway)
    try:
        with pytest.raises(truso.TransportError):
            await call(agent.send, ADD_2)
    finally:
        await asyncio.to_thread(env.start_gateway)

    assert clients.attempts == 1
