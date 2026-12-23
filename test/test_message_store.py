"""
message-store test suite
assumes local nats instance (ideally fresh) available at port 4222
"""
import asyncio

import pytest
import pytest_asyncio

import nats
import nats.js.errors
from nats.aio.client import Client

from message_store import Message, MessageStore, Projection


@pytest_asyncio.fixture
async def nats_client():
    async with asyncio.Semaphore(1):
        client = await nats.connect("nats://127.0.0.1:4222")
        jetstream = client.jetstream()
        # ensure no streams exist for each test
        for stream_info in await jetstream.streams_info():
            await jetstream.delete_stream(stream_info.config.name)
        yield client
        await client.close()


@pytest.mark.asyncio
async def test_consumer_creation(nats_client: Client):
    message_store = MessageStore(nats_client, prefix="test", should_create_missing_streams=True)
    stream_suffix = "make-stream"
    await message_store.ensure_stream(stream_suffix)
    streams_info = await message_store._jetstream.streams_info()
    assert any([si.config.name.endswith(stream_suffix) for si in streams_info])


@pytest.mark.asyncio
async def test_consumer_creation_failure(nats_client: Client):
    message_store = MessageStore(nats_client, prefix="test", should_create_missing_streams=False)
    with pytest.raises(Exception):
        await message_store.ensure_stream("dont-make-stream")


def create_collect_projection() -> Projection:
    return Projection(
        init=lambda: [],
        handlers={"TheEvent": lambda state, message: state + [message.data["n"]]},
    )


@pytest_asyncio.fixture
async def message_store_with_interleaved_messages(nats_client: Client):
    """subject cat.a has seqs 1, 52 and 103, separated by messages for other subjects"""
    message_store = MessageStore(nats_client, prefix="test", should_create_missing_streams=True)
    await message_store.ensure_stream("cat")
    for n in range(3):
        await message_store.publish_message("cat.a", Message("TheEvent", {"n": n}))
        for other in range(50):
            await message_store.publish_message(f"cat.other-{other}", Message("TheEvent", {"n": -1}))
    return message_store


@pytest.mark.asyncio
async def test_fetch_only_projects_messages_of_the_subject(message_store_with_interleaved_messages):
    message_store = message_store_with_interleaved_messages
    result = await asyncio.wait_for(message_store.fetch("cat.a", create_collect_projection()), 5)
    assert result == [0, 1, 2]
    assert await message_store._jetstream.consumers_info("test-cat") == []


@pytest.mark.asyncio
async def test_fetch_with_wildcard_subject(message_store_with_interleaved_messages):
    message_store = message_store_with_interleaved_messages
    result = await asyncio.wait_for(message_store.fetch("cat.>", create_collect_projection()), 5)
    assert len(result) == 153


@pytest.mark.asyncio
async def test_fetch_subject_without_messages_returns_init(message_store_with_interleaved_messages):
    message_store = message_store_with_interleaved_messages
    result = await asyncio.wait_for(message_store.fetch("cat.missing", create_collect_projection()), 5)
    assert result == []


@pytest.mark.asyncio
async def test_fetch_when_stream_does_not_exist_raises(nats_client: Client):
    message_store = MessageStore(nats_client, prefix="test")
    with pytest.raises(nats.js.errors.NotFoundError):
        await message_store.fetch("missing.a", create_collect_projection())
