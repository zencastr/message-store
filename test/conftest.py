import asyncio

import nats
import pytest_asyncio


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
