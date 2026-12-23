"""
Snapshotting against a real server, see test_message_store.py for what these tests assume
"""
import asyncio

import pytest
import pytest_asyncio

import nats.js.errors
from nats.aio.client import Client

from message_store import (
    KvSnapshotRepository,
    Message,
    MessageStore,
    Projection,
    Snapshot,
    Snapshotting,
)

SNAPSHOTTING = Snapshotting(name="numbers", version="1")
BUCKET = "test-py-numbers-v1"


def create_projection(handled) -> Projection:
    """handled collects every message that is given to the handler, so we can tell what was replayed"""

    def handle(state, message):
        handled.append(message.data["n"])
        return state + [message.data["n"]]

    return Projection(init=lambda: [], handlers={"TheEvent": handle})


async def fetch(message_store, subject="cat.a", **options):
    handled = []
    options = {"snapshotting": SNAPSHOTTING, **options}
    result = await asyncio.wait_for(
        message_store.fetch(subject, create_projection(handled), **options), 5
    )
    return result, handled


async def publish(message_store, *numbers, subject="cat.a"):
    for n in numbers:
        await message_store.publish_message(subject, Message("TheEvent", {"n": n}))


@pytest_asyncio.fixture
async def message_store(nats_client: Client):
    message_store = MessageStore(
        nats_client, prefix="test", should_create_missing_streams=True
    )
    await message_store.ensure_stream("cat")
    return message_store


@pytest_asyncio.fixture
async def bucket(nats_client: Client):
    return await nats_client.jetstream().create_key_value(bucket=BUCKET)


@pytest.mark.asyncio
async def test_second_fetch_only_replays_new_messages(message_store, bucket):
    await publish(message_store, 1, 2)
    assert await fetch(message_store) == ([1, 2], [1, 2])
    assert await fetch(message_store) == ([1, 2], [])
    await publish(message_store, -1, subject="cat.b")
    await publish(message_store, 3)
    assert await fetch(message_store) == ([1, 2, 3], [3])
    assert await message_store._jetstream.consumers_info("test-cat") == []


@pytest.mark.asyncio
async def test_subjects_have_separate_snapshots(message_store, bucket):
    await publish(message_store, 1)
    await publish(message_store, 2, subject="cat.b")
    for _ in range(2):
        assert (await fetch(message_store, "cat.a"))[0] == [1]
        assert (await fetch(message_store, "cat.b"))[0] == [2]
        assert (await fetch(message_store, "cat.*"))[0] == [1, 2]
        assert (await fetch(message_store, "cat.>"))[0] == [1, 2]


@pytest.mark.asyncio
async def test_recreated_stream_does_not_return_the_old_result(message_store, bucket):
    await publish(message_store, 1, 2, 3)
    await fetch(message_store)
    await message_store._jetstream.delete_stream("test-cat")
    await message_store.ensure_stream("cat")
    await publish(message_store, 9)
    assert (await fetch(message_store))[0] == [9]
    assert await fetch(message_store) == ([9], [])


@pytest.mark.asyncio
async def test_missing_bucket_logs_a_warning_and_is_not_created(message_store, caplog):
    await publish(message_store, 1, 2)
    for _ in range(2):
        assert await fetch(message_store) == ([1, 2], [1, 2])
    assert "BucketNotFoundError" in caplog.text
    assert "test-py-numbers-v1" in caplog.text
    streams = await message_store._jetstream.streams_info()
    assert [stream.config.name for stream in streams] == ["test-cat"]


@pytest.mark.asyncio
async def test_bucket_created_later_is_used_without_restarting(message_store):
    await publish(message_store, 1)
    await fetch(message_store)
    await message_store._jetstream.create_key_value(bucket=BUCKET)
    assert await fetch(message_store) == ([1], [1])
    assert await fetch(message_store) == ([1], [])


@pytest.mark.asyncio
async def test_invalid_version_raises(message_store):
    await publish(message_store, 1)
    with pytest.raises(nats.js.errors.InvalidBucketNameError):
        await fetch(
            message_store, snapshotting=Snapshotting(name="numbers", version="1.0")
        )


@pytest.mark.asyncio
async def test_bucket_deleted_after_being_used_falls_back_to_a_full_replay(
    message_store, bucket
):
    await publish(message_store, 1, 2)
    await fetch(message_store)
    await message_store._jetstream.delete_key_value(BUCKET)
    assert await fetch(message_store) == ([1, 2], [1, 2])


@pytest.mark.asyncio
async def test_result_too_big_for_the_bucket_is_still_returned(
    message_store, nats_client
):
    await nats_client.jetstream().create_key_value(bucket=BUCKET, max_value_size=5)
    await publish(message_store, 1, 2)
    for _ in range(2):
        assert await fetch(message_store) == ([1, 2], [1, 2])


@pytest.mark.asyncio
async def test_custom_snapshot_repository(nats_client):
    class InMemoryRepository:
        def __init__(self):
            self.snapshots = {}

        async def retrieve(self, *, name, version, subject):
            return self.snapshots.get((name, version, subject))

        async def save(self, *, name, version, subject, snapshot):
            self.snapshots[(name, version, subject)] = snapshot

    repository = InMemoryRepository()
    message_store = MessageStore(
        nats_client, "test", True, snapshot_repository=repository
    )
    await message_store.ensure_stream("cat")
    await publish(message_store, 1)
    await fetch(message_store)
    assert repository.snapshots == {("numbers", "1", "cat.a"): Snapshot("[1]", 1)}
    assert await fetch(message_store) == ([1], [])


@pytest.mark.asyncio
async def test_repository_opens_the_bucket_only_once(nats_client, bucket):
    jetstream = nats_client.jetstream()
    opened = []
    open_bucket = jetstream.key_value

    async def key_value(name):
        opened.append(name)
        return await open_bucket(name)

    jetstream.key_value = key_value
    repository = KvSnapshotRepository(jetstream, "test-")
    key = {"name": "numbers", "version": "1", "subject": "a.b"}

    assert await repository.retrieve(**key) is None
    await repository.save(**key, snapshot=Snapshot("[1]", 7))
    assert await repository.retrieve(**key) == Snapshot("[1]", 7)
    assert opened == [BUCKET]


@pytest.mark.asyncio
async def test_repository_deleted_key_is_no_snapshot(nats_client, bucket):
    repository = KvSnapshotRepository(nats_client.jetstream(), "test-")
    key = {"name": "numbers", "version": "1", "subject": "a"}
    await repository.save(**key, snapshot=Snapshot("[1]", 7))
    await bucket.delete("a")
    assert await repository.retrieve(**key) is None


@pytest.mark.asyncio
async def test_repository_supports_any_subject_and_keeps_them_apart(
    nats_client, bucket
):
    repository = KvSnapshotRepository(nats_client.jetstream(), "test-")
    subjects = ["a.*", "a.>", "a.=2A", "a.user:1", "a.usér@x", "a._star_"]
    for seq, subject in enumerate(subjects, 1):
        await repository.save(
            name="numbers", version="1", subject=subject, snapshot=Snapshot("1", seq)
        )
    for seq, subject in enumerate(subjects, 1):
        snapshot = await repository.retrieve(
            name="numbers", version="1", subject=subject
        )
        assert snapshot == Snapshot("1", seq), subject
