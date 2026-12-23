import math
from typing import AsyncIterator

from nats.js.api import ConsumerConfig, DeliverPolicy
from nats.js.client import JetStreamContext
from nats.js.errors import InvalidBucketNameError, NotFoundError
from .projection import Projection
from ..message_from_subscription import MessageFromSubscription
from ..message_store_logger import message_store_logger
from ..snapshots.snapshotting import Snapshot, SnapshotRepository, Snapshotting

NO_MESSAGE_FOUND_ERROR_CODE = 10037


class Fetch:
    def __init__(
        self,
        jetstream_client: JetStreamContext,
        nats_subject_prefix: str,
        snapshot_repository: SnapshotRepository,
    ):
        self._jetstream_client = jetstream_client
        self._nats_subject_prefix = nats_subject_prefix
        self._snapshot_repository = snapshot_repository

    async def fetch(
        self,
        subject: str,
        projection: Projection,
        until_seq: int | None = None,
        snapshotting: Snapshotting | None = None,
    ):
        prefixed_subject = f"{self._nats_subject_prefix}{subject}"
        # If the stream does not exist this will raise, and we let it
        stream_name = await self._jetstream_client.find_stream_name_by_subject(
            prefixed_subject
        )
        # The snapshot has to come first. Otherwise one that was saved in the meantime would
        # look like it is ahead of the last message
        snapshot, can_save = (
            await self._retrieve_snapshot(subject, snapshotting, until_seq)
            if snapshotting
            else (None, False)
        )
        last_seq = await self._get_last_sequence_number(stream_name, prefixed_subject)

        seq_already_projected = self._initialize_projection(
            projection, snapshot, snapshotting, last_seq
        )
        last_seq_read = await self._project_messages_after(
            seq_already_projected,
            stream_name,
            prefixed_subject,
            projection,
            last_seq,
            until_seq,
        )

        if snapshotting and can_save and last_seq_read is not None:
            await self._save_snapshot(subject, snapshotting, projection, last_seq_read)
        return projection.get_result()

    async def _retrieve_snapshot(
        self, subject: str, snapshotting: Snapshotting, until_seq: int | None
    ) -> tuple[Snapshot | None, bool]:
        """Returns the snapshot (if there is one we can use) and whether we can save a new one"""
        try:
            snapshot = await self._snapshot_repository.retrieve(
                name=snapshotting.name, version=snapshotting.version, subject=subject
            )
        except InvalidBucketNameError:
            # The snapshotting name or version can never work
            raise
        except Exception:
            message_store_logger.warning(
                f"Failed to retrieve the snapshot for {subject}, continuing without it",
                exc_info=True,
            )
            # Saving would most likely fail as well
            return None, False

        if snapshot is not None and snapshot.last_seq > _or_infinity(until_seq):
            # It includes messages we don't want, and we don't want to replace it with an older one
            return None, False
        return snapshot, True

    async def _save_snapshot(
        self,
        subject: str,
        snapshotting: Snapshotting,
        projection: Projection,
        last_seq: int,
    ) -> None:
        # Not being able to serialize the result is a mistake in the projection or in the
        # snapshotting options, so we let it raise
        snapshot = Snapshot(snapshotting.serialize(projection.get_result()), last_seq)
        try:
            await self._snapshot_repository.save(
                name=snapshotting.name,
                version=snapshotting.version,
                subject=subject,
                snapshot=snapshot,
            )
        except Exception:
            message_store_logger.warning(
                f"Failed to save the snapshot for {subject}, continuing without saving it",
                exc_info=True,
            )

    def _initialize_projection(
        self,
        projection: Projection,
        snapshot: Snapshot | None,
        snapshotting: Snapshotting | None,
        last_seq: int | None,
    ) -> int:
        """
        Sets the projection's starting point, regardless of what a previous attempt that failed
        midway left there. Returns the sequence number of the last message it includes, 0 if none
        """
        # A snapshot ahead of the subject's last message means that the stream was recreated or
        # that messages were deleted, so it can't be trusted
        if snapshotting and snapshot and snapshot.last_seq <= (last_seq or 0):
            projection.restore(snapshotting.deserialize(snapshot.serialized_result))
            return snapshot.last_seq

        projection.reset()
        return 0

    async def _get_last_sequence_number(
        self, stream_name: str, prefixed_subject: str
    ) -> int | None:
        """
        Returns the sequence number of the last message for the subject, None if there aren't any.
        We use this to know when to stop reading instead of counting messages with the consumer
        info api because that has crashed the server when there was a very large number of messages
        for other subjects between two messages of the same subject
        """
        try:
            last_message = await self._jetstream_client.get_last_msg(
                stream_name, prefixed_subject
            )
        except NotFoundError as error:
            if error.err_code == NO_MESSAGE_FOUND_ERROR_CODE:
                return None
            raise
        return last_message.seq

    async def _project_messages_after(
        self,
        after_seq: int,
        stream_name: str,
        prefixed_subject: str,
        projection: Projection,
        last_seq: int | None,
        until_seq: int | None,
    ) -> int | None:
        """Returns the sequence number of the last message read, None if none was"""
        if min(last_seq or 0, _or_infinity(until_seq)) <= after_seq:
            return None

        subscription = await self._subscribe(stream_name, prefixed_subject, after_seq)
        last_seq_read = None
        try:
            async for message in self._read_messages(
                subscription, after_seq, last_seq or 0, _or_infinity(until_seq)
            ):
                projection.handle(message.type, message)
                last_seq_read = message.seq
        finally:
            await subscription.unsubscribe()
            # nats-py only exposes the consumer's name publicly through the consumer info
            # api, which we want to avoid (see _get_last_sequence_number)
            await self._ensure_consumer_is_deleted(stream_name, subscription._consumer)
        return last_seq_read

    async def _subscribe(
        self, stream_name: str, prefixed_subject: str, after_seq: int
    ) -> JetStreamContext.PushSubscription:
        if after_seq == 0:
            return await self._jetstream_client.subscribe(
                prefixed_subject, stream=stream_name, ordered_consumer=True
            )
        return await self._jetstream_client.subscribe(
            prefixed_subject,
            stream=stream_name,
            ordered_consumer=True,
            config=ConsumerConfig(
                deliver_policy=DeliverPolicy.BY_START_SEQUENCE,
                opt_start_seq=after_seq + 1,
            ),
        )

    async def _read_messages(
        self,
        subscription: JetStreamContext.PushSubscription,
        after_seq: int,
        last_seq: int,
        max_seq: float,
    ) -> AsyncIterator[MessageFromSubscription]:
        async for jetstream_message in subscription.messages:
            seq = jetstream_message.metadata.sequence.stream
            # nats-py restarts from the beginning of the stream if it has to recreate the
            # consumer before the first message arrives
            if seq <= after_seq:
                continue
            # max_seq is inclusive, but might not exist for this subject (or was deleted)
            if seq > max_seq:
                break

            yield MessageFromSubscription.create_from_js_message(
                self._nats_subject_prefix, jetstream_message
            )

            # >= because the message with last_seq can be deleted while we are reading, in
            # which case the next message we get is beyond it
            if seq >= min(last_seq, max_seq):
                break

    async def _ensure_consumer_is_deleted(self, stream_name: str, consumer_name: str) -> None:
        """
        Jetstream (at least synadia) sometimes takes its time to delete the consumer even when it's ephemeral
        This method will try to actively delete the consumer
        """
        try:
            await self._jetstream_client.delete_consumer(stream_name, consumer_name)
        except Exception:
            pass


def _or_infinity(seq: int | None) -> float:
    return math.inf if seq is None else seq
