import math

from nats.js.client import JetStreamContext
from nats.js.errors import NotFoundError
from .projection import Projection
from ..message_from_subscription import MessageFromSubscription

NO_MESSAGE_FOUND_ERROR_CODE = 10037


class Fetch:
    def __init__(self, jetstream_client: JetStreamContext, nats_subject_prefix: str):
        self._jetstream_client = jetstream_client
        self._nats_subject_prefix = nats_subject_prefix

    async def fetch(self, subject: str, projection: Projection, until_seq: int | None = None):
        prefixed_subject = f"{self._nats_subject_prefix}{subject}"
        # If the stream does not exist this will raise, and we let it
        stream_name = await self._jetstream_client.find_stream_name_by_subject(
            prefixed_subject
        )
        last_seq = await self._get_last_sequence_number(stream_name, prefixed_subject)
        if last_seq is None:
            return projection.get_result()

        subscription = await self._jetstream_client.subscribe(
            prefixed_subject, stream=stream_name, ordered_consumer=True
        )
        try:
            await self._project_messages(subscription, projection, last_seq, until_seq)
        finally:
            await subscription.unsubscribe()
            # nats-py only exposes the consumer's name publicly through the consumer info
            # api, which we want to avoid (see _get_last_sequence_number)
            await self._ensure_consumer_is_deleted(stream_name, subscription._consumer)

        return projection.get_result()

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

    async def _project_messages(
        self,
        subscription: JetStreamContext.PushSubscription,
        projection: Projection,
        last_seq: int,
        until_seq: int | None,
    ) -> None:
        max_seq = math.inf if until_seq is None else until_seq
        async for jetstream_message in subscription.messages:
            seq = jetstream_message.metadata.sequence.stream
            # until_seq is inclusive, but might not exist for this subject (or was deleted)
            if seq > max_seq:
                break

            message = MessageFromSubscription.create_from_js_message(
                self._nats_subject_prefix, jetstream_message
            )
            projection.handle(message.type, message)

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
