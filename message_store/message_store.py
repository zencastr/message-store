import asyncio
import json
from typing import Awaitable, Optional, Dict, Callable, Mapping

from nats.aio.client import Client
import nats.errors
from nats.js.api import PubAck
import nats.js.errors

from .message import Message
from .message_store_protocol import MessageStoreProtocol
from .projections.fetch import Fetch
from .projections.projection import Projection
from .message_from_subscription import MessageFromSubscription
from .snapshots.kv_snapshot_repository import KvSnapshotRepository
from .snapshots.snapshotting import SnapshotRepository, Snapshotting
from .subscriptions.subscription import Subscription
from .message_store_logger import message_store_logger
from .timeout_exception import TimeoutException
from .retry_with_exponential_backoff import retry_with_exponential_backoff


class MessageStore(MessageStoreProtocol):
    def __init__(
        self,
        nats_connection: Client,
        prefix: str,
        should_create_missing_streams: bool = False,
        snapshot_repository: Optional[SnapshotRepository] = None,
    ):
        if prefix.endswith("."):
            prefix = prefix[:-1]
        self._nats_connection = nats_connection
        self._jetstream = nats_connection.jetstream()
        self._should_create_missing_streams = should_create_missing_streams
        self._nats_subject_prefix = f"{prefix}." if prefix != "" else ""
        self._nats_stream_prefix = f"{prefix}-" if prefix != "" else ""
        self._snapshot_repository = snapshot_repository or KvSnapshotRepository(
            self._jetstream, bucket_prefix=self._nats_stream_prefix
        )

    async def ensure_stream(
        self,
        category_name: str,
        max_bytes_on_create: int = 2**30,  # 1GB
        max_msg_size_on_create: int = 2**22,  # 4MB
    ) -> None:
        """
        Will create a stream with {prefix}.category_name if the constructor was
        called with should_create_missing_streams=True (default is False)
        Otherwise an exception will be raised
        The term category comes from here: http://docs.eventide-project.org/user-guide/stream-names/#parts
        max_bytes_on_create is the maximum number of bytes the entire stream can be, configured when the stream is created.
        max_msg_size_on_create is the maximum size of a single message in the stream, configured when the stream is created.
        """
        nats_stream_subject = f"{self._nats_subject_prefix}{category_name}.>"
        try:
            stream_name = await self._jetstream.find_stream_name_by_subject(
                nats_stream_subject
            )
            message_store_logger.info(
                f"Stream covering subject {nats_stream_subject} exists. Its name is {stream_name}"
            )

        except nats.js.errors.NotFoundError:
            new_stream_name = f"{self._nats_stream_prefix}{category_name}"
            if self._should_create_missing_streams:
                message_store_logger.info(
                    f"Stream covering subject {nats_stream_subject} does not exist, creating one named {new_stream_name}"
                )
                await self._jetstream.add_stream(
                    name=new_stream_name,
                    subjects=[nats_stream_subject],
                    max_bytes=max_bytes_on_create,
                    max_msg_size=max_msg_size_on_create,
                )
                message_store_logger.info(
                    f"Stream {new_stream_name} created successfuly"
                )
            else:
                raise Exception(
                    f"Stream covering subject {nats_stream_subject} does not exist, please create one named {new_stream_name}"
                ) from None

    async def publish_message(
        self,
        subject: str,
        message: Message,
        msg_id: Optional[str] = None,
        timeout_in_seconds: Optional[float] = 60,
        headers: Optional[Dict[str, str]] = None,
    ) -> PubAck:
        """
        Publishes a message with the format: type, data and optional metadata to
        the subject (automatically prefixed by the prefix provided to the ctor)
        Returns PubAck that contains:
        duplicate - was there a message published with the same msg_id inside the stream's duplicate window check
        seq - sequence number for the stream
        stream - stream name
        headers - optional NATS headers to attach (e.g. for trace context propagation). Merged with
        the Nats-Msg-Id header when msg_id is provided.
        """
        merged_headers: Optional[Dict[str, str]] = dict(headers) if headers else None
        if msg_id is not None:
            merged_headers = merged_headers or {}
            merged_headers["Nats-Msg-Id"] = msg_id

        return await retry_with_exponential_backoff(
            lambda: self._jetstream.publish(
                f"{self._nats_subject_prefix}{subject}",
                json.dumps(message.to_dict()).encode("utf8"),
                headers=merged_headers,
                timeout=timeout_in_seconds,
            ),
            max_retries=3,
            is_retriable=lambda e: isinstance(e, nats.js.errors.NoStreamResponseError)
            or getattr(e, "code", None) == 503,
            initial_backoff_time_in_seconds=0.25,
        )

    async def fetch(
        self,
        subject: str,
        projection: Projection,
        until_seq: Optional[int] = None,
        snapshotting: Optional[Snapshotting] = None,
    ):
        """
        Returns the result of projecting the messages of the subject (automatically prefixed by
        the prefix provided to the ctor)
        until_seq - ignore messages with a sequence number greater than this
        snapshotting - save the result and only project the messages that come after it the next
        time. By default snapshots are saved in the NATS KV bucket {prefix}-py-{name}-v{version},
        which has to exist, otherwise a warning is logged and all the messages are projected.
        """
        fetcher = Fetch(
            self._jetstream, self._nats_subject_prefix, self._snapshot_repository
        )

        return await retry_with_exponential_backoff(
            lambda: fetcher.fetch(
                subject, projection, until_seq=until_seq, snapshotting=snapshotting
            ),
            max_retries=5,
            initial_backoff_time_in_seconds=5,
            is_retriable=lambda e: isinstance(e, nats.errors.TimeoutError)
            or isinstance(e, asyncio.TimeoutError)
            or isinstance(e, nats.js.errors.NoStreamResponseError)
            or getattr(e, "code", None) == 503
            or (
                getattr(e, "code", None) == 404
                and getattr(e, "err_code", None) == 10014
            ),
        )  # err_code 10014 is consumer not found

    def create_subscription(
        self,
        subject: str,
        consumer_name: str,
        handlers: Mapping[str, Callable[[MessageFromSubscription], Awaitable | None]],
        max_number_of_retries: int = 3,
        dead_letter_subject: Optional[str] = None,
    ) -> Subscription:
        return Subscription(
            self._nats_connection,
            self._jetstream,
            self._nats_subject_prefix,
            subject,
            consumer_name,
            handlers,
            max_number_of_retries,
            dead_letter_subject=(
                f"{self._nats_subject_prefix}{dead_letter_subject}"
                if dead_letter_subject is not None
                else None
            ),
        )

    async def wait_for(
        self, subject: str, predicate: Callable[[Message], bool], timeout: int = 5
    ) -> Message:
        """
        Waits for a message (event/command) on the subject (automatically prefixed by the prefix provided to the ctor)
        that matches the predicate. Returns the message if found, otherwise raises TimeoutException
        """
        subscription = await self._nats_connection.subscribe(
            f"{self._nats_subject_prefix}{subject}"
        )

        async def start_timeout_countdown():
            await asyncio.sleep(timeout)
            try:
                await subscription.unsubscribe()
            except Exception:
                pass

        timeout_task = asyncio.create_task(start_timeout_countdown())

        async for msg in subscription.messages:
            message = Message.create_from_dict(json.loads(msg.data.decode("utf-8")))
            if predicate(message):
                timeout_task.cancel()
                try:
                    await subscription.unsubscribe()
                except Exception:
                    pass
                return message

        raise TimeoutException(f"Timed out waiting for a message on subject {subject}")
