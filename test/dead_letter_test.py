import json
import unittest
import unittest.mock as mock

from nats.errors import ConnectionClosedError, TimeoutError
from nats.js.errors import NoStreamResponseError

from message_store.subscriptions.subscription import Subscription


class DeadLetterTests(unittest.IsolatedAsyncioTestCase):
    async def test_dead_letter_is_saved_before_the_message_is_terminated(self):
        calls = mock.Mock()
        message = create_jetstream_message(num_delivered=4)
        calls.attach_mock(message.term, "term")
        publish = mock.AsyncMock()
        calls.attach_mock(publish, "publish")

        await run_subscription([message], publish)

        self.assertEqual([name for name, _, _ in calls.mock_calls], ["publish", "term"])

    async def test_dead_letter_is_retried_when_the_stream_does_not_respond(self):
        message = create_jetstream_message(num_delivered=4)
        publish = mock.AsyncMock(side_effect=[NoStreamResponseError(), None])

        await run_subscription([message], publish)

        self.assertEqual(publish.await_count, 2)
        message.term.assert_awaited_once()

    async def test_message_is_not_lost_when_the_dead_letter_cannot_be_saved(self):
        failed = create_jetstream_message(num_delivered=4)
        valid = create_jetstream_message()
        publish = mock.AsyncMock(side_effect=TimeoutError())

        await run_subscription([failed, valid], publish)

        failed.term.assert_not_called()
        failed.nak.assert_awaited_once_with(delay=5)
        valid.ack.assert_awaited_once()


async def run_subscription(messages, publish):
    """Delivers the messages one by one and then closes the connection"""
    pull_subscription = mock.Mock(
        fetch=mock.AsyncMock(
            side_effect=[[message] for message in messages] + [ConnectionClosedError()]
        )
    )
    subscription = Subscription(
        nats_connection=mock.Mock(is_closed=False),
        jetstream_client=mock.Mock(
            pull_subscribe=mock.AsyncMock(return_value=pull_subscription),
            publish=publish,
        ),
        nats_subject_prefix="prefix.",
        subject="subject",
        consumer_name="consumer",
        handlers={"TheEvent": lambda message: None},
        dead_letter_subject="prefix.dead",
    )
    await subscription.start()


def create_jetstream_message(num_delivered=1):
    message = mock.AsyncMock(
        subject="prefix.subject",
        data=json.dumps({"type": "TheEvent", "data": {}}).encode(),
        metadata=mock.Mock(num_delivered=num_delivered, sequence=mock.Mock(stream=1)),
    )
    message.metadata.timestamp.timestamp.return_value = 0
    return message
