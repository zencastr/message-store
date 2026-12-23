import json
import unittest
import unittest.mock as mock

from nats.errors import ConnectionClosedError

from message_store.subscriptions.subscription import Subscription


class SubscriptionTests(unittest.IsolatedAsyncioTestCase):
    async def test_sync_handler_is_called_and_message_acked(self):
        handled = []
        message = create_jetstream_message(data={"n": 1})

        await run_subscription([message], {"TheEvent": lambda m: handled.append(m.data)})

        self.assertEqual(handled, [{"n": 1}])
        message.ack.assert_awaited_once()

    async def test_async_handler_is_awaited_and_message_acked(self):
        handled = []

        async def handler(m):
            handled.append(m.data)

        message = create_jetstream_message(data={"n": 1})

        await run_subscription([message], {"TheEvent": handler})

        self.assertEqual(handled, [{"n": 1}])
        message.ack.assert_awaited_once()

    async def test_lambda_returning_a_coroutine_is_awaited(self):
        handled = []

        async def handler(m):
            handled.append(m.data)

        message = create_jetstream_message(data={"n": 1})

        await run_subscription([message], {"TheEvent": lambda m: handler(m)})

        self.assertEqual(handled, [{"n": 1}])
        message.ack.assert_awaited_once()

    async def test_message_is_retried_when_coroutine_returned_by_lambda_fails(self):
        async def handler(m):
            raise ValueError("handler failed")

        message = create_jetstream_message()

        await run_subscription([message], {"TheEvent": lambda m: handler(m)})

        message.nak.assert_awaited_once()
        message.ack.assert_not_called()

    async def test_unparseable_message_is_retried_and_next_message_is_handled(self):
        handled = []
        unparseable = create_jetstream_message(raw_data=b"not json")
        valid = create_jetstream_message(data={"n": 2})

        await run_subscription(
            [unparseable, valid], {"TheEvent": lambda m: handled.append(m.data)}
        )

        unparseable.nak.assert_awaited_once()
        unparseable.term.assert_not_called()
        self.assertEqual(handled, [{"n": 2}])
        valid.ack.assert_awaited_once()

    async def test_unparseable_message_after_a_terminated_one_is_retried_not_terminated(
        self,
    ):
        terminated = create_jetstream_message()
        unparseable = create_jetstream_message(raw_data=b"not json")

        await run_subscription(
            [terminated, unparseable],
            {"TheEvent": lambda m: m.mark_for_termination()},
        )

        terminated.term.assert_awaited_once()
        unparseable.nak.assert_awaited_once()
        unparseable.term.assert_not_called()


async def run_subscription(messages, handlers):
    """Delivers the messages one by one and then closes the connection"""
    pull_subscription = mock.Mock(
        fetch=mock.AsyncMock(
            side_effect=[[message] for message in messages] + [ConnectionClosedError()]
        )
    )
    subscription = Subscription(
        nats_connection=mock.Mock(is_closed=False),
        jetstream_client=mock.Mock(
            pull_subscribe=mock.AsyncMock(return_value=pull_subscription)
        ),
        nats_subject_prefix="prefix.",
        subject="subject",
        consumer_name="consumer",
        handlers=handlers,
    )
    await subscription.start()


def create_jetstream_message(data=None, raw_data=None):
    if raw_data is None:
        raw_data = json.dumps({"type": "TheEvent", "data": data or {}}).encode()
    message = mock.AsyncMock(
        subject="prefix.subject",
        data=raw_data,
        metadata=mock.Mock(num_delivered=1, sequence=mock.Mock(stream=1)),
    )
    message.metadata.timestamp.timestamp.return_value = 0
    return message
