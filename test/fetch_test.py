import unittest
import unittest.mock as mock
from message_store.projections.fetch import Fetch, Projection
import asyncio
import json

import nats.js.errors


class FetchTests(unittest.TestCase):
    def test_async_fetch_no_messages_returns_init(self):
        projection = mock.Mock()
        projection.get_result.return_value = {"result": "init"}
        fetch = TestableFetch(nats_prefix="the_nats_env_subject_prefix.")

        result = asyncio.run(fetch.fetch("some_subject.123", projection))

        fetch.get_last_msg_mock.assert_called_once_with(
            "the-stream", "the_nats_env_subject_prefix.some_subject.123"
        )
        fetch.subscribe_mock.assert_not_called()
        fetch.delete_consumer_mock.assert_not_called()
        self.assertEqual(result, {"result": "init"})

    def test_async_fetch_with_one_message_count_message_projection_returns_one(self):
        projection = Projection(
            init=lambda: {"count": 0},
            handlers={"TheEvent": lambda state, _: {"count": state["count"] + 1}},
        )
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}],
            nats_prefix="the_nats_env_subject_prefix.",
        )

        result = asyncio.run(fetch.fetch("subject", projection))

        fetch.subscribe_mock.assert_called_once_with(
            "the_nats_env_subject_prefix.subject",
            stream="the-stream",
            ordered_consumer=True,
        )
        fetch.delete_consumer_mock.assert_called_once_with(
            "the-stream", "the-consumer"
        )
        self.assertEqual(result, {"count": 1})

    def test_async_fetch_with_three_messages_count_message_projection_returns_three(
        self,
    ):
        projection = Projection(
            init=lambda: {"count": 0},
            handlers={"TheEvent": lambda state, _: {"count": state["count"] + 1}},
        )
        fetch = TestableFetch(
            nats_prefix="the_nats_env_subject_prefix.",
            messages_to_return=[
                {"type": "TheEvent", "data": {}},
                {"type": "TheEvent", "data": {}},
                {"type": "TheEvent", "data": {}},
                {"type": "UnrelatedEvent", "data": {}},
            ],
        )

        result = asyncio.run(fetch.fetch("some_subject.123", projection))

        fetch.subscribe_mock.assert_called_once_with(
            "the_nats_env_subject_prefix.some_subject.123",
            stream="the-stream",
            ordered_consumer=True,
        )
        fetch.delete_consumer_mock.assert_called_once_with(
            "the-stream", "the-consumer"
        )
        self.assertEqual(result, {"count": 3})

    def test_async_fetch_with_three_messages_count_and_until_seq_2_message_projection_returns_two(
        self,
    ):
        projection = Projection(
            init=lambda: {"count": 0},
            handlers={"TheEvent": lambda state, _: {"count": state["count"] + 1}},
        )
        fetch = TestableFetch(
            nats_prefix="the_nats_env_subject_prefix.",
            messages_to_return=[
                {"type": "TheEvent", "data": {}},  # seq 1
                {"type": "TheEvent", "data": {}},  # seq 2
                {"type": "TheEvent", "data": {}},  # seq 3
                {"type": "UnrelatedEvent", "data": {}},  # seq 4
            ],
        )

        result = asyncio.run(fetch.fetch("some_subject.123", projection, until_seq=2))

        fetch.subscribe_mock.assert_called_once_with(
            "the_nats_env_subject_prefix.some_subject.123",
            stream="the-stream",
            ordered_consumer=True,
        )
        fetch.delete_consumer_mock.assert_called_once_with(
            "the-stream", "the-consumer"
        )
        self.assertEqual(result, {"count": 2})

    def test_async_fetch_with_three_messages_count_and_until_seq_3_unrelated_message_affects_count_returns_two(
        self,
    ):
        projection = Projection(
            init=lambda: {"count": 0},
            handlers={"TheEvent": lambda state, _: {"count": state["count"] + 1}},
        )
        fetch = TestableFetch(
            nats_prefix="the_nats_env_subject_prefix.",
            messages_to_return=[
                {"type": "TheEvent", "data": {}},  # seq 1
                {"type": "UnrelatedEvent", "data": {}},  # seq 2
                {"type": "TheEvent", "data": {}},  # seq 3
                {"type": "TheEvent", "data": {}},  # seq 4
            ],
        )

        result = asyncio.run(fetch.fetch("some_subject.123", projection, until_seq=3))

        fetch.subscribe_mock.assert_called_once_with(
            "the_nats_env_subject_prefix.some_subject.123",
            stream="the-stream",
            ordered_consumer=True,
        )
        fetch.delete_consumer_mock.assert_called_once_with(
            "the-stream", "the-consumer"
        )
        self.assertEqual(result, {"count": 2})

    def test_fetch_never_uses_the_consumer_info_api(self):
        fetch = TestableFetch(messages_to_return=[{"type": "TheEvent", "data": {}}])

        asyncio.run(fetch.fetch("subject", create_count_projection()))

        fetch.subscription_mock.consumer_info.assert_not_called()

    def test_fetch_stops_at_last_sequence_number_when_there_are_gaps(self):
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}] * 2,
            sequence_numbers=[1, 5_000_000],
            fail_if_read_past_the_end=True,
        )

        result = asyncio.run(fetch.fetch("subject", create_count_projection()))

        self.assertEqual(result, {"count": 2})

    def test_fetch_ignores_messages_published_after_it_started(self):
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}] * 3,
            last_seq=2,
        )

        result = asyncio.run(fetch.fetch("subject", create_count_projection()))

        self.assertEqual(result, {"count": 2})

    def test_fetch_stops_when_last_message_was_deleted_and_a_newer_one_arrives(self):
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}] * 2,
            sequence_numbers=[1, 4],
            last_seq=3,
            fail_if_read_past_the_end=True,
        )

        result = asyncio.run(fetch.fetch("subject", create_count_projection()))

        self.assertEqual(result, {"count": 2})

    def test_fetch_stops_at_until_seq_without_waiting_for_the_next_message(self):
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}] * 2,
            last_seq=3,
            fail_if_read_past_the_end=True,
        )

        result = asyncio.run(
            fetch.fetch("subject", create_count_projection(), until_seq=2)
        )

        self.assertEqual(result, {"count": 2})

    def test_fetch_excludes_messages_after_an_until_seq_that_does_not_exist(self):
        fetch = TestableFetch(
            messages_to_return=[{"type": "TheEvent", "data": {}}] * 3,
            sequence_numbers=[1, 5, 9],
        )

        result = asyncio.run(
            fetch.fetch("subject", create_count_projection(), until_seq=3)
        )

        self.assertEqual(result, {"count": 1})

    def test_fetch_raises_when_stream_does_not_exist(self):
        fetch = TestableFetch()
        fetch.find_stream_mock.side_effect = nats.js.errors.NotFoundError()

        with self.assertRaises(nats.js.errors.NotFoundError):
            asyncio.run(fetch.fetch("subject", create_count_projection()))

    def test_fetch_raises_when_last_message_lookup_fails_for_other_reasons(self):
        errors = [
            nats.js.errors.ServiceUnavailableError(code=503),
            # stream not found, e.g. deleted after we looked up its name
            nats.js.errors.NotFoundError(code=404, err_code=10059),
        ]
        for error in errors:
            with self.subTest(error=error):
                fetch = TestableFetch()
                fetch.get_last_msg_mock.side_effect = error

                with self.assertRaises(type(error)):
                    asyncio.run(fetch.fetch("subject", create_count_projection()))

    def test_fetch_deletes_the_consumer_when_a_handler_raises(self):
        def failing_handler(state, message):
            raise ValueError("handler failed")

        projection = Projection(init=dict, handlers={"TheEvent": failing_handler})
        fetch = TestableFetch(messages_to_return=[{"type": "TheEvent", "data": {}}])

        with self.assertRaises(ValueError):
            asyncio.run(fetch.fetch("subject", projection))

        fetch.subscription_mock.unsubscribe.assert_called_once()
        fetch.delete_consumer_mock.assert_called_once_with("the-stream", "the-consumer")

    def test_fetch_returns_result_when_deleting_the_consumer_fails(self):
        fetch = TestableFetch(messages_to_return=[{"type": "TheEvent", "data": {}}])
        fetch.delete_consumer_mock.side_effect = nats.js.errors.NotFoundError()

        result = asyncio.run(fetch.fetch("subject", create_count_projection()))

        self.assertEqual(result, {"count": 1})

    def test_retrying_a_fetch_that_failed_midway_does_not_apply_messages_twice(self):
        projection = create_count_projection()
        messages = [{"type": "TheEvent", "data": {}}] * 2
        failing_fetch = TestableFetch(messages_to_return=messages, last_seq=3)
        failing_fetch.subscription_mock.messages = fail_after(
            failing_fetch.subscription_mock.messages, asyncio.TimeoutError()
        )
        with self.assertRaises(asyncio.TimeoutError):
            asyncio.run(failing_fetch.fetch("subject", projection))

        result = asyncio.run(
            TestableFetch(messages_to_return=messages).fetch("subject", projection)
        )

        self.assertEqual(result, {"count": 2})


async def fail_after(messages, error):
    async for message in messages:
        yield message
    raise error


def create_count_projection():
    return Projection(
        init=lambda: {"count": 0},
        handlers={"TheEvent": lambda state, _: {"count": state["count"] + 1}},
    )


class TestableFetch(Fetch):
    def __init__(
        self,
        messages_to_return=(),
        nats_prefix="the_nats_env_subject_prefix.",
        sequence_numbers=None,
        last_seq=None,
        fail_if_read_past_the_end=False,
        snapshot_repository=None,
    ):
        """
        sequence_numbers defaults to 1, 2, 3...
        last_seq is what the server reports as the last sequence number for the
        subject when fetch starts, it defaults to the last of sequence_numbers
        """
        sequence_numbers = sequence_numbers or range(1, len(messages_to_return) + 1)
        self.subscription_mock = mock.AsyncMock(
            messages=self._create_messages_iterator(
                messages_to_return, sequence_numbers, fail_if_read_past_the_end
            ),
            _consumer="the-consumer",
        )
        self.subscribe_mock = mock.AsyncMock(return_value=self.subscription_mock)
        self.find_stream_mock = mock.AsyncMock(return_value="the-stream")
        self.delete_consumer_mock = mock.AsyncMock()
        if messages_to_return:
            self.get_last_msg_mock = mock.AsyncMock(
                return_value=mock.Mock(seq=last_seq or sequence_numbers[-1])
            )
        else:
            self.get_last_msg_mock = mock.AsyncMock(
                side_effect=nats.js.errors.NotFoundError(
                    code=404, err_code=10037, description="no message found"
                )
            )
        super().__init__(
            mock.Mock(
                subscribe=self.subscribe_mock,
                find_stream_name_by_subject=self.find_stream_mock,
                get_last_msg=self.get_last_msg_mock,
                delete_consumer=self.delete_consumer_mock,
            ),
            nats_prefix,
            snapshot_repository or mock.AsyncMock(),
        )

    async def _create_messages_iterator(
        self, messages, sequence_numbers, fail_if_read_past_the_end
    ):
        for seq, message in zip(sequence_numbers, messages):
            yield mock.Mock(
                subject="some_subject_value_not_used",
                data=json.dumps(message).encode(),
                metadata=mock.Mock(sequence=mock.Mock(stream=seq)),
            )
        if fail_if_read_past_the_end:
            # a real subscription would block here waiting for another message
            raise AssertionError("fetch waited for a message that will never arrive")
