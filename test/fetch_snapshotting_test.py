import asyncio
import unittest
import unittest.mock as mock
from datetime import date

import nats.errors
import nats.js.errors
from nats.js.api import ConsumerConfig, DeliverPolicy

from fetch_test import TestableFetch, create_count_projection
from message_store import Projection, Snapshot, Snapshotting

EVENT = {"type": "TheEvent", "data": {}}
UNHANDLED_EVENT = {"type": "UnrelatedEvent", "data": {}}
SNAPSHOTTING = Snapshotting(name="count", version="1")


def create_repository(snapshot=None):
    return mock.AsyncMock(
        retrieve=mock.AsyncMock(return_value=snapshot), save=mock.AsyncMock()
    )


def run_fetch(fetch, projection=None, snapshotting=SNAPSHOTTING, until_seq=None):
    return asyncio.run(
        fetch.fetch(
            "subject",
            projection or create_count_projection(),
            until_seq=until_seq,
            snapshotting=snapshotting,
        )
    )


class FetchSnapshottingTests(unittest.TestCase):
    def assert_saved(self, repository, serialized_result, last_seq):
        repository.save.assert_called_once_with(
            name="count",
            version="1",
            subject="subject",
            snapshot=Snapshot(serialized_result, last_seq),
        )

    def assert_full_replay(self, fetch):
        fetch.subscribe_mock.assert_called_once_with(
            mock.ANY, stream="the-stream", ordered_consumer=True
        )

    def test_repository_is_not_used_when_snapshotting_is_not_requested(self):
        repository = create_repository()
        fetch = TestableFetch([EVENT], snapshot_repository=repository)

        run_fetch(fetch, snapshotting=None)

        repository.retrieve.assert_not_called()
        repository.save.assert_not_called()

    def test_without_a_snapshot_replays_everything_and_saves(self):
        repository = create_repository()
        fetch = TestableFetch([EVENT] * 2, snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch), {"count": 2})

        repository.retrieve.assert_called_once_with(
            name="count", version="1", subject="subject"
        )
        self.assert_full_replay(fetch)
        self.assert_saved(repository, '{"count": 2}', 2)

    def test_with_a_snapshot_only_reads_the_messages_after_it(self):
        repository = create_repository(Snapshot('{"count": 10}', 5))
        fetch = TestableFetch(
            [EVENT], sequence_numbers=[8], snapshot_repository=repository
        )

        self.assertEqual(run_fetch(fetch), {"count": 11})

        fetch.subscribe_mock.assert_called_once_with(
            "the_nats_env_subject_prefix.subject",
            stream="the-stream",
            ordered_consumer=True,
            config=ConsumerConfig(
                deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=6
            ),
        )
        self.assert_saved(repository, '{"count": 11}', 8)

    def test_messages_already_in_the_snapshot_are_skipped_if_redelivered(self):
        """nats-py restarts an ordered consumer from seq 1 if it is reset before the first message"""
        repository = create_repository(Snapshot('{"count": 2}', 2))
        fetch = TestableFetch([EVENT] * 3, snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch), {"count": 3})

    def test_snapshot_that_is_up_to_date_is_returned_without_subscribing(self):
        repository = create_repository(Snapshot('{"count": 10}', 5))
        fetch = TestableFetch(
            [EVENT], sequence_numbers=[5], snapshot_repository=repository
        )

        self.assertEqual(run_fetch(fetch), {"count": 10})

        fetch.subscribe_mock.assert_not_called()
        repository.save.assert_not_called()

    def test_falsy_snapshot_values_are_used(self):
        for serialized, value in [("null", None), ("false", False), ("0", 0)]:
            with self.subTest(value=value):
                repository = create_repository(Snapshot(serialized, 1))
                fetch = TestableFetch([EVENT], snapshot_repository=repository)
                projection = Projection(init=lambda: "init", handlers={})

                self.assertIs(run_fetch(fetch, projection), value)

    def test_saves_the_last_sequence_read_even_if_not_handled(self):
        repository = create_repository()
        fetch = TestableFetch(
            [EVENT, UNHANDLED_EVENT, UNHANDLED_EVENT], snapshot_repository=repository
        )

        run_fetch(fetch)

        self.assert_saved(repository, '{"count": 1}', 3)

    def test_snapshot_ahead_of_the_last_message_is_replaced(self):
        """happens when the stream is recreated"""
        repository = create_repository(Snapshot('{"count": 500}', 500))
        fetch = TestableFetch([EVENT] * 2, snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch), {"count": 2})

        self.assert_full_replay(fetch)
        self.assert_saved(repository, '{"count": 2}', 2)

    def test_snapshot_is_ignored_when_the_subject_has_no_messages(self):
        repository = create_repository(Snapshot('{"count": 500}', 500))
        fetch = TestableFetch(snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch), {"count": 0})

        repository.save.assert_not_called()

    def test_snapshot_past_until_seq_is_ignored_and_not_overwritten(self):
        repository = create_repository(Snapshot('{"count": 3}', 3))
        fetch = TestableFetch([EVENT] * 3, snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch, until_seq=2), {"count": 2})

        self.assert_full_replay(fetch)
        repository.save.assert_not_called()

    def test_snapshot_at_until_seq_is_returned_without_subscribing(self):
        repository = create_repository(Snapshot('{"count": 2}', 2))
        fetch = TestableFetch([EVENT] * 3, snapshot_repository=repository)

        self.assertEqual(run_fetch(fetch, until_seq=2), {"count": 2})

        fetch.subscribe_mock.assert_not_called()

    def test_saves_at_until_seq_when_there_is_no_snapshot(self):
        repository = create_repository()
        fetch = TestableFetch([EVENT] * 3, snapshot_repository=repository)

        run_fetch(fetch, until_seq=2)

        self.assert_saved(repository, '{"count": 2}', 2)

    def test_failure_retrieving_replays_everything_and_does_not_save(self):
        for error in [
            nats.errors.TimeoutError(),
            nats.js.errors.BucketNotFoundError(),
        ]:
            with self.subTest(error=error):
                repository = create_repository()
                repository.retrieve.side_effect = error
                fetch = TestableFetch([EVENT] * 2, snapshot_repository=repository)

                with self.assertLogs("MessageStore", "WARNING"):
                    self.assertEqual(run_fetch(fetch), {"count": 2})

                repository.save.assert_not_called()

    def test_temporary_failure_saving_still_returns_the_result(self):
        repository = create_repository()
        repository.save.side_effect = nats.errors.TimeoutError()
        fetch = TestableFetch([EVENT] * 2, snapshot_repository=repository)

        with self.assertLogs("MessageStore", "WARNING"):
            self.assertEqual(run_fetch(fetch), {"count": 2})

    def test_invalid_bucket_name_is_raised(self):
        repository = create_repository()
        repository.retrieve.side_effect = nats.js.errors.InvalidBucketNameError()
        fetch = TestableFetch([EVENT], snapshot_repository=repository)

        with self.assertRaises(nats.js.errors.InvalidBucketNameError):
            run_fetch(fetch)

    def test_results_that_can_not_be_serialized_raise(self):
        projection = Projection(
            init=lambda: None, handlers={"TheEvent": lambda *_: date(2026, 1, 2)}
        )

        with self.assertRaises(TypeError):
            run_fetch(
                TestableFetch([EVENT], snapshot_repository=create_repository()),
                projection,
            )

    def test_custom_serialize_and_deserialize(self):
        snapshotting = Snapshotting(
            name="count",
            version="1",
            serialize=lambda value: value.isoformat(),
            deserialize=date.fromisoformat,
        )
        projection = Projection(
            init=lambda: date(2000, 1, 1),
            handlers={"TheEvent": lambda state, _: state.replace(day=state.day + 1)},
        )
        repository = create_repository(Snapshot("2026-01-02", 1))
        fetch = TestableFetch(
            [EVENT], sequence_numbers=[2], snapshot_repository=repository
        )

        result = run_fetch(fetch, projection, snapshotting)

        self.assertEqual(result, date(2026, 1, 3))
        self.assert_saved(repository, "2026-01-03", 2)
