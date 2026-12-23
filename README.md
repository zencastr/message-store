![Test Coverage](test/coverage.svg)

# Zencastr Message Store for Python

Message store implementation in Python

This package implements an event sourcing model of storing application data. It is similar to [Eventide](http://docs.eventide-project.org/core-concepts/event-sourcing.html#pub-sub).


## Usage

```python
# python3 -m asyncio
client = await nats.connect("nats://localhost:4222")
message_store = MessageStore(client, "env", should_create_missing_streams=True)

# Create stream
await message_store.ensure_stream("stream-name")

# Prepare subscription with handlers
subscription = message_store.create_subscription(
    "stream-name.>",
    "durable-consumer-name",
    handlers={
        "Command": lambda msg: print(msg.seq, msg.subject, msg.data, sep="\t"),
        "FailingCommand": lambda msg: 1 / 0,
    },
)
subscription.start()

# Publish messages and await processing

await message_store.publish_message("stream-name.unique-id1", Message("Command", {"key": "value"}))
# `1   stream-name.unique-id   {'key': 'value'}`
await message_store.publish_message("stream-name.unique-id2", Message("FailingCommand", {"key": "badvalue"}))
# NOTE: Default behavior is to retry 3 times, on the 4th attempt it will TERM the message
# Failed to handle message with subject env.stream-name.unique-id2, seq: 2, data: b'{"type": "FailingCommand", "data": {"key": "badvalue"}}', exception: ZeroDivisionError division by zero
# Failed to handle message with subject env.stream-name.unique-id2, seq: 2, data: b'{"type": "FailingCommand", "data": {"key": "badvalue"}}', exception: ZeroDivisionError division by zero
# Failed to handle message with subject env.stream-name.unique-id2, seq: 2, data: b'{"type": "FailingCommand", "data": {"key": "badvalue"}}', exception: ZeroDivisionError division by zero
# Giving up on processing message #2, subject env.stream-name.unique-id2 from stream env-stream-name. This attempt (#4) exceeds max
await asyncio.sleep(1)  # Leave time for the messages to be processed
```

## Projections

`fetch` reads all the messages of a subject and reduces them to a single value:

```python
order_count = Projection(
    init=lambda: {"count": 0},
    handlers={"OrderCreated": lambda state, msg: {"count": state["count"] + 1}},
)
result = await message_store.fetch("orders.customer-1", order_count)

# Ignore messages with a sequence number greater than 42
result = await message_store.fetch("orders.customer-1", order_count, until_seq=42)
```

### Snapshotting

With snapshotting the result is saved, and the next fetch only reads the messages that came after it:

```python
result = await message_store.fetch(
    "orders.customer-1",
    order_count,
    snapshotting=Snapshotting(name="order-count", version="1"),
)
```

**Create the bucket first.** Snapshots are saved in a NATS KV bucket named `{prefix}-py-{name}-v{version}`
(`env-py-order-count-v1` if the prefix is `env`). It is never created automatically, so that you choose its TTL, size and
replicas, for example:

```sh
nats kv add env-py-order-count-v1 --replicas=3 --ttl=30d
```

The prefix, name and version can only have letters, numbers, `-` and `_` (`1.0` is not a valid version).

**Change the version**, and create the new bucket before deploying, when:

- the projection's handlers change
- the shape of the result, or how it is serialized, changes
- the stream is recreated, or messages are deleted from it. A snapshot that is ahead of the subject's last message is
  ignored, but other cases can't be detected

**Results are saved as JSON.** Tuples come back as lists and integer dictionary keys come back as strings. For results that
JSON can't represent provide `serialize` (returns a `str`) and `deserialize`:

```python
Snapshotting(
    name="order",
    version="1",
    serialize=lambda order: order.model_dump_json(),
    deserialize=Order.model_validate_json,
)
```

**When something goes wrong:** an invalid bucket name (`InvalidBucketNameError`) or a result that can't be serialized raises.
For any other problem with the snapshots, including a missing bucket, a warning is logged and `fetch` reads all the messages
instead.

To save snapshots somewhere else pass your own `SnapshotRepository` to `MessageStore(..., snapshot_repository=...)`.

## Authors

- Rui Figueiredo (@ruidfigueiredo)
- Alex Cannan (@alexcannan)
