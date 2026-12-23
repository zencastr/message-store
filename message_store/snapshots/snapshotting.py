import json
from dataclasses import dataclass
from typing import Callable, Generic, Optional, Protocol, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class Snapshotting(Generic[T]):
    """
    Turns on snapshotting for a fetch. Change the version whenever the saved snapshots stop being
    valid, e.g. when the projection's handlers, the shape of its result or its serialization change.

    By default the projection's result is saved as JSON. Results that JSON can't represent
    (e.g. dataclasses, datetimes) need their own serialize and deserialize functions.
    """

    name: str
    version: str
    serialize: Callable[[T], str] = json.dumps
    deserialize: Callable[[str], T] = json.loads


@dataclass(frozen=True)
class Snapshot:
    serialized_result: str
    last_seq: int
    """Sequence number of the last message that was read to produce the result"""


class SnapshotRepository(Protocol):
    async def retrieve(
        self, *, name: str, version: str, subject: str
    ) -> Optional[Snapshot]: ...

    async def save(
        self, *, name: str, version: str, subject: str, snapshot: Snapshot
    ) -> None: ...
