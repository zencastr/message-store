import json
import re
from typing import Dict, Optional

from nats.js.client import JetStreamContext
from nats.js.errors import BucketNotFoundError, KeyNotFoundError
from nats.js.kv import KeyValue

from .snapshotting import Snapshot


class KvSnapshotRepository:
    """
    Saves snapshots in NATS KV, in a bucket named {prefix}-py-{name}-v{version}.

    Buckets are never created here. Whoever creates them decides their TTL, size and replicas.
    """

    def __init__(self, jetstream_client: JetStreamContext, bucket_prefix: str):
        self._jetstream_client = jetstream_client
        self._bucket_prefix = bucket_prefix
        self._buckets: Dict[str, KeyValue] = {}

    async def retrieve(
        self, *, name: str, version: str, subject: str
    ) -> Optional[Snapshot]:
        bucket = await self._get_bucket(name, version)
        try:
            entry = await bucket.get(self._get_key(subject))
        except KeyNotFoundError:
            return None
        saved = json.loads(entry.value or b"")
        return Snapshot(
            serialized_result=saved["serializedResult"], last_seq=saved["lastSeq"]
        )

    async def save(
        self, *, name: str, version: str, subject: str, snapshot: Snapshot
    ) -> None:
        bucket = await self._get_bucket(name, version)
        value = {
            "serializedResult": snapshot.serialized_result,
            "lastSeq": snapshot.last_seq,
        }
        await bucket.put(self._get_key(subject), json.dumps(value).encode())

    async def _get_bucket(self, name: str, version: str) -> KeyValue:
        # "py" keeps these apart from the buckets of the JS message store
        bucket_name = f"{self._bucket_prefix}py-{name}-v{version}"
        if bucket_name not in self._buckets:
            # Opening a bucket makes a request to the server, so we only do it once
            self._buckets[bucket_name] = await self._open_bucket(bucket_name)
        return self._buckets[bucket_name]

    async def _open_bucket(self, bucket_name: str) -> KeyValue:
        try:
            return await self._jetstream_client.key_value(bucket_name)
        except BucketNotFoundError:
            # nats-py's error doesn't say which bucket is missing
            raise BucketNotFoundError(
                description=f"bucket {bucket_name} does not exist"
            ) from None

    def _get_key(self, subject: str) -> str:
        """Subjects can have characters that keys can't (e.g. wildcards), those become =XX (hex)"""
        return re.sub(
            r"[^-/_.a-zA-Z0-9]",
            lambda match: "".join(f"={byte:02X}" for byte in match[0].encode()),
            subject,
        )
