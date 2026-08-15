import asyncio
import time
from typing import Optional

from ..base import Lease


class InMemoryLeaseStore:
    """Single-process fake LeaseStore. Test/dev use only -- see
    tests/backends/test_memory_backend.py, which runs it through the same
    conformance suite as the real backends.
    """

    def __init__(self):
        self._records: dict[tuple[str, str], Lease] = {}
        self._lock = asyncio.Lock()

    async def try_acquire(
        self, type_name: str, key: str, node_id: str, ttl_seconds: float
    ) -> Optional[Lease]:
        record_key = (type_name, key)
        async with self._lock:
            now = time.time()
            existing = self._records.get(record_key)
            expires_at = now + ttl_seconds

            if existing is None:
                lease = Lease(owner=node_id, epoch=1, expires_at=expires_at)
            elif existing.expires_at < now:
                lease = Lease(owner=node_id, epoch=existing.epoch + 1, expires_at=expires_at)
            elif existing.owner == node_id:
                lease = Lease(owner=node_id, epoch=existing.epoch + 1, expires_at=expires_at)
            else:
                return None

            self._records[record_key] = lease
            return lease

    async def still_current(self, type_name: str, key: str, lease: Lease) -> bool:
        record = self._records.get((type_name, key))
        return record is not None and record.owner == lease.owner and record.epoch == lease.epoch

    async def read_owner(self, type_name: str, key: str) -> Optional[Lease]:
        return self._records.get((type_name, key))
