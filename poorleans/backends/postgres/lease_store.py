import time
from typing import Optional

import asyncpg

from ..base import Lease

# Single round trip, no explicit transaction needed beyond Postgres's own
# statement-level atomicity. The WHERE clause on the DO UPDATE is what
# gives us the four try_acquire cases from the LeaseStore contract:
#   - no existing row              -> INSERT branch fires, epoch = 1
#   - existing row, expired        -> WHERE matches on expires_at, epoch += 1
#   - existing row, same owner     -> WHERE matches on owner, epoch += 1 (renewal)
#   - existing row, live, other owner -> WHERE matches nothing, 0 rows
#     returned, RETURNING yields nothing -> caller sees None (lost the race)
# Resist the urge to wrap this in SELECT ... FOR UPDATE + separate UPDATE;
# the single upsert is already atomic and strictly simpler.
_TRY_ACQUIRE_SQL = """
insert into grain_leases (type_name, key, owner, epoch, expires_at)
values ($1, $2, $3, 1, $4)
on conflict (type_name, key) do update
  set owner = excluded.owner,
      epoch = grain_leases.epoch + 1,
      expires_at = excluded.expires_at
  where grain_leases.expires_at < extract(epoch from now())
     or grain_leases.owner = excluded.owner
returning owner, epoch, expires_at;
"""

_READ_SQL = """
select owner, epoch, expires_at from grain_leases where type_name = $1 and key = $2;
"""


class PostgresLeaseStore:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def try_acquire(
        self, type_name: str, key: str, node_id: str, ttl_seconds: float
    ) -> Optional[Lease]:
        expires_at = time.time() + ttl_seconds
        row = await self._pool.fetchrow(_TRY_ACQUIRE_SQL, type_name, key, node_id, expires_at)
        if row is None:
            return None
        return Lease(owner=row["owner"], epoch=row["epoch"], expires_at=row["expires_at"])

    async def still_current(self, type_name: str, key: str, lease: Lease) -> bool:
        # Cheap local-clock check can only ever return False early (safe --
        # a stale local clock underestimating elapsed time would wrongly
        # say "still current", so True always requires the real read below).
        if lease.expires_at < time.time():
            return False
        row = await self._pool.fetchrow(_READ_SQL, type_name, key)
        return row is not None and row["owner"] == lease.owner and row["epoch"] == lease.epoch

    async def read_owner(self, type_name: str, key: str) -> Optional[Lease]:
        row = await self._pool.fetchrow(_READ_SQL, type_name, key)
        if row is None:
            return None
        return Lease(owner=row["owner"], epoch=row["epoch"], expires_at=row["expires_at"])
