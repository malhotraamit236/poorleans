from dataclasses import dataclass
from typing import Optional, Protocol


@dataclass(frozen=True)
class Lease:
    owner: str
    epoch: int
    expires_at: float  # unix timestamp


class LeaseStore(Protocol):
    """Ownership/fencing contract. Every method must be safe to call from
    multiple nodes concurrently for the same (type_name, key).
    """

    async def try_acquire(
        self, type_name: str, key: str, node_id: str, ttl_seconds: float
    ) -> Optional[Lease]:
        """Attempt to become (or remain) the owner of (type_name, key).

        Must be atomic with respect to concurrent callers: if two nodes
        call this for the same (type_name, key) at overlapping times, at
        most one may receive a Lease whose epoch is the new highest epoch.

        Behavior required of every implementation:
        - No existing record -> create one at epoch=1, owned by node_id.
        - Existing record, expired (expires_at < now) -> whoever wins the
          race gets epoch = old_epoch + 1, owned by node_id.
        - Existing record, live, owned by a DIFFERENT node_id -> return None.
        - Existing record, live, owned by the SAME node_id (renewal) ->
          epoch = old_epoch + 1, same owner, extended expires_at.
        - Return None on any failure to win the atomic write (lost a race).
        """
        ...

    async def still_current(self, type_name: str, key: str, lease: Lease) -> bool:
        """Authoritative check: is `lease` still the current record for this
        (type_name, key)? Implementations may use a cheap local-clock
        pre-check as an optimization but MUST fall back to an actual read
        of the backend before returning True for anything that matters.
        """
        ...

    async def read_owner(self, type_name: str, key: str) -> Optional[Lease]:
        """Non-mutating read, used for routing/forwarding decisions."""
        ...


class StateStore(Protocol):
    """Snapshot persistence contract. Exclusivity comes entirely from the
    LeaseStore -- only the current lease holder ever calls save().
    """

    async def load(self, type_name: str, key: str) -> Optional[dict]:
        ...

    async def save(self, type_name: str, key: str, state: dict) -> None:
        ...
