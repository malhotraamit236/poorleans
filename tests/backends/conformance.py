"""Shared conformance suite for LeaseStore/StateStore implementations.

Every backend (in-memory, Postgres, ...) must pass both functions below
via its own `make_store` factory. This is what guarantees swapping one
backend for another never changes grain-level behavior -- see
test_memory_backend.py and test_postgres_backend.py.
"""
import asyncio
import uuid

TYPE_NAME = "conformance"


def _unique_key() -> str:
    return f"k-{uuid.uuid4().hex}"


async def run_lease_store_conformance(make_store) -> None:
    store = await make_store()

    # 1. first acquire on a fresh key succeeds at epoch 1
    key = _unique_key()
    lease = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60)
    assert lease is not None
    assert lease.owner == "node-a"
    assert lease.epoch == 1

    # 2. second acquire by a DIFFERENT node while the first is live -> None
    key = _unique_key()
    first = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60)
    assert first is not None
    second = await store.try_acquire(TYPE_NAME, key, "node-b", ttl_seconds=60)
    assert second is None

    # 3. acquire by the SAME node (renewal) bumps epoch, keeps owner
    key = _unique_key()
    first = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60)
    renewed = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60)
    assert renewed is not None
    assert renewed.owner == "node-a"
    assert renewed.epoch == first.epoch + 1
    assert renewed.expires_at >= first.expires_at

    # 4. acquire by a different node AFTER expiry succeeds, epoch bumps
    key = _unique_key()
    first = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=0.05)
    assert first is not None
    await asyncio.sleep(0.2)
    takeover = await store.try_acquire(TYPE_NAME, key, "node-b", ttl_seconds=60)
    assert takeover is not None
    assert takeover.owner == "node-b"
    assert takeover.epoch == first.epoch + 1

    # 5. still_current returns False once another node has taken over
    key = _unique_key()
    first = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=0.05)
    assert first is not None
    assert await store.still_current(TYPE_NAME, key, first) is True
    await asyncio.sleep(0.2)
    takeover = await store.try_acquire(TYPE_NAME, key, "node-b", ttl_seconds=60)
    assert takeover is not None
    assert await store.still_current(TYPE_NAME, key, first) is False

    # read_owner: non-mutating, matches the current record, None if absent
    key = _unique_key()
    acquired = await store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60)
    read = await store.read_owner(TYPE_NAME, key)
    assert read == acquired
    assert await store.read_owner(TYPE_NAME, _unique_key()) is None

    # 6. concurrent try_acquire from two "nodes" on a brand-new key:
    #    exactly one succeeds (run N times with asyncio.gather to catch
    #    races that only show up under real concurrency)
    for _ in range(20):
        key = _unique_key()
        results = await asyncio.gather(
            store.try_acquire(TYPE_NAME, key, "node-a", ttl_seconds=60),
            store.try_acquire(TYPE_NAME, key, "node-b", ttl_seconds=60),
        )
        successes = [r for r in results if r is not None]
        assert len(successes) == 1
        assert successes[0].epoch == 1


async def run_state_store_conformance(make_store) -> None:
    store = await make_store()

    # 1. load() on a never-written key returns None
    assert await store.load(TYPE_NAME, _unique_key()) is None

    # 2. save() then load() round-trips a nested dict correctly
    key = _unique_key()
    payload = {"hp": 100, "inventory": ["sword", {"name": "shield", "durability": 3}]}
    await store.save(TYPE_NAME, key, payload)
    assert await store.load(TYPE_NAME, key) == payload

    # 3. save() twice, load() reflects the second write (last-write-wins)
    await store.save(TYPE_NAME, key, {"hp": 42})
    assert await store.load(TYPE_NAME, key) == {"hp": 42}
