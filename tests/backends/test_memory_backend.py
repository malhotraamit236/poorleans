from poorleans.backends.memory import InMemoryLeaseStore, InMemoryStateStore

from .conformance import run_lease_store_conformance, run_state_store_conformance


async def test_memory_lease_store_conformance():
    async def make_store():
        return InMemoryLeaseStore()

    await run_lease_store_conformance(make_store)


async def test_memory_state_store_conformance():
    async def make_store():
        return InMemoryStateStore()

    await run_state_store_conformance(make_store)
