"""Two GrainRuntimes, each with its own real aiohttp server, sharing one
LeaseStore/StateStore pair (in-memory is fine here -- this milestone is
about HTTP forwarding, not storage; see conformance.py for that). Proves
node B's calls actually land on node A's activated grain instance instead
of creating a second, disconnected one.
"""
import asyncio

import pytest
import pytest_asyncio

from poorleans import Grain, GrainRuntime
from poorleans.backends.memory import InMemoryLeaseStore, InMemoryStateStore
from poorleans.config import Config
from poorleans.errors import TooManyHops
from poorleans.server import run_server

from .conftest import unique_key

NODE_A_URL = "http://127.0.0.1:18811"
NODE_B_URL = "http://127.0.0.1:18812"


class Counter(Grain):
    async def on_activate(self):
        self.state.setdefault("value", 0)
        self.state.setdefault("activations", 0)
        self.state["activations"] += 1

    async def increment(self, by: int = 1) -> int:
        self.state["value"] += by
        return self.state["value"]

    async def stats(self) -> dict:
        return {"value": self.state["value"], "activations": self.state["activations"]}


@pytest.fixture
def shared_stores():
    return InMemoryLeaseStore(), InMemoryStateStore()


@pytest_asyncio.fixture
async def cluster(shared_stores):
    lease_store, state_store = shared_stores

    rt_a = GrainRuntime(node_id=NODE_A_URL, lease_store=lease_store, state_store=state_store)
    rt_b = GrainRuntime(node_id=NODE_B_URL, lease_store=lease_store, state_store=state_store)
    rt_a.register(Counter)
    rt_b.register(Counter)

    runner_a = await run_server(rt_a, host="127.0.0.1", port=18811)
    runner_b = await run_server(rt_b, host="127.0.0.1", port=18812)

    yield rt_a, rt_b

    await runner_a.cleanup()
    await runner_b.cleanup()
    await rt_a.stop()
    await rt_b.stop()


async def test_call_from_non_owning_node_forwards_to_owner(cluster):
    rt_a, rt_b = cluster
    key = unique_key()

    ref_a = rt_a.ref("Counter", key)
    ref_b = rt_b.ref("Counter", key)

    # First call from A activates locally on A (no existing lease).
    assert await ref_a.increment(1) == 1

    # Call from B, same key: B's local try_acquire fails (A owns it live),
    # so B forwards over real HTTP to A -- landing on the SAME activation,
    # not a second one. If it were a separate activation, value would
    # reset to 1 instead of continuing to 2, and activations would read 1
    # (this proof is why `activations` is tracked at all).
    assert await ref_b.increment(1) == 2

    stats = await ref_a.stats()
    assert stats == {"value": 2, "activations": 1}


async def test_one_way_forward_reaches_owner(cluster):
    rt_a, rt_b = cluster
    key = unique_key()

    ref_a = rt_a.ref("Counter", key)
    ref_b = rt_b.ref("Counter", key)

    await ref_a.increment(5)  # activate on A
    await ref_b.one_way.increment(5)  # forwarded fire-and-forget to A
    await asyncio.sleep(0.1)  # let the forwarded call actually run on A

    assert await ref_a.increment(0) == 10


async def test_too_many_hops_raises(shared_stores):
    lease_store, state_store = shared_stores
    key = unique_key()

    rt = GrainRuntime(
        node_id=NODE_A_URL,
        lease_store=lease_store,
        state_store=state_store,
        config=Config(max_forward_hops=0),
    )
    rt.register(Counter)

    # Simulate "someone else owns this" without ever activating locally,
    # by taking the lease under a different node_id first.
    await lease_store.try_acquire("Counter", key, "http://127.0.0.1:19999", ttl_seconds=60)

    ref = rt.ref("Counter", key)
    with pytest.raises(TooManyHops):
        await ref.increment(1)

    await rt.stop()
