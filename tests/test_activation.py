import asyncio

from poorleans import Grain, GrainRuntime
from poorleans.config import Config

from .conftest import unique_key


class ActivationProbe(Grain):
    async def on_activate(self):
        self.state["activation_count"] = self.state.get("activation_count", 0) + 1

    async def activation_count(self) -> int:
        return self.state["activation_count"]


async def test_on_activate_runs_once_per_activation(runtime):
    runtime.register(ActivationProbe)
    ref = runtime.ref("ActivationProbe", unique_key())

    assert await ref.activation_count() == 1
    assert await ref.activation_count() == 1  # same activation, on_activate did not re-run


async def test_reactivation_reloads_persisted_state(stores):
    """State survives across activations/nodes -- the whole point of a
    StateStore snapshot after every turn. A short lease TTL and no renewal
    lets the first node's lease lapse (no explicit release call needed),
    at which point a second node/runtime can take over and reload state.
    """
    lease_store, state_store = stores
    key = unique_key()

    rt1 = GrainRuntime(
        node_id="node-1",
        lease_store=lease_store,
        state_store=state_store,
        config=Config(lease_ttl_seconds=0.2, lease_renew_interval_seconds=1000),
    )
    rt1.register(ActivationProbe)
    ref1 = rt1.ref("ActivationProbe", key)
    assert await ref1.activation_count() == 1
    await rt1.stop()

    await asyncio.sleep(0.4)  # let the lease expire

    rt2 = GrainRuntime(
        node_id="node-2",
        lease_store=lease_store,
        state_store=state_store,
        config=Config(lease_ttl_seconds=60, lease_renew_interval_seconds=1000),
    )
    rt2.register(ActivationProbe)
    ref2 = rt2.ref("ActivationProbe", key)
    assert await ref2.activation_count() == 2  # state round-tripped, on_activate ran again
    await rt2.stop()
