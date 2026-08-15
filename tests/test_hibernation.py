import asyncio

from poorleans import Grain, GrainRuntime
from poorleans.config import Config

from .conftest import unique_key


class HibernationProbe(Grain):
    async def on_activate(self):
        self.state["activations"] = self.state.get("activations", 0) + 1

    async def ping(self) -> int:
        return self.state["activations"]


async def test_idle_grain_is_evicted_then_reactivates(stores):
    lease_store, state_store = stores
    key = unique_key()
    config = Config(
        lease_ttl_seconds=60,
        lease_renew_interval_seconds=1000,
        idle_timeout_seconds=0.1,
        hibernation_sweep_interval_seconds=0.05,
    )
    rt = GrainRuntime(node_id="node-1", lease_store=lease_store, state_store=state_store, config=config)
    rt.register(HibernationProbe)
    ref = rt.ref("HibernationProbe", key)
    rt.start()

    assert await ref.ping() == 1
    record_key = ("HibernationProbe", key)
    assert record_key in rt._activations

    await asyncio.sleep(0.3)  # idle past the timeout -- the sweep should evict

    assert record_key not in rt._activations

    # Reactivation: same node here, so this is the renewal branch of
    # try_acquire (the lease was never released, just left to sit) --
    # a different node would instead wait for it to actually lapse.
    assert await ref.ping() == 2
    await rt.stop()
