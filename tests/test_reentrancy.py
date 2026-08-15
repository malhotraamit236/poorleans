import asyncio

from poorleans import Grain

from .conftest import unique_key


class ReentrancyProbe(Grain):
    async def on_activate(self):
        self.state.setdefault("value", 0)
        self.state.setdefault("max_concurrent", 0)
        self.state.setdefault("in_flight", 0)

    async def bump(self) -> int:
        self.state["in_flight"] += 1
        self.state["max_concurrent"] = max(self.state["max_concurrent"], self.state["in_flight"])
        current = self.state["value"]
        await asyncio.sleep(0)  # yield the event loop -- would expose interleaving
        self.state["value"] = current + 1
        self.state["in_flight"] -= 1
        return self.state["value"]

    async def stats(self) -> dict:
        return {"value": self.state["value"], "max_concurrent": self.state["max_concurrent"]}


async def test_concurrent_calls_never_interleave(runtime):
    runtime.register(ReentrancyProbe)
    ref = runtime.ref("ReentrancyProbe", unique_key())

    n = 50
    results = await asyncio.gather(*(ref.bump() for _ in range(n)))

    # No lost updates and no interleaved read-modify-write: every turn saw
    # a distinct, sequential value.
    assert sorted(results) == list(range(1, n + 1))

    stats = await ref.stats()
    assert stats["value"] == n
    assert stats["max_concurrent"] == 1
