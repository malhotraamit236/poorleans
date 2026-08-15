"""Minimal example: a Counter grain on the in-memory backend.

Runnable with no external dependencies:

    uv run python examples/counter_grain.py
"""
import asyncio

from poorleans import Grain, GrainRuntime
from poorleans.backends.memory import InMemoryLeaseStore, InMemoryStateStore


class Counter(Grain):
    async def on_activate(self):
        self.state.setdefault("value", 0)

    async def increment(self, by: int = 1) -> int:
        self.state["value"] += by
        return self.state["value"]

    async def get(self) -> int:
        return self.state["value"]


async def main():
    runtime = GrainRuntime(
        node_id="node-a",
        lease_store=InMemoryLeaseStore(),
        state_store=InMemoryStateStore(),
    )
    runtime.register(Counter)

    ref = runtime.ref("Counter", "my-counter")

    # request/reply
    print(await ref.increment(1))
    print(await ref.increment(41))

    # fire-and-forget -- returns as soon as the call is queued
    await ref.one_way.increment(1)
    await asyncio.sleep(0)  # let the queued call run
    print(await ref.get())

    await runtime.stop()


if __name__ == "__main__":
    asyncio.run(main())
