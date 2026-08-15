import asyncio

import pytest

from poorleans import Grain

from .conftest import unique_key


class SelfCaller(Grain):
    async def on_activate(self):
        self.self_ref = None  # wired up by the test, after activation

    async def direct_call(self) -> int:
        return 42

    async def via_self_call(self) -> int:
        # A plain `self.method()` call does NOT go through the inbox
        # queue -- it's just a normal Python call, and is fine.
        return await self.direct_call()

    async def deadlocking_call(self) -> int:
        # Calling back into *this same grain instance* through its own
        # GrainRef re-enters the inbox queue behind the turn that's
        # currently running (this one). Non-reentrant by default means
        # that queued call can never run -- Orleans-style deadlock, and
        # intentional: see README.
        return await self.self_ref.direct_call()


async def test_direct_self_method_call_does_not_deadlock(runtime):
    runtime.register(SelfCaller)
    ref = runtime.ref("SelfCaller", unique_key())

    result = await asyncio.wait_for(ref.via_self_call(), timeout=2.0)
    assert result == 42


async def test_self_call_through_ref_deadlocks(runtime):
    runtime.register(SelfCaller)
    key = unique_key()
    ref = runtime.ref("SelfCaller", key)

    await ref.direct_call()  # force activation
    handle = runtime._activations[("SelfCaller", key)]
    handle.grain.self_ref = ref

    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(ref.deadlocking_call(), timeout=0.5)
