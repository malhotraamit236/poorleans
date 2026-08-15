import asyncio
from dataclasses import dataclass
from typing import Any, Callable, Optional

import aiohttp

from .backends.base import Lease, LeaseStore, StateStore
from .errors import GrainNotFound, InvalidMethod, LostOwnership, RemoteInvocationError, TooManyHops


@dataclass
class _WorkItem:
    method_name: str
    args: tuple
    kwargs: dict
    future: Optional["asyncio.Future"]


class ActorHandle:
    """Owns exactly one resident Grain instance and its inbox queue.

    Every call -- request/reply or one-way -- is enqueued here and run by
    a single worker loop, one at a time, in arrival order. That queue is
    the entire non-reentrancy mechanism: nothing else in the framework
    needs to know about locking. A grain method that calls back into this
    same handle through a GrainRef (rather than a plain `self.method()`)
    will enqueue behind its own still-running turn and deadlock -- this
    is intentional, see README.
    """

    def __init__(
        self,
        grain,
        type_name: str,
        key: str,
        lease: Lease,
        lease_store: LeaseStore,
        state_store: StateStore,
        on_lost_ownership: Callable[[], None],
    ):
        self.grain = grain
        self.type_name = type_name
        self.key = key
        self.lease = lease
        self._lease_store = lease_store
        self._state_store = state_store
        self._on_lost_ownership = on_lost_ownership
        self._inbox: "asyncio.Queue[_WorkItem]" = asyncio.Queue()
        self._worker_task = asyncio.create_task(self._run())
        self.last_activity = asyncio.get_event_loop().time()

    def update_lease(self, lease: Lease) -> None:
        self.lease = lease

    async def invoke(self, method_name: str, args: tuple, kwargs: dict) -> Any:
        future: "asyncio.Future" = asyncio.get_event_loop().create_future()
        await self._inbox.put(_WorkItem(method_name, args, kwargs, future))
        return await future

    async def one_way(self, method_name: str, args: tuple, kwargs: dict) -> None:
        await self._inbox.put(_WorkItem(method_name, args, kwargs, None))

    async def shutdown(self) -> None:
        try:
            await self.grain.on_deactivate()
        except Exception:
            pass
        self._worker_task.cancel()

    async def _run(self) -> None:
        try:
            while True:
                item = await self._inbox.get()
                self.last_activity = asyncio.get_event_loop().time()
                try:
                    result = await self._run_turn(item.method_name, item.args, item.kwargs)
                except LostOwnership as exc:
                    self._fail(item, exc)
                    self._drain_with_error(exc)
                    self._on_lost_ownership()
                    return
                except BaseException as exc:  # noqa: BLE001 -- app errors propagate to the caller only
                    self._fail(item, exc)
                    continue
                else:
                    if item.future is not None and not item.future.done():
                        item.future.set_result(result)
        except asyncio.CancelledError:
            self._drain_with_error(LostOwnership(self.type_name, self.key))
            raise

    async def _run_turn(self, method_name: str, args: tuple, kwargs: dict) -> Any:
        if not await self._lease_store.still_current(self.type_name, self.key, self.lease):
            raise LostOwnership(self.type_name, self.key)

        method = self.grain._invocable_methods.get(method_name)
        if method is None:
            raise InvalidMethod(self.type_name, method_name)

        result = await method(self.grain, *args, **kwargs)

        if not await self._lease_store.still_current(self.type_name, self.key, self.lease):
            raise LostOwnership(self.type_name, self.key)

        await self._state_store.save(self.type_name, self.key, self.grain.state)
        return result

    def _fail(self, item: _WorkItem, exc: BaseException) -> None:
        if item.future is not None and not item.future.done():
            item.future.set_exception(exc)

    def _drain_with_error(self, exc: BaseException) -> None:
        while not self._inbox.empty():
            self._fail(self._inbox.get_nowait(), exc)


class RemoteHandle:
    """Forwards invoke/one_way calls to whichever node actually owns
    (type_name, key), over plain unauthenticated HTTP -- see server.py for
    the receiving side. Shares ActorHandle's `invoke(method_name, args,
    kwargs)` / `one_way(...)` shape so GrainRuntime doesn't need to care
    which kind of handle it got back from routing.

    Built fresh for every call (see GrainRuntime._resolve_handle) rather
    than cached, so routing decisions are never stale by more than one
    call -- the tradeoff is an extra LeaseStore round trip per forwarded
    call instead of a directory cache. Acceptable for a bare-bones v1.
    """

    def __init__(self, type_name: str, key: str, base_url: str, session: aiohttp.ClientSession, hop: int):
        self.type_name = type_name
        self.key = key
        self.base_url = base_url.rstrip("/")
        self._session = session
        self.hop = hop

    async def invoke(self, method_name: str, args: tuple, kwargs: dict) -> Any:
        return await self._request(method_name, args, kwargs, one_way=False)

    async def one_way(self, method_name: str, args: tuple, kwargs: dict) -> None:
        await self._request(method_name, args, kwargs, one_way=True)

    async def _request(self, method_name: str, args: tuple, kwargs: dict, one_way: bool) -> Any:
        payload = {
            "type_name": self.type_name,
            "key": self.key,
            "method_name": method_name,
            "args": list(args),
            "kwargs": kwargs,
            "one_way": one_way,
            "hop": self.hop,
        }
        try:
            async with self._session.post(f"{self.base_url}/invoke", json=payload) as resp:
                body = await resp.json()
                if resp.status == 200:
                    return None if one_way else body.get("result")
                if resp.status == 409:
                    raise LostOwnership(self.type_name, self.key)
                if resp.status == 404:
                    if body.get("error_type") == "InvalidMethod":
                        raise InvalidMethod(self.type_name, method_name)
                    raise GrainNotFound(self.type_name)
                if resp.status == 508:
                    raise TooManyHops(self.type_name, self.key)
                raise RemoteInvocationError(
                    f"{body.get('error_type', 'Error')} from {self.base_url}: "
                    f"{body.get('error', f'HTTP {resp.status}')}"
                )
        except aiohttp.ClientError as exc:
            raise RemoteInvocationError(f"failed to reach {self.base_url}: {exc}") from exc
