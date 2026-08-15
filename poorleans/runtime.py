import asyncio
from typing import Optional, Type, Union

import aiohttp

from .backends.base import LeaseStore, StateStore
from .config import Config
from .errors import GrainNotFound, LostOwnership, TooManyHops
from .grain import Grain
from .handle import ActorHandle, RemoteHandle

RecordKey = tuple[str, str]


class GrainRuntime:
    """Registry, activation, invocation, and routing for one node.

    Only ever talks to storage through the LeaseStore/StateStore
    protocols passed into the constructor -- never imports a backend
    package directly.

    `node_id` doubles as this node's address for multi-node routing: if
    you'll ever run more than one node against the same backend, node_id
    must be the base URL other nodes use to reach this node's HTTP server
    (started separately via server.run_server), e.g.
    "http://10.0.0.4:8001". There's no separate directory service --
    the LeaseStore's `owner` field *is* the routing table. Single-node
    use can pass any string, since routing never needs to resolve it.
    """

    def __init__(
        self,
        node_id: str,
        lease_store: LeaseStore,
        state_store: StateStore,
        config: Config = Config(),
    ):
        self.node_id = node_id
        self.lease_store = lease_store
        self.state_store = state_store
        self.config = config
        self._registry: dict[str, Type[Grain]] = {}
        self._activations: dict[RecordKey, ActorHandle] = {}
        self._activation_locks: dict[RecordKey, asyncio.Lock] = {}
        self._renew_tasks: dict[RecordKey, asyncio.Task] = {}
        self._sweep_task: Optional[asyncio.Task] = None
        self._http_session: Optional[aiohttp.ClientSession] = None

    def register(self, grain_cls: Type[Grain]) -> None:
        self._registry[grain_cls.type_name] = grain_cls

    def start(self) -> None:
        if self._sweep_task is None:
            self._sweep_task = asyncio.create_task(self._hibernation_sweep_loop())

    async def stop(self) -> None:
        if self._sweep_task is not None:
            self._sweep_task.cancel()
            self._sweep_task = None
        for task in list(self._renew_tasks.values()):
            task.cancel()
        self._renew_tasks.clear()
        for handle in list(self._activations.values()):
            await handle.shutdown()
        self._activations.clear()
        if self._http_session is not None:
            await self._http_session.close()
            self._http_session = None

    def ref(self, type_name: str, key: str) -> "GrainRef":
        from .ref import GrainRef

        if type_name not in self._registry:
            raise GrainNotFound(type_name)
        return GrainRef(self, type_name, key)

    async def invoke(
        self,
        type_name: str,
        key: str,
        method_name: str,
        args: tuple,
        kwargs: dict,
        one_way: bool = False,
    ):
        """Entry point for locally-initiated calls (GrainRef, examples,
        application code). Always starts a fresh hop budget. Requests that
        arrive over the wire from another node's forward instead resume
        the budget where the sender left off -- see server.py, which
        calls _invoke_with_routing directly.
        """
        return await self._invoke_with_routing(type_name, key, method_name, args, kwargs, one_way, hop=0)

    async def _invoke_with_routing(
        self,
        type_name: str,
        key: str,
        method_name: str,
        args: tuple,
        kwargs: dict,
        one_way: bool,
        hop: int,
    ):
        handle = await self._resolve_handle(type_name, key, hop)
        try:
            if one_way:
                await handle.one_way(method_name, args, kwargs)
                return None
            return await handle.invoke(method_name, args, kwargs)
        except LostOwnership:
            # Local turn lost its lease mid-flight, or a forward landed on
            # a node that (by the time it arrived) no longer owned the
            # grain either -- re-resolve from scratch. hop + 1 both bounds
            # this loop and, if the retry forwards again, is what gets
            # sent as the next node's starting hop.
            return await self._invoke_with_routing(type_name, key, method_name, args, kwargs, one_way, hop + 1)

    async def _resolve_handle(self, type_name: str, key: str, hop: int) -> Union[ActorHandle, RemoteHandle]:
        record_key = (type_name, key)
        existing = self._activations.get(record_key)
        if existing is not None:
            return existing

        lock = self._activation_locks.setdefault(record_key, asyncio.Lock())
        async with lock:
            existing = self._activations.get(record_key)
            if existing is not None:
                return existing

            grain_cls = self._registry.get(type_name)
            if grain_cls is None:
                raise GrainNotFound(type_name)

            lease = await self.lease_store.try_acquire(
                type_name, key, self.node_id, self.config.lease_ttl_seconds
            )
            if lease is not None:
                state = await self.state_store.load(type_name, key)
                grain = grain_cls(key)
                grain.state = state if state is not None else {}
                await grain.on_activate()

                handle = ActorHandle(
                    grain=grain,
                    type_name=type_name,
                    key=key,
                    lease=lease,
                    lease_store=self.lease_store,
                    state_store=self.state_store,
                    on_lost_ownership=lambda: self._evict(record_key),
                )
                self._activations[record_key] = handle
                self._renew_tasks[record_key] = asyncio.create_task(self._renew_loop(record_key))
                return handle

        # We don't own it -- find out who does and forward. Deliberately
        # outside the activation lock: no reason to block local activation
        # attempts on this (type_name, key) behind a network call to some
        # other node.
        if hop >= self.config.max_forward_hops:
            raise TooManyHops(type_name, key)

        owner_lease = await self.lease_store.read_owner(type_name, key)
        if owner_lease is None or owner_lease.owner == self.node_id:
            # Lease vanished/changed between try_acquire and read_owner,
            # or we raced ourselves -- let the caller retry.
            raise LostOwnership(type_name, key)

        session = await self._get_http_session()
        return RemoteHandle(type_name, key, owner_lease.owner, session, hop)

    async def _get_http_session(self) -> aiohttp.ClientSession:
        if self._http_session is None:
            self._http_session = aiohttp.ClientSession()
        return self._http_session

    def _evict(self, record_key: RecordKey) -> None:
        self._activations.pop(record_key, None)
        task = self._renew_tasks.pop(record_key, None)
        if task is not None:
            task.cancel()

    async def _renew_loop(self, record_key: RecordKey) -> None:
        type_name, key = record_key
        try:
            while True:
                await asyncio.sleep(self.config.lease_renew_interval_seconds)
                handle = self._activations.get(record_key)
                if handle is None:
                    return
                lease = await self.lease_store.try_acquire(
                    type_name, key, self.node_id, self.config.lease_ttl_seconds
                )
                if lease is None:
                    self._evict(record_key)
                    await handle.shutdown()
                    return
                handle.update_lease(lease)
        except asyncio.CancelledError:
            return

    async def _hibernation_sweep_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.config.hibernation_sweep_interval_seconds)
                now = asyncio.get_event_loop().time()
                idle = [
                    (record_key, handle)
                    for record_key, handle in self._activations.items()
                    if now - handle.last_activity > self.config.idle_timeout_seconds
                ]
                for record_key, handle in idle:
                    self._evict(record_key)
                    await handle.shutdown()
        except asyncio.CancelledError:
            return
