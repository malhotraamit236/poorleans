class GrainRef:
    """Developer-facing proxy returned by `runtime.ref(type_name, key)`.

    `await ref.method(...)` is request/reply. `await ref.one_way.method(...)`
    enqueues the call and returns as soon as it's queued, without waiting
    for the method to run or for its result.
    """

    def __init__(self, runtime, type_name: str, key: str):
        self._runtime = runtime
        self._type_name = type_name
        self._key = key
        self.one_way = _OneWayProxy(runtime, type_name, key)

    def __getattr__(self, method_name: str):
        async def _call(*args, **kwargs):
            return await self._runtime.invoke(
                self._type_name, self._key, method_name, args, kwargs, one_way=False
            )

        return _call

    def __repr__(self) -> str:
        return f"GrainRef({self._type_name!r}, {self._key!r})"


class _OneWayProxy:
    def __init__(self, runtime, type_name: str, key: str):
        self._runtime = runtime
        self._type_name = type_name
        self._key = key

    def __getattr__(self, method_name: str):
        async def _call(*args, **kwargs):
            await self._runtime.invoke(
                self._type_name, self._key, method_name, args, kwargs, one_way=True
            )

        return _call
