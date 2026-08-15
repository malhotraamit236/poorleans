import inspect

_RESERVED_METHOD_NAMES = frozenset({"on_activate", "on_deactivate"})


def _discover_invocable_methods(cls: type) -> dict:
    """Public async methods are invocable via a GrainRef. Everything else
    (private methods, lifecycle hooks, sync helpers) is not routable.
    """
    methods = {}
    for attr_name in dir(cls):
        if attr_name.startswith("_") or attr_name in _RESERVED_METHOD_NAMES:
            continue
        attr = getattr(cls, attr_name, None)
        if inspect.iscoroutinefunction(attr):
            methods[attr_name] = attr
    return methods


class GrainMeta(type):
    def __new__(mcls, name, bases, namespace, **kwargs):
        cls = super().__new__(mcls, name, bases, namespace, **kwargs)
        if "type_name" not in namespace:
            cls.type_name = name
        if bases:
            cls._invocable_methods = _discover_invocable_methods(cls)
        return cls


class Grain(metaclass=GrainMeta):
    """Subclass this, write async methods, and never touch leasing,
    queuing, snapshotting, routing, or the configured backend.

    `self.state` is a plain dict, loaded from the StateStore before
    on_activate() runs and snapshotted to the StateStore after every turn
    that completes without losing the lease.
    """

    type_name: str

    def __init__(self, key: str):
        self.key = key
        self.state: dict = {}

    async def on_activate(self) -> None:
        """Called once per activation, after self.state has been loaded
        (or set to a fresh {} for a brand-new grain) and before the first
        turn runs. Override to set state defaults."""

    async def on_deactivate(self) -> None:
        """No-op by default. Called best-effort when the runtime evicts
        this activation (idle hibernation, or a lost-lease teardown) --
        the lease itself is simply allowed to expire, no release call is
        made on its behalf (see runtime.py)."""
