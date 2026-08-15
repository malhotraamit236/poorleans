class PoorleansError(Exception):
    """Base class for all framework-raised errors."""


class LostOwnership(PoorleansError):
    """Raised when a grain's lease is no longer current, or when routing
    can't (yet) resolve a definite owner for a (type_name, key).

    Surfaces when a turn finishes (or is about to persist state) and
    `LeaseStore.still_current` reports that another node has taken over,
    or when `GrainRuntime._resolve_handle` reads a lease record that
    vanished/changed between a failed try_acquire and the follow-up
    read_owner. Either way the caller should retry -- GrainRuntime.invoke
    does this internally by re-resolving from scratch (see TooManyHops
    for the retry bound), so this only ever escapes to application code
    if resolution keeps failing past that bound.
    """

    def __init__(self, type_name: str, key: str):
        self.type_name = type_name
        self.key = key
        super().__init__(f"lost ownership of grain {type_name}/{key}")


class TooManyHops(PoorleansError):
    """Raised when resolving (type_name, key) exceeds Config.max_forward_hops
    -- either a routing loop (misconfigured node_id/address wiring) or
    ownership flapping faster than the retry budget. Bumping
    max_forward_hops papers over the latter; the former needs a config fix.
    """

    def __init__(self, type_name: str, key: str):
        self.type_name = type_name
        self.key = key
        super().__init__(
            f"exceeded max_forward_hops resolving {type_name}/{key} "
            "-- possible routing loop or fast ownership flapping"
        )


class RemoteInvocationError(PoorleansError):
    """Raised by RemoteHandle for transport failures, or for an error that
    occurred on the remote node. The original exception's Python type is
    not preserved across the wire, only its class name and message.
    """


class GrainNotFound(PoorleansError):
    """Raised when a GrainRef is constructed for an unregistered type_name."""

    def __init__(self, type_name: str):
        self.type_name = type_name
        super().__init__(f"no grain type registered as {type_name!r}")


class InvalidMethod(PoorleansError):
    """Raised when a call targets a method that isn't a public async Grain method."""

    def __init__(self, type_name: str, method_name: str):
        self.type_name = type_name
        self.method_name = method_name
        super().__init__(f"{type_name} has no invocable method {method_name!r}")
