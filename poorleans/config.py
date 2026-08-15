from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    """Tunables for a GrainRuntime. Defaults are conservative for dev/testing."""

    lease_ttl_seconds: float = 30.0
    lease_renew_interval_seconds: float = 10.0
    idle_timeout_seconds: float = 300.0
    hibernation_sweep_interval_seconds: float = 15.0
    max_forward_hops: int = 3
