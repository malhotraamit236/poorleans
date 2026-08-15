import copy
from typing import Optional


class InMemoryStateStore:
    """Single-process fake StateStore. Test/dev use only."""

    def __init__(self):
        self._states: dict[tuple[str, str], dict] = {}

    async def load(self, type_name: str, key: str) -> Optional[dict]:
        state = self._states.get((type_name, key))
        return copy.deepcopy(state) if state is not None else None

    async def save(self, type_name: str, key: str, state: dict) -> None:
        self._states[(type_name, key)] = copy.deepcopy(state)
