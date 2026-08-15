from poorleans import Grain


class Counter(Grain):
    async def on_activate(self):
        self.state.setdefault("value", 0)

    async def increment(self, by: int = 1) -> int:
        self.state["value"] += by
        return self.state["value"]

    async def get(self) -> int:
        return self.state["value"]
