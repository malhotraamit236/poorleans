"""UserGrain on the Postgres backend.

Nothing about UserGrain itself is backend-specific -- swap this file's
`main()` for the in-memory or a future backend's wiring and the grain
class does not change at all.

Requires a reachable Postgres with the schema from
poorleans/backends/postgres/schema.sql applied. Set DATABASE_URL, e.g.:

    export DATABASE_URL=postgresql://postgres:poorleans@localhost:55432/poorleans
    uv run python examples/user_grain_postgres.py
"""
import asyncio
import os

import asyncpg

from poorleans import Grain, GrainRuntime
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:poorleans@localhost:55432/poorleans")


class UserGrain(Grain):
    async def on_activate(self):
        self.state.setdefault("hp", 100)
        self.state.setdefault("inventory", [])

    async def perform_work(self, amount: int) -> int:
        self.state["hp"] -= amount
        return self.state["hp"]

    async def do_some_other_work(self, item: str) -> None:
        self.state["inventory"].append(item)


async def main():
    pool = await asyncpg.create_pool(dsn=DATABASE_URL)
    lease_store = PostgresLeaseStore(pool)
    state_store = PostgresStateStore(pool)
    runtime = GrainRuntime(node_id="node-a", lease_store=lease_store, state_store=state_store)
    runtime.register(UserGrain)

    ref = runtime.ref("UserGrain", "user-42")
    print("hp after work:", await ref.perform_work(10))
    await ref.do_some_other_work("sword")

    await runtime.stop()
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
