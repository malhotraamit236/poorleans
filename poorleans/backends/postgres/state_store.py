import json
from typing import Optional

import asyncpg

_LOAD_SQL = "select state from grain_state where type_name = $1 and key = $2;"

_SAVE_SQL = """
insert into grain_state (type_name, key, state, updated_at)
values ($1, $2, $3::jsonb, now())
on conflict (type_name, key) do update
  set state = excluded.state, updated_at = now();
"""


class PostgresStateStore:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def load(self, type_name: str, key: str) -> Optional[dict]:
        row = await self._pool.fetchrow(_LOAD_SQL, type_name, key)
        if row is None:
            return None
        return json.loads(row["state"])

    async def save(self, type_name: str, key: str, state: dict) -> None:
        await self._pool.execute(_SAVE_SQL, type_name, key, json.dumps(state))
