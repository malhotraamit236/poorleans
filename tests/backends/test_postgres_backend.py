import os

import asyncpg
import pytest
import pytest_asyncio

import poorleans
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore

from .conformance import run_lease_store_conformance, run_state_store_conformance

DATABASE_URL = os.environ.get(
    "POORLEANS_TEST_DATABASE_URL",
    "postgresql://postgres:poorleans@localhost:55432/poorleans",
)

SCHEMA_PATH = os.path.join(os.path.dirname(poorleans.__file__), "backends", "postgres", "schema.sql")


@pytest_asyncio.fixture
async def pool():
    try:
        p = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    except (OSError, asyncpg.PostgresError) as exc:
        pytest.skip(f"no Postgres available at {DATABASE_URL}: {exc}")
        return

    with open(SCHEMA_PATH) as f:
        schema_sql = f.read()
    async with p.acquire() as conn:
        await conn.execute(schema_sql)

    yield p
    await p.close()


async def test_postgres_lease_store_conformance(pool):
    async def make_store():
        return PostgresLeaseStore(pool)

    await run_lease_store_conformance(make_store)


async def test_postgres_state_store_conformance(pool):
    async def make_store():
        return PostgresStateStore(pool)

    await run_state_store_conformance(make_store)
