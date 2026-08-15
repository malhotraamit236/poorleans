import os
import uuid

import asyncpg
import pytest
import pytest_asyncio

import poorleans as _poorleans_pkg
from poorleans import GrainRuntime
from poorleans.backends.memory import InMemoryLeaseStore, InMemoryStateStore
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore

DATABASE_URL = os.environ.get(
    "POORLEANS_TEST_DATABASE_URL",
    "postgresql://postgres:poorleans@localhost:55432/poorleans",
)

_SCHEMA_PATH = os.path.join(os.path.dirname(_poorleans_pkg.__file__), "backends", "postgres", "schema.sql")


@pytest_asyncio.fixture(params=["memory", "postgres"])
async def stores(request):
    """(lease_store, state_store) pair, parametrized over every backend.

    Every test that takes this fixture (directly, or via `runtime` below)
    automatically runs once per backend -- this is the milestone-8
    integration pass: the same grain-level tests, against real storage,
    not just the in-memory fakes.
    """
    if request.param == "memory":
        yield InMemoryLeaseStore(), InMemoryStateStore()
        return

    try:
        pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5)
    except (OSError, asyncpg.PostgresError) as exc:
        pytest.skip(f"no Postgres available at {DATABASE_URL}: {exc}")
        return

    with open(_SCHEMA_PATH) as f:
        schema_sql = f.read()
    async with pool.acquire() as conn:
        await conn.execute(schema_sql)

    yield PostgresLeaseStore(pool), PostgresStateStore(pool)
    await pool.close()


@pytest_asyncio.fixture
async def runtime(stores):
    lease_store, state_store = stores
    rt = GrainRuntime(node_id=f"node-{uuid.uuid4().hex[:8]}", lease_store=lease_store, state_store=state_store)
    yield rt
    await rt.stop()


def unique_key() -> str:
    return uuid.uuid4().hex
