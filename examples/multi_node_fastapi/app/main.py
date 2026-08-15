"""FastAPI front door co-hosted with a poorleans grain node.

One process, two TCP ports:
  - 8000: FastAPI/uvicorn, client-facing (this is what nginx round-robins
    across replicas).
  - 9000: poorleans' own aiohttp peer server (poorleans.server.run_server),
    used only for node-to-node grain forwarding -- see runtime.py's
    RemoteHandle/_resolve_handle. Never touched directly by clients.

node_id is set to this container's own hostname:9000. Docker gives each
compose replica a distinct container hostname, and containers on the same
compose network resolve each other by hostname via the embedded DNS
server -- so this is enough to make every replica independently
addressable for peer forwarding, with no extra service-discovery code.
"""
import os
import socket
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI

import poorleans as poorleans_pkg
from poorleans import GrainRuntime
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore
from poorleans.server import run_server

from .grains import Counter

DATABASE_URL = os.environ["DATABASE_URL"]
PEER_PORT = int(os.environ.get("PEER_PORT", "9000"))
PEER_HOST = os.environ.get("PEER_HOST") or socket.gethostname()
NODE_ID = f"http://{PEER_HOST}:{PEER_PORT}"

_SCHEMA_PATH = os.path.join(os.path.dirname(poorleans_pkg.__file__), "backends", "postgres", "schema.sql")

state: dict = {}


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await asyncpg.create_pool(dsn=DATABASE_URL)
    with open(_SCHEMA_PATH) as f:
        schema_sql = f.read()
    async with pool.acquire() as conn:
        await conn.execute(schema_sql)  # idempotent -- CREATE TABLE IF NOT EXISTS

    runtime = GrainRuntime(
        node_id=NODE_ID,
        lease_store=PostgresLeaseStore(pool),
        state_store=PostgresStateStore(pool),
    )
    runtime.register(Counter)
    runtime.start()
    peer_runner = await run_server(runtime, host="0.0.0.0", port=PEER_PORT)

    state["runtime"] = runtime
    state["pool"] = pool
    state["peer_runner"] = peer_runner

    yield

    await peer_runner.cleanup()
    await runtime.stop()
    await pool.close()
    state.clear()


app = FastAPI(title="poorleans multi-node demo", lifespan=lifespan)


@app.get("/whoami")
async def whoami():
    """No grain call -- just proves which replica answered. Hit this
    repeatedly through nginx to see the round-robin on its own, separate
    from grain-level forwarding."""
    return {"node_id": NODE_ID, "hostname": socket.gethostname()}


@app.get("/counter/{key}")
async def get_counter(key: str):
    return await _respond(key, state["runtime"].ref("Counter", key).get())


@app.post("/counter/{key}/increment")
async def increment_counter(key: str, by: int = 1):
    return await _respond(key, state["runtime"].ref("Counter", key).increment(by))


async def _respond(key: str, call) -> dict:
    runtime: GrainRuntime = state["runtime"]
    value = await call
    # Reading the lease after the call tells us who actually *owns* (and
    # therefore ran) this grain turn -- as opposed to `received_by`, which
    # is just whichever replica nginx happened to route this request to.
    # If they differ, this request was forwarded over the peer port.
    lease = await runtime.lease_store.read_owner("Counter", key)
    owner = lease.owner if lease else None
    return {
        "key": key,
        "value": value,
        "received_by": NODE_ID,
        "owned_by": owner,
        "forwarded": owner is not None and owner != NODE_ID,
    }
