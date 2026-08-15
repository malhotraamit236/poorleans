# poorleans

A bare-bones Python virtual actor framework, inspired by Orleans grains and
celld.dev/Cloudflare Durable Objects, with pluggable ownership/fencing and
state-storage backends.

- **Virtual actors ("grains")**: addressed by `(type_name, key)`, created
  lazily on first call, never explicitly provisioned.
- **Non-reentrant, single-threaded-per-instance execution**: exactly one
  method call executes on a given grain instance at a time; a second call
  waits its turn (Orleans semantics -- the opposite default of
  celld/Durable Objects, enforced deliberately by an inbox queue).
- **Pluggable ownership/fencing and state storage**: the core runtime
  (`grain.py`, `runtime.py`, `handle.py`, `ref.py`) never imports a
  backend package directly. It only knows about two small protocols,
  `LeaseStore` and `StateStore` (`poorleans/backends/base.py`). Backends
  ship in `poorleans/backends/`: `memory` (test/dev fakes), `postgres`
  (real, see below). A third backend (S3, Redis, etcd, ...) is future
  work -- the interface is designed to make that easy, but only Postgres
  ships today.
- **Epoch fencing**: every successful lease acquisition bumps a monotonic
  epoch, so a node that loses its lease can detect that fact before
  committing further state changes. `PostgresLeaseStore.try_acquire` does
  this with a single atomic upsert (`ON CONFLICT ... WHERE ...`), no
  separate transaction needed.
- **Activation / hibernation lifecycle**: an idle grain is evicted from
  memory after a timeout; its lease is simply allowed to expire (no
  explicit release call). Reactivation on any node re-runs `on_activate`.
- **Request/reply and one-way invocation**: `await ref.method(...)` for
  request/reply, `await ref.one_way.method(...)` for fire-and-forget.
- **Multi-node HTTP forwarding**: call `ref.method(...)` for a grain owned
  by a different node in the cluster, and it's transparently forwarded
  there over plain HTTP and routed to that node's single activation --
  see "Multi-node routing" below. There's no separate directory service;
  the `LeaseStore`'s `owner` field *is* the routing table.

## Requirements

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) -- this project and every example under
  `examples/` are uv projects (`uv sync` + `uv run`, no manual venv/pip steps)
- Docker + Docker Compose -- only needed for the Postgres backend (tests,
  `examples/user_grain_postgres.py`) and the `examples/multi_node_fastapi/`
  demo. The in-memory backend and `examples/counter_grain.py` need neither.

## Quickstart

```bash
uv sync --extra dev
uv run python examples/counter_grain.py
```

```python
from poorleans import Grain, GrainRuntime
from poorleans.backends.memory import InMemoryLeaseStore, InMemoryStateStore


class Counter(Grain):
    async def on_activate(self):
        self.state.setdefault("value", 0)

    async def increment(self, by: int = 1) -> int:
        self.state["value"] += by
        return self.state["value"]


runtime = GrainRuntime("node-a", InMemoryLeaseStore(), InMemoryStateStore())
runtime.register(Counter)
ref = runtime.ref("Counter", "my-counter")
await ref.increment(1)          # request/reply
await ref.one_way.increment(1)  # fire-and-forget
```

A grain author never imports `asyncpg`, touches `asyncio.Queue`, or writes
to a backend directly -- only `Grain`, `GrainRuntime`, and `GrainRef` are
public API (see `poorleans/__init__.py`).

## Examples

Three, in increasing order of what they demonstrate:

| Example | Backend | Needs | Run |
|---|---|---|---|
| [`counter_grain.py`](examples/counter_grain.py) | in-memory | nothing | `uv run python examples/counter_grain.py` |
| [`user_grain_postgres.py`](examples/user_grain_postgres.py) | Postgres | a reachable Postgres, schema applied (see below) | `DATABASE_URL=postgresql://... uv run python examples/user_grain_postgres.py` |
| [`multi_node_fastapi/`](examples/multi_node_fastapi/README.md) | Postgres | Docker + Docker Compose | `cd examples/multi_node_fastapi && docker compose up --build --scale app=3` |

For the second one, get a throwaway Postgres and apply the schema first:

```bash
docker run -d --name poorleans-pg -e POSTGRES_PASSWORD=poorleans \
  -e POSTGRES_DB=poorleans -p 55432:5432 postgres:16-alpine
psql "postgresql://postgres:poorleans@localhost:55432/poorleans" \
  -f poorleans/backends/postgres/schema.sql   # or: docker exec -i poorleans-pg psql -U postgres -d poorleans < poorleans/backends/postgres/schema.sql

DATABASE_URL=postgresql://postgres:poorleans@localhost:55432/poorleans \
  uv run python examples/user_grain_postgres.py
```

The third one is the full deployment shape -- FastAPI co-hosted with a
poorleans peer node, 3 replicas behind nginx, one shared Postgres backend --
and has its own [README](examples/multi_node_fastapi/README.md) with what
to curl and how to read the output. It brings up its own Postgres via
Docker Compose, so it doesn't need the `poorleans-pg` container above.

## Conceptual mapping

| celld / Durable Objects | poorleans |
|---|---|
| Cell (name-addressed) | Grain (`type_name`, `key`) |
| Ownership record in bucket, CAS | Lease record via a `LeaseStore` adapter |
| Epoch fencing | Epoch fencing (same idea, backend-agnostic contract) |
| Litestream/LTX continuous replication | Full-state snapshot via a `StateStore` adapter, after each turn |
| resident / hibernated / inactive | resident / inactive (no hibernated-with-live-sockets state) |
| Reentrant by default; `blockConcurrencyWhile` to opt out | **Non-reentrant by default** (Orleans-style) -- no opt-out |
| Peer HTTP, HMAC-authenticated | Peer HTTP, **not** authenticated (see Non-goals) |
| One bucket, one conditional-write primitive | Adapter implementations of one shared `LeaseStore`/`StateStore` contract |

## The self-call deadlock (intentional)

Because grains are non-reentrant by default, a grain method that calls
another method *on the same grain instance* **through the routing layer**
(i.e. via a `GrainRef` to itself, not a direct `self.method()` call) will
deadlock:

```python
class SelfCaller(Grain):
    async def via_self_call(self):
        return await self.direct_call()          # fine -- not routed

    async def deadlocking_call(self):
        return await self.self_ref.direct_call()  # deadlocks
```

The `GrainRef` call re-enters this grain's own inbox queue behind the turn
that's currently executing. Since only one turn runs at a time, that
queued call can never be picked up. This is exactly Orleans' behavior, not
a bug -- see `tests/test_self_call_deadlock.py` for a reproduction and
`tests/test_reentrancy.py` for what "non-reentrant" guarantees in the
concurrent case.

This behavior is identical regardless of which storage backend is
configured -- backend choice affects only leasing/persistence, never
in-process concurrency semantics.

## Multi-node routing

Run more than one `GrainRuntime` against the same `LeaseStore`/`StateStore`
and calls automatically forward to whichever node actually owns a given
`(type_name, key)`:

```python
import asyncpg
from poorleans import Grain, GrainRuntime
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore
from poorleans.server import run_server

pool = await asyncpg.create_pool(dsn=DATABASE_URL)
runtime = GrainRuntime(
    node_id="http://10.0.0.4:8001",  # must be how OTHER nodes reach this one
    lease_store=PostgresLeaseStore(pool),
    state_store=PostgresStateStore(pool),
)
runtime.register(UserGrain)
runner = await run_server(runtime, host="0.0.0.0", port=8001)
```

Every node in the cluster registers the same grain types and points at the
same backend. There is no placement/directory service beyond the
`LeaseStore` itself: **`node_id` doubles as this node's address**, so in
any multi-node deployment it must be the base URL other nodes use to reach
this node's `/invoke` endpoint (single-node use can pass any string, since
routing never needs to resolve it).

When `GrainRuntime.invoke` can't win the lease locally, it reads the
current owner from the `LeaseStore` and forwards the call there over plain
HTTP (`RemoteHandle` in `handle.py` on the sending side, `server.py`'s
`POST /invoke` on the receiving side) -- see `tests/test_remote_forward.py`
for a runnable two-node example. A forwarded call can itself forward again
(ownership can move between the read and the request landing); a shared
hop counter travels with the request and bounds this at
`Config.max_forward_hops` (default 3), raising `TooManyHops` past that --
either a misconfigured `node_id`/address (routing loop) or ownership
changing faster than the retry budget allows.

Known limitations of this v1 forwarding path:
- **No caching.** Every forwarded call re-reads the owner from the
  `LeaseStore` -- one extra round trip per call, no stale-routing-table
  risk, but no directory cache either.
- **No peer authentication** (see Non-goals) -- anyone who can reach a
  node's port can call `/invoke`.
- **Exception types don't cross the wire.** A grain method that raises
  locally surfaces its exact exception type; the same method invoked
  through a forward surfaces `RemoteInvocationError(message)` instead,
  since only the message and class name are serialized.

For a full runnable deployment shape -- FastAPI co-hosted with a grain
node, three replicas behind nginx, one shared Postgres backend, docker
compose -- see [`examples/multi_node_fastapi/`](examples/multi_node_fastapi/README.md).

## Backends

### In-memory (`poorleans.backends.memory`)

Test/dev only, single-process. Used to keep `tests/test_reentrancy.py`,
`tests/test_activation.py`, etc. fast. Its correctness is only trustworthy
because it's run through the same conformance suite as the real backend
(`tests/backends/conformance.py`) -- see `tests/backends/test_memory_backend.py`.

### Postgres (`poorleans.backends.postgres`)

```bash
export DATABASE_URL=postgresql://user:pass@host:5432/dbname
psql "$DATABASE_URL" -f poorleans/backends/postgres/schema.sql
```

```python
import asyncpg
from poorleans import GrainRuntime
from poorleans.backends.postgres import PostgresLeaseStore, PostgresStateStore

pool = await asyncpg.create_pool(dsn=DATABASE_URL)
runtime = GrainRuntime(
    node_id="node-a",
    lease_store=PostgresLeaseStore(pool),
    state_store=PostgresStateStore(pool),
)
```

Fencing uses a single atomic `INSERT ... ON CONFLICT DO UPDATE ... WHERE`
per `try_acquire` call -- see `poorleans/backends/postgres/lease_store.py`
for why this needs no explicit transaction or row lock. State snapshots
are plain `jsonb` upserts; exclusivity comes entirely from the lease, not
from any conditional write on `grain_state`.

Driver: `asyncpg` (async-native). Pool creation happens once, outside the
adapter's hot path -- construct one `asyncpg.Pool` per process and pass it
to both `PostgresLeaseStore` and `PostgresStateStore`.

See `examples/user_grain_postgres.py` for a full runnable example.

## Non-goals (v1)

- Reminders/timers (Orleans-style durable timers).
- Incremental replication / WAL shipping. State is a **full snapshot
  after every turn**, regardless of backend -- fine for small actor
  state, not a general storage engine.
- Peer authentication / HMAC / replay protection -- this framework
  assumes a trusted network.
- WebSocket/hibernatable-connection support.
- Streaming or partial state updates.
- Automatic reentrancy opt-in (`[Reentrant]` equivalent).
- A third backend (S3, Redis, etcd, ...) -- the adapter interface makes
  this easy later, but only Postgres and the in-memory test fakes ship
  today.
- Mixed-backend configurations -- allowed by the type signatures
  (`LeaseStore` and `StateStore` are independent), not tested or
  recommended.

## Package layout

```
poorleans/
  __init__.py            # public exports: Grain, GrainRuntime, GrainRef
  grain.py                # Grain base class + GrainMeta (method discovery)
  runtime.py              # GrainRuntime: registry, activation, invoke(), routing
  handle.py               # ActorHandle: the inbox queue, non-reentrancy boundary
                           # RemoteHandle: HTTP forwarding to another node
  ref.py                  # GrainRef + one-way proxy (developer-facing)
  server.py                # aiohttp app exposing POST /invoke for peer forwarding
  errors.py                # LostOwnership, TooManyHops, GrainNotFound, InvalidMethod, ...
  config.py                # tunables: lease TTL, idle timeout, sweep interval, max_forward_hops
  backends/
    base.py                 # LeaseStore and StateStore Protocols
    postgres/                # PostgresLeaseStore, PostgresStateStore, schema.sql
    memory/                  # InMemoryLeaseStore, InMemoryStateStore -- tests only
tests/
  backends/
    conformance.py             # shared LeaseStore/StateStore contract tests
    test_memory_backend.py
    test_postgres_backend.py
  conftest.py                  # `runtime`/`stores` fixtures, parametrized over backends
  test_reentrancy.py
  test_activation.py
  test_hibernation.py
  test_self_call_deadlock.py
  test_remote_forward.py       # two-node HTTP forwarding, via a real aiohttp server pair
examples/
  counter_grain.py           # in-memory, no external dependencies
  user_grain_postgres.py     # same grain class, wired to Postgres
  multi_node_fastapi/        # FastAPI + peer server co-hosted, 3 replicas
                              # behind nginx, docker-compose -- its own
                              # uv sub-project, see its own README
```

## Running the tests

```bash
uv sync --extra dev
uv run pytest tests/                          # in-memory backend only, if no DB reachable
POORLEANS_TEST_DATABASE_URL=postgresql://... \
  uv run pytest tests/                         # also runs the Postgres conformance + integration pass
```

Every test under `tests/` above `tests/backends/` (reentrancy, activation,
hibernation, self-call deadlock) is parametrized over `["memory",
"postgres"]` via the `stores`/`runtime` fixtures in `tests/conftest.py`,
and the Postgres run is skipped automatically if no database is reachable
at `POORLEANS_TEST_DATABASE_URL` (default
`postgresql://postgres:poorleans@localhost:55432/poorleans`).
`test_remote_forward.py` is the one exception -- it always runs against
the in-memory backend, since it's exercising HTTP routing between two
real `GrainRuntime`+server pairs, not storage.
