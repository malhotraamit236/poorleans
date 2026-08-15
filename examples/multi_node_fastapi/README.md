# Multi-node FastAPI demo

A minimal, real deployment shape for poorleans: a client-facing FastAPI
service co-hosted in the same process as a poorleans grain node, scaled to
three replicas behind nginx, all sharing one Postgres backend. It exists
to make multi-node routing (see the repo root [README](../../README.md#multi-node-routing))
observable end to end, not just unit-tested.

## Architecture

```
                    ┌──────────┐
   client  ────────▶│  nginx   │  :8080 (published to host)
                    └────┬─────┘
                         │ round-robins (DNS re-resolved per request)
           ┌─────────────┼─────────────┐
           ▼             ▼             ▼
      ┌─────────┐   ┌─────────┐   ┌─────────┐
      │  app-1  │   │  app-2  │   │  app-3  │
      │ :8000   │   │ :8000   │   │ :8000   │  FastAPI, client-facing
      │ :9000   │◀─▶│ :9000   │◀─▶│ :9000   │  poorleans peer server
      └────┬────┘   └────┬────┘   └────┬────┘  (RemoteHandle forwarding)
           └──────────────┼──────────────┘
                           ▼
                     ┌───────────┐
                     │ postgres  │  shared LeaseStore + StateStore
                     └───────────┘
```

Each `app` container runs **one Python process, two servers**: uvicorn
serving FastAPI on `:8000` (what nginx load-balances across), and
poorleans' own `run_server` peer endpoint on `:9000` (what `RemoteHandle`
uses for node-to-node forwarding -- see `app/main.py`). Whichever
container's grain code actually executes a call reads/writes the shared
Postgres backend; the FastAPI layer never talks to Postgres for grain
state directly, only through the `GrainRuntime` it's holding.

`node_id` is set to `http://{container_hostname}:9000`. Docker Compose
gives every container (including each replica of a scaled service) a
resolvable hostname on the compose network, so this is enough for any
replica to address any other replica directly, with zero extra
service-discovery code -- see `app/main.py`'s module docstring.

## Running it

```bash
cd examples/multi_node_fastapi
docker compose up --build --scale app=3
```

In another shell:

```bash
# No grain involved -- just proves nginx is actually rotating containers.
for i in $(seq 1 6); do curl -s http://localhost:8080/whoami; echo; done

# The interesting one: hit the same counter key repeatedly. Whichever
# container answers first "owns" it (activates it against Postgres);
# every other container's answer for the same key gets transparently
# forwarded there instead of starting a second, disconnected counter.
for i in $(seq 1 6); do curl -s -X POST "http://localhost:8080/counter/demo/increment?by=1"; echo; done
```

A representative run:

```
{"key":"demo","value":1,"received_by":"http://59a35997ea6b:9000","owned_by":"http://59a35997ea6b:9000","forwarded":false}
{"key":"demo","value":2,"received_by":"http://e7e0c1dba859:9000","owned_by":"http://59a35997ea6b:9000","forwarded":true}
{"key":"demo","value":3,"received_by":"http://e7e0c1dba859:9000","owned_by":"http://59a35997ea6b:9000","forwarded":true}
{"key":"demo","value":4,"received_by":"http://59a35997ea6b:9000","owned_by":"http://59a35997ea6b:9000","forwarded":false}
{"key":"demo","value":5,"received_by":"http://c53ae37dc4f9:9000","owned_by":"http://59a35997ea6b:9000","forwarded":true}
```

- `value` increments monotonically no matter which container answers --
  proof there's exactly one activation of `demo`, not one per container.
- `received_by` is whichever replica nginx happened to route this
  request to.
- `owned_by` is read fresh from the `LeaseStore` after every call -- the
  replica that actually holds the lease and ran the grain turn.
- `forwarded` is `received_by != owned_by`: true whenever this request
  had to cross the peer port to reach the owner.

Different keys will pin to different owners (whichever replica happens to
receive that key's *first* request), so running the increment loop
against a few different `key` values is a good way to see `owned_by`
settle on different containers across keys, while staying fixed for any
one key.

Tear down with `docker compose down -v` (the `-v` also drops the Postgres
volume, so the next run starts from a clean counter state).

## Why nginx round-robins across replicas

`nginx.conf` uses `resolver 127.0.0.11` (Docker's embedded DNS) plus a
variable in `proxy_pass` (`set $upstream http://app:8000; proxy_pass
$upstream;`) instead of a bare `proxy_pass http://app:8000;`. The bare
form resolves once when nginx starts and then sticks to whatever
container answered that one lookup. The variable form forces a fresh DNS
lookup on every request, and Docker's embedded DNS rotates the order of
the A records it returns for a scaled service's shared hostname -- that
rotation is the actual round-robin mechanism here, nginx is just doing
what the (re-)resolved address tells it.

## Notes / known rough edges

- The Postgres schema is applied via a Postgres init script
  (`docker-entrypoint-initdb.d`), so it only runs on the *first* start of
  a fresh `postgres` volume -- `docker compose down -v` before a from-scratch
  demo run.
- `app/main.py` also re-applies the schema defensively at startup
  (idempotent `CREATE TABLE IF NOT EXISTS`), which is what makes it safe
  to run this same app outside Docker too (see `docker-compose.yml`'s
  `DATABASE_URL` for the value to override).
- This reuses poorleans' unmodified `poorleans.server.run_server` peer
  endpoint (aiohttp) -- nothing about multi-node forwarding itself is
  specific to this example; only the FastAPI layer and the two-port,
  one-process co-hosting are.
