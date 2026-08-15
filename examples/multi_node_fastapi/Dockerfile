# Build context is the repo root (see docker-compose.yml's `context: ../..`)
# so this can COPY both the core poorleans package and this example's own
# sub-project, which depends on it via a `path = "../.."` uv source.
FROM python:3.12-slim

RUN pip install --no-cache-dir uv

WORKDIR /app

# Core poorleans package -- the path dependency target for the sub-project
# installed below.
COPY pyproject.toml uv.lock README.md /app/
COPY poorleans /app/poorleans

# The example itself.
COPY examples/multi_node_fastapi /app/examples/multi_node_fastapi

WORKDIR /app/examples/multi_node_fastapi
RUN uv sync --no-cache

EXPOSE 8000 9000

CMD ["uv", "run", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
