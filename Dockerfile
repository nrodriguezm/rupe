# One image for the local pipeline: replay jobs, collector and MCP server.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv
ENV UV_FROZEN=1 UV_NO_SYNC=1 UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv PYTHONUNBUFFERED=1 \
    RUPE_DATA_DIR=/data RUPE_RAW_DIR=/raw:/data/raw TZ=America/Montevideo
RUN apt-get update && apt-get install -y --no-install-recommends tzdata && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY rupe ./rupe
COPY scripts/collect_loop.sh ./scripts/
RUN UV_NO_SYNC=0 uv sync --frozen --no-dev --no-cache
# Runs as an arbitrary non-root uid: no uv cache, writable HOME.
ENV HOME=/tmp UV_NO_CACHE=1 PATH=/app/.venv/bin:$PATH
CMD ["rupe", "stats"]
