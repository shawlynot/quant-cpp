# Project image for the collector and transform workers.
#
# Dependencies come only from uv.lock (--frozen), so a rebuild with an
# unchanged lock is served from the layer cache and needs no network.
FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.9.7 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH

WORKDIR /app

# Dependency layer: changes only when the lock does.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Project layer.
COPY README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev

RUN useradd --system --uid 10001 cvp
USER cvp

CMD ["python", "-c", "import shawlynot.quant; print('cvp image ok')"]
