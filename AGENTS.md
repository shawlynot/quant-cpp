# AGENTS.md

CVP (Crypto Vol Platform): a  real-time vol-surface fitting, pricing
and Greeks system built on Deribit data. 

The repo has two halves that share one Postgres database:

- **`cpp/`** is the low-latency C++20 services. Today that is the market data
  gateway.
- **`py/`** is Python tooling: the raw data collector, and later
  research and backtesting.

The C++ gateway reads the instrument universe from `security_master` once at
startup and then streams ticks for those instruments. Nothing populates it at
present: reference-data ingest is to be rewritten in Airflow.

## Pipeline plan

The plan for the data pipeline is a Claude Doc:
https://claude.ai/artifact/UDqqK2LKHox3DL6ZWFawbP

Before changing anything under `py/`, `dags/`, `infra/`, `deploy/` or
`compose.yaml`, read it with the Claude Docs tools (not web fetch). The doc is
the source of truth for scope and schedule. If the code needs to differ from
it, say so and offer to update the doc. If you can't read it, say so.

## Layout

```
.
├── AGENTS.md                 this file
├── .env                      local secrets / config (gitignored; never commit or log)
├── .env.example              variable names for .env; generated ones filled by infra/bootstrap.sh
├── compose.yaml              local stack: Postgres, SeaweedFS (S3), Airflow
├── infra/                    bootstrap.sh (generated secrets), Postgres init scripts
├── dags/                     Airflow DAGs (mounted read-only into the Airflow containers)
├── deploy/ansible/           playbook for the demo VPS (Docker; no public ports)
├── cpp/                      C++ project root (CMake source dir)
│   ├── CMakeLists.txt        top-level build: quant_marketdata lib + quant_cpp exe
│   ├── setup.sh              configure cpp/build and symlink compile_commands.json
│   ├── .clang-format         Google style, 2-space, 80 col
│   ├── include/              extra public include dir (currently empty)
│   ├── docs/                 design notes on the Asio/Beast transport
│   ├── src/
│   │   ├── main.cpp          gateway entry point: config → load instruments → stream
│   │   ├── core/             Config (env-only), Log (async spdlog facade)
│   │   ├── marketdata/       everything venue/feed related (see below)
│   │   └── queue/            BlockingQueue: bounded io-thread → sink handoff
│   └── tests/                GoogleTest suite + JSON fixtures
└── py/                       Python package `shawlynot.quant` (uv-managed)
    ├── pyproject.toml
    ├── src/shawlynot/quant/
    │   ├── config.py         env-based Settings
    │   ├── db/               security_master schema.sql
    │   ├── collector/        trade backfill and chain snapshots into the raw bucket
    │   └── deribit/          async REST client
    └── tests/                pytest suite + Deribit JSON fixtures
```

### `cpp/src/marketdata/`

| File | Role |
|------|------|
| `model.hpp` | POD `Tick` (id, exchange/receive ns, scaled int price, exponent) and `InstrumentKey` |
| `InstrumentRepository.*` | One startup `SELECT` from `security_master` → `InstrumentRow`s (libpqxx). Not on the hot path |
| `InstrumentRegistry.*` | Instrument identity table keyed by Postgres `instrument_id`; `kind` = Option/Future/Index |
| `TickerCodec.*` | Decodes Deribit `params.data` JSON into `Tick`. Never throws; returns `optional` |
| `Web.*` | Venue-agnostic TLS transport: HTTPS request and WebSocket session (Boost.Beast, coroutines) |
| `Deribit.*` | `DeribitIngest`: authenticate → connect → subscribe → read loop, as one coroutine |
| `TickSink.hpp` | `ITickSink` interface, where normalized ticks go |
| `ConsoleSink.hpp` | Prints ticks; currently wired in `main.cpp` |
| `QueueSink.hpp` | Hands ticks to a consumer thread over `BlockingQueue` (the planned path to Protobuf/ZMQ) |

Gateway threading model: one `io_context` on one thread. Socket I/O and decode
run on that thread with no strands or locks. Anything heavier than parsing
belongs behind a `QueueSink`.

## Build & test

### C++

Run these from `cpp/`:

```bash
./setup.sh                                   # first time: configure build/ + compile_commands symlink
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j
ctest --test-dir build                       # GoogleTest via gtest_discover_tests
./build/quant_cpp                            # needs Postgres populated + env config
```

- Requires Boost ≥ 1.81 (json), OpenSSL and libpq. spdlog, libpqxx and
  googletest come in through `FetchContent`.
- Sanitizers: `-DQUANT_SANITIZER=address|thread`. ASan and TSan are mutually
  exclusive; use TSan for anything that touches `queue/` or the sinks.
- Release builds use `-march=native`.
- Build dirs (`build/`, `build-debug/`) and `compile_commands.json` are
  gitignored.

### Local stack (Docker Compose)

Run these from the repo root:

```bash
./infra/bootstrap.sh                         # once: generated secrets into .env
docker compose build && docker compose up -d # Airflow UI on :8080, S3 on :8333, Postgres on :5432 (localhost only)
docker compose run --rm cvp collector trades --days 90   # backfill finished days into raw/
docker compose run --rm cvp collector snapshot --once    # one chain snapshot (needs CLIENT_ID/SECRET)
```

S3 access is open (no IAM): any client can read and write any bucket. Once the
images are pulled, `up` needs no network.

### Demo VPS (Ansible)

Run these from `deploy/ansible/` (needs `uv tool install ansible-core`):

```bash
ansible-galaxy collection install -r requirements.yml
ansible-playbook site.yml                    # base → docker → cvp
ansible-playbook site.yml --tags cvp         # redeploy the working tree only
```

Ships the working tree (committed or not) to `/opt/cvp`. `.env` there is
generated on the host and never copied from your machine. No service is
published to the internet: ports bind to `127.0.0.1` on the host.

To reach Airflow on the VPS, open an SSH tunnel from your PC and leave it
running:

```bash
ssh -N -L 8080:localhost:8080 root@shawlynot.dev
```

Then browse to http://localhost:8080 (no login). Stop the
local stack first, since it uses the same port.

The snapshot collector runs only where `.env` has `COMPOSE_PROFILES=collector`.
Ansible sets that on the VPS once `CLIENT_ID` and `CLIENT_SECRET` have been
added to `/opt/cvp/.env` by hand.

To copy the raw bucket from the VPS, tunnel its S3 port to a spare local port
and sync through both (use any non-empty AWS credentials; S3 access is open):

```bash
ssh -N -L 18333:localhost:8333 root@shawlynot.dev
aws s3 sync --endpoint-url http://localhost:18333 s3://raw ./data/raw
```

### Python

Run these from `py/`:

```bash
uv sync --extra dev
uv run pytest
uv run ruff check . && uv run mypy
uv run collector trades --days 1 --out data/raw
```

## Conventions

- **Identity comes from Postgres.** `security_master.instrument_id` is the
  single instrument id across the DB, Python, C++ and published messages. Never
  derive instrument facts by parsing symbol strings.
- **Config is environment only.** `core::Config::from_env()` parses no files.
  Names in `is_secret_variable()` must never be logged. Use
  `core::fingerprint()` to correlate tokens in logs.
- **Ticks stay POD and trivially copyable** so they can go to Protobuf or shm
  without a rewrite. Option prices stay in coin at the gateway; USD conversion
  belongs in the pricer.
- C++ namespace is `shawlynot::quant::{core,marketdata,queue}`. Includes are
  rooted at `cpp/src` (e.g. `#include "marketdata/TickSink.hpp"`). Format with
  `cpp/.clang-format`.
- New C++ sources go into the `quant_marketdata` target in
  `cpp/CMakeLists.txt`. New tests go into `cpp/tests/CMakeLists.txt`; fixtures
  are loaded via `QUANT_TEST_FIXTURE_DIR`.
