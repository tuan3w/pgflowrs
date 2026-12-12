# Contributing

Thank you for looking. This page is the shortest path from a checkout to a green test run; [AGENTS.md](AGENTS.md) holds the detail (architecture, conventions, what "done" means).

## Build and test

```sh
cd engine && cargo build --release        # the sqlahydrate binary and libsqlahydrate.so
cd engine && cargo test --release         # unit tests and engine/tests
cd pgflowrs && uv sync --group test       # the dev environment
export PGFLOWRS_LIB=$PWD/engine/target/release/libsqlahydrate.so
cd pgflowrs && uv run pytest -q tests     # needs a live PostgreSQL via PGFLOWRS_TEST_DSN
pre-commit run --all-files                # ruff, ty, a Python 3.10 compatibility smoke test
```

`PGFLOWRS_TEST_DSN` defaults to `postgresql://localhost:5432/pgflowrs`. Use a test server, never a production one. Python tests fail, not skip, without a live database. The test layout, the environment variables and mutation testing are in [pgflowrs/tests/README.md](pgflowrs/tests/README.md).

## Before you open a pull request

- A behaviour change has a test that fails without it, and a line in [CHANGELOG.md](CHANGELOG.md).
- Code that queues, batches or shares work between callers (flights, pipelines, pools) needs tests that count what crosses the wire and that cancel callers at each stage; see "Testing and QA" in [AGENTS.md](AGENTS.md).
- A performance claim comes from an interleaved measurement against a named baseline, with the noise stated. `tools/bench_docs.py` regenerates [docs/benchmarks.md](docs/benchmarks.md).
- The README is the same text for GitHub and PyPI: edit `README.md`, then run `python tools/sync_readme.py` (a test fails when the package copy is stale).

## Reporting a security problem

Do not open a public issue; follow [SECURITY.md](SECURITY.md).
