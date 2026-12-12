# Repository Guidelines

## Role

You are an expert software engineer and database engineer working on `pgflowrs` / `sqlahydrate`: a zero-dependency PostgreSQL driver stack where one Rust core serves five surfaces (DBAPI, asyncio, SQLAlchemy sync/async dialects, scenario `Batch`, CLI). You own correctness, performance and long-term maintainability. Code explains itself; comments are a tax — keep only comments that carry a *why* the code cannot say (a soundness argument, a measured number, an external constraint). Never ship workarounds: fix the root cause, or say the fix is out of scope.

## Project overview

- **What it is**: a PostgreSQL driver. Rust crate `sqlahydrate` (`engine/`, cdylib `libsqlahydrate.so`) does all protocol work; Python package `pgflowrs` (`pgflowrs/`, src layout, no runtime deps) is a thin ctypes surface. On top of the asyncio driver, `pgflowrs.orm` is an optional stateless ORM facade (`Orm`: `get`/`find`/`find_json`/writes/`transaction()` over SQLAlchemy models; no session, identity map or unit of work); its contract and decisions are in `pgflowrs/src/pgflowrs/orm/__init__.py` and `pgflowrs/ORM_DECISIONS.md`.
- **The contract**: DBAPI/async/SQLAlchemy surfaces return exactly what asyncpg/psycopg2 return for the same query (asyncpg's Python types decoded by OID); JSON/JSONB intentionally returns parsed objects, not text.
- **The gate**: `engine/check.py` compares the scenario engine's output byte-for-byte (compact JSON strings) against frozen oracle results in `engine/oracle_results/` (SQLAlchemy 2.0 hydration). 40 scenarios: 26 `dev`, 14 `held`. An optimisation that changes a byte is reverted.
- **Python support**: `>=3.10` (ruff target `py310`; compat hook imports on 3.10). CI/release use 3.12. Never use `typing.Self` (3.11+). The async dialect needs SQLAlchemy >= 2.0.

## Architecture and data flow

One query, end to end:

1. `pgflowrs/dbapi.py` `Cursor.execute` → `Connection._execute`: `_translate_paramstyle` (`%s`→`$n`; named binds with the same explicit cast and value share one `$n`, see `_merge_aliases`, so a SELECT and its GROUP BY expression are the same one to the server), `_json_param` serialises values (dates/times → ISO, UUID/Decimal → str, timedelta → ISO-8601, bytes → hex), then one ctypes call under a per-connection `threading.Lock`.
2. Rust `ffi_conn_exec_query` (`engine/src/lib.rs`): `rt.block_on(exec_query_rich(...))` — `StmtCache` lookup (keyed by SQL text; cleared on any DDL: CREATE/DROP/ALTER/TRUNCATE/SET/RESET), `prepare_fitting` (on SQLSTATE 42P18 it rolls back, retries all-TEXT, then retries value-typed), binds params as `TypedPg` with the server-declared type, streams `query_raw`.
3. `hydrate_column` decodes each binary column to a JSON value by OID (ints by width, NUMERIC → text, BYTEA → hex, UUID → str, JSON/JSONB → parsed, temporals → ISO, INTERVAL → server text, arrays element-wise, one nesting level per dimension). Which columns are binary is `codec::is_binary` on the prepared statement's description (`Column::is_binary`, sent as the Bind's per-column result formats): the types the engine decodes and arrays of them; every other type (inet, money, bit, hstore, enums, ranges, `"char"`, ...) is requested in text, passed through as a string, and arrays of such types are parsed from the array literal (`codec::array_literal_to_json`). Parameters mirror it: `binds_as_text` in `sql.rs` sends text format for any declared type without a binary encoder.
4. Back in Python: `_exec` copies the bytes and frees (`ffi_free_string`), `json.loads`, `_decode_rows` decodes to Python types by OID (NUMERIC → `Decimal`, UUID → `uuid.UUID`, INTERVAL → `timedelta`, BYTEA → `bytes`, inet/cidr → `ipaddress`, timetz → `time` with a fixed offset, ranges → `Range` and multiranges → `list[Range]` of `_range.py`, through nested arrays).

Surfaces:

- **App drivers** (dbapi, asyncapi, both SQLAlchemy dialects) use only `ffi_conn_*`.
- **Scenario/conformance** (`sqlahydrate --batch`, `pgflowrs.Batch`, the C extension `engine/ext/sqlahydrate_ext.c`) uses `ffi_batch_*` and `Batch` in `engine/src/lib.rs`; `engine/src/sql.rs` is the scenario executor (`op_select/count/insert/update/delete`, savepoints per write op, `Trailing`/`seed_body` batch folding — one round-trip per scenario).
- **Threading**: one tokio current-thread runtime per `FfiConn`/`FfiBatch` (it must outlive the handle; the reactor is bound to it). DBAPI serialises calls with a lock (`threadsafety = 1`). asyncapi submits a statement without blocking (`ffi_conn_submit`) and the loop waits on the connection socket (`add_reader`), polling the engine when it turns readable; while another statement is in flight in the process (`ffi_conn_submit_shared`) the statement runs on the connection's own offload thread, which does its socket and rendering work and signals an eventfd (`ffi_conn_wait_state` names what to wait on), so many busy connections do not serialise on the loop thread; `executemany` goes through `ffi_conn_submit_many` / `ffi_conn_exec_many` as one columnar payload (the engine rewrites `INSERT ... VALUES` to `INSERT ... SELECT ... FROM unnest($1..$n)` for eight or more rows, falling back to repeated VALUES); results of at least 1000 cells render on a worker thread when other statements are in flight, and connections without a socket (multi-host, `target_session_attrs`) fall back to one blocking call per statement via `run_in_executor`.
- **FFI invariants**: returned strings come from `cstring()` and MUST be freed with `ffi_free_string` (recomputes the layout from `strlen` — never mix allocators). Errors cross the boundary as JSON envelopes (`{"error":{"message","sqlstate"}}`, plus `severity`, `message_primary`, `detail` and `hint` when the server sent an ErrorResponse; a failed connect — `*err` of `ffi_conn_open`/`ffi_conn_connect`, `ffi_conn_failure` — uses the same envelope), never as panics or unwinds. `require_auth` (libpq's) is a connection option the driver passes as the pair `["require_auth", v]` in `params_json` (`dbapi._engine_args`), checked by `sio::AuthPolicy` when the server asks for a method, before anything is sent. The library never exits the process; only `main.rs` does.
- **asyncio combined calls and flights**: `_ConnState.enable_io` makes every statement ONE ctypes call (`ffi_conn_submit_io` / `ffi_conn_feed_io`: submit or feed, write the request to the socket (non-blocking `send`, the unsent rest comes back in the 8-word `io` array and goes through the transport), copy the envelope into a buffer of the connection's own). Rules that keep it sound: the engine only writes to the socket while the transport holds no bytes of its own and is not closing (`_out_fd`), the next statement waits until the awaiter has parsed the result (`_delivered`, `idle()`), a statement's awaiter is a `_Reply` resumed inside the protocol callback, and `begin_needed` is asked only after the connection is idle. A request carrying the columns signature it knows (`io[6]`, third item of a pipeline statement) gets `{"sig":N,"rows":[...]}` without the columns when it matches (`wire::Envelope::with_known`; `PreparedQuery._by_sig`). Statements of independent callers share one flight with `ffi_conn_submit_independent` (a Bind/Execute/Sync each, `Core::send_independent`); `pgflowrs.orm.core.Orm._share` / `_flight` collect the reads of one loop turn. `PGFLOWRS_NO_COMBINED_CALLS=1` switches the combined calls off (the whole suite passes both ways).
- **`find_json`**: `ffi_conn_submit_json*` / `ffi_conn_submit_pipeline_json*` render the rows from the wire cells by a spec (`engine/src/jsonout.rs`: per statement the columns to render, the key positions that attach its rows to the statement above, the relationships below) and return the finished JSON array, or `{"json_unsupported":true}` for a result it cannot render exactly (the facade then renders the records in Python). No panic may escape an `extern "C"` function (it aborts the process): index arithmetic in `jsonout.rs` is guarded and fuzzed (`jsonout_feed`).
- **Transactions**: Python owns the implicit-BEGIN decision (`_begin_if_needed`); tx-control statements with no params go through the simple protocol (the extended protocol treats bare BEGIN as a no-op and leaves the connection idle-in-transaction).

## Key directories

- `engine/src/` — the Rust core. `lib.rs` (FFI, `StmtCache`, rich executor, `Batch`), `sio.rs` (the sans-IO connection `Core`/`Client`), `wire.rs` (envelope writer, columns signature), `jsonout.rs` (`find_json` rendering), `sql.rs` (scenario executor, bind types, error classification), `codec.rs` (which types move in binary, the array-literal parser), `canon.rs` (canonical JSON writer, hand-rolled so floats match Python `repr`), `scenario.rs` (DSL types), `main.rs` (CLI).
- `engine/corpus/`, `engine/oracle_results/` — the conformance corpus and frozen references. `engine/check.py` is the gate; `engine/run_oracle.py` regenerates references (writes `results/` — you must move them into `oracle_results/`).
- `pgflowrs/src/pgflowrs/` — the Python package. `dbapi.py` (PEP 249 surface, decoders), `asyncapi.py` (asyncio driver, imports helpers from `dbapi` — one source of truth), `prepared.py` / `graph.py` / `_decode.py` (prepared reads, relationship flights, column-wise decoding), `orm/` (the ORM facade: `schema`, `reader`, `writer`, `core`, `jsonenc`, `records`), `sqlalchemy_pgflowrs.py` (both dialects), `_lib.py` (ctypes loader; lookup order: `PGFLOWRS_LIB` env → beside module → `../port/target/release` → `../target/release`).
- `tools/` — standalone scripts, not pytest: `bench_drivers.py` (4-arm driver benchmark), `bench_orm.py` (`pgflowrs.orm` vs the SQLAlchemy 2.0 async ORM, CPU and wall per operation, markdown table; takes `--dsn`, owns `bo_*` tables), `fuzz_dbapi.py` / `fuzz_dialect.py` (differential fuzz vs asyncpg), `chaos_dbapi.py` (concurrency/error-injection stress).
- `.github/workflows/` — `ci.yml` (cargo test `--locked`, pytest against PostgreSQL 16, `check.py`), `audit.yml` (weekly + on lock-file changes: `cargo deny` over the three lock files with `engine/deny.toml`, `pip-audit` on `pgflowrs/uv.lock`, `actionlint` + `zizmor`), `release.yml` (on `v*` tags: verify the tag, build the wheel from source with the pinned compiler, `tools/check_dist.py` content assertions, auditwheel retag to `manylinux_2_34_x86_64`, attestations, PyPI trusted publishing behind the `pypi` environment approval, GitHub release with `SHA256SUMS` and SBOMs). Every `uses:` is pinned to a full commit SHA, permissions are `{}` per workflow and minimal per job, tool versions for CI live in `tools/ci/*.txt` (hash-locked). `release.yml` run by hand (`workflow_dispatch`) is a rehearsal and never publishes. After any `Cargo.lock` change run `python tools/gen_notices.py` (regenerates the tracked `pgflowrs/THIRD-PARTY-NOTICES.txt`; CI fails on a stale file); `pgflowrs/LICENSE` must equal the root `LICENSE`. Release and patching procedure: `RELEASING.md`; audit and the owner's manual settings: `docs/SUPPLY-CHAIN.md`.

## Development commands

```sh
cd engine && cargo build --release        # binary sqlahydrate + cdylib libsqlahydrate.so
cd engine && cargo test --release         # unit tests + engine/tests (scripted ones need no DB; the rest need PGFLOWRS_TEST_DSN, `-- --test-threads=1` if DDL-epoch flakiness appears); see engine/tests/README.md
cd pgflowrs && uv sync --group test       # dev venv (pytest, sqlalchemy, psycopg2-binary, greenlet)
cd pgflowrs && uv run pytest -q tests     # needs live PostgreSQL via PGFLOWRS_TEST_DSN
export PGFLOWRS_LIB=$PWD/engine/target/release/libsqlahydrate.so   # for tests without bundling
cd engine && python3 check.py /dev/null . /tmp/check.json          # conformance gate (needs target/release/sqlahydrate)
cd engine && python3 run_oracle.py dev                            # regenerate oracle references
pre-commit run --all-files                                      # ruff, ty, 3.10 compat smoke
```

`PGFLOWRS_TEST_DSN` defaults to `postgresql://localhost:5432/pgflowrs`. Python tests FAIL (not skip) without a live database; only the psycopg2 conformance module skips cleanly.

## Code conventions and common patterns

- **Rust**: FFI entry points are `ffi_<handle>_<verb>` (`ffi_conn_*`, `ffi_batch_*`) on `Ffi*` handle types (`Box::into_raw`, each owning a tokio runtime); every one carries `/// # Safety` docs. Scenario ops are `op_*`, decoders `hydrate_*`, encoders `fmt_*`. Pointers are `*const u8`/`*mut u8`. Hazards are marked `HAZARD`/`SAFETY:` in docs, with measured numbers where a comment cites a decision.
- **Python**: every module starts `from __future__ import annotations` + a docstring; internals `_`-prefixed; public API in `__all__`; modern annotations (`X | None`, `list[...]`); `__slots__` on per-connection state. The DBAPI exception hierarchy and `_SQLSTATE_MAP` are the single source — asyncapi reuses them.
- **One source of truth**: `asyncapi` imports encoding/decoding/exceptions from `dbapi`; the two SQLAlchemy dialects share type colspecs. Duplicate logic is a defect.
- **Numbers carry units and sample sizes** ("best of 5 rounds × 50 iterations"). Claims name commits and functions. Refuted directions live in `WRITEUP.md` with their measured results — read it before re-walking a dead end (connection pooling, tokio-postgres pipeline mode for the scenario engine, COPY, eager N+1 batching were all measured and rejected; the driver's own `AsyncConnection.pipeline` is a different thing, see the CHANGELOG).
- **CHANGELOG.md**: Keep-a-Changelog; entries under `[Unreleased]`, bump compare links at release. Package version lives in two hand-edited places: `pgflowrs/pyproject.toml` and `pgflowrs/src/pgflowrs/__init__.py` (`__version__`, stamped onto `dbapi`/`asyncapi`).

## Important files

- `engine/src/lib.rs` — every FFI symbol, the statement cache, the rich executor, `Batch`. Most engine changes land here.
- `engine/src/sql.rs` — scenario ops, `Pg`/`TypedPg` binding, 42P18 recovery, error classification.
- `engine/src/canon.rs` — the float/str rendering the byte-for-byte gate depends on (`python_float_repr`; integral floats must render `21.0`).
- `pgflowrs/src/pgflowrs/dbapi.py` — parameter encoding, transaction flag, OID decoders, multi-row insert folding (`_is_batchable_insert`, duplicated in `asyncapi._multi_row_sql`).
- `pgflowrs/src/pgflowrs/sqlalchemy_pgflowrs.py` — dialect registration (`_register()` at import; the async dialect has no entry point because a 3-part name breaks SQLAlchemy's URL split).
- `engine/check.py`, `engine/corpus/`, `engine/oracle_results/` — the correctness gate. Never special-case a corpus scenario.

## Runtime and tooling preferences

- **uv** for everything Python (`pipx install uv`; `uv sync --group test`, `uv run pytest`, `uv build`). Build backend `uv_build>=0.9,<0.10`; the wheel is `py3-none-any` carrying the `.so`, retagged by auditwheel in CI — the glibc floor (2.34) comes from `ubuntu-latest`.
- **PostgreSQL 16** for tests (CI uses a `postgres:16` service, user/db `pgflowrs`/`pgflowrs`).
- `tools/bench_drivers.py` has a hardcoded DSN (`postgresql://bench:bench@127.0.0.1:5432/pgbench`) and ignores `PGFLOWRS_TEST_DSN`; `--seed-db` drops and recreates `bench_*` tables. The other three tools use `PGFLOWRS_TEST_DSN`.
- The free-threaded CPython 3.14 path (`engine/build_ext.sh`, hand-written C because PyO3 can't target it) is optional, not in the wheel or CI.
- SQLAlchemy version sensitivity: the compat hook pins `sqlalchemy<2.1`; which names `sqlalchemy_pgflowrs.py` may import depends on the installed version.

## Testing and QA

- **Layers**: Rust unit and integration tests (`cargo test --release`: bind encoders, the sans-IO core against scripted backends, the FFI against a server, `find_json` rendering, fuzz replay) → Python pytest suite (`pgflowrs/tests/`, real PostgreSQL, no mocks) → conformance `check.py` (byte-for-byte vs oracle, both splits) → fuzz/chaos tools (not in CI).
- **Pre-commit** (install once per clone: `pre-commit install`): ruff + ruff-format, `ty check --python-version 3.12 src/pgflowrs` (run from `pgflowrs/` so sqlalchemy resolves), and a Python 3.10 + SQLAlchemy 2.0 import smoke test. `ty` must be on PATH.
- **Known gaps** (fix when touching the area, don't paper over): the corpus has no joins, aggregates beyond `count`, savepoints across ops, bytea/interval/inet; async has no cancellation/loss stress; `chaos_dbapi.py` doesn't check thread-join results.
- **Traps**: `WRITEUP.md` and `engine/WRITEUP.md` are duplicates — edit both. `run_oracle.py` writes `results/`, `check.py` reads `oracle_results/`. Root-level campaign files (`campaign.json`, `metric.py`, `compare.py`, lever dirs) are gitignored working state, not part of the driver repo.

## Definition of done

- `cargo test --release`, `uv run pytest -q tests`, `check.py` (both splits byte-identical), `ruff check`, `ty check`, pre-commit all pass.
- Any performance claim: interleaved measurement against the named baseline, median + sample size, stated noise.
- Behaviour change: CHANGELOG entry; generated/oracle artifacts only re-recorded on purpose, never to silence a mismatch.
- **Native record builder** (`engine/pyext`, `pgflowrs/_native.py`): optional, experimental, **off by default** (`PGFLOWRS_NATIVE=1` opts in; it was neutral in a real-application test) abi3 extension that builds records while parsing the reply. It writes tuple items by address after a layout probe (`tuple_layout`: the item offset and, on 3.14+, the hash cache slot), so any change to it needs `pgflowrs/tests/test_native_ext.py` on every supported Python (build with `tools/build_native.sh`; `PGFLOWRS_NATIVE=1` loads the packaged build, `=/path` loads that build, unset or `=0` never loads it; the suite runs in both modes). Never swallow BaseException in `loads`; keep counts bounded before allocating.
- **Lazy ORM transaction**: `Transaction` sets `lazy_begin`; it is sound only under READ COMMITTED, hence `_ConnState.learn_isolation` (one `SHOW` per connection). The engine tracks the ReadyForQuery status (`Core::in_block`, `ffi_conn_txn_status`); `prepare_fitting` must never `ROLLBACK` a block (savepoint instead).
