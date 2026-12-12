# pgflowrs Python tests

Two groups: the original functional suites (`test_dbapi`, `test_fast`,
`test_conformance_psycopg2`) and the QA suites added to catch bugs of the sans-IO
rewrite (`test_properties`, `test_differential`, `test_chaos`, `test_regressions`)
plus mutation testing with [muta](https://github.com/tuan3w/muta).

## Environment

```bash
cd pgflowrs
export PGFLOWRS_LIB=$HOME/workspace/pgflowrs/engine/target/release/libsqlahydrate.so   # cd engine && cargo build --release --lib
export PYTHONPATH=$PWD/src
export PGFLOWRS_TEST_DSN=postgresql://pgflowrs:pgflowrs@localhost:5433/<your db>             # a test server, never production
PY=/tmp/pgf20/bin/python                                                                # needs pytest hypothesis asyncpg psycopg2-binary sqlalchemy greenlet orjson uvloop
```

| variable | effect |
| --- | --- |
| `HYPOTHESIS_PROFILE` | `default` 50 examples, random seed; `ci` 30, derandomized; `mutation` 20, derandomized; `thorough` 2000 |
| `PGFLOWRS_TEST_ISOLATE=1` | each test process works in its own database `<db>_w<pid>` with an empty `public` schema (created on first use, dropped at exit, stale ones of killed processes swept at start). Required when several pytest processes run at once (muta workers) |
| `PGFLOWRS_QA_LOOPS` | event loops of `test_differential` (`asyncio,uvloop`, default both) |

## Commands

```bash
$PY -m pytest tests -q                                        # everything, ~1-2 min
$PY -m pytest tests/test_properties.py -q                     # pure functions, no database, 2 s
HYPOTHESIS_PROFILE=thorough $PY -m pytest tests/test_properties.py -q
$PY -m pytest tests/test_differential.py -q                   # every surface against asyncpg
$PY -m pytest tests/test_chaos.py -q                          # chaos proxy battery (needs psycopg2 for pg_stat_activity)
$PY -m pytest tests/test_regressions.py -q                    # live-server regressions
$PY -m pytest tests/test_orm*.py -q                           # the ORM facade, ~2 min (uvloop legs skipped without uvloop)
```

### What each QA file covers

* `test_properties.py` (no database): `_translate_paramstyle` against a regex
  reference and a generative oracle (positional/named/repeated/quoted/`%%`),
  `_encode_params`/`_dump_params`/`_dump_rows`/`_encode_column`, `_classify`/`begin_needed`
  (a SELECT with FOR UPDATE/SHARE, nextval/setval, pg_advisory*, set_config, INTO, a
  comment never opens lazily; DML, CTE-with-DML, VALUES, SAVEPOINT open the block;
  BEGIN/COMMIT/ROLLBACK/RELEASE never do; a state-machine oracle), `_loads_envelope`
  against `json.loads`, `_plan_for_oids`/`_apply_plan`/`_uuid_column`, `_columns_info`,
  `_parse_interval`, `_build_dsn`, `_raise_for_envelope`.
* `test_differential.py`: for each PostgreSQL type (scalars, arrays, enum, domain,
  json/jsonb, timestamps, intervals, numeric scale, ranges as text) hypothesis draws
  values; `SELECT CAST($1 AS type)` through the sync DBAPI, asyncio driver, SQLAlchemy
  sync/async and FastDB must equal asyncpg (same Python type, value, zero sign, numeric
  scale), and values inserted (single statement, `executemany` below/above the unnest
  threshold of 8 rows, SQLAlchemy) must be stored exactly as asyncpg reads them back.
  `ALLOWED` at the top lists the intentional differences (numeric exponent of whole
  numbers, edge timestamptz naive in asyncpg, uuid subclass, JSON parsed). Known open bugs
  are `xfail(strict=True)` tests at the bottom: fixing one turns its test red until the
  marker is removed.
* `test_chaos.py` + `chaos.py`: a TCP proxy that fragments both directions down to 1
  byte with delays, cuts after N bytes (FIN or RST, handshake / mid-message / mid-row-stream),
  hangs, pauses and kills. Battery: type queries, 100k-row result, errors, executemany above/below
  the threshold, transactions, pool of 20 tasks, `asyncio.wait_for` cancellation in flight
  followed by a new statement on the same connection, FastDB, SQLAlchemy with `lazy_begin`, pooled
  connections replaced after a cut, uvloop. Every coroutine runs under `asyncio.wait_for`, every
  blocking call under a watchdog thread, and after each test `pg_stat_activity` and the thread
  list must be clean (no leaked connection or thread).
* `test_pipeline.py` and the `pipeline` cases of `test_chaos.py`: `AsyncConnection.pipeline` (several
  statements, one Sync). Results equal the cursor's; the first error skips the rest (`PipelineAborted`)
  and an implicit transaction rolls the whole pipeline back; a deferred constraint failing at the Sync;
  joining or opening the transaction (`autocommit`, `lazy_begin`, `readonly`); statements prepared once
  and shared with `execute`; transaction control and DDL refused; cancellation (also while the
  statements are being prepared), a killed backend. Through the chaos proxy: fragmented delivery equals
  direct, cuts at every byte class return clean errors and only each statement's own results, 25
  cancellations at random moments, killed and silent connections, a pool replacing a cut connection.
* `test_batch.py`, `test_lib_loader.py`, `test_fast_unit.py`, `test_sqlalchemy_dialect.py`,
  `test_async_driver.py`: behaviour-level tests of `Batch`, the ctypes loader, `FastDB`, the SQLAlchemy
  dialects (also run on `/tmp/pgf21`, SQLAlchemy 2.1) and `asyncapi` (cursor, connection, pool, and
  `_ConnState` driven by a fake engine library); they exist to kill muta survivors.
* `test_prepared.py`: `pgflowrs.prepared` against `FastDB.execute` and the stock `AsyncSession` for the
  column types the dialect supports (values and Python types equal), parameters and their errors, prepare-time
  refusals, cancellation, schema change under a prepared query, concurrent callers.
* `test_one_shot_reads.py`: `Pool.fetch` / `fetchrow` / `fetchval` and the same on `AsyncConnection`: rows and their Python
  types equal the cursor's for every column type (also NULLs, arrays, jsonb, uuid, numeric, timestamptz, inet in both modes),
  `fetchrow` / `fetchval` on none / one / many rows, `%s` and `%(name)s` placeholders (and `$n` refused as the cursor does),
  a write committed when the call returns on pools in each transaction mode, a statement error (syntax, constraint, division)
  then the pool intact, a transaction left open by someone else not inherited, 200 cancellations (`wait_for`, `task.cancel`
  after N loop turns) and cancelled waiters for a slot with the connection count and the semaphore checked, 200 concurrent
  calls, exhaustion, the closed pool, `conn.fetch` inside a transaction block (sees its writes) and on a `readonly` connection.
* `test_connect_errors_and_require_auth.py` + `scripted_server.py`: a failed connect carries the server's fields (`sqlstate`/`pgcode`,
  `severity`, `message_primary`, `detail`, `hint`) on an `OperationalError`, sync and asyncio (scripted backend: 28P01, 28000, 3D000,
  53300, 57P03, 0P000; real server: a wrong password for a role created in the test, a missing database, a role at its connection
  limit; none of them for refused / DNS / hang-up), the same fields on a failed statement, the SQLAlchemy dialects not taking a
  refused login (a role whose name holds "closed") for a disconnect (the pool is not recreated); `require_auth` (DSN URL, keyword
  string, keyword argument, `create_pool`, SQLAlchemy URL and `connect_args`, both dialects): every method the scripted server asks for
  against policies that refuse it (the client writes nothing at all, so no password), accepted policies answered as usual, invalid
  values refused before a socket is opened, the SCRAM exchange the server never finishes, `server_settings` and `Batch` refusing it, and,
  with `PGFLOWRS_TEST_AUTH_PORT` (`engine/tests/auth_server.sh start`), every method against a real md5 / cleartext / SCRAM / trust server.
  `ScriptedServer` accepts one connection, plays its steps and records what the client wrote.
* `test_regressions.py`: bugs that need a server and have no better home (credentials with URL
  syntax, `%` in quoted literals through SQLAlchemy `text()`).
* `test_txn_dataloss.py`: a write, then a statement that needs the type recovery (42P18, a NULL the server
  cannot type, the text-then-value-types retry), then `commit()` must keep the write; the first statement of
  a block, the user's own savepoints (also one named like the driver's), the block aborted after a failing
  statement until `rollback()`, pipelines, the asyncio driver's transaction flag; each through the asyncio
  driver (also under `lazy_begin`), the synchronous DBAPI and both SQLAlchemy dialects; pipelines of 40 unprepared
  statements (more than the 30 `join_all` polls by waker) in a block after a write.
* `test_orm_txn_dataloss.py`: the same on `pgflowrs.orm`: inside `orm.transaction()` (lazy block: reads outside any block until
  the first write) a write, then a statement needing the type recovery on the transaction's connection, keeps the write and
  stays in one block; before the first write the recovery is the plain one.
* `test_orm.py`: `pgflowrs.orm` against SQLAlchemy ORM + psycopg2 as the oracle (rows, values and their
  types, ordering, nested relationships, writes read back through psycopg2), the semantics the facade promises
  (transactions, integrity errors, freshness, concurrency, cancellation) on asyncio and uvloop.
* `test_orm_contract.py`: the contract gaps of `test_orm.py`: composite keys, every `where` operator on every column
  type, ordering and NULLs, projection and `load` shapes, writes of every value type and the `insert_many` chunk
  boundaries, transactions and their error paths, `Orm` lifecycle and pool caps, schema changes made by other
  connections, 1 MB values and a 150-column table, quoted / keyword / schema-qualified names, int8 edges, and a seeded
  random differential against SQLAlchemy.
* `test_orm_json_differential.py`: `find_json` (rendered by the engine from the wire cells, `engine/src/jsonout.rs`)
  against a Python reference rendering of `find`'s records and against SQLAlchemy ORM + psycopg2 for every supported
  type: edge lists and seeded random values, NULLs, arrays up to 3 dimensions, enums, JSON / JSONB number
  exactness (past 64 bits, `1e1000`), `+00:00`, `str(Decimal)` below `1e-6`, escapes and the 16-byte SIMD boundaries,
  fallback types, 19 relationship load trees. Also checks that the checker rejects 14 corrupted outputs.
* `test_orm_stress.py`: the connection-state machine under the facade: mixed reads / writes / transactions /
  constraint errors from 12-32 tasks on one `Orm`, random cancellations (`wait_for`, `asyncio.timeout`, after N loop
  turns, whole-task kills) with every backend `idle` afterwards and every result delivered to its own caller,
  coalesced-flight cases (first / middle / last statement cancelled, a failing statement), ordering, 40 transactions on a
  pool of 8, and the raw driver (pool, pipelines, prepared queries) under cancellation. asyncio, uvloop, and eager task
  factories. `PGFLOWRS_STRESS_SEED` and `PGFLOWRS_STRESS_SECONDS` choose the seed and lengthen the random rounds.
* `test_orm_review.py`: regressions of defects found reviewing the ORM change (a transaction whose first statement was
  cancelled while the connection drained, the facade's service-time estimate after an unsent flight, the engine never
  writing to a closing transport's socket, `ffi_conn_feed_io` with no data).

* `test_callback_failures.py`: a failure inside a loop callback must fail the futures that wait on it (an
  application incident: the flight-size estimate overflowed in `Orm._flush`, the exception died in the loop's
  callback and a whole batch of futures waited for ever). Each callback / handler of the new machinery has an
  injection test (a callee monkeypatched to raise) on asyncio and uvloop under `asyncio.wait_for` guards: `Orm._flush`
  and `_flight`, the protocol's `data_received` / `buffer_updated` / `connection_made` / `connection_lost`
  (including the network closing the stream with no FATAL, through the chaos proxy), the inline reply resume
  (`_Reply.deliver`), the combined-call submit and write, the render on the worker thread, the pool's `_take` /
  `release` / `give_back`, a transaction's commit-without-waiting and rollback, graph and pipeline completion and a
  converter (native or Python) that raises. The call fails promptly with an `OrmError`, the connection whose state
  could not be known is dropped, the pool keeps every slot and no backend is left `idle in transaction`.
* `test_soak.py`: opt-in long run (**skipped unless `PGFLOWRS_SOAK_SECONDS` is set**): ONE `Orm` at ~1500 operations a
  second of mixed `get` / `find` / `find_json` / `load` / `count` / `insert` / `insert_many` / `update` /
  `update_where` / `delete` / integrity violations / transactions, with random cancellations and a
  `pg_terminate_backend` of an Orm connection every few seconds, on asyncio and uvloop. Every result is checked against
  a model kept in Python (disjoint id lanes), a write whose outcome is unknown (cancelled, killed) must have happened
  entirely or not at all, and the final database is compared with a psycopg2 `SELECT`; no leaked task / future /
  flight, no backend `idle in transaction`, the connection count within the pool and the resident memory flat are
  checked too. Knobs: `PGFLOWRS_SOAK_SECONDS`, `PGFLOWRS_SOAK_RATE` (1500), `PGFLOWRS_SOAK_POOL` (8),
  `PGFLOWRS_SOAK_KILL_EVERY` (mean seconds between kills, 6; 0 = none), `PGFLOWRS_SOAK_LOOPS` (`asyncio,uvloop`),
  `PGFLOWRS_SOAK_SEED`, `PGFLOWRS_SOAK_RSS_MB` (40: growth of the last fifth over the second fifth), `PGFLOWRS_SOAK_REPORT`
  (a file the JSON summary is appended to). `PGFLOWRS_SOAK_SECONDS=600 pytest tests/test_soak.py -s` is the
  ten-minutes-per-loop run.

`PGFLOWRS_NATIVE=1` (the packaged extension) or `PGFLOWRS_NATIVE=/path/to/pgflowrs_native.abi3.so` runs the whole suite with the
experimental native record builder, which is off by default (`test_native_ext.py` is skipped without it, except the tests of the setting
itself); the suite passes in both modes.

`PGFLOWRS_NO_COMBINED_CALLS=1` runs every connection on the engine's separate calls (see CHANGELOG); the whole suite
passes in both modes.

## Mutation testing (muta)

`[tool.muta]` in `pyproject.toml` holds `tests`, `python`, `timeout`, `jobs`. Written against muta 0.1.0/0.2.1 and
re-checked on **muta 0.2.5** (https://github.com/tuan3w/muta, release binary, sha256 verified); `python` is still
ignored (see "muta notes"). The working command line is:

```bash
cd pgflowrs
export PYTEST_ADDOPTS="-x -q --tb=no -p no:cacheprovider"      # stop a mutant at its first failing test
export PGFLOWRS_TEST_ISOLATE=1 HYPOTHESIS_PROFILE=mutation PGFLOWRS_LIB=... PGFLOWRS_TEST_DSN=...
muta run --no-worker --python /tmp/pgf20/bin/python \
    --jobs 8 --timeout 90 --no-cache --progress json --json out.json \
    --tests tests/test_properties.py tests/test_dbapi.py tests/test_fast.py \
            tests/test_conformance_psycopg2.py tests/test_regressions.py
muta status            # from another shell, live
python tests/muta_tools.py triage out.json [--file src/pgflowrs/fast.py]       # survivors as source lines
python tests/muta_tools.py rerun  out.json --out tier2.json --jobs 8 \
    --tests tests/test_differential.py tests/test_chaos.py                     # survivors against the slow tests
```

muta runs a single test set per run, so the tiers are: fast tests on every mutant, then
`muta_tools.py rerun` of the survivors against the slow ones. `triage` leaves out mutants
that cannot change behaviour (annotation mutants, identity mutants; see below).
Do not edit `src/pgflowrs/*.py` while a run is in progress: muta computes byte offsets once.

For new code, `muta_tools.py changed` mutates only the lines a diff touched, which is what a change needs (a whole-file run of `asyncapi.py` is thousands of mutants):

```bash
export MUTA_PYTHON=$PY PYTHONPATH=src PGFLOWRS_LIB=... PGFLOWRS_TEST_ISOLATE=1 PGFLOWRS_TEST_DSN=... \
       PGFLOWRS_FUZZ_EPISODES=10 PYTEST_ADDOPTS="-q --tb=no -p no:cacheprovider"
python tests/muta_tools.py changed --base <rev> --file src/pgflowrs/asyncapi.py --out r.json --jobs 6 --timeout 150 \
    --tests tests/test_fast_flights.py tests/test_request_path.py tests/test_request_path_fuzz.py tests/test_async_driver.py
python tests/muta_tools.py triage r.json --file src/pgflowrs/asyncapi.py       # survivors as source lines
```

Run the unmutated control first: if it fails, every mutant is "killed". `test_request_path_fuzz.py` is a seeded concurrency
fuzzer (`PGFLOWRS_FUZZ_EPISODES`, `PGFLOWRS_FUZZ_SEED_BASE`, `PGFLOWRS_FUZZ_PHASES`, `PGFLOWRS_FUZZ_APIS`, `PGFLOWRS_FUZZ_TRACE`,
`PGFLOWRS_FUZZ_HANG_AFTER`): a failure prints its seed, and a run that stops making progress prints every task's stack.

### Results (muta 0.2.1, `--no-worker`, tier-1 tests; score = (killed + timeout) / mutants)

| file | before (first run) | after the new tests (confirming run, 412 mutants) | survivors by construction |
| --- | --- | --- | --- |
| `__init__.py` (`Batch`) | 4% | 82.7% (95.6% without by-construction survivors) | 7 |
| `_lib.py` | 37% | 82.9% (98% without) | 12 |
| `fast.py` | 57% | 72.9% (79.7% without) | 11 |
| `sqlalchemy_pgflowrs.py` | 36% | 80.6% (88% without) | 13 |
| `asyncapi.py` | 52% (329 survivors) | **not re-run** (tests added: `test_async_driver.py`) | |
| `dbapi.py` | 69% (226 survivors) | **not re-run** | |

The "before" run (1817 of 1842 mutants, the host was OOM-killed at the end) used the tier-1 set
(`test_properties`, `test_dbapi`, `test_fast`, `test_conformance_psycopg2`, `test_regressions`); the
confirming run added `test_batch`, `test_lib_loader`, `test_fast_unit`, `test_sqlalchemy_dialect`.
`asyncapi.py` and `dbapi.py` were also edited after the "before" run (bug fixes), so their survivor
lines moved and need a fresh run: `muta run ... --exclude src/pgflowrs/__init__.py,...` with
`tests/test_async_driver.py` first in the list.

Accepted equivalents (never worth a test):
* annotation mutants (`-> None` to `-> 1`, `int | None` to `int | 1`): the package has
  `from __future__ import annotations`, nothing evaluates them (`muta_tools.py triage` leaves them out);
* identity mutants (replacement text equals the source: `1` to `1`);
* `parse_version_string` branches marked `pragma: no cover - 2.0 never calls` (reached only on
  SQLAlchemy 2.1; the 2.1 run of `test_sqlalchemy_dialect` covers them);
* `supports_unicode_statements` (a no-op flag), `x is not None` to `x is not 1` (same truth value),
  `__del__` best-effort cleanup, `lru_cache(maxsize=N)` sizes (a smaller cache is only slower),
  the keepalive/isolation `server_settings` branches the engine rejects ("unsupported startup parameter").

### muta notes (for the tool's author)

Re-checked on 0.2.5 (a synthetic project with an infinite-loop mutant and a SIGSEGV mutant, then
`_lib.py` of this package: 76 mutants, 63 killed, 13 survived, 0 errors, 44 s at `--jobs 2`, default worker mode):
* fixed: `--hook-dir` is no longer needed (worker and `--no-worker` modes both run without it);
* fixed: a valid `__pycache__` no longer hides a mutation (the bundled `muta_plugin.py` compiles from source);
* fixed: worker mode survives a bad mutant. An infinite loop is reported as `mutant exceeded --timeout 10s;
  worker killed and restarted`, a segfault as `worker process died ... (signal: 11 (SIGSEGV)); worker restarted`,
  and the remaining mutants of that worker still run (0.2.1 marked them `worker died earlier`);
  `--no-worker` is no longer required for a package with a ctypes FFI (it reports a signal death as `timeout`);
* still open: `paths_to_mutate` in the config makes `--exclude` a no-op; the `[tool.muta]` table reads `tests`
  (array), not the documented `tests_dir`, and ignores `python` (`python = "/nonexistent/python"` still ran with
  `python3`; pass `--python`); `--tests` rejects pytest flags (use `PYTEST_ADDOPTS`);
* still open: identity mutants (`1` to `1`) are generated and counted as survivors (annotation mutants:
  the list of mutants is identical between 0.1.0 and 0.2.5 on this package, 6703 each).

Earlier notes, kept because they explain the numbers in "Results" (0.1.0/0.2.1):
* pytest exit code 3 (internal error) was reported as `timeout`, a signal death as `timeout`/`error`;
* the worker script printed `BYE` in an endless loop after stdin closed.

The event ledger (`.muta/run/events.ndjson`, `muta status`, `muta events`) survived an OOM kill of the host
and was the only record of that run: very useful; the final JSON report is only written at the end.
Mutant lines refer to the source at run time: editing a mutated file during or after a run makes the
ledger's line numbers meaningless. `muta run` leaves an untracked `.muta/` in the project root: delete it.

### Bugs found and fixed (each has a test that fails without the fix)

| bug | test |
| --- | --- |
| `_parse_interval` mis-parsed mixed-sign / month / year intervals, `infinity` read as 0 | `test_properties` (`test_parse_interval_*`), `test_differential` (interval tests) |
| engine rendered an interval with the sign of the whole value (`1 day -1 hour` wrong) | `test_differential::test_interval_mixed_signs`, Rust `interval_text_*` |
| `serde_json` without `float_roundtrip`: float8/jsonb parameters off by one ulp (`3.402823466e38`) | `test_differential::test_float8_parameters_are_exact` |
| a negative numeric in exponent form (`-1E-8`) was bound as `0.000000-1` (garbage or error) | `test_differential::test_negative_numeric_in_exponent_form`, Rust `numeric_negative_exponent_*` |
| a domain-typed parameter (`CAST($1 AS domain)`, `domain[]`) bound as text into the base type's binary slot; domain arrays read as raw bytes | `test_differential::test_domain_parameters_use_the_base_type_wire_form` |
| a string for a float parameter bound as raw text bytes; NaN/Infinity float and numeric parameters unusable (bare JSON `NaN`) | `test_differential::test_string_for_float_parameter`, `test_bind_non_finite_*`, `test_properties::test_dump_params_*non_finite*`, Rust `float_text_*`, `numeric_nan_*` |
| `%%` inside a quoted literal stayed `%%` (SQLAlchemy `text("... 'a%'")` returned `'a%%'`) | `test_properties::test_translate_collapses_*`, `test_regressions`, `test_differential` |
| `_build_dsn`: user/password/database spliced unescaped; password alone replaced the user | `test_properties::test_build_dsn_*`, `test_regressions` |
| lazy_begin classifier: `FOR /* c */ UPDATE` was lazy (lock lost); `SET default_transaction_isolation` not noticed | `test_properties` (`*comment*`, `*default_transaction_isolation*`) |
| `Pool` handed out dead connections forever; `discard` + `async with` released twice | `test_chaos` pool tests |
| SQLAlchemy `isolation_level=` had no effect (the SET was rolled back by the engine's reset) | `test_sqlalchemy_dialect::test_engine_level_isolation_is_in_force`, `*_async_*` |
| SQLAlchemy dialect `supports_native_decimal=False`: every Decimal bind went through float (`1.12345678901234567890` lost digits) | `test_sqlalchemy_dialect::test_decimals_survive_a_bind_parameter_exactly` |
| `_PGFloat` broke every `Float` on SQLAlchemy 2.1 (`TypeError ... scale`) | `test_sqlalchemy_dialect::test_binds_render_their_type_cast[Float]` (2.1 venv) |

Open bugs, pinned as `xfail(strict=True)` (the marker must be removed when fixed):
`test_async_driver` (`connect_timeout` does not bound the startup handshake; `Pool.release` of an
idle connection queues it twice, `discard` of an idle one releases a slot it does not hold);
`test_differential` (non-finite float/inf date/timestamp results read as None or garbage, BC and
year>9999 dates, multi-dimensional arrays, jsonb integers beyond 64 bits, types without a decoder:
inet cidr macaddr money bit point tsvector timetz ranges regclass come back as raw wire bytes);
`test_properties` (orjson reads integers beyond 64 bits as floats in the fast path).
