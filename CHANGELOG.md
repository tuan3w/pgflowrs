# Changelog

All notable changes to this project are documented here. Versions follow
[Semantic Versioning](https://semver.org/); the Python package (`pgflowrs`)
and the Rust engine (`sqlahydrate`) carry independent versions.

## [Unreleased]

## [0.9.0] - 2026-12-12

A feature release: one-shot reads (`pool.fetch`), `require_auth`, the server's error fields on connect failures, and fixes for
`readonly` on autocommit connections and for a pool handing an open transaction to the next caller. The project has no users yet,
so API changes in this release come without compatibility shims.

Uploaded to PyPI 2026-12-12 15:15 UTC (the wheel is byte-identical to the CI build; PEP 740 and GitHub build provenance both
verify). Consumers that quarantine new releases for seven days can adopt it from 2026-12-19.

### Added

- One-shot reads on the asyncio driver: `Pool.fetch(sql, params=None)` (all rows), `fetchrow` (first row or `None`) and `fetchval`
  (first column of the first row, or `None`), and the same three on `AsyncConnection`. A request that only needs the rows of a
  statement no longer needs `async with pool.acquire()`, a cursor and `fetchall()`. The rows are what `cursor.fetchall()` returns
  for the same statement. Each call is a statement of its own, committed when it returns whatever the pool's `autocommit` or
  `lazy_begin` (a connection in a transaction block joins it); the pool's connection goes back clean after an error or a
  cancellation. See `docs/asyncio-driver.md`.
- `require_auth` (libpq's connection parameter), on both drivers, `create_pool` and both SQLAlchemy dialects: a comma-separated list of
  the authentication methods the client accepts (`password`, `md5`, `scram-sha-256`, `none`; each may be prefixed with `!` to forbid it),
  as a DSN parameter, a keyword of `connect()` / `create_pool()`, a SQLAlchemy URL query parameter or `connect_args` entry. The engine
  checks it when the server asks for a method, before anything is sent, so a hostile server can no longer downgrade a SCRAM login to a
  cleartext or MD5 one (or to none) and be sent the credential: the connect fails with an `OperationalError` without a SQLSTATE
  that names what was asked for and what was required. Unset (the default) accepts any method, as before. See
  [TLS and security](docs/tls-and-security.md#authentication-require_auth).
- Exceptions carry the server's ErrorResponse fields as attributes: `severity`, `message_primary`, `detail` and `hint` (next to
  `sqlstate`, `pgcode` and `pgerror`), for a failed statement and for a failed connect.

### Changed

- A SCRAM exchange that the server ends with `AuthenticationOk` before its final message (its signature never verified) now fails the
  connection instead of being accepted.

### Fixed

- A failed connect carried no SQLSTATE: a bad password, a missing database or a full server raised `DatabaseError` /
  `OperationalError` whose `sqlstate` and `pgcode` were None. The server's fields now reach the exception exactly as for a statement
  error: `exc.sqlstate == "28P01"` (bad password), `"28000"`, `"3D000"` (missing database), `"53300"` (too many connections), with
  `severity`, `detail` and `hint`. Every connect failure of the asyncio driver is now an `OperationalError` (a `DatabaseError`
  before, so existing `except` clauses still match), as the synchronous driver's and psycopg2's are; errors that are not the
  server's (DNS, refused, TLS, `require_auth`) keep `sqlstate` None.
- The SQLAlchemy dialects read the word `closed` in the text of a refused login (a role named `closed`, "connection closed by
  policy") as a lost connection, so one failed login recreated the pool. An error that has a SQLSTATE is a disconnect only for
  class `08`, `57P01`, `57P02`, `57P05` or a terminated backend.
- `readonly = True` did nothing on a connection in autocommit (synchronous, asyncio and the SQLAlchemy `postgresql_readonly` option):
  every statement is its own transaction there, no `BEGIN READ ONLY` is ever sent, and writes went through. On an autocommit
  connection `readonly` is now the session's `default_transaction_read_only` (psycopg2's `set_session(readonly=True, autocommit=True)`):
  `True` makes writes fail with the server's read-only error (SQLSTATE `25006`), `False` allows them, `None` goes back to the
  server's setting. The `SET` is sent once per change, in front of the next statement, not with every statement, and is taken
  back when autocommit is switched off (the transaction's own `BEGIN READ ONLY` then applies). `deferrable` still means something
  only inside a transaction.
- `Pool.release()` returned a connection that was still inside a transaction (an error in one, a read on a connection that is
  not in autocommit), so the next `acquire()` met "current transaction is aborted" or saw the previous caller's uncommitted rows.
  A connection released inside a transaction is now rolled back before anyone else gets it: the `ROLLBACK` is sent by `release`
  itself and the next statement waits for its reply; if the connection is busy (a statement a cancelled caller left on the wire) a
  task rolls it back and hands it over afterwards, keeping its slot meanwhile; one that fails to roll back is dropped. A
  connection with no transaction open pays nothing.

## [0.8.1] - 2026-12-12

A fix release: migrations that use Alembic's `autocommit_block()` failed on this driver (found porting an application's migrations off asyncpg).
It adds one read-only attribute, `in_transaction`, which the fix needs.

### Added

- `in_transaction` (read-only) on the synchronous connection, `AsyncConnection` and the SQLAlchemy adapter: whether a transaction
  block is open.

### Fixed

- Reading the isolation level of a connection (`dialect.get_isolation_level`, which Alembic's `op.get_context().autocommit_block()`
  does before it switches to AUTOCOMMIT) left the `SHOW` it ran inside an open transaction, so the switch failed with
  `autocommit cannot be used inside a transaction`. The read now leaves the connection as it found it: a transaction the caller
  opened stays open, one the read opened is rolled back. Migrations that use `autocommit_block()` run on both dialects.

## [0.8.0] - 2026-12-12

A feature release: `pipeline_json`, a faster request path (`FastDB` flights, a cheaper `Pool.acquire`), security hardening of
the startup options and of connection closing, and a README that lasts with the guides in `docs/`. It is a minor version, so a
consumer pinned `pgflowrs~=0.7.0` does not receive it until the range is moved to `~=0.8.0`.

Uploaded to PyPI 2026-12-12 04:31 UTC (the wheel is byte-identical to the CI build; PEP 740 and GitHub build provenance both
verify on it). Consumers that quarantine new releases for seven days can adopt it from 2026-12-19.

### Added

- **`pipeline_json` and `fetch_json`** (`AsyncConnection` and `Pool`): a pipeline answered as finished JSON,
  one array of row objects per statement, rendered by the engine from the wire cells (the renderer
  behind the ORM's `find_json`, now reachable for any SQL). No Python row, dict or JSON encoding is
  involved, which is most of the work of a request whose rows go out unchanged. A result the engine
  cannot render (interval, bytea, range, an infinite date) is rendered from the decoded rows when every
  statement only reads; a pipeline that writes raises `NotSupportedError` rather than run twice. In the
  engine, `Spec` accepts `{"docs": N}` for N independent statements rendered with all of their columns.

### Changed

- Documentation: the README is short and holds only what does not change per release; the guides moved to [docs/](docs/README.md)
  (the text as it was), and the benchmark numbers moved to [docs/benchmarks.md](docs/benchmarks.md), which `tools/bench_docs.py`
  generates and stamps with the commit, date and machine, so every number can be reproduced. `pgflowrs/README.md` (the PyPI page) is
  now generated from the root README by `tools/sync_readme.py`; a test fails when they differ. The alpha banner is replaced by
  [docs/stability.md](docs/stability.md) (pre-1.0, and what to check before you depend on it), which also holds the Limitations list.
- `FastDB` (and so `FastAsyncSession`): reads issued while other reads are on the wire leave together on one
  connection, one flight per event-loop turn (the way `pgflowrs.orm` already shares them): one write, one
  read and one wake-up for all of them. Each statement has its own `Sync`, so each is its own implicit
  transaction, fails or commits alone and sees a fresh snapshot; a statement the engine did not send runs
  again alone. A read that is alone on the wire runs as before.
- `FastAsyncSession`: the listener-trust cache of `session.py` now hits for an engine without listeners
  (it raised a `KeyError` on every lookup and re-evaluated four listener groups per statement).
- `Pool.acquire()` takes an idle live connection without a coroutine.
- Statement parameters are encoded with the standard library's C encoder built once, where
  `JSONEncoder.encode` rebuilt it on every call, and with `meteorjson` when it is installed and every
  value is a flat, finite scalar the library renders as the standard encoder does (anything else, a NaN
  included, takes the standard path). Measured in isolation on a 13-statement pipeline: the parameter
  step costs 56 µs before, 38 µs after, and 22 µs with `meteorjson`.

### Security

Hardening fixes from two security scans; none needs an attacker the application does not already trust.

- `server_settings={"search_path": ...}` is escaped in the `options` startup parameter. The server splits `options` at white space and reads a
  backslash as an escape, so a value such as `public -c role=x` used to start an option of its own (`public -c application_name=x` set the
  application name). The value now stays one value, and it is added to the `options` the DSN carries instead of replacing them (a DSN's
  `options=-c default_transaction_read_only=on` was dropped as soon as a `search_path` was given). It comes from the application's own
  configuration, so this is hardening.
- `Connection.close()` of the synchronous driver claims the native handle atomically: two threads closing one connection could both free it
  (a double free; eight threads freed it eight times in a test). Connections are still not to be shared between threads (`threadsafety = 1`);
  this removes a way for a misuse to corrupt memory.
- A server-side (named) cursor of a closed connection raised nothing and sent its `FETCH` through the freed native handle (a use after free that
  happened to answer "connection closed"). It raises `InterfaceError` now, like every other use of a closed connection.
- `FastDB`, `FastAsyncSession` and `PreparedQuery` put the bound parameter values into the text of a failed statement's error even when the engine
  was created with `hide_parameters=True`. They follow the engine's setting now, as SQLAlchemy's own connections do.

### Fixed

- A `search_path` with a space in it (`"odd schema", public`, or any list written with a space after the comma) was refused by the server
  (`invalid value for parameter "search_path"`) for the same reason; it is accepted now and arrives whole.
- `session.trust_listener(fn)` did nothing for an ordinary `before_cursor_execute` listener: SQLAlchemy stores one registered
  without `retval=True` in a wrapper of its own, and the trust check judged the wrapper. It follows the listener into the wrapper now.
- A `FastDB` flight whose reply did not match its statements one for one raised `ValueError` to every caller of the flight. Each
  statement runs again alone now.

## [0.7.2] - 2026-12-11

A security release: **orjson is no longer used unless you ask for it**, and a silent integer clamp that
orjson had been hiding is fixed. It is also the first release published through PyPI **Trusted
Publishing**, so the first with PEP 740 attestations on PyPI itself (shown on the file page;
`gh attestation verify` checks the GitHub build provenance). 0.7.0 and 0.7.1 were uploaded with an API
token and have none.

Uploaded to PyPI 2026-12-11 15:03 UTC (wheel and sdist byte-identical to the CI build; PEP 740 and GitHub
build provenance both verify). Consumers that quarantine new releases for seven days can adopt it from
2026-12-18.

### Security

- **orjson has four unfixed advisories** (PYSEC-2026-4403 to 4406, published 2026-12-08..10; every orjson
  release up to 3.13.0, the newest, is affected): a key-hash collision in `loads` that puts a value under
  another key, a read of freed memory in `loads` through a released memoryview, and two heap overflows in
  `dumps` for lists and nested arrays. pgflowrs 0.7.1 and earlier pass orjson bound query parameters
  (`dumps`), row values written by the ORM (`dumps`) and result envelopes with JSON/JSONB values (`loads`)
  **whenever `import orjson` succeeds**, with or without the `fast` extra. From 0.7.2 pgflowrs uses
  **meteorjson** when it is installed (`pip install "pgflowrs[fast]"`): Trail of Bits' drop-in fork of
  orjson 3.13.0 with fixes for these problems, a temporary project they maintain until 2027-05-31. It
  never uses upstream orjson 3.13.0 or older, and uses a later upstream orjson only once a release newer
  than 3.13.0 exists (the constant is `AFFECTED_THROUGH` in `pgflowrs/_orjson.py`; read that release's
  advisories first). Nothing to configure. A plain `pip install pgflowrs` uses the standard library
  `json` and the engine's own decoders: about 13% more CPU per ORM operation on average in a single quick
  benchmark run (up to about 49% for `insert_many` of 100 rows; the SQLAlchemy facade is unchanged).
  With an older pgflowrs, upgrade, or uninstall orjson from the environment if nothing else needs it.
  What was verified here: the key-collision attack from Trail of Bits' write-up forges
  `{'admin': True}` on orjson 3.13.0 and returns the correct value on meteorjson 3.13.0; meteorjson's
  changelog lists fixes for the output-buffer and size-arithmetic problems; the memory-safety advisories
  were not reproduced here on either library. meteorjson is two days old and its wheels carry no PyPI
  attestations. The reachability of the advisories through pgflowrs comes from reading the code paths.

### Fixed

- **An integer below int8's minimum was stored as int8's minimum.** Writing `-9223372036854775809` (or
  any integer down to about `-9223372036854776808`) through the ORM without orjson inserted
  `-9223372036854775808` and reported success. orjson refuses integers beyond 64 bits, which sent them to
  a stricter path, so every install with orjson importable never saw it. The engine's parameter
  conversion now refuses them with an error, like the positive side. A *float* parameter that is exactly
  `-2**63` is refused for an `int8` column too (it cannot be told apart from such an integer); int8's
  own minimum, sent as an integer, still binds.

### Changed

- **`pgflowrs[fast]`** now installs `meteorjson>=3.13.0,<4` instead of orjson.
- **Release pipeline**: the API-token upload path (`PYPI_PUBLISH_METHOD=token`, `PYPI_API_TOKEN`) is gone;
  `publish` only uses the OIDC trusted publisher. The stored token secret was deleted.
- **Repository protection**: required reviewer and tag rule on the `pypi` environment, rulesets for `v*`
  tags and `main`, actions pinned to a full SHA, private vulnerability reporting.
- The default test pass runs without the fast extra (the standard library path), the native pass with it
  (meteorjson); no audit exception is needed because orjson is no longer in the lock file.

## [0.7.1] - 2026-12-10

TLS for the asyncio driver, and the end of a silent downgrade: before this release `sslmode=require`
connected **unencrypted** (the parameter was parsed and ignored) and `ssl=true`, `sslmode=verify-full`
and the like failed with an opaque `invalid connection string`. Anything that must be encrypted should
be checked after upgrading (`SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()`).

### Added

- **TLS for the asyncio driver** (`pgflowrs.asyncapi`, the ORM facade, `FastDB`, the
  `postgresql+pgflowrs_async://` dialect), in Python with no engine change: the driver sends
  PostgreSQL's `SSLRequest`, upgrades the connection with `loop.start_tls` on `S` and hands the TLS
  transport to the engine's connection state (the engine never writes to a TLS socket itself).
  libpq's semantics: `sslmode` `disable`, `allow` (= `prefer`), `prefer` (TLS if the server says `S`,
  clear on `N`, no verification), `require` (TLS, no verification; verified as `verify-ca` when an
  `sslrootcert` is given), `verify-ca`, `verify-full` (the host name as written in the connection
  string, a DNS name or an IP address); `sslrootcert` (a file or `system`), `sslcert`, `sslkey`,
  `sslpassword`, `sslcrl`, `sslsni`; asyncpg's `ssl` (`true` = `verify-full`, `false`, a mode name, or
  an `ssl.SSLContext` as keyword argument or in SQLAlchemy `connect_args`). TLS 1.2 and 1.3. In the DSN,
  as keyword arguments, in a SQLAlchemy URL's query or in `connect_args`; the ORM facade and `FastDB`
  take the TLS parameters of the engine's `connect_args` too (they open their own connections).
  With no TLS parameter the connection is in clear, as before. Works on asyncio and on uvloop.
  `pgflowrs.SUPPORTS_TLS` and `pgflowrs.asyncapi.SUPPORTS_TLS` are `True`. A failed TLS setup raises
  `TLSError` (an `OperationalError`). Not implemented, and refused with `TLSNotSupportedError` before
  any socket is opened: `sslnegotiation=direct`, `sslcrldir`, `sslcertmode`, `sslcompression`,
  `ssl_min_protocol_version`, `ssl_max_protocol_version`, `requiressl`. Differences from libpq, listed
  in the README: no `~/.postgresql/` defaults and no `PG*` variables, `allow` tries TLS first, a
  Unix-socket connection never uses TLS (libpq neither).
- `Pool(..., acquire_timeout=seconds)` / `create_pool(..., acquire_timeout=...)`: the longest an
  `acquire()` waits when all `max_size` connections are in use. Default `None`: unbounded, as before.
  On timeout `PoolTimeoutError` (a `TimeoutError`) is raised and the pool is unchanged (no slot lost to a
  timeout, a cancellation, or a release that lands in the same loop turn as the timeout). The ORM facade
  and `FastDB` build their pool with the engine's `pool_timeout` (SQLAlchemy's default is 30 s): before, a
  saturated facade queued for ever.

### Fixed

- `sslmode` (and `ssl`, `sslrootcert`, ...) was silently ignored: `sslmode=require` connected in clear
  through `pgflowrs.dbapi.connect`, the sync and async dialects and the asyncio driver (the engine's
  own socket code does not read it; only `pgflowrs.Batch`, which goes through tokio-postgres with
  `NoTls`, failed, with `error performing TLS handshake`). It is honoured on the asyncio driver (above). The **synchronous
  driver has no TLS** (it would need a TLS stack in the Rust engine): `pgflowrs.dbapi.connect`, the
  `postgresql+pgflowrs://` dialect and `pgflowrs.Batch` now **refuse** a request for TLS with
  `TLSNotSupportedError` ("TLS is supported by the asyncio driver only; the synchronous driver does not
  support it yet"), before any socket is opened. `sslmode=prefer` and `allow` still connect in clear
  there: **`prefer` never upgrades on the synchronous driver**. `allow` was rejected as an invalid
  connection string and now works.
- A parameter the engine does not accept (an asyncpg-only key such as `statement_cache_size`,
  `prepared_statement_cache_size`, `command_timeout`, a misspelling, a bad value) failed with
  `invalid connection string` alone: the error now names the parameter (still before any socket is
  opened, and with the same exception classes).
- An asyncio connection error with an empty message (a connection reset) reads `connect: ConnectionResetError`
  instead of `connect: `.

### Security hardening of the TLS parameters

- The connection string is read once in Python with the reading of tokio-postgres' own parser (the
  first `@` ends the credentials, no fragment) and the engine gets a canonical, fully percent-encoded
  rendering without TLS parameters: a `?` or `#` in a password can no longer hide `sslmode=require`
  from the driver while the engine ignores it. Every other `ssl*` key, a non-empty `hostaddr` and
  `channel_binding=require` are refused (`NotSupportedError`): the engine ignores them. SCRAM channel
  binding is not used. `target_session_attrs` and `load_balance_hosts` are ignored (one warning each).
- `sslmode=verify-ca` needs an `sslrootcert` (no silent fallback to the system store, which trusts every
  public CA and checks no host name); an empty value, a missing, empty or invalid root file is an error;
  `sslrootcert=system` is `verify-full`. `sslcrl` without a verifying mode is an error and the CRL check
  covers the whole chain.
- Contradictory parameters raise instead of weakening the connection (`ssl` against `sslmode`, an
  `SSLContext` with files or another mode, one key twice); a keyword argument that is `None` does not
  override the DSN.
- The ORM facade, `FastDB`, `FastAsyncSession` and `prepare(engine)` raise when they cannot see an engine's
  `connect_args` (a `creator`, an `async_creator`, a `do_connect` listener) and the URL has no TLS
  parameter, instead of opening a plaintext pool.
- A failed TLS attempt no longer poisons the connection state: multi-host failover continues after a
  certificate failure. An `SSLRequest` answer followed by more bytes is refused. The engine's direct socket
  write is disabled by an explicit `encrypted` flag set at connect time. The connect phase has a default
  limit of 30 s when there is no `connect_timeout` (TCP, TLS negotiation and startup). An encrypted
  client key without `sslpassword` is an error, never a prompt.

### Security: supply chain and releases

- **The sdist no longer ships prebuilt binaries.** The 0.7.0 sdist contained `libsqlahydrate.so` and
  `pgflowrs_native.abi3.so` (`source-excludes`, which was meant to prevent it, is not a `uv_build`
  key and did nothing; it is removed). The release workflow now deletes every tracked `.so`, builds the
  sdist before any binary exists, and `tools/check_dist.py` fails the release if the sdist holds one.
- **`LICENSE` and `THIRD-PARTY-NOTICES.txt` ship in the wheel and the sdist.** The notices (licence
  expressions and licence texts of the 79 crates statically linked into the two shipped cdylibs) are
  generated by `tools/gen_notices.py` from the locked dependencies and checked in CI; the licence
  metadata is the SPDX expression `MIT` with `license-files`.
- **Rust dependencies**: `serde`, `serde_core` and `serde_derive` 1.0.229 (yanked) are replaced by
  1.0.230 and `serde_json` 1.0.154 by 1.0.157 (RUSTSEC-2026-0649, -0650, -0659; not reachable from the
  engine, but they are in the shipped binary) in `engine/Cargo.lock`; `engine/fuzz/Cargo.lock`
  follows.
- **The optional native extension is built with pyo3 0.29.3** (was 0.27.2), which fixes RUSTSEC-2026-0176
  and RUSTSEC-2026-0177 (GHSA-36hh-v3qg-5jq4, GHSA-chgr-c6px-7xpp). The extension did not call the affected
  APIs (`nth`/`nth_back` on list and tuple iterators, `PyCFunction::new_closure`), so this closes the
  Dependabot alerts without a behaviour change: the names, signatures and results of the module are the
  same (only the wording of the `TypeError` raised for a malformed `Decoder(...)` argument differs).
  `engine/deny.toml` has no exceptions left.
- **Release builds from source and is attested.** `.github/workflows/release.yml` builds the engine
  with a pinned compiler and `--locked`, repairs the wheel with `auditwheel` (`manylinux_2_34_x86_64`),
  checks wheel and sdist contents (`tools/check_dist.py`), and publishes through PyPI trusted
  publishing from the `pypi` environment with a PEP 740 attestation, a GitHub build-provenance
  attestation, `SHA256SUMS` and CycloneDX SBOMs of the Rust dependencies. **0.7.0 and earlier were
  published with a token and have none of these.** Verification commands: `RELEASING.md`.
- All GitHub Actions are pinned to full commit SHAs, workflows run with `permissions: {}` and
  per-job minimal grants, installs use `--locked` / `--require-hashes`; `cargo-deny`, `pip-audit`,
  `actionlint` and `zizmor` run weekly (`.github/workflows/audit.yml`) and Dependabot groups updates
  with a cooldown. `SECURITY.md`, `RELEASING.md` and `docs/SUPPLY-CHAIN.md` describe the process and
  its limits.

### Changed

- `sslmode` and the other TLS parameters are no longer part of the DSN the engine parses
  (`Pool._dsn` does not contain them; the pool keeps them as its TLS configuration), and the DSN the
  engine receives is canonical (percent-encoded).
- `pgflowrs.__version__` reads `0.7.1` (it said `0.4.1`).
- **Behaviour of non-TLS connection strings compared with 0.7.0, complete.** The connection string
  is now parsed by the driver and the engine receives a canonical rendering of it:
  - Every component is percent-encoded when rendered, so a value is the same string the engine
    reads (what the engine read from a valid string does not change); keyword arguments are
    encoded too (a `%` in one used to be passed raw), and a keyword argument that is `None` is
    now dropped (it used to be written as the text `None`). A keyword argument replaces a
    parameter of the same name in the DSN instead of being appended after it.
  - A keyword/value string is rebuilt as a URL (`host`, `port`, `user`, `password`, `dbname` become
    its parts; `port` may come before `host`; `host='[::1]'` keeps working; `://` inside a value is
    a value); a `password` without a `user` is still `user missing`. A string that is neither a
    `postgres://` / `postgresql://` URL nor `key=value` pairs raises `OperationalError`
    (`invalid connection string: ...`, as before the exception class is a `DatabaseError`).
  - A user, host, port, database or parameter that does not percent-decode to UTF-8 raises (the
    engine refused them too); a password may be any bytes (`%FF`).
  - Multi-host URLs render every port explicitly (`a:5432,b:5432`).
  - A `connect_timeout` that is an integer of 0 or less (`0`, `00`, `+0`, `-1`) means no limit, as in
    libpq (tokio-postgres drops such a value; the driver reads it from the connection string); any
    other value, including a non-integer, is not recognised as zero. Without `connect_timeout` the
    connect phase of the asyncio driver (TCP, TLS negotiation, startup) is now limited to 30 s (it was
    limited by the operating system only).
  - `sslmode=prefer` and `allow` on the asyncio driver now negotiate TLS when the server accepts it
    (before: always clear); `sslmode=require`, `verify-ca`, `verify-full`, `ssl=...` and the TLS file
    parameters are honoured (before: ignored or `invalid connection string`); `sslmode=allow` is
    accepted. On the synchronous driver `sslmode` must be `disable`, `allow` or `prefer`, `ssl` a false
    value, and the TLS parameters are refused. A parameter that starts with `ssl` and is none of ours
    is refused. `channel_binding=require` is refused. **A non-empty `hostaddr` is refused**
    (`NotSupportedError`) by the asyncio and synchronous drivers, which used to ignore it: the host NAME
    would be resolved by DNS and the credentials would go to whatever it resolves to instead of the
    pinned address; use the address as the host, or `pgflowrs.Batch` (which honours it). An empty
    `hostaddr` is ignored. `target_session_attrs` (the first host is used even when it is a read-only
    standby) and `load_balance_hosts` (hosts are tried in order) are still ignored, with one
    `UserWarning` each per process.
  - `Orm(engine)`, `FastDB.from_engine`, `prepare(engine)` raise on an engine whose `connect_args` they
    cannot see (`creator=`, `async_creator=`, a `do_connect` listener) unless the URL has TLS
    parameters: add `?sslmode=disable` (or `sslmode=<mode>`) to the URL; this also affects plain engines
    that were fine before with those options. `FastAsyncSession` over such an engine now warns once and
    runs through SQLAlchemy, as before.
  - A keyword string with a `password` and no `user` is `user missing`, unless the call names the
    `user=`, which then owns that password.
  - The facades' pools take `acquire_timeout` from the engine's `pool_timeout` (default 30 s).
  - `pgflowrs.Batch` is unchanged for non-TLS strings except that the string is canonical: its
    `hostaddr`, `target_session_attrs`, `load_balance_hosts` and `channel_binding` reach tokio-postgres
    untouched.
- `sslrootcert` may be a self-signed certificate that is not a CA (a pinned server certificate), as in
  libpq; a transport that is already closing after the TLS handshake is an error.
- Planned for 0.8.0, not in this release: rejecting `ssl_mode` in the engine itself as a backstop.

## [0.7.0] - 2026-12-10

The ORM facade `pgflowrs.orm`, and the engine and driver speedups it stands on. Nothing changes for
code that does not import `pgflowrs.orm`, except the driver behaviours listed under "Changed".

The fixes of 0.6.1 (a pipeline of more than 30 unprepared statements hung) and 0.6.2 (a failed type
inference inside a transaction block discarded the block's writes) are in this release as they were
released; the ORM work had developed its own copies of both fixes, which were dropped for them. What
the engine's `BEGIN` in the first statement's flight adds to the 0.6.2 savepoint logic: the engine
counts that `BEGIN` as the block it opens from the moment it is sent (before any ReadyForQuery), so
the first statement of a block is prepared behind a savepoint too, and the status the caller reads
after a failed first statement (`ffi_conn_txn_status`) is the one of the Sync `finish_begin` waited
for. The lazy block of `pgflowrs.orm` follows the same rules: before its first write there is no block,
so a statement needing the type recovery is recovered with the plain `ROLLBACK` of nothing; after
it the recovery runs behind the savepoint and keeps the write (the savepoint's cost is the one of
0.6.2: one extra round trip the first time a parameterised statement is prepared in a block on a
connection).

### Added (second integration: native builder, columnar replies, write path)

- **Optional native record builder** (`engine/pyext`, module `pgflowrs_native`, one abi3 binary for
  CPython 3.10+, Linux x86-64), **experimental and off by default**: it was neutral in a real-application
  test (equal on heavy endpoints, slower on endpoints returning a few small rows), so nothing loads it unless
  `PGFLOWRS_NATIVE=1` (or `auto`: the packaged one) or `PGFLOWRS_NATIVE=/path/to/pgflowrs_native.abi3.so` is set
  (read at import; unset, `0`, `off`, `false`, `no`: never). `Decoder.loads` parses the engine's reply (rows or
  columns) and builds the records directly (UUID, Decimal, date, time, timestamptz, float and enum cells made
  natively after a start-up layout check in `pgflowrs/_native.py`); any cell or shape it does not take falls back
  to the pure-Python decoders. It ships inside the wheel as `pgflowrs/pgflowrs_native.abi3.so`
  (`tools/build_native.sh`) so users can opt in; the package works the same without it. Refused, with the
  pure-Python route kept: free-threaded and non-CPython interpreters and any interpreter whose object layouts the
  check does not recognise (3.14's tuple hash cache is handled). `_native.available()` /
  `_native.unavailable_reason()` tell which. CI runs the suite twice: default (pure Python) and with the
  extension enabled.
- Engine: columnar replies above ~6 rows, `unnest` insert path writing rows' JSON straight into binary
  array parameters, `BEGIN` in the first statement's flight (an extended-protocol `BEGIN` sent without a Sync, answered together with the statement).
- **Lazy transaction block** (`Transaction`): a block opens at the first statement that is not a plain
  SELECT; a read-only block sends no `BEGIN` / `COMMIT`. Deviation from PostgreSQL: a read that fails
  before the first write does not abort the block (none is open). Sound under READ COMMITTED only, so
  the session's `default_transaction_isolation` is read once per connection (one `SHOW`) and a
  REPEATABLE READ / SERIALIZABLE session keeps the eager block. `Orm(engine)` now refuses an engine
  `isolation_level` it would not apply.

### Fixed (callback audit)

- An exception inside a loop callback could strand every future waiting on it (seen in an application after
  a minute or two at 1500 requests a second: `Orm._flush` raised, the loop logged it and the batch's
  futures never resolved). Every callback of the new machinery now fails its waiters instead:
  `Orm._flush` (a NaN / infinite / absurd service estimate is replaced; whatever else raises fails the
  whole batch with `OrmError`) and `_flight` (an error that cannot be translated still resolves every
  future), the protocol callbacks (`connection_made`, `data_received`, `buffer_updated`, `connection_lost`
  fail the waiting statement or `connect` and drop the connection; `connection_lost` fails a waiter the
  engine's end-of-stream call left pending), the combined-call submit / write / render (the connection is
  dropped, the call raises `InterfaceError`), the pool (`peek_alive` raising, a failing release or rollback
  no longer loses the connection's slot or leaves a ghost connection that fills the pool; `release` always
  gives the slot back) and the transaction's end (a failing commit raises `OrmError` and drops the
  connection; entering failing no longer leaks the slot).
- `Client::finish_begin` (engine) waits for the ReadyForQuery of the Sync it sends itself, so
  `ffi_conn_txn_status` (0.6.2) is not stale when the answer to the BEGIN arrives in a different TCP segment.

### Fixed (second review)

- Native builder: the layout check segfaulted the interpreter on 3.14 (tuple hash cache) and the module
  did not import on 3.10 (`PyObject_CallOneArg`); a double release of cells when allocating records
  failed; non-`Exception` errors in converters (`KeyboardInterrupt`) are no longer swallowed; record
  classes are validated; raw control characters and non-JSON numbers (`3.`, `01`) are refused like
  every JSON parser does; columnar counts are bounded before allocating.
- The lazy classifier keeps `pg_try_advisory_xact_lock`, `txid_*`, `pg_current_xact_id` and similar
  transaction-scoped SELECTs inside the block. (`now()` / `CURRENT_TIMESTAMP` outside a block are per
  statement: another documented deviation of the lazy block, which the classifier does not guard.)
- `executemany` through `unnest`: a time-zone offset that puts the UTC moment past year 9999 aborted
  the process; NUMERIC text that is no number was stored as garbage digits; `1e1000000000` allocated
  gigabytes; integers past int8 lost digits in NUMERIC; `real` out of range became Infinity;
  `+05:99` offsets were accepted; one malformed call disabled the `unnest` form of its statement; an
  empty batch is reported as "executemany with no rows".

### Added

- `pgflowrs.orm`: a stateless ORM facade over the driver (the package docstring is the guide).
  `Orm(engine)` with `get`, `find` (`where` with equality and `in` / `ne` / `gt` / `ge` / `lt` /
  `le` / `isnull`, `order_by`, `limit`, `offset`, projection with `columns`, nested `load` of
  one-to-many / many-to-one / one-to-one / many-to-many relationships in one pipelined flight),
  `find_json` (the rows as a JSON array of bytes), `count`, `insert` / `update` (`RETURNING`),
  `insert_many` (one multi-row statement, chunked below 65535 bind parameters), `update_where`,
  `delete` and `transaction()` (commit on exit, rollback on an exception, read-your-writes).
  Models are SQLAlchemy declarative classes; there is no session, identity map, unit of work or
  lazy loading, records are namedtuples with a nesting `_asdict()`. Statements are built once per
  call *shape* (model, compared columns and operators, ordering, projection, `load` tree) and
  cached; a call binds its values to the prepared statement. Constraint violations raise
  `IntegrityError` (an `OrmError`); the facade uses its own pool of at most the engine's pool size,
  in autocommit. Concurrent reads of one event-loop turn leave in one flight on one connection,
  each statement with its own `Sync`. Decisions the contract leaves open: `pgflowrs/ORM_DECISIONS.md`.
- `find_json` is rendered by the engine straight from the wire cells (`engine/src/jsonout.rs`),
  with no Python object per cell: ints / floats / bools native, `Decimal` as `str(Decimal)`, UUID
  lowercase hyphenated, `isoformat()` for dates / times (`+00:00` for `timestamptz`), enums as their
  label, JSON / JSONB passed through exactly (integers past 64 bits, `1e1000`), arrays of any
  dimension; nested `load` results are assembled in the engine. A result it cannot render exactly
  (interval, bytea, ranges, `timetz`, infinite or out-of-range dates, `time` `24:00`) falls back
  to the Python rendering of the records.
- Engine FFI (`libsqlahydrate.so`): `ffi_conn_submit_io` and `ffi_conn_feed_io` (submit or feed,
  write the request to the socket and hand over the reply in ONE call, through an 8-word `io` array
  the caller owns; the combined calls of `_pipeline` / `_independent` / `_json` / `_pipeline_json`
  too), `ffi_conn_submit_json` / `ffi_conn_submit_pipeline_json` (a spec of the rows to render, see
  `jsonout::Spec`), `ffi_conn_submit_independent` (statements of independent callers in one flight,
  every Bind / Execute followed by its own Sync: each commits or fails alone and a failing one skips
  nothing behind it; `Client::query_independent` in `sio.rs`).
- Replies may leave their columns out: a request that carries the columns signature it already
  knows (`io[6]`, or the third item of a pipeline statement) gets `{"sig":N,"rows":[...]}` when it
  is the signature of the statement's columns (FNV-1a over names and type OIDs), else the columns
  and the new `sig`.
- `PGFLOWRS_NO_COMBINED_CALLS=1` (environment): connections use the engine's separate
  `ffi_conn_submit` / `_feed` / `_out` / `_result` calls instead of the combined ones, and never
  leave columns out. Same results, more CPU per statement; a switch to rule the combined calls out.
- `create_pool(..., autocommit=True)` / `Pool(autocommit=...)`: connections the pool opens start in
  autocommit mode. `_ConnState.exec_query_json`, `exec_nowait`, `idle`,
  `execute_independent_payload` (internal).
- `PreparedQuery(...)` and `prepare_graph()` take keyword-only `record_class` (the record class
  factory); `prepare_graph(order_by_key=True)` orders related rows without an `order_by` by the
  target's primary key. Internal: `PreparedQuery` can run DML (`writes=True`), on a given connection
  (`_run_on`) and as one multi-row INSERT (`_run_many`); `PreparedGraph._run_on`.
- Tests (all new files; the existing suite is unchanged and passes in both modes): `tests/test_orm.py`,
  `test_orm_contract.py`, `test_orm_json_differential.py`, `test_orm_stress.py`, `test_orm_review.py`
  (see `tests/README.md`); engine `tests/sio_independent.rs`, `ffi_io.rs`, `ffi_json.rs`,
  `jsonout_random.rs`, the `jsonout_feed` fuzz target and its replay in `fuzz_replay.rs`.
  `tools/bench_orm.py`: `pgflowrs.orm` against the SQLAlchemy 2.0 async ORM (pgflowrs and asyncpg
  dialects), CPU and wall per operation, as a markdown table.

### Changed

- asyncio driver: every connection uses the combined engine calls (see above), the stdlib selector
  loop reads into a buffer of the connection's own (`BufferedProtocol`, `recv_into`) instead of a
  fresh 256 KiB `bytes` per read, and a statement's awaiter is resumed inside the protocol callback
  that read the reply (`_Reply`: no extra loop turn), unless the reply is set from a task or the
  waiter was cancelled. The engine writes a request to the socket itself only while the transport
  holds no bytes of its own and is not closing.
- `Pool` takes and returns an idle connection without a coroutine (`_take`, `release`): it touches
  the private counters of `asyncio.Semaphore` and `asyncio.Queue` that `acquire` and `put_nowait`
  touch when nobody waits.
- Prepared queries and graphs decode column-wise (`pgflowrs/_decode.py`: one C-level `map` per
  converted column, generated straight-line code for a handful of rows) with exactly the driver's
  decoder plan and SQLAlchemy's result processors; the cyclic garbage collector is paused while a
  burst of records (more rows than a small result) is built. Parameters of plain values
  (`int`, `str`, `bool`, `None`) are encoded by `orjson` when it is installed. `dbapi._uuid_column`
  sets the `UUID` slots through their descriptors.
- `FfiConn` keeps the `find_json` specs it has parsed (256 at most, by text).

### Fixed

Found reviewing this change (each has a test that fails without the fix):

- A transaction's first statement decided whether to open the transaction before it waited for the
  connection to drain an abandoned statement; cancelled in that wait it left the transaction flag
  set with no `BEGIN` sent, so the next statement of the block ran (and committed) on its own.
  `begin_needed` is now asked after the connection is idle (`_ConnState.idle`; `AsyncConnection`,
  prepared queries and the facade).
- The facade's per-statement service-time estimate went negative after a flight the engine
  answered without a round trip (a statement that cannot be bound), which switched coalescing
  off for the life of the `Orm`.
- The engine wrote requests to a descriptor the transport had already closed (uvloop closes it
  on the transport's own close, before `connection_lost`): written to a socket another connection
  could have been given. The descriptor is only offered while the transport is not closing.
- `ffi_conn_feed` / `ffi_conn_feed_io` with a null pointer or (for `_io`) a non-positive length
  formed an invalid slice; they feed nothing.
- `find_json`: a spec whose child has no key or a key of another length than its parent's
  `local`, or a node without columns, rendered wrong or aborted the process (a panic in an
  `extern "C"` function); `ffi_conn_submit_json` ran a statement before refusing a spec of more
  than one node; offsets of a result larger than 4 GB wrapped. The facade's own specs were never
  affected.
- `find_json` of a shape's first call raised for multi-dimensional enum arrays and returned JSON
  numbers past 64 bits and `1e1000` rounded; the first call is now rendered by the engine too
  (it runs the statement twice).
- `limit` / `offset` above 2**31-1 failed (bound as int4; PostgreSQL's type is bigint).
- `insert_many` with an unknown column in a later key-set group sent the earlier groups first.
- An integer just outside int8 (a `where` value, a key or a written value) was clamped to the
  extreme row; the engine's float to int8 conversion accepted 2**63 and the facade now sends
  such integers as digits, which the server refuses for an int8 and a numeric column takes.
- `Pool.close()` (and `Orm.close()`) left tasks waiting in `acquire` hanging forever; they now get
  `InterfaceError` (`OrmError` from the facade). A connection closed while a task waited for it
  logged "Future exception was never retrieved".
- A call on a closed `Orm` raised the driver's `InterfaceError`; it raises `OrmError`.

## [0.6.2] - 2026-12-10

Upgrade if you run with `autocommit=False` (the default of every `pgflowrs` connection and of
every SQLAlchemy session) and send statements with parameters. Every release from 0.2.0 (the
first) to 0.6.1 has the defect below.

### Fixed

- **A commit could silently lose the writes of the transaction.** Inside a transaction block, a
  parameterised statement the engine had to prepare (the first run of that text on the
  connection) whose Parse failed because the server could not infer the type of a parameter
  (SQLSTATE 42P18, e.g. `select jsonb_build_object(%s, %s)` or `select %s is null`), or that
  failed for any reason while a parameter was `None`, was recovered by sending `ROLLBACK` and
  preparing again with declared types. That `ROLLBACK` ended the caller's transaction and
  discarded every write the block had made so far, while the connection still believed it was
  inside the block: the statement succeeded, no error was raised, and the later `commit()`
  committed nothing and reported success. The statements run after it were no longer in a block
  and committed one by one, so a later `rollback()` did not undo them either; when the statement
  was the first of its block, the `BEGIN` sent with it was rolled away the same way. The
  asyncio and the synchronous driver and both SQLAlchemy dialects were affected; so were
  pipelines (`conn.pipeline`, `run_pipelined`), which failed with 25P02 and lost the writes. A
  connection in autocommit mode and a statement the connection had already prepared were not.
  Reproduce on 0.6.1: insert a row, run
  `select jsonb_build_object(%s, %s)` with `("k", 5)`, `commit()`: the row is gone.

  The engine now tracks the transaction status of the last `ReadyForQuery` (new
  `ffi_conn_txn_status`). Inside a block the first prepare of a parameterised statement runs
  behind a `SAVEPOINT`, a failed inference is undone with `ROLLBACK TO SAVEPOINT` and the
  savepoint is released once the statement is prepared: the block and its writes stay. A
  statement that fails for any other reason aborts the block exactly as PostgreSQL has it
  (every later statement fails with 25P02 until `rollback()` or the caller's own `ROLLBACK TO
  SAVEPOINT`). Outside a block nothing changed. The price is one extra round trip the first time
  a parameterised statement is prepared in a block on a connection (a statement that needs the
  type recovery pays it on every run, as it is not cached); a pipeline in a block prepares its
  missing statements behind one savepoint.
- The asyncio driver kept `in_transaction` set when a statement was refused before its flight
  went out (a parameter the engine rejects), although the `BEGIN` that was to ride with it was
  never sent; the following statements then ran outside any block and autocommitted. After a
  failed statement the flag is re-synchronised with the server's transaction status.

## [0.6.1] - 2026-12-10

### Fixed

- A pipeline (`conn.pipeline`, `run_pipelined`, a graph flight) with more than 30 distinct statements that
  were not yet prepared hung forever: the engine joined the `prepare` futures with
  `futures::join_all`, which for more than 30 futures polls only the ones a waker named, and the
  connection's futures never register a waker. All unfinished futures are polled each time now
  (found by an independent review of the ORM branch; 25 statements worked, 31 hung).

## [0.6.0] - 2026-12-09

Speed release: prepared queries, protocol pipelining and relationship graphs in one round trip.
Measured against the stock SQLAlchemy session on a point read: prepared 238 -> 38 us (3 columns);
a 50-parent graph with all its children 4200 (`selectinload`) -> ~900 us; the 50-statement N+1
4600 -> ~1150 us pipelined. Nothing changes unless you call the new APIs.

### Added

- `pgflowrs.prepared.run_pipelined(connection, [(query, params), ...])`: run several prepared
  queries in ONE round trip on a session's (or connection's) own connection, so they see
  that transaction's uncommitted writes; each result equals `await q.all(**params)`.
  `pgflowrs.prepared.any_of(column, name)` is `column = ANY(:name)` with the values bound
  as one array, so the SQL text does not depend on the number of values (an expanding
  `in_()` cannot be prepared).
- `pgflowrs.prepared`: `prepare(db_or_engine, select(...))` compiles a read once and runs it
  with `all`, `first`, `one`, `one_or_none`, `scalar`, `scalar_one`, `scalar_one_or_none`,
  `scalars` and `mappings`, without building a statement, cache key, `Result` or `Row` per
  call. Rows are namedtuple records made once per query (`select(Model)` gives the model's
  columns as a stateless record, readable by pydantic `from_attributes`); bind and result
  processors are those of SQLAlchemy's types; `= ANY(:ids)` batches a lookup. Read-only
  like `FastDB` (`NotFast`), engine event listeners are not replayed, expanding `in_()` /
  `literal_execute` raise `ArgumentError` at prepare time. `PreparedQuery._request()` returns
  the encoded request and a decoder for something that pipelines statements on one connection.
- `pgflowrs.graph`: `prepare_graph(db_or_engine, select(Entity)..., load={Entity.rel: {...}})`
  loads a read and its relationships (one-to-many, many-to-one, one-to-one, many-to-many,
  composite keys, self-referential, any depth) in ONE pipelined round trip, returning
  stateless records with the related records attached under the relationship's key
  (`all`, `first`, `one`, `one_or_none`). The related statements are planned at prepare
  time from the mapper (`local_remote_pairs`, `order_by`, `uselist`, `secondary`) and the
  parent statement reduced to its key columns as a subquery, so none waits for another's
  result; bind parameters are shared by name. Rows, values, child order and the
  `[]` / `None` of a missing relative equal `selectinload`'s (the differential oracle in
  `tests/test_graph.py`). Statements that cannot be reduced safely (joins, `group_by`,
  `distinct`, `offset`, locks, loader options, a `limit` without `order_by`, an
  expanding `in_()`) and relationships whose `primaryjoin` is not plain column equalities
  raise `ArgumentError` at prepare time; a failing statement raises its own `DBAPIError`
  (`PipelineAborted` never leaks). `AsyncConnection`'s state gained
  `execute_pipeline_payload(payload, sqls)` (an already encoded pipeline), which
  `execute_pipeline` now calls. Measured (`tools/bench_prepared.py`, 50 parents + 300
  children, wall per read): `selectinload` 4.2-4.4 ms, `graph` 0.9-1.06 ms in one flight (the same
  statements sent by hand in one pipeline: 0.8 ms); parents, children and a third table
  2.0-2.3 ms against 19.2 ms for the `selectinload` chain.
- `tools/bench_prepared.py`: the `graph/children_batch`, `graph/nested_batch`, `orm/nested_batch`
  and `raw/flight2` / `raw/flight3` workloads (a `bp_note` table was added to the seed).
- **Protocol pipelining** in the asyncio driver: `await conn.pipeline([(sql, params), ...])`
  (and `async with conn.pipeline() as p: p.execute(...)`) sends the statements back to back
  and reads every result after one round trip: each statement's Bind/Execute, then a single
  Sync, PostgreSQL's pipeline mode. Per statement a `PipelineResult` carries what a cursor
  holds after `execute` + `fetchall` (`description`, decoded `rows`, `rowcount`) and its
  `error`. Server semantics are kept faithfully: the first error skips the statements behind
  it (`PipelineAborted`) until the Sync, an implicit transaction (autocommit, or `lazy_begin`
  with plain `SELECT`s) is ONE transaction for the whole pipeline, so a failure rolls back the
  statements that already returned rows and a failing commit at the Sync (a deferred
  constraint) is raised as the pipeline's error; an open transaction is joined, and by
  default the pipeline opens the connection's transaction like `execute`. Statements share
  the prepared-statement cache (new ones are prepared together in one extra round trip);
  transaction control and DDL are refused. Cancellation and connection loss leave the
  connection usable or cleanly dead. Rows of statements with the same columns are decoded in
  one pass. Measured (`tools/bench_prepared.py`): the 50-parent N+1 read costs 4.2-4.4 ms
  statement by statement and ~1.15 ms with its 50 child queries in one pipeline
  (`raw/pipelined`); single statements are unchanged.
  Engine: `sio::Core::send_pipeline` / `Client::query_pipeline` (sans-IO core) and the FFI
  `ffi_conn_submit_pipeline`; no protocol state of the connection changes
  (`verification/tla/Conn.tla` models a pipeline as one statement in flight).
- `tools/bench_prepared.py`: the `raw/pipelined` workload.
- Tests: scripted and live core tests (`engine/tests/sio_scripted.rs`, `sio_core.rs`),
  FFI tests (`ffi_conn.rs`), a `pipeline_feed` fuzz harness with seeds, `tests/test_pipeline.py`
  and pipeline cases in `tests/test_chaos.py` (fragmenting proxy, cuts at every byte class,
  cancellation at random moments, killed connections).

### Fixed

- The engine's `first_keyword` (which sends transaction control down the simple protocol,
  and now guards pipelines) took the text of a leading `--` line comment for the statement's
  first word instead of skipping to the next line.

## [0.5.2] - 2026-12-08

### Fixed

- 0.5.1's async entry point named the module, so SQLAlchemy loaded the sync dialect for
  `postgresql+pgflowrs_async://` ("The loaded 'pgflowrs' is not async"). The entry points
  name the dialect classes (`:dialect`, `:dialect_async`).

## [0.5.1] - 2026-12-08

### Fixed

- `create_async_engine("postgresql+pgflowrs_async://...")` failed with `Can't load
  plugin` in a fresh interpreter: only the sync dialect had an entry point, so the async
  one worked only after something imported `pgflowrs.sqlalchemy_pgflowrs`. Both have one
  now (a two-part name, which SQLAlchemy resolves), and `pgflowrs.session` imports the
  dialect module.

## [0.5.0] - 2026-12-08

SQLAlchemy compatibility release: SQLAlchemy 2.0.59's own test suite was run against
pgflowrs and the reference drivers (asyncpg for the async dialect, psycopg2 for the
sync one) and every pgflowrs-only failure was fixed or shown not to apply (listed at
the end of the first section). Plus `FastAsyncSession`.

### Fixed (SQLAlchemy compatibility, found by running SQLAlchemy's own test suite)

- `AUTOCOMMIT` was only a flag: the DBAPI still opened a transaction on the first
  statement. `Connection.autocommit` / `AsyncConnection.autocommit` are real now
  (no `BEGIN`), and so are `readonly` / `deferrable` (sent with the `BEGIN`).
- `SAVEPOINT` as the first statement of a connection opens the transaction block
  (the sync driver ran it outside one).
- Server errors carry `pgcode` / `sqlstate` / `pgerror`.
- Rows are tuples in the sync DBAPI; `STRING`/`BINARY`/`NUMBER`/`DATETIME`/`ROWID`
  exist; the async adapter exposes the DBAPI's `Binary`, `NUMBER`, ... names.
- `executemany` only batches an INSERT that ends with its `VALUES` row and has a
  placeholder; `ON CONFLICT ... SET x = %s`, `RETURNING` and placeholder-less
  statements run once per row.
- A DDL on any connection of the process invalidates every connection's statement
  cache (was: "cached plan must not change result type" aborting a transaction).
- Dialects: `has_terminate`/`do_terminate`/`get_driver_connection` and a real
  `terminate()` for the async dialect (the connection's transport is aborted and
  its handle freed); `driver` is `pgflowrs_async` for the async one; `Numeric` /
  `Float` honour `asdecimal`, `Uuid` honours `as_uuid`/`native_uuid`, a custom
  `json_deserializer` is called; bind casts for DATE/TIME/TIMESTAMP/INTERVAL/BYTEA/
  ARRAY/ENUM/CHAR/BIT/OID/REGCLASS and JSON index types as the asyncpg dialect
  renders them; `postgresql_readonly` / `postgresql_deferrable`; the dialect loads
  PostgreSQL's test provisioning; the dialect's `connect` is SQLAlchemy's, so a
  custom `module=` DBAPI is honoured.
- Types without a binary codec (`inet`, `cidr`, `macaddr`, `macaddr8`, `money`, `bit`,
  `varbit`, `tsvector`, `tsquery`, `jsonpath`, `hstore`, `citext`, `reg*`, ranges, `timetz`,
  geometric types, enums and arrays of them) came back as raw wire bytes mis-read as text
  and were bound in a binary form the server refused (`invalid address family in external
  "inet" value`, `insufficient data left in message`, ...). The engine now asks the server
  for text results of every type it does not decode itself (per column, from the prepared
  statement's description), and binds a value in text format whenever the declared
  parameter type has no binary encoder (decided by what the engine can encode, so an
  extension type with a per-database OID needs no codec). `inet` / `cidr` (and arrays of
  them) come back as `ipaddress` objects and `timetz` as a `datetime.time` with a fixed
  offset, as asyncpg returns them; `ipaddress` objects bind.
- `"char"` read the empty value (`pg_attribute.attgenerated` / `attidentity`) as `"\x00"`,
  so reflection built a bogus `Computed` / `Identity` for every column; it is `""` now.
- Multi-dimensional arrays read as `None` and could not be bound. Binary arrays are decoded
  by their dimensions, arrays of types read in text are parsed from the array literal
  (quotes, escapes, `NULL`, `[lo:hi]=` decoration, `box`'s `;` delimiter), and nested lists
  bind as an array literal.
- A string bound to an array parameter (`'{a,b}'`, SQLAlchemy's JSON path) and a string the
  engine cannot parse client-side for a `uuid` / `date` / `timestamp` / `interval` / `jsonb`
  parameter are handed to the server, which parses it or reports `DataError`, instead of
  being sent as binary garbage.
- A `json` parameter given as a string is sent verbatim (json stores its input text, so
  re-serialising changed `[1, 2, 3]` into `[1,2,3]`); `bool` and numbers bind to `json` /
  `jsonb` / text parameters; an array literal element `NULL` is quoted; a domain over a
  type the engine encodes binds in its base type's form.
- Range and multirange types (`int4range`, `int8range`, `numrange`, `daterange`,
  `tsrange`, `tstzrange`, their multiranges and arrays of both) came back as the
  server's text and could not be bound as a `Range`, so SQLAlchemy's `Range` /
  `MultiRange` columns failed (~7400 of its tests are gated to psycopg2/asyncpg by
  driver name). The DBAPI returns `pgflowrs.dbapi.Range` (asyncpg's `Range` shape,
  bounds of the element type; a multirange is a list of them; `infinity` is
  `date.max` / `datetime.max`, a `timestamptz` is UTC) and binds a `Range` parameter;
  both dialects convert it to and from SQLAlchemy's `Range` / `MultiRange`.
- Remaining differences from the reference drivers in SQLAlchemy's own suite:
  `native_inet_types` defaults as the reference's do (the sync dialect returns `inet` /
  `cidr` text like psycopg2 and rejects `native_inet_types=True`; the async one returns
  `ipaddress` objects like asyncpg and honours `False`; `Connection.native_inet_types`
  / `AsyncConnection.native_inet_types` select it per connection, default `True`);
  an `AUTOCOMMIT` connection is rolled back through the DBAPI unless
  `skip_autocommit_rollback` is set (the dialect skipped it unconditionally); a `JSON`
  bind in a `VALUES` list renders its `::JSON` cast; `pool_pre_ping` calls the
  connection's `ping()` (the async adapter has one); the async adapter's cursors hand
  out tuples; two binds with the same explicit cast and value (`%(name_1)s::VARCHAR` in
  SELECT and GROUP BY) are sent as one parameter, so the server sees the same expression
  (psycopg2 got this by interpolating; asyncpg fails it); libpq-style host lists
  (`host=a:5433&host=b:5434`, `host="a,b"`, `port="5433,5434"`) are tried in order on
  both drivers; the infinite `date` / `timestamp` / `timestamptz` read as `date.max` /
  `datetime.max` (`-infinity`: `.min`) as in asyncpg, not `None`; `Numeric` over a
  non-numeric column raises `InvalidRequestError`; server notices are kept on
  `connection.notices` (latest 50) and logged at INFO on
  `sqlalchemy.dialects.postgresql` as psycopg2's dialect does; the sync dialect accepts
  `use_native_hstore` and `client_encoding` (UTF-8 only: the engine pins it on the wire).

### Added (SQLAlchemy compatibility)

- Server-side cursors: `connection.cursor(name)` (DECLARE / FETCH / CLOSE) on both
  drivers, and `supports_server_side_cursors` for the dialects: `stream_results`,
  `yield_per`, `AsyncConnection.stream()` stream from the server.

### Added

- `pgflowrs.session.FastAsyncSession` (and `FastSession`, `fast_sessionmaker`,
  `close_fast`, `trust_listener`, `trust_connection_listeners`): a drop-in
  `AsyncSession` that serves reads on a lighter path while the session has nothing
  on the wire and nothing to flush, and leaves everything else to SQLAlchemy.
  Column and Core reads run on `FastDB` directly; ORM reads (`select(Model)`,
  `get`, lazy loads, eager loaders, `refresh`) go through SQLAlchemy's own ORM
  machinery with the statement executed by `FastDB`. It stands down (stock path for
  everything) when the engine has listeners it cannot honour, a non-default
  isolation level, or the statement carries execution options of its own. See the
  module docstring for the list of differences. Per read (fresh session, point read):
  column read -40% time, `get` -33%, `select(Model)` -14% against the stock session.
  SQLAlchemy's own asyncio test-suite passes with it substituted for `AsyncSession`
  except 3 tests that assert the class name or the default sync session class.
- `FastDB`: row lookup by ORM attribute (`row._mapping[Model.id]`), result key names
  as the session names them, replay of `before_cursor_execute`,
  `after_cursor_execute` and `handle_error` listeners with a stand-in connection
  (OpenTelemetry's SQLAlchemy instrumentation sees these statements), a cursor-like
  `result.context`, and a `NotFast` error (an `ArgumentError`) raised before
  anything is sent for statements that are not plain reads.

## [0.4.1] - 2026-12-08

QA release: property, differential, chaos, fuzz, mutation and model-checking
suites were added (see `pgflowrs/tests/README.md`, `engine/tests/README.md`,
`verification/README.md`) and found the bugs below. 0.4.0 contains the first
group; upgrade.

### Fixed: memory safety and concurrency (0.4.0 only)

- A task awaiting a reply hung forever when another task closed the connection
  (also while the connection was in a transaction).
- Use after free: `close()` freed the engine handle while a worker thread was
  still rendering a deferred result, or before the awaiter had parsed a result view.
  `_render` could call the engine with a NULL handle after `close()` (segfault).
- A result view could be overwritten under its awaiter by another statement's
  immediate error envelope.
- Undefined behaviour (found by Miri): `ffi_conn_finish` on a worker thread raced
  `ffi_conn_feed`/`_out`/`_eof`/`_terminate` on the loop thread, both forming
  `&mut FfiConn` over the whole struct. They now work through the raw pointer.
- A backend message length near 4 GiB made the parser reserve that much memory before
  any body byte arrived (found by fuzzing). Lengths above PostgreSQL's 1 GiB limit now
  fail the connection, and a message is parsed only once fully buffered.
- A `DataRow` whose cell count did not match the statement's columns was accepted; it
  is now a protocol error.

### Fixed: wrong values and statements

- Intervals: mixed-sign, month and year values parsed wrongly, and the engine rendered an
  interval with the sign of the whole value (`1 day -1 hour`). `infinity` intervals raise
  `OverflowError` instead of reading as zero.
- `float8` and `jsonb` numbers were off by one ulp (`serde_json` `float_roundtrip`).
- A negative `numeric` in exponent form (`-1E-8`) was bound as garbage.
- Domain-typed parameters and domain arrays are bound and read in their base type's form.
- A string bound to a float parameter, and NaN/Infinity float and numeric parameters.
- `%%` inside a quoted literal is collapsed to `%` (as psycopg2 does when arguments are given).
- `_build_dsn` escapes user, password and database, and a lone password no longer replaces the user.
- `lazy_begin`: `FOR /* c */ UPDATE` is no longer taken for a plain SELECT, and
  `SET default_transaction_isolation` is honoured.
- `Pool` no longer hands out a dead connection; `discard` followed by `async with` released twice.
- SQLAlchemy: `isolation_level=` had no effect (the SET was rolled back by the pool's reset);
  `supports_native_decimal=False` pushed every `Decimal` bind through float; `Float` raised
  `TypeError` on SQLAlchemy 2.1.

### Known issues (pinned as strict `xfail` in the tests)

- `connect_timeout` bounds only the TCP connect, not the startup handshake.
- `Pool.release` of an already idle connection queues it twice; `discard` of an idle one
  releases a slot it does not hold.
- Results with no decoder (`inet`, `cidr`, `macaddr`, `money`, `bit`, `point`, `tsvector`,
  `timetz`, ranges, `regclass`), non-finite float and date/timestamp results, BC and
  year-over-9999 dates, multi-dimensional arrays and `jsonb` integers beyond 64 bits come
  back as `None` or raw wire bytes. orjson reads integers beyond 64 bits as floats.
- Kani proofs of `Core::feed` totality and `Row` bounds did not complete within the memory
  and time limits; they rest on Miri, property tests and fuzzing.

## [0.4.0] - 2026-12-08

### Changed

- **The engine is a sans-IO protocol core, not a tokio-postgres client.** The
  connection layer (`sio.rs`) parses and builds PostgreSQL messages and never
  touches a socket. The asyncio driver lets the event loop's transport own the
  connection (`Protocol.data_received` feeds the engine, what the engine wants
  sent is written back), instead of waiting on the engine's socket with
  `add_reader` and polling a tokio runtime. The synchronous DBAPI drives the same
  core over a blocking socket. The batch (scenario) engine still uses
  tokio-postgres. Gone with it: the per-connection offload thread, the spin, the
  tokio runtime per connection, `ffi_conn_submit_shared`/`_many`, `ffi_conn_poll`,
  `ffi_conn_fd`, `ffi_conn_wait_state`, `ffi_conn_wants_write` and
  `ffi_batch_exec_query` (unused). New: `ffi_conn_open`, `_target`, `_feed`,
  `_eof`, `_out`, `_result`, `_failure`, `_terminate`; `ffi_conn_submit` takes
  `many` and `defer`.
- **Results and rows are handed over without copies.** An envelope reaches Python as
  a pointer and length into the engine's buffer (no C string, no free); one of
  256 KiB or more is parsed in place through a `memoryview`. A row keeps its
  cells' offsets inline (no per-row allocation up to 24 columns) and reads them in
  place from the refcounted bytes it arrived in.
- Measured against asyncpg, uvloop, raw cursor: `SELECT 1` 30.6-32.4 us against
  29.2-29.4 (was 39-45), a 200-row list 92-96 us against 86-87 (was 101-145),
  `executemany` 0.8-0.9 us a row against 2.5, 16 concurrent statements equal. Over
  HTTP on the application's endpoints the server CPU per request is within -8%
  to +2% of asyncpg's, including the 310-statement list that was 15-20% over.

### Behaviour kept

- Every message, error text, type mapping and statement rule is the engine's as
  before; the driver and application test suites pass unchanged.

## [0.3.1] - 2026-12-08

### Changed

- **Less Python per statement.** A statement's translated SQL (already bytes), its
  parameter order, its column description and its decoder plan are cached per
  statement shape instead of rebuilt per execution; a result of 8 rows or fewer
  decodes cell by cell instead of through the whole-column pass; parameter
  serialisation dispatches on the value's class before the `isinstance` chain.
  An ORM primary-key select of an 18-column row through SQLAlchemy went from 245 to
  216-232 us per statement (asyncpg 197-210 us); the same statement on the raw
  cursor from 52 to 46-48 us (asyncpg 34-37 us).

## [0.3.0] - 2026-12-08

### Added

- **`pgflowrs.fast.FastDB`: SQLAlchemy reads at the driver's speed.** It compiles a
  statement with SQLAlchemy's compiled cache, runs it on a pool of its own
  (`FastDB.from_engine(engine)`) and returns an ordinary SQLAlchemy `Result`
  (`Row` objects, bind and result type processors, `IN` expansion). A point read
  costs 58 us against 111 us through the async engine and 43 us for the raw cursor;
  a 20-row select 130 us against 227 us. Read-only (plain `SELECT` and
  `WITH ... SELECT`; DML, locks and side-effecting functions raise `ArgumentError`),
  outside any session's transaction, entity selects come back as columns, and
  SQLAlchemy's cursor events do not see the statements.
- `create_pool(..., lazy_begin=True)` and `Pool.discard(conn)`.

## [0.2.7] - 2026-12-08

### Added

- **`lazy_begin` (opt-in): a plain `SELECT` opens no transaction block.** A
  read-only request then costs no `BEGIN` and no `ROLLBACK` round trip: through
  SQLAlchemy a point read went from 175 to 117 us per request (asyncpg: 270 us).
  Enable it with `?lazy_begin=1` on the SQLAlchemy URL, `lazy_begin=True` on
  `asyncapi.connect`, or `PGFLOWRS_LAZY_BEGIN=1`. Under READ COMMITTED a statement
  sees the same data with or without the block, so results do not change. A
  `SELECT` that locks or writes stays inside the block when it shows:
  `FOR UPDATE`/`SHARE`, `nextval`/`setval`, `pg_advisory*`, `set_config`,
  `dblink*`, large objects, `pg_notify`, `SELECT INTO`. A user-defined function
  that writes cannot be seen, which is why this is opt-in. A session whose
  isolation level is REPEATABLE READ or SERIALIZABLE (set through
  `SET SESSION CHARACTERISTICS` or the `default_transaction_isolation` server
  setting) always uses the block.

### Fixed

- A `SAVEPOINT` as the first statement of a connection now opens the transaction
  block it needs (it used to be sent outside one and fail).

### Changed

- **`pool_pre_ping` costs about nothing.** The socket peek is one `recv(MSG_PEEK)`
  through libc instead of building a Python socket object (17 us to about 2 us).

## [0.2.6] - 2026-12-08

### Changed

- **The result envelope is parsed with orjson when it is installed** (the new
  `pgflowrs[fast]` extra; nothing changes without it). orjson reads the 5 KB
  envelope of a 200-row result in 12 µs against 23 µs for `json`, and the engine
  writes only what orjson returns unchanged (no non-finite floats, no integers over
  64 bits; `numeric` and large `jsonb` numbers travel as text). A document orjson
  refuses falls back to `json`.

### Measured, not changed

- The spin of up to 100 µs that saves the event-loop wake-up applies only to the
  stock asyncio loop, whose ready queue shows when it is idle. Under uvloop (what
  `uvicorn[standard]` selects) there is no such signal and a single statement pays
  the wake-up: about 39 µs against asyncpg's 29 µs for `SELECT 1`, with bulk
  `executemany` still 2.8x faster and 16 concurrent statements about 10% faster.
  Forcing the spin on under uvloop made a 32-connection HTTP load slower (about 20%
  fewer requests per second on a light endpoint), so it stays off.

## [0.2.5] - 2026-12-07

### Changed

- **Many busy connections no longer serialise on the event-loop thread.** While
  another statement is in flight in the process, a statement runs on its
  connection's own helper thread, which does the socket and rendering work and
  signals an eventfd the loop waits on (`ffi_conn_submit_shared`,
  `ffi_conn_wait_state`). A lone statement still runs inline on the loop, with no
  thread hop.
- **`executemany` is columnar.** The driver sends the single-row statement with one
  array per column. For eight or more rows the engine rewrites
  `INSERT ... VALUES (exprs)` to `INSERT ... SELECT exprs FROM unnest($1..$n)`,
  prepared once per connection; other shapes (and unsupported column types) keep
  the repeated-VALUES statement, now built in Rust. A batch whose placeholders would
  exceed PostgreSQL's 65535-parameter limit no longer fails. The error index for a
  bad parameter ("error serializing parameter N") can differ from the multi-row form.
- **Result decoding.** `uuid` columns are decoded for the whole column at once from
  32 hex digits written by the engine; `jsonb` text passes through unchanged (values
  with 16 or more digits, exponents or non-UTF-8 fall back to the old path) and
  `numeric` is written straight into the buffer; with nothing else in flight a
  result is rendered as its rows arrive. `asyncapi._parse` uses the JSON scanner
  directly.
- **`pool_pre_ping` no longer costs a statement on the async dialect.** The ping
  peeks the connection's socket (closed, reset, or a waiting ErrorResponse mean the
  server dropped it) instead of running `SELECT 1`, and no longer leaves the
  connection inside a transaction it opened. A connection that cannot tell (no
  socket, a statement in flight) falls back to `SELECT 1`. A checkout plus
  `SELECT 1` with `pool_pre_ping=True` went from about 187 us to about 163 us.
- Measured through SQLAlchemy's async engine against a local PostgreSQL (geometric
  mean of operations/s over ten shapes: `SELECT 1`, a point select, 200- and
  1000-row results, an insert transaction, an update, a grouped aggregate, 8 and 16
  concurrent connections, 300-row multi-row inserts; best of 5 rounds, interleaved):
  about 1.2x 0.2.4 and about 1.2x SQLAlchemy over asyncpg; on a second set with 4
  and 32 connections, 20- and 3000-row inserts, a 20-row result and
  `UPDATE ... RETURNING`, about 1.3x 0.2.4 and about 1.1x asyncpg.

### Fixed

- **A URL DSN's port was dropped.** `connect("postgresql://u:p@host:5433/db")` (sync
  and asyncio) rebuilt the DSN without the port and connected to the default 5432,
  silently reaching a different server whenever one listened there. The port now
  survives; keyword arguments (`host=`, `port=`, `database=`) override only their own
  component, and IPv6 literals (`[::1]:5433`) are handled. The SQLAlchemy dialects
  were not affected (they pass the components separately).

## [0.2.4] - 2026-12-07

### Changed

- **The async driver no longer hops to a worker thread for every statement.**
  A statement is submitted to the engine without blocking and the event loop
  waits on the connection's socket (`add_reader`), polling the engine when it
  turns readable. Connections the engine cannot expose a socket for
  (multi-host, `target_session_attrs`) keep the old one-blocking-call-per-
  statement path in the default executor. Results of at least 1000 cells render
  on a worker thread when other statements are in flight, so one large result
  does not stall the loop. A submit polls the socket itself for up to 100 us
  when the loop has nothing else queued and no other statement is in flight.
- `BEGIN` is sent in the same pipeline as the first statement of a transaction,
  and `commit()`/`rollback()` with no open transaction make no engine call (and
  skip the SQLAlchemy pool-reset hop).
- The engine writes the JSON result directly into a buffer, passes `jsonb`
  through verbatim and renders timestamps from the raw integer; the release
  profile uses fat LTO and `codegen-units = 1`.
- Row decoding is column-wise (a faster `uuid.UUID` construction, native
  `fromisoformat` for `timestamptz` on Python 3.11+), and parameters encode with
  one shared JSON encoder.
- Measured through SQLAlchemy's async engine against a local PostgreSQL (geometric
  mean of operations/s over `SELECT 1`, a point select, a 200-row result, a
  transaction with an insert, an update and a grouped aggregate; best of 5 rounds,
  interleaved): about 1.6x 0.2.3 and about 1.05-1.10x SQLAlchemy over asyncpg on
  those single-connection shapes; on a concurrent mix (8-16 connections),
  multi-row inserts and a wide result about 1.8x 0.2.3 and 0.85-0.9x asyncpg.

## [0.2.3] - 2026-12-07

### Changed

- **Row decoding is chosen once per result, not once per cell.** The converters
  for a result's columns are picked from their OIDs up front, and a result made
  only of plain types (numbers, text, bools, JSON, arrays of those) is not
  touched at all. A 200-row query through the SQLAlchemy async engine spends
  about half the time in the driver it did before (cProfile, 1000 queries:
  1.36s -> 0.68s).
- The `%s`/`%(name)s` to `$n` translation is cached per SQL text.

## [0.2.2] - 2026-12-07

### Fixed

- **Async SQLAlchemy dialect on SQLAlchemy 2.0**: `postgresql+pgflowrs_async`
  raised `TypeError` at `create_async_engine` because 2.0's
  `AsyncAdapt_dbapi_module` has no `__init__`; the adapter now stores the
  driver itself when the base class does not.
- **`oid` columns** hydrated as the raw binary of the value (`'\x00\x00\x00\x01'`)
  instead of an integer, which broke reflection (`MetaData.reflect`) on every
  surface. `oid` parameters now bind as unsigned 32-bit, so values above 2^31
  round-trip.
- **`reg*` parameters** (`CAST(%s AS REGCLASS)`, used by SQLAlchemy reflection)
  failed with "incorrect binary data format"; a name now binds in text form and
  an integer as the 4-byte OID.
- **Repeated named parameters** (`%(g)s` in both `SELECT` and `GROUP BY`) got a
  separate `$n` per occurrence, so the server saw two different expressions and
  rejected the ungrouped column. A name now keeps one `$n`.
- **Integer/boolean/float binds in the SQLAlchemy dialects** render their
  `::INTEGER`/`::BOOLEAN`/`::NUMERIC`/`::FLOAT` cast, as the asyncpg dialect
  does. Without it the server resolved `CASE WHEN ... THEN $1 ELSE $2 END` to
  text and failed with `avg(text)` / `sum(text)`.
- **Integers bound to `float4`/`float8` parameters** failed with "insufficient
  data left in message"; they now bind as floats.
- **Date-only values bound to `timestamp`/`timestamptz`/`date`/`time`
  parameters** failed with "incorrect binary data format"; text the binder
  cannot parse now goes in text form and the server resolves it, as psycopg2
  does.
- **Lazy load outside a greenlet on the async dialect** raised
  `StatementError(MissingGreenlet)` instead of `MissingGreenlet`, because the
  cursor adapter awaited at creation; it now raises from `execute()` like the
  asyncpg dialect.

## [0.2.1] - 2026-12-07

### Fixed

- **Python 3.10 compatibility**: removed `typing.Self` (3.11+), fixed the
  SQLAlchemy 2.0 import surface, and annotated the whole package for `ty`.

### Changed

- README: alpha banner, PyPI link, table of contents; benchmarks re-measured
  interleaved against the pristine baseline on the shipped engine.
- `SECURITY.md`: reporting policy and threat model.

## [0.2.0] - 2026-12-07

### Added

- **Native asyncio driver** (`pgflowrs.asyncapi`): `connect()` / `create_pool()`
  with asyncpg-shaped types and errors, differential-tested against the DBAPI
  (asyncapi differential, types/errors, pool, loop-nonblocking).
- **Async SQLAlchemy dialect**: `postgresql+pgflowrs_async://` over
  `create_async_engine` / `create_async_engine().begin()`, native asyncio engine
  over `pgflowrs.asyncapi` (no greenlet shim).
- **CI** (`.github/workflows/ci.yml`): `cargo test --release` on the engine;
  driver pytest suite and the 40-scenario conformance check (Rust port vs the
  SQLAlchemy oracle, byte-for-byte) against a PostgreSQL 16 service.
- **Release pipeline** (`.github/workflows/release.yml`): on `v*` tags, build
  the engine, ship the cdylib in the wheel, retag it with `auditwheel`
  (`py3-none-any` -> `manylinux_2_34_x86_64`, the `.so` requires glibc >= 2.34),
  and publish wheel + sdist to PyPI via trusted publishing.

### Fixed

- **ROLLBACK fold ordering**: the deferred-DDL ordering in the ROLLBACK fold was
  wrong; fixed in the engine (b849997).
- **Integral float rendering** (app-scale): whole-number floats rendered `21`
  where the oracle's Python-repr contract says `21.0` (Rust `{}` Display drops
  the `.0`). Fixed in `canon.rs::python_float_repr`; conformance re-passed 40/40.
  Invisible on the dev/held corpora (all-fractional floats); found by the
  app-scale split.

## [0.1.0] - 2026-12-07

Initial release.

- **Rust execution engine** (`sqlahydrate`, lib + bin): executes declarative SQL
  scenarios against PostgreSQL; folds the seed into one statement per table;
  batch mode reuses one connection, one schema, one transaction per scenario.
- **Python driver package** (`pgflowrs`): PEP 249 DBAPI driver, SQLAlchemy
  dialect (`postgresql+pgflowrs://`), and a CPython C extension
  (`engine/ext/sqlahydrate_ext.c`) for free-threaded CPython 3.14, over a
  ctypes/cdylib FFI.
- **Conformance**: 40/40 scenarios (26 dev + 14 held-out) byte-for-byte correct
  against a SQLAlchemy oracle; `canon.py` pins the output contract
  (pydantic `model_dump(mode=json)` semantics).
- **Throughput**: ~5.1x the SQLAlchemy oracle on dev, ~2.4x on held-out
  (rescored, interleaved, reproducible); the driver product (DBAPI/FFI path)
  is within ~1.2x of psycopg3 on a raw-SQL workload. See `WRITEUP.md` for the
  full measurement story, including the refuted directions and the physical
  floor that caps the scenario-engine metric.

[Unreleased]: https://github.com/tuan3w/pgflowrs/compare/v0.2.5...HEAD
[0.2.5]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.5
[0.2.4]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.4
[0.2.3]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.3
[0.2.2]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.2
[0.2.1]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.1
[0.2.0]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.2.0
[0.1.0]: https://github.com/tuan3w/pgflowrs/releases/tag/v0.1.0