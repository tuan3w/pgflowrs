# Security Policy

## Supported versions

Only the latest minor series of the `pgflowrs` Python package receives security fixes. The Rust crate `sqlahydrate` is versioned independently; a fix in the engine ships in the next package release.

| Version | Supported |
| ------- | --------- |
| 0.7.x   | ✅        |
| < 0.7   | ❌        |

## Reporting a vulnerability

**Please do not open a public issue for a security problem.**

Use GitHub's private vulnerability reporting: on `github.com/tuan3w/pgflowrs` open **Security → Report a vulnerability**. If that button is not offered, email the maintainer at the address in the `authors` field of `pgflowrs/pyproject.toml` (also shown on the PyPI project page) instead. Include:

- a description of the issue and its impact;
- reproduction steps or a proof of concept (scenario JSON, DSN-free where possible, and the exact command);
- the affected version(s) and surface (dbapi, asyncapi, SQLAlchemy dialects, `--batch`/scenario engine, C extension).

You will receive acknowledgement within 7 days. Fix targets once a report is confirmed: critical or reachable-and-high within 48 hours, otherwise within 30 days (the schedule for advisories in our dependencies is in `RELEASING.md`, "Patching"). We credit you in the CHANGELOG and release notes unless you prefer otherwise, and publish a GitHub Security Advisory with every fix.

## Scope: what this library does and does not protect

`pgflowrs` is a PostgreSQL driver. It processes two kinds of input, and its security posture differs for each:

### 1. Untrusted database input (the main risk surface)

The engine decodes whatever the server returns — rows, type OIDs, error messages, `CommandComplete` tags — and hands it to the caller. A hostile or compromised PostgreSQL server, or a man-in-the-middle on the wire (when TLS is not enforced), can therefore influence:

- **Python objects returned to your code** — decoded values, exception messages, `description` metadata. The driver does not execute server-supplied content, but your application must still treat driver output as untrusted input from the database.
- **Memory safety across the FFI boundary** — all Rust-side decoding is `unsafe`-adjacent (ctypes, raw pointers, hand-rolled string allocation). A decoder bug triggered by crafted server data could in principle cause memory unsafety in the Rust core. Decoder changes are reviewed against the corpus and the differential fuzzers (`tools/fuzz_dbapi.py`) for this reason.

### 2. Untrusted SQL and parameters (caller-controlled)

`pgflowrs` sends SQL text and bound parameters verbatim through the extended query protocol. It performs **no SQL parsing, rewriting or validation** of user input; it is not an injection guard. Application code remains responsible for parameterising user input. The driver's parameter encoding (`%s`→`$n` translation, JSON parameter serialisation) aims to preserve PEP 249 semantics; a translation bug that mis-binds a parameter is a correctness bug first, and a security bug only insofar as it can change which values a query sees.

### 3. The scenario engine (`--batch`, `pgflowrs.Batch`, C extension)

The scenario DSL is a test/conformance surface that executes scenario JSON against a live database, creates private schemas (`batch_<pid>_<seq>`), and runs with `synchronous_commit = off`. It is not designed for untrusted scenario files in production; treat scenario JSON as trusted configuration.

## Known design limits (not vulnerabilities, but relevant to hardening)

- **TLS is available on the asyncio driver only; the synchronous driver sends everything in clear.** `pgflowrs.asyncapi` (and with it the ORM facade, `FastDB` and the `postgresql+pgflowrs_async://` dialect) speaks TLS 1.2/1.3 when asked: `sslmode=require` encrypts but does **not** authenticate the server (as libpq: a man-in-the-middle with any certificate is accepted); use `sslmode=verify-full` with `sslrootcert` (or an `ssl.SSLContext`) in production. `prefer` and `allow` encrypt when the server accepts TLS and fall back to clear when it answers `N`, so an active attacker can force clear text: they are not a protection. With no `sslmode` the connection is **unencrypted**, which is the default. The synchronous driver (`pgflowrs.dbapi`, `postgresql+pgflowrs://`, `pgflowrs.Batch`) has no TLS: it refuses `sslmode=require|verify-ca|verify-full`, `ssl=true`, an `SSLContext`, `sslrootcert`, `sslcert` and `sslkey` before opening a socket, and `prefer` / `allow` / `disable` connect in clear there (`prefer` never upgrades). Connection parameters are **not** passed through to tokio-postgres unchanged: the TLS parameters are handled by the driver, and a parameter the engine does not know is rejected with its name. Before 0.7.1 `sslmode=require` was silently ignored by `pgflowrs.dbapi` and `pgflowrs.asyncapi` (it connected unencrypted); upgrade, and check that the connections that must be encrypted are (`pg_stat_ssl`).
- **The server chooses the authentication method unless `require_auth` is set.** A hostile or impersonated server can ask for a cleartext password where the account uses SCRAM, and a client that answers whatever it is asked sends it. `require_auth=scram-sha-256` (a DSN parameter or keyword of `connect()` / `create_pool()`, both drivers; see [docs/tls-and-security.md](docs/tls-and-security.md)) refuses any other method before anything is sent. It is off by default, so unchanged connection strings behave as before; not supported by `pgflowrs.Batch`.
- **`threadsafety = 1`**: connections are not safe to share across threads; the per-connection lock serialises calls but does not make a connection thread-safe by PEP 249 level-3 semantics.
- **Startup parameters are allow-listed**: only `application_name` and `search_path` are accepted via `server_settings`; anything else raises. This is deliberate — do not widen it without a security review.
- **Supply chain**: the published wheel is built from source in GitHub Actions (pinned actions, pinned compiler, `--locked` dependencies), retagged by `auditwheel` (`manylinux_2_34_x86_64`), and the bundled `libsqlahydrate.so` links glibc. Releases published after the move to PyPI trusted publishing carry a PEP 740 attestation and a GitHub build-provenance attestation; **v0.7.1 and earlier are token-published and have no PyPI-side attestation**. See "Supply chain and releases" below.
- **Upstream orjson is not used (it has unfixed advisories); the optional `fast` extra installs meteorjson instead.** PYSEC-2026-4403 to 4406 (published 2026-12-08..10; every upstream orjson release up to 3.13.0, the newest, is affected, and upstream has published no fix): a key-hash collision in `loads` (a value under the wrong key, which can hide or overwrite a field used for authorization), a read of freed memory in `loads` through a released memoryview, and heap overflows in `dumps` for lists and nested arrays. pgflowrs 0.7.1 and earlier gave orjson bound parameters, ORM row values and result envelopes (JSON/JSONB values) whenever `import orjson` succeeded, with or without the extra. **From 0.7.2 pgflowrs uses `meteorjson` when installed** (Trail of Bits' patched drop-in fork of orjson 3.13.0, `pip install "pgflowrs[fast]"`; a temporary project they maintain until 2027-05-31; plan to move off it after that), **never upstream orjson 3.13.0 or older**, and a later upstream orjson only once a release newer than 3.13.0 exists (`AFFECTED_THROUGH` in `pgflowrs/_orjson.py`; read its advisories first). Nothing to configure; without the extra the standard library is used. Limits of what is known: the key-collision attack was reproduced on orjson 3.13.0 and not on meteorjson 3.13.0; the memory-safety advisories were not reproduced here on either; meteorjson is days old and its wheels have no PyPI attestations. If an application needs more than that, install neither the extra nor orjson. This entry is reviewed on 2026-12-18. The exposure of pgflowrs 0.7.1 and earlier was derived from the advisories and the code.

## Security-relevant maintenance practices

- Every engine change must pass `engine/check.py` (byte-for-byte conformance) and the differential fuzzers before release.
- FFI memory invariants (allocate via `cstring`, free via `ffi_free_string`; never mix allocators) are documented at each `extern "C"` site; new FFI functions MUST follow the same pairing.
- The pre-built `.so` committed under `pgflowrs/src/pgflowrs/` is a developer convenience, not the published artifact: the release workflow deletes it and builds the shipped binary from `engine/`. Its checksum drifts from the Rust source if the tree is edited by hand (`docs/SUPPLY-CHAIN.md`, section 7 plans its removal).

## Supply chain and releases

What the release process protects:

- **Provenance.** Wheels are uploaded only by `.github/workflows/release.yml` through PyPI trusted publishing (no stored token), after a required approval of the `pypi` environment by a second account. Each release has a PEP 740 attestation on PyPI and a GitHub build-provenance attestation, a `SHA256SUMS` file and CycloneDX SBOMs of the Rust dependencies attached to the GitHub release. Verification commands: `RELEASING.md`, step 13.
- **Contents.** The release fails unless the wheel holds exactly the package files plus `libsqlahydrate.so` (and optionally the experimental `pgflowrs_native.abi3.so`), declares no runtime dependency (`orjson` is an optional extra), and the sdist holds no binary (`tools/check_dist.py`). Wheel and sdist carry `LICENSE` and a generated `THIRD-PARTY-NOTICES.txt` for the statically linked Rust crates.
- **Dependencies.** Rust and Python lock files are tracked and enforced (`--locked`); `cargo-deny` and `pip-audit` run weekly and on every lock-file change; Dependabot groups updates weekly with a 7-day cooldown (security updates are not delayed). Advisories we carry with a reasoned exception are listed in `engine/deny.toml`.

What it does not protect:

- A compromise of the maintainer's GitHub or PyPI account, or of the trusted-publisher configuration, can publish a malicious release; the controls above make that visible (attestations, required approval, signed tags), not impossible.
- Builds are not yet proven reproducible bit-for-bit: the Python part of the v0.7.0 wheel was rebuilt byte-identically, the Rust binary was not rebuilt (`docs/SUPPLY-CHAIN.md`, section 4.2).
- Transport security of the database connection is a separate matter; see the TLS item under "Known design limits".

Consumers that quarantine new releases (for example with a 7-day `exclude-newer`) should read `RELEASING.md` for the emergency-exemption procedure and for how a yanked release is announced.