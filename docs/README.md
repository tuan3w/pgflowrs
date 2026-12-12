# Documentation

Guides for pgflowrs, in reading order, and the project documents they sit beside.

- [Getting started](getting-started.md): install and a first query with the DBAPI and asyncio drivers.
- [asyncio driver](asyncio-driver.md): the pool acquire timeout, pipelining and rows straight to JSON.
- [DBAPI driver](dbapi-driver.md): connection arguments and `executemany` of the PEP 249 driver.
- [SQLAlchemy dialect](sqlalchemy.md): the sync and async dialects and the options of the async URL.
- [Fast reads](fast-reads.md): `FastAsyncSession`, `FastDB` and prepared queries.
- [ORM facade](orm-facade.md): `pgflowrs.orm`, relationships in one round trip, lazily opened transactions.
- [Batch engine](batch-engine.md): `pgflowrs.connect` and `Batch`.
- [TLS and security](tls-and-security.md): TLS parameters of the asyncio driver and the synchronous driver's refusal.
- [Type surface](types.md): column types and the Python types they decode to.
- [Benchmarks](benchmarks.md): measured results.
- [Stability](stability.md): what is and is not promised.
- [Internals](internals.md): how it is fast, layout, building from source, tests, the conformance corpus, the optional native record builder.

Project documents:

- [SECURITY.md](../SECURITY.md): threat model and known limits.
- [RELEASING.md](../RELEASING.md): how a release is made.
- [WRITEUP.md](../WRITEUP.md): the measurement story.
- [SUPPLY-CHAIN.md](SUPPLY-CHAIN.md): supply-chain audit and controls.
