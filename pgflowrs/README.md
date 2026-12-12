# pgflowrs

PostgreSQL for Python, built to be fast at both levels: raw SQL and ORM.

One Rust core sits behind every entry point. It binds parameters in PostgreSQL's binary encoding, keeps a prepared-statement cache per connection, sends independent statements together in one round trip, and can render rows straight to JSON without building Python rows. What comes back to Python are the types asyncpg returns, so code that expects them keeps working.

| level | what you use | for |
|---|---|---|
| **Raw SQL** | `pgflowrs.asyncapi` (connect, pool, pipelines) and `pgflowrs.dbapi` (PEP 249) | async services, scripts, any PEP 249 tool |
| **ORM** | the SQLAlchemy dialects `postgresql+pgflowrs_async://` and `postgresql+pgflowrs://`, the fast read path (`FastDB`, `FastAsyncSession`), and the `pgflowrs.orm` facade | SQLAlchemy models |
| **Bulk** | the batch engine | many statements over one connection in as few round trips as possible |

## Install

```sh
pip install pgflowrs            # or: uv pip install pgflowrs
```

Wheels bundle the engine for the platforms listed in [Getting started](https://github.com/tuan3w/pgflowrs/blob/main/docs/getting-started.md), which also covers building it yourself.

## Use it

```python
import asyncio
import pgflowrs.asyncapi as pg


async def main():
    conn = await pg.connect("postgresql://user:pass@host:5432/dbname")
    cur = conn.cursor()
    await cur.execute("SELECT a, b FROM t WHERE a > %s", (0,))
    print(await cur.fetchall())
    await conn.close()


asyncio.run(main())
```

With SQLAlchemy, change the URL:

```python
from sqlalchemy.ext.asyncio import create_async_engine

aeng = create_async_engine("postgresql+pgflowrs_async://user:pass@host/db")
```

## How fast

[docs/benchmarks.md](https://github.com/tuan3w/pgflowrs/blob/main/docs/benchmarks.md) compares pgflowrs with asyncpg, psycopg 3, psycopg 2 and SQLAlchemy at both levels, on the same statements and the same machine, and lists the rows where it is not first. A script generates it and stamps it with the commit, the date and the machine, so every number can be reproduced. Run it against your own database before you decide:

```sh
python tools/bench_docs.py --dsn postgresql://user:pass@host/db --out my-benchmarks.md
```

## Documentation

- [Getting started](https://github.com/tuan3w/pgflowrs/blob/main/docs/getting-started.md): install options, first queries
- [asyncio driver](https://github.com/tuan3w/pgflowrs/blob/main/docs/asyncio-driver.md): pools, pipelines, rows straight to JSON
- [DBAPI driver](https://github.com/tuan3w/pgflowrs/blob/main/docs/dbapi-driver.md)
- [SQLAlchemy](https://github.com/tuan3w/pgflowrs/blob/main/docs/sqlalchemy.md): the dialects and their URL options
- [Fast reads](https://github.com/tuan3w/pgflowrs/blob/main/docs/fast-reads.md): `FastDB`, `FastAsyncSession`, prepared queries
- [ORM facade](https://github.com/tuan3w/pgflowrs/blob/main/docs/orm-facade.md): `pgflowrs.orm`
- [Batch engine](https://github.com/tuan3w/pgflowrs/blob/main/docs/batch-engine.md)
- [TLS and security](https://github.com/tuan3w/pgflowrs/blob/main/docs/tls-and-security.md): TLS support differs between the asyncio and the synchronous driver
- [Type surface](https://github.com/tuan3w/pgflowrs/blob/main/docs/types.md)
- [Benchmarks](https://github.com/tuan3w/pgflowrs/blob/main/docs/benchmarks.md)
- [Stability](https://github.com/tuan3w/pgflowrs/blob/main/docs/stability.md): what pre-1.0 means here, and what is not supported
- [Internals](https://github.com/tuan3w/pgflowrs/blob/main/docs/internals.md): how it is fast, layout, build, test

## Status, security, license

Read [Stability](https://github.com/tuan3w/pgflowrs/blob/main/docs/stability.md) before you depend on it. Report security problems as [SECURITY.md](https://github.com/tuan3w/pgflowrs/blob/main/SECURITY.md) describes. Contributions: [CONTRIBUTING.md](https://github.com/tuan3w/pgflowrs/blob/main/CONTRIBUTING.md). Changes: [CHANGELOG.md](https://github.com/tuan3w/pgflowrs/blob/main/CHANGELOG.md). MIT licensed.
