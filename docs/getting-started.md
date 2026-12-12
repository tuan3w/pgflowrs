# Getting started

Installing pgflowrs and running a first query with the DBAPI driver and the asyncio driver.

## Install

The package is on [PyPI](https://pypi.org/project/pgflowrs/). The Linux x86-64
wheel bundles a prebuilt `libsqlahydrate.so` (glibc ≥ 2.34), so no Rust
toolchain is needed on a matching platform:

```sh
pip install pgflowrs            # or: uv pip install pgflowrs
```

To install from a checkout instead:

```sh
pip install ./pgflowrs          # or: uv pip install ./pgflowrs
```

To build the engine yourself (a source build, or another platform), build the
Rust crate first and point the loader at it:

```sh
cd engine && cargo build --release
export PGFLOWRS_LIB="$PWD/target/release/libsqlahydrate.so"
pip install ../pgflowrs
```

Requires Python ≥ 3.10 and a reachable PostgreSQL server. The DBAPI and dialect
have no third-party runtime dependencies.

## Quick start

### DBAPI driver

```python
import pgflowrs.dbapi as pg

conn = pg.connect("postgresql://user:pass@host:5432/dbname")
cur = conn.cursor()
cur.execute("INSERT INTO t (a, b) VALUES (%s, %s)", (1, "x"))  # pyformat params
cur.execute("SELECT a, b FROM t WHERE a > %s", (0,))
print(cur.fetchall())  # [[1, 'x']]  (rows are lists)
conn.commit()
conn.close()
```

### asyncio driver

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

Same SQL, placeholders and returned types as the DBAPI (asyncpg's type
surface); every statement is a real await — the FFI call runs in a worker
thread, so the event loop is never blocked by a query. `pg.create_pool(dsn,
max_size=N)` pools connections the same way.
