# Type surface

How PostgreSQL column types are returned to Python.

The engine hydrates every column to a JSON-able value; the DBAPI then decodes it
to the Python type **asyncpg** returns, keyed by the column's OID, so the driver
is a drop-in for asyncpg (and for psycopg2, which returns the same objects
except for JSON). The SQLAlchemy dialect passes those values through unchanged.

| column type | engine (JSON) | DBAPI (asyncpg-compatible) |
|-------------|---------------|----------------------------|
| int2/4/8, oid, float4/8, bool | number / bool | same |
| numeric | decimal text | `decimal.Decimal` |
| text, varchar, char, name | text | `str` |
| uuid | canonical text | `uuid.UUID` |
| bytea | hex text | `bytes` |
| date, time, timestamp | ISO text | `date` / `time` / `datetime` |
| timestamptz | ISO text (UTC) | `datetime` (tz-aware UTC) |
| interval | PostgreSQL interval text | `datetime.timedelta` |
| json, jsonb | parsed object | `dict` / `list` |
| any `T[]` | list of hydrated elements | list of decoded elements |
| user-defined enum, domain | text | `str` |

Arrays decode each element by the array's OID (a `numeric[]` is a list of
`Decimal`, a `uuid[]` a list of `UUID`, an `interval[]` a list of `timedelta`).
The one intentional divergence from asyncpg is JSON/JSONB: asyncpg returns the
raw text, pgflowrs returns the parsed object — the form psycopg2 and every ORM
consumer expect. On the write path a `timedelta` binds as an ISO-8601 duration,
`bytes` as hex text, and a `datetime`/`date`/`time` as its ISO text, each
decoded against the column's declared type.
