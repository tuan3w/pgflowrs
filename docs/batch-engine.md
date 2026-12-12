# Batch engine

The raw-SQL batch engine (`pgflowrs.connect`, `Batch`).

```python
from pgflowrs import connect

with connect("postgresql://user:pass@host/db") as batch:
    batch.exec_script("BEGIN; INSERT INTO t (a) VALUES (1), (2); COMMIT;")
    rows = batch.query("SELECT a FROM t ORDER BY a")  # [{'a': 1}, {'a': 2}]
```

`query()` returns rows as dicts; `exec_sql()` runs one statement (with optional
`$n` params); `exec_script()` runs a multi-statement script in one round-trip.
