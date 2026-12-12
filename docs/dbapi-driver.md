# DBAPI driver

The PEP 249 driver (`pgflowrs.dbapi`): connection arguments and `executemany`.

## Connection arguments

`connect()` also accepts the PEP 249 keyword forms (`user=`, `password=`,
`host=`, `port=`, `database=`), which override the DSN's components. Startup
parameters (libpq's `application_name`, `search_path`, ...) go in
`server_settings={...}` and travel in the connection startup packet, so they
survive every transaction rollback. `require_auth=` (also a DSN parameter) lists the
authentication methods the client accepts and refuses the others before sending a
credential; see [TLS and security](tls-and-security.md#authentication-require_auth). A failed
connect is an `OperationalError` carrying the server's `sqlstate`, `severity`, `detail` and
`hint` when the server answered.

## `executemany`

`executemany` binds a uniform `INSERT ... VALUES` as **one** multi-row statement
(placeholder renumbering included); anything else falls back to one statement
per row.
