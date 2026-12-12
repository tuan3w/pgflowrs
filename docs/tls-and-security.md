# TLS and security

TLS support of the drivers, and where the threat model is written down.

> **TLS**: supported by the **asyncio driver only** (`pgflowrs.asyncapi`, the ORM facade and
> the `postgresql+pgflowrs_async://` dialect): `sslmode=require|verify-ca|verify-full`,
> `sslrootcert`, client certificates. **Not supported yet: the synchronous driver**
> (`pgflowrs.dbapi`, `postgresql+pgflowrs://`, `pgflowrs.Batch`) connects in clear and
> **refuses** a request for TLS instead of ignoring it. No `sslmode` means no TLS.

## TLS (asyncio driver)

The asyncio driver speaks TLS (1.2 and 1.3) with the negotiation of libpq: it sends
PostgreSQL's `SSLRequest` and upgrades the connection when the server answers `S`. The
parameters are libpq's, in the DSN, as keyword arguments, in a SQLAlchemy URL's query or in
`connect_args`:

| `sslmode` | behaviour |
|-----------|-----------|
| `disable` (the default when no TLS parameter is given) | no TLS |
| `allow`, `prefer` | TLS when the server accepts it; the connection continues in clear when the server answers `N`. The certificate is verified against `sslrootcert` **when one is given** and **not verified at all** otherwise. `allow` is `prefer` (libpq would try clear first). |
| `require` | TLS or an error; **no verification** (encrypted, but the server is not authenticated), as libpq. With an explicit `sslrootcert` the certificate is verified, as `verify-ca` |
| `verify-ca` | TLS; the certificate chain must verify against `sslrootcert`, which is **required** (a missing, empty or unreadable file is an error; there is no system-store default, which would trust every public CA); the host name is not checked |
| `verify-full` | `verify-ca`, and the certificate must match the host name **as written in the connection string** (a DNS name or an IP address). Without `sslrootcert` the system trust store is used (OpenSSL's, so `SSL_CERT_FILE` / `SSL_CERT_DIR` change it); `sslrootcert=system` asks for exactly that and turns any mode into `verify-full`, as in libpq 16 |

Other parameters: `sslrootcert` (a CA file, or `system` for the system store), `sslcert` and
`sslkey` (the client certificate; `sslkey` defaults to the key in the `sslcert` file),
`sslpassword` (for an encrypted key: an encrypted key without it is an error, never a prompt; prefer `connect_args={"sslpassword": ...}` to the URL, which ends up in logs and tracebacks), `sslcrl` (a CRL file, checked for the whole chain, so it must cover every CA of the chain; it needs a verifying mode),
`sslsni=0` (do not send the server name; not with `verify-full`). `ssl` is asyncpg's
spelling: the same words, `true` (= `verify-full`, as asyncpg), `false` (= `disable`), or, as
a keyword argument or in `connect_args`, an `ssl.SSLContext`, used exactly as given:

```python
import ssl

conn = await pg.connect("postgresql://u:p@db.example/app?sslmode=verify-full&sslrootcert=/etc/ssl/db-ca.pem")
pool = pg.create_pool("postgresql://u:p@db.example/app", ssl=ssl.create_default_context(cafile="/etc/ssl/db-ca.pem"))

# SQLAlchemy (async) and the ORM facade: the same parameters in the URL, or an SSLContext in connect_args
engine = create_async_engine(
    "postgresql+pgflowrs_async://u:p@db.example/app?sslmode=verify-full&sslrootcert=/etc/ssl/db-ca.pem")
engine = create_async_engine("postgresql+pgflowrs_async://u:p@db.example/app",
                             connect_args={"ssl": ctx})
orm = Orm(engine)       # opens its own connections with the same TLS settings
```

Notes:

- Only an explicit `sslrootcert` / `sslcert` / `sslkey` is read; libpq's defaults under
  `~/.postgresql/` are not. `PGSSLMODE` and the other `PG*` variables are not read.
- A Unix-socket connection never uses TLS (libpq does the same).
- The connection string is read once, by the driver, the way the engine reads it (the first `@` ends the credentials, there is no `#` fragment); the engine gets a canonical re-rendering without TLS parameters, so a `?` or `#` in a password cannot hide `sslmode` from the driver. Any other `ssl*` key, `channel_binding=require` and a non-empty `hostaddr` are refused (SCRAM channel binding is not used; with `hostaddr` the host name would be resolved by DNS and the credentials would go to whatever it resolves to instead of the pinned address: use the address as the host); `target_session_attrs` (the first host is used even when it is a read-only standby) and `load_balance_hosts` (hosts are tried in order) are ignored by the engine, as before, with one `UserWarning` per key and process; an empty `hostaddr` is ignored. `pgflowrs.Batch` passes all of them to tokio-postgres, which honours them. On the synchronous driver `sslmode` must be `disable`, `allow` or `prefer` (a typo such as `verify_full` is an error, never "no TLS") and `ssl` a false value. `connect_timeout` of 0 or less (`0`, `00`, `+0`, `-1`) means no limit; without `connect_timeout` the connect phase (TCP, TLS, startup) is limited to 30 s.
- Contradictory parameters raise (`conflicting TLS parameters`): the same key twice with two values, `ssl` and `sslmode` asking for different modes, an `SSLContext` together with files or another mode. A keyword argument that is `None` is not given. (SQLAlchemy merges the URL's query and `connect_args` of the same key before the driver sees them: the later wins there.)
- The permissions of key and certificate files are not checked by the driver (keep a private key to the process, `chmod 600`); `sslrootcert` may be a self-signed certificate that is not a CA (a pinned server certificate), as in libpq; a pool builds its `SSLContext` once, on its first connection, so a renewed file is read by a new pool.
- `prefer` falls back to clear only when the server answers `N` to the `SSLRequest`; a
  handshake that fails is an error. TLS parameters that are not implemented
  (`sslnegotiation=direct`, `sslcrldir`, `sslcertmode`, `sslcompression`,
  `ssl_min_protocol_version`, `ssl_max_protocol_version`, `requiressl`) are refused (`TLSNotSupportedError`)
  before any socket is opened, as is an invalid `sslmode`.
- Verified on Python 3.13.15 with OpenSSL 3.5 only (CPython 3.10 and 3.14 are not tested for TLS). There, certificate verification is strict: a CA certificate without the `keyUsage` extension was rejected by `verify-ca` / `verify-full`.
- `pgflowrs.SUPPORTS_TLS` is `True` where this exists.
- **The synchronous driver has no TLS** (it would need a TLS stack in the Rust engine):
  `pgflowrs.dbapi.connect`, `postgresql+pgflowrs://` and `pgflowrs.Batch` raise
  `TLSNotSupportedError` ("TLS is supported by the asyncio driver only; the synchronous driver
  does not support it yet") for `sslmode=require|verify-*`, `ssl=true` or an `SSLContext`,
  `sslrootcert`, `sslcert`, `sslkey` and the like, before opening a socket. `disable`, `allow`
  and `prefer` connect in clear there: **`prefer` never upgrades on the synchronous driver**.
- A TLS failure raises `TLSError` (an `OperationalError`).

## Authentication: `require_auth`

Which method authenticates the connection is chosen by the **server**: it answers the startup
packet with a request for a cleartext password, an MD5 hash, a SCRAM exchange, or none at all.
A client that answers whatever it is asked can be downgraded by a hostile or impersonated
server: it asks for a cleartext password and gets the real one, although the account is
SCRAM-only. (Without TLS the password is then readable on the wire; with `sslmode=require` the
server's certificate is not even checked.) libpq's **`require_auth`** closes this: the client
lists the methods it accepts and refuses any other **before it sends anything**.

```python
conn = await pg.connect("postgresql://u:p@db.example/app?require_auth=scram-sha-256")
conn = pgflowrs.dbapi.connect("postgresql://u:p@db.example/app", require_auth="scram-sha-256")
pool = pg.create_pool("postgresql://u:p@db.example/app", require_auth="scram-sha-256")
engine = create_engine("postgresql+pgflowrs://u:p@db.example/app?require_auth=scram-sha-256")
```

It is a DSN parameter (URL query or keyword/value string), a keyword argument of `connect()` /
`create_pool()` (the keyword overrides the DSN), a SQLAlchemy URL query parameter or a
`connect_args` entry, on both drivers. The value is a comma-separated list of:

| method | the server asks for |
|--------|---------------------|
| `password` | a cleartext password (`AuthenticationCleartextPassword`) |
| `md5` | an MD5 hash (`AuthenticationMD5Password`) |
| `scram-sha-256` | a SCRAM-SHA-256 exchange, **completed**: the server's signature must verify (a server that answers `AuthenticationOk` in the middle of the exchange is refused, with or without `require_auth`) |
| `none` | nothing: the server sends `AuthenticationOk` at once (`trust`, or a server that does not know the password) |

Each entry may be prefixed with `!` to forbid it: a list of plain entries accepts exactly those
methods, a list of `!` entries accepts everything but those (`none` included), and the two forms
cannot be mixed, nor an entry repeated (as in libpq). Unset or empty accepts any method, as
before. libpq's `gss`, `sspi` and `oauth` are valid names, but the engine implements none of
them: listing one accepts nothing more, and a server that asks for one is refused whatever is
listed. `require_auth=scram-sha-256` is the setting that makes a downgrade impossible.

A refusal is an `OperationalError` without a SQLSTATE (the server did not say anything) whose
text names what the server asked for and what was required, for example
`connect: authentication error: the server asked for password (cleartext) authentication, but
require_auth=scram-sha-256 accepts only: scram-sha-256; nothing was sent`. An invalid value
(`require_auth=scram`, mixed `!` and plain entries) is an error before any socket is opened.
`require_auth` is not a server setting: it cannot go in `server_settings`, and `pgflowrs.Batch`
(which connects through tokio-postgres, which cannot check the method) refuses it.

`channel_binding=require` is still refused (SCRAM channel binding is not used), so
`require_auth=scram-sha-256` authenticates the client to the server (and the server to the
client, through the SCRAM signature) but does not bind the exchange to the TLS session; use
`sslmode=verify-full` for that.

## Connect errors

A failed connect is an `OperationalError` (as psycopg2 raises it) on both drivers. When the
server answered the startup with an ErrorResponse, the exception carries its fields, exactly as
the exception of a failed statement does: `sqlstate` (also `pgcode`), `severity`,
`message_primary`, `detail` and `hint` (None when the server sent none), and `pgerror` holds
the whole text. So `exc.sqlstate == "28P01"` is a bad password, `"28000"` no `pg_hba.conf` entry,
`"3D000"` a missing database, `"53300"` too many connections. A failure that is not the
server's (DNS, connection refused, a TLS or `require_auth` refusal, a timeout) has `sqlstate`
None. The SQLAlchemy dialects do not take such an error for a lost connection, so a refused
login does not recreate the pool.

## Security

See [SECURITY.md](../SECURITY.md) for the threat model and known limits.
