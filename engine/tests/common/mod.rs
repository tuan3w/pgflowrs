//! Shared harness for the engine's integration tests: a blocking `TcpStream`
//! transport for `sio::Core`/`Client` (with controllable fragmentation of the
//! server's bytes), a scripted-backend message builder, and a few helpers.
#![allow(dead_code)]

use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use sqlahydrate::sio::{Client, ConnConfig, Core, Error, Row, Statement, ToSql};

/// The test database's DSN (`PGFLOWRS_TEST_DSN`, pointed at the `qa_rust`
/// database by the runner), or `None` when the variable is unset.
pub fn dsn() -> Option<String> {
    std::env::var("PGFLOWRS_TEST_DSN").ok().filter(|s| !s.is_empty())
}

/// Return from the calling test with a clear message when no database is
/// configured.
#[macro_export]
macro_rules! need_db {
    () => {
        match $crate::common::dsn() {
            Some(dsn) => dsn,
            None => {
                eprintln!("SKIPPED: PGFLOWRS_TEST_DSN is not set (these tests need a live PostgreSQL)");
                return;
            }
        }
    };
}

pub fn parse_config(dsn: &str) -> tokio_postgres::config::Config {
    dsn.parse().expect("DSN parses")
}

pub fn conn_config(dsn: &str) -> ConnConfig {
    ConnConfig::from_config(&parse_config(dsn)).expect("DSN has a user and host")
}

// -- fragmentation -------------------------------------------------------------

/// How the server's bytes are handed to `Core::feed`.
#[derive(Clone, Copy, Debug)]
pub enum Plan {
    /// Exactly what each socket read returned.
    Whole,
    /// Fixed-size pieces (1 = one byte at a time).
    Each(usize),
    /// Pieces of 1..=max bytes, sizes from a seeded generator.
    Random { seed: u64, max: usize },
}

pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

impl Plan {
    pub fn split<'a>(&self, rng: &mut Rng, data: &'a [u8]) -> Vec<&'a [u8]> {
        let mut out = Vec::new();
        let mut rest = data;
        while !rest.is_empty() {
            let n = match *self {
                Plan::Whole => rest.len(),
                Plan::Each(n) => n,
                Plan::Random { max, .. } => 1 + rng.below(max),
            }
            .min(rest.len());
            let (head, tail) = rest.split_at(n);
            out.push(head);
            rest = tail;
        }
        out
    }

    pub fn seed(&self) -> u64 {
        match *self {
            Plan::Random { seed, .. } => seed | 1,
            _ => 0x9E37_79B9_7F4A_7C15,
        }
    }
}

// -- a live connection -----------------------------------------------------------

/// A `Client` over a blocking `TcpStream` the harness reads itself.
pub struct Conn {
    pub client: Client,
    pub stream: TcpStream,
    pub plan: Plan,
    rng: Rng,
    buf: Vec<u8>,
    /// Everything written to / read from the socket (for assertions and for
    /// building fuzz seed corpora).
    pub sent: Vec<u8>,
    pub recv: Vec<u8>,
}

impl Conn {
    pub fn connect(dsn: &str, plan: Plan) -> Result<Conn, Error> {
        Conn::connect_config(conn_config(dsn), plan)
    }

    pub fn connect_config(config: ConnConfig, plan: Plan) -> Result<Conn, Error> {
        let (conn, handshake) = Conn::connect_config_kept(config, plan);
        handshake.map(|()| conn)
    }

    /// The connection and the outcome of its handshake: after a failure the caller can still
    /// look at what was written (`sent`) and read (`recv`).
    pub fn connect_config_kept(config: ConnConfig, plan: Plan) -> (Conn, Result<(), Error>) {
        let (target_host, target_port) = config.targets.first().expect("a target");
        let host = match target_host {
            sqlahydrate::sio::Host::Tcp(h) => h.clone(),
            sqlahydrate::sio::Host::Unix(_) => panic!("tests use TCP"),
        };
        let stream = TcpStream::connect((host.as_str(), *target_port)).expect("tcp connect");
        stream.set_nodelay(true).ok();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .expect("read timeout");
        let core = Core::new(&config);
        let mut conn = Conn {
            client: Client::new(core),
            stream,
            rng: Rng(plan.seed()),
            plan,
            buf: vec![0u8; 65536],
            sent: Vec::new(),
            recv: Vec::new(),
        };
        let client = conn.client.clone();
        let handshake = std::future::poll_fn(move |_| {
            let core = client.core().borrow();
            if core.is_ready() {
                Poll::Ready(Ok(()))
            } else if let Some(error) = core.failure() {
                Poll::Ready(Err(error.clone()))
            } else {
                Poll::Pending
            }
        });
        let handshake = conn.run(handshake);
        (conn, handshake)
    }

    fn flush(&mut self) {
        let out = self.client.core().borrow_mut().take_out();
        if !out.is_empty() {
            self.sent.extend_from_slice(&out);
            if self.stream.write_all(&out).is_err() {
                self.client.core().borrow_mut().on_eof();
            }
        }
    }

    /// Drive `fut` to completion: write what the core wants sent, read, feed
    /// (in the plan's pieces, re-polling `fut` after each piece as the asyncio
    /// driver does after each `feed`).
    pub fn run<F: Future>(&mut self, fut: F) -> F::Output {
        let mut fut = Box::pin(fut);
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut done: Option<F::Output> = None;
        loop {
            if let Poll::Ready(v) = Pin::new(&mut fut).poll(&mut cx) {
                done = Some(v);
            }
            self.flush();
            if let Some(v) = done {
                return v;
            }
            let n = match self.stream.read(&mut self.buf) {
                Ok(0) => {
                    self.client.core().borrow_mut().on_eof();
                    0
                }
                Ok(n) => n,
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    panic!("timed out waiting for the server (hang)")
                }
                Err(_) => {
                    self.client.core().borrow_mut().on_eof();
                    0
                }
            };
            let data = self.buf[..n].to_vec();
            self.recv.extend_from_slice(&data);
            for piece in self.plan.split(&mut self.rng, &data) {
                self.client.core().borrow_mut().feed(piece);
                if done.is_none() {
                    if let Poll::Ready(v) = Pin::new(&mut fut).poll(&mut cx) {
                        done = Some(v);
                    }
                    self.flush();
                }
            }
            if let Some(v) = done {
                self.flush();
                return v;
            }
            if n == 0 {
                // EOF: poll once more so the failed operation is observed.
                if done.is_none() {
                    if let Poll::Ready(v) = Pin::new(&mut fut).poll(&mut cx) {
                        done = Some(v);
                    }
                }
                self.flush();
                if let Some(v) = done {
                    return v;
                }
                panic!("operation still pending after EOF");
            }
        }
    }

    /// The server messages received so far as `(tag, body)`.
    pub fn received(&self) -> Vec<(u8, Vec<u8>)> {
        split_backend(&self.recv)
    }

    /// The first authentication request the server made (`R` code), if any.
    pub fn auth_method(&self) -> Option<i32> {
        self.received()
            .into_iter()
            .find(|(t, _)| *t == b'R')
            .map(|(_, b)| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn is_ready(&self) -> bool {
        self.client.core().borrow().is_ready()
    }

    pub fn failure(&self) -> Option<Error> {
        self.client.core().borrow().failure().cloned()
    }

    /// Number of simple-protocol `Q` messages the client has sent.
    pub fn sent_count(&self, tag: u8) -> usize {
        split_frontend(&self.sent).iter().filter(|(t, _)| *t == tag).count()
    }

    pub fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Fetched {
        let client = self.client.clone();
        self.run(async move { fetch(&client, sql, params).await })
    }

    pub fn exec(&mut self, sql: &str) -> Result<(), Error> {
        let client = self.client.clone();
        let sql = sql.to_string();
        self.run(async move { client.batch_execute(&sql).await })
    }

    pub fn first_i64(&mut self, sql: &str) -> i64 {
        let f = self.query(sql, &[]);
        f.error.as_ref().map(|e| panic!("{sql}: {e}"));
        let raw = f.rows[0][0].as_ref().expect("not null");
        match raw.len() {
            8 => i64::from_be_bytes(raw[..].try_into().unwrap()),
            4 => i64::from(i32::from_be_bytes(raw[..].try_into().unwrap())),
            2 => i64::from(i16::from_be_bytes(raw[..].try_into().unwrap())),
            n => panic!("unexpected integer width {n}"),
        }
    }
}

/// What a prepared statement and its rows looked like, comparable across runs.
#[derive(Debug, Clone, PartialEq)]
pub struct Fetched {
    pub params: Vec<(String, u32)>,
    pub columns: Vec<(String, u32)>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub affected: Option<u64>,
    /// `Error::detail()` of a failure (prepare or mid-stream).
    pub error: Option<String>,
    pub sqlstate: Option<String>,
}

pub async fn fetch(client: &Client, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Fetched {
    use futures_util::StreamExt as _;
    let mut out = Fetched {
        params: vec![],
        columns: vec![],
        rows: vec![],
        affected: None,
        error: None,
        sqlstate: None,
    };
    let statement = match client.prepare(sql).await {
        Ok(s) => s,
        Err(e) => {
            out.sqlstate = e.code().map(|c| c.code().to_string());
            out.error = Some(e.detail());
            return out;
        }
    };
    out.params = statement.params().iter().map(|t| (t.name().to_string(), t.oid())).collect();
    out.columns = statement.columns().iter().map(|c| (c.name().to_string(), c.type_().oid())).collect();
    let stream = match client.query_raw(&statement, params.iter().copied()).await {
        Ok(s) => s,
        Err(e) => {
            out.sqlstate = e.code().map(|c| c.code().to_string());
            out.error = Some(e.detail());
            return out;
        }
    };
    let mut stream = Box::pin(stream);
    while let Some(item) = stream.next().await {
        match item {
            Ok(row) => out.rows.push(raw_row(&row)),
            Err(e) => {
                out.sqlstate = e.code().map(|c| c.code().to_string());
                out.error = Some(e.detail());
                return out;
            }
        }
    }
    out.affected = stream.rows_affected();
    out
}

pub fn raw_row(row: &Row) -> Vec<Option<Vec<u8>>> {
    (0..row.columns().len()).map(|i| row.get_raw(i).map(<[u8]>::to_vec)).collect()
}

pub fn describe(s: &Statement) -> String {
    format!(
        "params={:?} columns={:?}",
        s.params().iter().map(|t| t.name().to_string()).collect::<Vec<_>>(),
        s.columns().iter().map(|c| format!("{}:{}", c.name(), c.type_().name())).collect::<Vec<_>>()
    )
}

/// A parameter written as raw text bytes for any declared type (an enum label,
/// a text-form value).
#[derive(Debug)]
pub struct RawText(pub &'static str);

impl ToSql for RawText {
    fn to_sql(
        &self,
        _ty: &sqlahydrate::sio::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<sqlahydrate::sio::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(sqlahydrate::sio::IsNull::No)
    }
    fn accepts(_ty: &sqlahydrate::sio::Type) -> bool {
        true
    }
    postgres_types::to_sql_checked!();
}

/// A parameter written as the given bytes for any declared type.
#[derive(Debug)]
pub struct RawBytes(pub Vec<u8>);

impl ToSql for RawBytes {
    fn to_sql(
        &self,
        _ty: &sqlahydrate::sio::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<sqlahydrate::sio::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(sqlahydrate::sio::IsNull::No)
    }
    fn accepts(_ty: &sqlahydrate::sio::Type) -> bool {
        true
    }
    postgres_types::to_sql_checked!();
}

// -- wire message helpers ----------------------------------------------------------

/// Split a backend byte stream into `(tag, body)` messages (stops at a partial one).
pub fn split_backend(mut data: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    while data.len() >= 5 {
        let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
        if data.len() < 1 + len {
            break;
        }
        out.push((data[0], data[5..1 + len].to_vec()));
        data = &data[1 + len..];
    }
    out
}

/// Split the frontend's stream: the first message is the untagged startup packet
/// (reported with tag 0), the rest are tagged.
pub fn split_frontend(data: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    if data.len() < 4 {
        return out;
    }
    let first = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    // A startup packet's protocol field is 196608; a tagged message never starts with 0.
    let mut rest = data;
    if data.len() >= 8 && data[4..8] == [0, 3, 0, 0] && first <= data.len() {
        out.push((0, data[4..first].to_vec()));
        rest = &data[first..];
    }
    while rest.len() >= 5 {
        let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
        if rest.len() < 1 + len {
            break;
        }
        out.push((rest[0], rest[5..1 + len].to_vec()));
        rest = &rest[1 + len..];
    }
    out
}

/// Split a stream of tagged frontend messages (no startup packet).
pub fn split_tagged(data: &[u8]) -> Vec<(u8, Vec<u8>)> {
    split_backend(data)
}

pub fn tags(messages: &[(u8, Vec<u8>)]) -> String {
    messages.iter().map(|(t, _)| if *t == 0 { '0' } else { *t as char }).collect()
}

/// Builders for backend messages, byte-exact per the protocol documentation.
pub mod backend {
    pub fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    pub fn auth(code: i32, extra: &[u8]) -> Vec<u8> {
        let mut body = code.to_be_bytes().to_vec();
        body.extend_from_slice(extra);
        msg(b'R', &body)
    }

    pub fn auth_ok() -> Vec<u8> {
        auth(0, &[])
    }

    pub fn auth_cleartext() -> Vec<u8> {
        auth(3, &[])
    }

    pub fn auth_md5(salt: [u8; 4]) -> Vec<u8> {
        auth(5, &salt)
    }

    pub fn auth_sasl(mechanisms: &[&str]) -> Vec<u8> {
        let mut extra = Vec::new();
        for m in mechanisms {
            extra.extend_from_slice(m.as_bytes());
            extra.push(0);
        }
        extra.push(0);
        auth(10, &extra)
    }

    pub fn auth_sasl_continue(data: &[u8]) -> Vec<u8> {
        auth(11, data)
    }

    pub fn auth_sasl_final(data: &[u8]) -> Vec<u8> {
        auth(12, data)
    }

    pub fn ready(status: u8) -> Vec<u8> {
        msg(b'Z', &[status])
    }

    pub fn parameter_status(name: &str, value: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
        msg(b'S', &body)
    }

    pub fn backend_key(pid: i32, key: i32) -> Vec<u8> {
        let mut body = pid.to_be_bytes().to_vec();
        body.extend_from_slice(&key.to_be_bytes());
        msg(b'K', &body)
    }

    pub fn parse_complete() -> Vec<u8> {
        msg(b'1', &[])
    }

    pub fn bind_complete() -> Vec<u8> {
        msg(b'2', &[])
    }

    pub fn close_complete() -> Vec<u8> {
        msg(b'3', &[])
    }

    pub fn no_data() -> Vec<u8> {
        msg(b'n', &[])
    }

    pub fn param_desc(oids: &[u32]) -> Vec<u8> {
        let mut body = (oids.len() as i16).to_be_bytes().to_vec();
        for o in oids {
            body.extend_from_slice(&o.to_be_bytes());
        }
        msg(b't', &body)
    }

    pub fn row_desc(fields: &[(&str, u32)]) -> Vec<u8> {
        let mut body = (fields.len() as i16).to_be_bytes().to_vec();
        for (name, oid) in fields {
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(&0u32.to_be_bytes()); // table oid
            body.extend_from_slice(&0i16.to_be_bytes()); // column attr
            body.extend_from_slice(&oid.to_be_bytes());
            body.extend_from_slice(&(-1i16).to_be_bytes()); // type size
            body.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
            body.extend_from_slice(&0i16.to_be_bytes()); // format (text)
        }
        msg(b'T', &body)
    }

    pub fn data_row(cells: &[Option<&[u8]>]) -> Vec<u8> {
        let mut body = (cells.len() as i16).to_be_bytes().to_vec();
        for cell in cells {
            match cell {
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    body.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    body.extend_from_slice(bytes);
                }
            }
        }
        msg(b'D', &body)
    }

    pub fn command_complete(tag: &str) -> Vec<u8> {
        let mut body = tag.as_bytes().to_vec();
        body.push(0);
        msg(b'C', &body)
    }

    pub fn empty_query() -> Vec<u8> {
        msg(b'I', &[])
    }

    fn fields(severity: &str, code: &str, message: &str, detail: Option<&str>, hint: Option<&str>) -> Vec<u8> {
        let mut body = Vec::new();
        let mut put = |tag: u8, value: &str| {
            body.push(tag);
            body.extend_from_slice(value.as_bytes());
            body.push(0);
        };
        put(b'S', severity);
        put(b'V', severity);
        put(b'C', code);
        put(b'M', message);
        if let Some(d) = detail {
            put(b'D', d);
        }
        if let Some(h) = hint {
            put(b'H', h);
        }
        body.push(0);
        body
    }

    pub fn error(severity: &str, code: &str, message: &str, detail: Option<&str>, hint: Option<&str>) -> Vec<u8> {
        msg(b'E', &fields(severity, code, message, detail, hint))
    }

    pub fn notice(message: &str) -> Vec<u8> {
        msg(b'N', &fields("NOTICE", "00000", message, None, None))
    }

    pub fn notification(pid: i32, channel: &str, payload: &str) -> Vec<u8> {
        let mut body = pid.to_be_bytes().to_vec();
        body.extend_from_slice(channel.as_bytes());
        body.push(0);
        body.extend_from_slice(payload.as_bytes());
        body.push(0);
        msg(b'A', &body)
    }

    /// A trust-auth startup greeting: AuthenticationOk, server parameters, key data, ReadyForQuery.
    pub fn greeting() -> Vec<u8> {
        let mut out = auth_ok();
        out.extend(parameter_status("server_version", "17.0"));
        out.extend(parameter_status("client_encoding", "UTF8"));
        out.extend(backend_key(4242, 7));
        out.extend(ready(b'I'));
        out
    }
}

/// A `ConnConfig` for a scripted server (no socket involved).
pub fn scripted_config(user: &str, password: Option<&str>) -> ConnConfig {
    let mut config = tokio_postgres::config::Config::new();
    config.host("scripted").port(1).user(user);
    if let Some(p) = password {
        config.password(p);
    }
    config.dbname("scripted");
    ConnConfig::from_config(&config).expect("scripted config")
}

/// Poll `fut` once with a no-op waker.
pub fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    Pin::new(fut).poll(&mut cx)
}

// -- recording proxy ------------------------------------------------------------------

/// A one-connection TCP proxy in front of the test server that records every byte the
/// client sends, so a test can assert exactly which statements the engine prepared
/// (`Parse` text and parameter types), how many round trips it made, and in what order.
pub struct Proxy {
    port: u16,
    sent: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
}

impl Proxy {
    pub fn start(real_dsn: &str) -> Proxy {
        let config = parse_config(real_dsn);
        let host = match config.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(h)) => h.clone(),
            other => panic!("the proxy needs a TCP DSN, got {other:?}"),
        };
        let port = *config.get_ports().first().unwrap_or(&5432);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = sent.clone();
        std::thread::spawn(move || {
            let Ok((client, _)) = listener.accept() else { return };
            let Ok(server) = TcpStream::connect((host.as_str(), port)) else { return };
            let (mut client_r, mut server_w) = (client.try_clone().unwrap(), server.try_clone().unwrap());
            let (mut server_r, mut client_w) = (server, client);
            std::thread::spawn(move || {
                let mut buf = [0u8; 16384];
                while let Ok(n) = server_r.read(&mut buf) {
                    if n == 0 || client_w.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
                let _ = client_w.shutdown(std::net::Shutdown::Both);
            });
            let mut buf = [0u8; 16384];
            while let Ok(n) = client_r.read(&mut buf) {
                if n == 0 {
                    break;
                }
                log.lock().unwrap().extend_from_slice(&buf[..n]);
                if server_w.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
            let _ = server_w.shutdown(std::net::Shutdown::Both);
        });
        Proxy { port: proxy_port, sent }
    }

    /// `real_dsn` with the host and port replaced by the proxy's.
    pub fn dsn(&self, real_dsn: &str) -> String {
        let config = parse_config(real_dsn);
        let user = config.get_user().expect("user");
        let password = String::from_utf8(config.get_password().unwrap_or_default().to_vec()).unwrap();
        let dbname = config.get_dbname().unwrap_or(user);
        format!("postgresql://{user}:{password}@127.0.0.1:{}/{dbname}", self.port)
    }

    /// Every message the client has sent so far, startup packet first (tag 0).
    pub fn frontend(&self) -> Vec<(u8, Vec<u8>)> {
        // Reads of the client's bytes lag the client's own send by a socket hop.
        std::thread::sleep(Duration::from_millis(20));
        split_frontend(&self.sent.lock().unwrap())
    }

    /// Tags of the messages sent after the first `skip` ones, e.g. `"PDBES"`.
    pub fn tags_since(&self, skip: usize) -> String {
        tags(&self.frontend()[skip..])
    }

    /// How many messages the client has sent so far.
    pub fn count(&self) -> usize {
        self.frontend().len()
    }

    /// The `Parse` messages sent so far as `(statement text, declared parameter OIDs)`.
    pub fn parses(&self) -> Vec<(String, Vec<u32>)> {
        self.frontend()
            .into_iter()
            .filter(|(tag, _)| *tag == b'P')
            .map(|(_, body)| {
                let name_end = body.iter().position(|&b| b == 0).unwrap();
                let rest = &body[name_end + 1..];
                let text_end = rest.iter().position(|&b| b == 0).unwrap();
                let text = String::from_utf8(rest[..text_end].to_vec()).unwrap();
                let tail = &rest[text_end + 1..];
                let n = u16::from_be_bytes([tail[0], tail[1]]) as usize;
                let oids = (0..n)
                    .map(|i| u32::from_be_bytes(tail[2 + 4 * i..6 + 4 * i].try_into().unwrap()))
                    .collect();
                (text, oids)
            })
            .collect()
    }

    /// The text of every `Parse` so far.
    pub fn parse_texts(&self) -> Vec<String> {
        self.parses().into_iter().map(|(text, _)| text).collect()
    }
}
