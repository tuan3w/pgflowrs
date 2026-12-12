//! A sans-IO PostgreSQL client.
//!
//! `Core` is the protocol state machine: it never touches a socket. The caller
//! writes the bytes `Core::take_out` hands back to the socket and feeds what
//! the socket returns to `Core::feed`. Whoever owns the socket can be an
//! asyncio transport (the Python side of the async driver), or a blocking
//! `TcpStream` the engine reads itself (the synchronous DBAPI).
//!
//! `Client` is an async facade over a `Core` with the same shape as the subset
//! of `tokio_postgres::Client` the engine uses (`prepare`, `prepare_typed`,
//! `query_raw`, `batch_execute`), so the statement logic written against it
//! stays as it is. The futures never register wakers: the owner re-polls its
//! root future after each `feed`, on one thread, with no runtime.

use crate::codec;
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::borrow::Cow;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use fallible_iterator::FallibleIterator;
use postgres_protocol::authentication;
use postgres_protocol::authentication::sasl::{self, ScramSha256};
use postgres_protocol::message::backend::{DataRowBody, ErrorResponseBody, Message, NoticeResponseBody};
use postgres_protocol::message::frontend;
pub use postgres_types::{Field, FromSql, IsNull, Kind, Oid, ToSql, Type};

// -- errors --------------------------------------------------------------------

/// What the server said in an ErrorResponse.
#[derive(Debug, Clone)]
pub struct DbError {
    pub severity: String,
    pub code: String,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.severity, self.message)?;
        if let Some(detail) = &self.detail {
            write!(f, "\nDETAIL: {detail}")?;
        }
        if let Some(hint) = &self.hint {
            write!(f, "\nHINT: {hint}")?;
        }
        Ok(())
    }
}

/// A five-character SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlStateCode(String);

impl SqlStateCode {
    pub fn code(&self) -> &str {
        &self.0
    }
}

/// An error from the client. `Display` is the short form ("db error",
/// "connection closed", ...); `detail` is the whole chain, as the engine's
/// `pg_detail` always rendered it.
#[derive(Debug, Clone)]
pub struct Error {
    kind: Cow<'static, str>,
    cause: Option<String>,
    db: Option<DbError>,
    code: Option<SqlStateCode>,
    closed: bool,
    aborted: bool,
}

impl Error {
    fn new(kind: impl Into<Cow<'static, str>>, cause: Option<String>) -> Error {
        Error {
            kind: kind.into(),
            cause,
            db: None,
            code: None,
            closed: false,
            aborted: false,
        }
    }

    pub fn closed() -> Error {
        Error {
            closed: true,
            ..Error::new("connection closed", None)
        }
    }

    /// The error of a pipelined statement the server skipped because an earlier
    /// statement of the same pipeline failed.
    pub fn aborted() -> Error {
        Error {
            aborted: true,
            ..Error::new("pipeline aborted", Some("an earlier statement of the pipeline failed".to_string()))
        }
    }

    fn db(error: DbError) -> Error {
        let code = Some(SqlStateCode(error.code.clone()));
        Error {
            cause: Some(error.to_string()),
            db: Some(error),
            code,
            ..Error::new("db error", None)
        }
    }

    fn protocol(message: impl fmt::Display) -> Error {
        Error::new("error parsing response from server", Some(message.to_string()))
    }

    fn unexpected() -> Error {
        Error::new("unexpected message from server", None)
    }

    fn to_sql(cause: Box<dyn std::error::Error + Sync + Send>, idx: usize) -> Error {
        let mut text = cause.to_string();
        let mut source = cause.source();
        while let Some(s) = source {
            text = format!("{text}: {s}");
            source = s.source();
        }
        Error::new(format!("error serializing parameter {idx}"), Some(text))
    }

    fn from_sql(cause: Box<dyn std::error::Error + Sync + Send>, idx: usize) -> Error {
        Error::new(
            format!("error deserializing column {idx}"),
            Some(cause.to_string()),
        )
    }

    fn parameters(real: usize, expected: usize) -> Error {
        Error::new(format!("expected {expected} parameters but got {real}"), None)
    }

    fn column(name: String) -> Error {
        Error::new(format!("invalid column `{name}`"), None)
    }

    pub fn io(message: impl fmt::Display) -> Error {
        Error::new("error communicating with the server", Some(message.to_string()))
    }

    fn authentication(message: impl fmt::Display) -> Error {
        Error::new("authentication error", Some(message.to_string()))
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Whether this is a pipelined statement the server skipped (see `Error::aborted`).
    pub fn is_aborted(&self) -> bool {
        self.aborted
    }

    pub fn as_db_error(&self) -> Option<&DbError> {
        self.db.as_ref()
    }

    pub fn code(&self) -> Option<&SqlStateCode> {
        self.code.as_ref()
    }

    /// The error and its cause as one message.
    pub fn detail(&self) -> String {
        match &self.cause {
            Some(cause) => format!("{}: {cause}", self.kind),
            None => self.kind.to_string(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.kind)
    }
}

impl std::error::Error for Error {}

fn db_error(body: &ErrorResponseBody) -> DbError {
    let mut error = DbError {
        severity: String::new(),
        code: String::new(),
        message: String::new(),
        detail: None,
        hint: None,
    };
    let mut fields = body.fields();
    while let Ok(Some(field)) = fields.next() {
        let value = String::from_utf8_lossy(field.value_bytes()).into_owned();
        match field.type_() {
            b'S' => error.severity = value,
            b'C' => error.code = value,
            b'M' => error.message = value,
            b'D' => error.detail = Some(value),
            b'H' => error.hint = Some(value),
            _ => {}
        }
    }
    error
}

/// A notice as libpq prints it (`NOTICE:  text\nCONTEXT:  ...\n`), the form
/// psycopg2 keeps in `connection.notices`.
fn notice_text(body: &NoticeResponseBody) -> String {
    let (mut severity, mut message) = (String::new(), String::new());
    let (mut detail, mut hint, mut query, mut context) = (None, None, None, None);
    let mut fields = body.fields();
    while let Ok(Some(field)) = fields.next() {
        let value = String::from_utf8_lossy(field.value_bytes()).into_owned();
        match field.type_() {
            b'S' => severity = value,
            b'M' => message = value,
            b'D' => detail = Some(value),
            b'H' => hint = Some(value),
            b'q' => query = Some(value),
            b'W' => context = Some(value),
            _ => {}
        }
    }
    let mut text = format!("{severity}:  {message}\n");
    for (label, value) in [
        ("DETAIL", detail),
        ("HINT", hint),
        ("QUERY", query),
        ("CONTEXT", context),
    ] {
        if let Some(value) = value {
            text.push_str(&format!("{label}:  {value}\n"));
        }
    }
    text
}

/// How many notices a connection keeps for its owner (psycopg2's `notices`
/// holds the latest 50).
const NOTICES_KEPT: usize = 50;

// -- connection settings ---------------------------------------------------------

pub enum Host {
    Tcp(String),
    Unix(PathBuf),
}

pub struct Keepalive {
    pub idle: Duration,
    pub interval: Option<Duration>,
    pub retries: Option<u32>,
}

/// An authentication method a server can ask for, as libpq's `require_auth` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMethod {
    /// The server accepts the connection without asking for anything (trust, or
    /// `AuthenticationOk` first).
    None,
    /// `AuthenticationCleartextPassword`.
    Password,
    /// `AuthenticationMD5Password`.
    Md5,
    /// SASL `SCRAM-SHA-256`, completed with the server's signature verified.
    ScramSha256,
}

impl AuthMethod {
    fn name(self) -> &'static str {
        match self {
            AuthMethod::None => "none",
            AuthMethod::Password => "password",
            AuthMethod::Md5 => "md5",
            AuthMethod::ScramSha256 => "scram-sha-256",
        }
    }

    fn bit(self) -> u8 {
        match self {
            AuthMethod::None => 1,
            AuthMethod::Password => 2,
            AuthMethod::Md5 => 4,
            AuthMethod::ScramSha256 => 8,
        }
    }
}

/// libpq's `require_auth`: the authentication methods the client accepts. Checked when the
/// server asks for one, before anything is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthPolicy {
    allowed: u8,
    /// The setting as given (empty when every method is accepted), for error messages.
    text: String,
}

impl Default for AuthPolicy {
    /// Every method is accepted.
    fn default() -> AuthPolicy {
        AuthPolicy {
            allowed: 0x0f,
            text: String::new(),
        }
    }
}

impl AuthPolicy {
    /// Read a `require_auth` value: comma-separated methods from `password`, `md5`,
    /// `scram-sha-256` and `none`, each optionally prefixed with `!` to forbid it. The
    /// names `gss`, `sspi` and `oauth` are libpq's too; the engine implements none of
    /// them, so a server asking for one is refused whatever is listed, and listing one
    /// accepts nothing extra. A list is either all plain (only those are accepted) or
    /// all negated (everything but those is). An empty value accepts every method.
    pub fn parse(value: &str) -> Result<AuthPolicy, String> {
        let value = value.trim();
        if value.is_empty() {
            return Ok(AuthPolicy::default());
        }
        let mut seen: Vec<&str> = Vec::new();
        let mut negated: Option<bool> = None;
        let mut bits = 0u8;
        for entry in value.split(',') {
            let entry = entry.trim();
            let (this_negated, name) = match entry.strip_prefix('!') {
                Some(rest) => (true, rest.trim()),
                None => (false, entry),
            };
            let bit = match name {
                "none" => AuthMethod::None.bit(),
                "password" => AuthMethod::Password.bit(),
                "md5" => AuthMethod::Md5.bit(),
                "scram-sha-256" => AuthMethod::ScramSha256.bit(),
                "gss" | "sspi" | "oauth" => 0,
                _ => return Err(format!("connect: invalid require_auth method {name:?}")),
            };
            if seen.contains(&name) {
                return Err(format!("connect: require_auth method {name:?} is specified more than once"));
            }
            seen.push(name);
            match negated {
                Some(first) if first != this_negated => {
                    return Err("connect: require_auth cannot mix negated (`!method`) and plain methods".to_string());
                }
                _ => negated = Some(this_negated),
            }
            bits |= bit;
        }
        let allowed = if negated == Some(true) { 0x0f & !bits } else { bits };
        Ok(AuthPolicy {
            allowed,
            text: value.to_string(),
        })
    }

    pub fn allows(&self, method: AuthMethod) -> bool {
        self.allowed & method.bit() != 0
    }

    fn refusal(&self, offered: AuthMethod) -> Error {
        let allowed: Vec<&str> = [AuthMethod::None, AuthMethod::Password, AuthMethod::Md5, AuthMethod::ScramSha256]
            .into_iter()
            .filter(|m| self.allows(*m))
            .map(AuthMethod::name)
            .collect();
        let allowed = if allowed.is_empty() {
            "nothing".to_string()
        } else {
            allowed.join(", ")
        };
        let asked = match offered {
            AuthMethod::None => "the server did not ask for authentication (none)".to_string(),
            AuthMethod::Password => "the server asked for password (cleartext) authentication".to_string(),
            AuthMethod::Md5 => "the server asked for md5 authentication".to_string(),
            AuthMethod::ScramSha256 => "the server asked for scram-sha-256 authentication".to_string(),
        };
        Error::authentication(format!(
            "{asked}, but require_auth={} accepts only: {allowed}; nothing was sent",
            self.text
        ))
    }
}

/// Everything needed to open a connection, from a parsed DSN.
pub struct ConnConfig {
    /// The servers to try in order (libpq's host list); never empty.
    pub targets: Vec<(Host, u16)>,
    pub user: String,
    pub password: Option<Vec<u8>>,
    pub startup: Vec<(String, String)>,
    pub connect_timeout: Option<Duration>,
    pub keepalive: Option<Keepalive>,
    pub tcp_user_timeout: Option<Duration>,
    /// `require_auth`; every method by default. Not part of the DSN the tokio-postgres
    /// parser reads: set it after `from_config`.
    pub require_auth: AuthPolicy,
}

impl ConnConfig {
    pub fn from_config(config: &tokio_postgres::config::Config) -> Result<ConnConfig, String> {
        use tokio_postgres::config::Host as CfgHost;
        let user = config
            .get_user()
            .ok_or_else(|| "connect: user missing".to_string())?
            .to_string();
        let hosts = config.get_hosts();
        let ports = config.get_ports();
        if hosts.is_empty() {
            return Err("connect: host missing".to_string());
        }
        // One port serves every host; several must pair up (libpq's rule).
        if ports.len() > 1 && ports.len() != hosts.len() {
            return Err(format!(
                "connect: could not match {} port numbers to {} hosts",
                ports.len(),
                hosts.len()
            ));
        }
        let targets = hosts
            .iter()
            .enumerate()
            .map(|(i, host)| {
                let host = match host {
                    CfgHost::Tcp(h) => Host::Tcp(h.clone()),
                    CfgHost::Unix(p) => Host::Unix(p.clone()),
                };
                let port = match ports.len() {
                    0 => 5432,
                    1 => ports[0],
                    _ => ports[i],
                };
                (host, port)
            })
            .collect();
        let mut startup = vec![("client_encoding".to_string(), "UTF8".to_string())];
        startup.push(("user".to_string(), user.clone()));
        if let Some(db) = config.get_dbname() {
            startup.push(("database".to_string(), db.to_string()));
        }
        if let Some(options) = config.get_options() {
            startup.push(("options".to_string(), options.to_string()));
        }
        if let Some(name) = config.get_application_name() {
            startup.push(("application_name".to_string(), name.to_string()));
        }
        let keepalive = config.get_keepalives().then(|| Keepalive {
            idle: config.get_keepalives_idle(),
            interval: config.get_keepalives_interval(),
            retries: config.get_keepalives_retries(),
        });
        Ok(ConnConfig {
            targets,
            user,
            password: config.get_password().map(|p| p.to_vec()),
            startup,
            connect_timeout: config.get_connect_timeout().copied(),
            keepalive,
            tcp_user_timeout: config.get_tcp_user_timeout().copied(),
            require_auth: AuthPolicy::default(),
        })
    }
}

// -- shapes the engine reads results through ---------------------------------------

#[derive(Debug, Clone)]
pub struct Column {
    name: String,
    ty: Type,
    /// Whether the column is requested in binary (see `codec::is_binary`);
    /// the others arrive in the server's text output form.
    binary: bool,
}

impl Column {
    pub fn new(name: String, ty: Type) -> Column {
        let binary = codec::is_binary(&ty);
        Column { name, ty, binary }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn type_(&self) -> &Type {
        &self.ty
    }

    pub fn is_binary(&self) -> bool {
        self.binary
    }
}

struct StatementInner {
    name: String,
    params: Vec<Type>,
    columns: Arc<[Column]>,
    closers: Rc<RefCell<Vec<String>>>,
}

impl Drop for StatementInner {
    fn drop(&mut self) {
        self.closers.borrow_mut().push(std::mem::take(&mut self.name));
    }
}

/// A prepared statement. Dropping the last handle closes it on the server with
/// the next request.
#[derive(Clone)]
pub struct Statement(Rc<StatementInner>);

impl Statement {
    pub fn params(&self) -> &[Type] {
        &self.0.params
    }

    pub fn columns(&self) -> &[Column] {
        &self.0.columns
    }
}

/// A NULL cell's offsets (no value is `u32::MAX` bytes from the row's start).
const NULL_CELL: [u32; 2] = [u32::MAX, u32::MAX];

/// PostgreSQL never sends a message longer than its 1 GiB allocation limit (`MaxAllocSize`).
const MAX_MESSAGE_LEN: u32 = 0x3fff_ffff;

/// Where each cell of a row sits in the row's bytes. Rows of up to 24 columns
/// keep this inline: one allocation less per row than a `Vec`.
type Ranges = smallvec::SmallVec<[[u32; 2]; 24]>;

/// One result row, in binary format, as the server sent it. It owns the
/// refcounted bytes the row arrived in and reads its cells from them in place:
/// nothing is copied until the cell is rendered.
#[derive(Clone)]
pub struct Row {
    columns: Arc<[Column]>,
    body: DataRowBody,
    ranges: Ranges,
}

impl Row {
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn try_get<'a, I, T>(&'a self, idx: I) -> Result<T, Error>
    where
        I: Into<usize>,
        T: FromSql<'a>,
    {
        let idx: usize = idx.into();
        let column = self
            .columns
            .get(idx)
            .ok_or_else(|| Error::column(idx.to_string()))?;
        let ty = column.type_();
        if !T::accepts(ty) {
            return Err(Error::from_sql(
                format!("cannot convert to or from a Rust type: {}", ty.name()).into(),
                idx,
            ));
        }
        let raw = self.get_raw(idx);
        T::from_sql_nullable(ty, raw).map_err(|e| Error::from_sql(e, idx))
    }

    /// The column's raw bytes, `None` for NULL.
    pub fn get_raw(&self, idx: usize) -> Option<&[u8]> {
        let [start, end] = self.ranges[idx];
        if [start, end] == NULL_CELL {
            None
        } else {
            Some(&self.body.buffer()[start as usize..end as usize])
        }
    }
}

// -- operations in flight ----------------------------------------------------------------

enum OpKind {
    Prepare,
    Execute(Arc<[Column]>),
    Simple { collect: bool },
    Discard,
}

struct Op {
    kind: OpKind,
    /// A statement of a pipeline: it ends at its own CommandComplete (or
    /// EmptyQueryResponse), not at ReadyForQuery, which only the pipeline's
    /// closing Sync draws, and an ErrorResponse skips the rest of the pipeline.
    pipelined: bool,
    done: bool,
    error: Option<Error>,
    parse_done: bool,
    param_oids: Vec<Oid>,
    fields: Option<Vec<(String, Oid)>>,
    rows: VecDeque<Row>,
    affected: Option<u64>,
    text_rows: Vec<Vec<Option<String>>>,
}

type OpRef = Rc<RefCell<Op>>;

impl Op {
    fn new(kind: OpKind) -> OpRef {
        Rc::new(RefCell::new(Op {
            kind,
            pipelined: false,
            done: false,
            error: None,
            parse_done: false,
            param_oids: Vec::new(),
            fields: None,
            rows: VecDeque::new(),
            affected: None,
            text_rows: Vec::new(),
        }))
    }

    fn pipelined(kind: OpKind) -> OpRef {
        let op = Op::new(kind);
        op.borrow_mut().pipelined = true;
        op
    }

    /// Take one backend message; true when the request is finished.
    fn on_message(&mut self, message: Message) -> bool {
        match message {
            Message::ErrorResponse(body) => {
                if self.error.is_none() {
                    self.error = Some(Error::db(db_error(&body)));
                }
                self.finish_pipelined()
            }
            Message::EmptyQueryResponse => {
                self.affected = Some(0);
                self.finish_pipelined()
            }
            Message::ReadyForQuery(_) => {
                self.done = true;
                true
            }
            Message::ParseComplete => {
                self.parse_done = true;
                false
            }
            Message::ParameterDescription(body) => {
                self.param_oids = body.parameters().collect().unwrap_or_default();
                false
            }
            Message::RowDescription(body) => {
                if let OpKind::Prepare = self.kind {
                    let mut fields = Vec::new();
                    let mut iter = body.fields();
                    while let Ok(Some(field)) = iter.next() {
                        fields.push((field.name().to_string(), field.type_oid()));
                    }
                    self.fields = Some(fields);
                }
                false
            }
            Message::NoData => {
                self.fields = Some(Vec::new());
                false
            }
            Message::DataRow(body) => {
                match &self.kind {
                    OpKind::Execute(columns) => {
                        let mut ranges = Ranges::new();
                        let mut cells = body.ranges();
                        let well_formed = loop {
                            match cells.next() {
                                Ok(Some(Some(r))) => ranges.push([r.start as u32, r.end as u32]),
                                Ok(Some(None)) => ranges.push(NULL_CELL),
                                Ok(None) => break true,
                                Err(_) => break false,
                            }
                        };
                        if well_formed && ranges.len() == columns.len() {
                            self.rows.push_back(Row {
                                columns: columns.clone(),
                                body,
                                ranges,
                            });
                        } else if self.error.is_none() {
                            self.error = Some(Error::protocol(format!(
                                "DataRow does not match the statement's {} columns",
                                columns.len()
                            )));
                        }
                    }
                    OpKind::Simple { collect: true } => {
                        let mut row = Vec::new();
                        if let Ok(ranges) = body.ranges().collect::<Vec<_>>() {
                            for range in ranges {
                                row.push(range.map(|r| {
                                    String::from_utf8_lossy(&body.buffer()[r]).into_owned()
                                }));
                            }
                        }
                        self.text_rows.push(row);
                    }
                    _ => {}
                }
                false
            }
            Message::CommandComplete(body) => {
                let tag = body.tag().unwrap_or("");
                self.affected = Some(tag.rsplit(' ').next().unwrap_or("").parse().unwrap_or(0));
                self.finish_pipelined()
            }
            _ => false,
        }
    }

    /// A pipelined statement is complete here; any other request waits for
    /// its ReadyForQuery.
    fn finish_pipelined(&mut self) -> bool {
        if self.pipelined {
            self.done = true;
        }
        self.pipelined
    }
}

// -- the state machine -----------------------------------------------------------------------

#[derive(PartialEq)]
enum State {
    Startup,
    Ready,
    Failed,
}

pub struct Core {
    state: State,
    user: String,
    password: Option<Vec<u8>>,
    require_auth: AuthPolicy,
    /// The method the server has authenticated us with so far (a SCRAM exchange only
    /// counts once the server's signature is verified).
    authenticated: Option<AuthMethod>,
    scram: Option<ScramSha256>,
    inbuf: BytesMut,
    outbuf: BytesMut,
    ops: VecDeque<OpRef>,
    next_statement: u64,
    closers: Rc<RefCell<Vec<String>>>,
    types: HashMap<Oid, Type>,
    failure: Option<Error>,
    notices: Vec<String>,
    /// The status byte of the last ReadyForQuery: `I` idle, `T` in a transaction block,
    /// `E` in a failed one.
    txn_status: u8,
    /// A `BEGIN` has been sent (`Client::begin`, `Client::begin_unsynced`) and no
    /// ReadyForQuery has answered yet.
    begin_pending: bool,
}

impl Core {
    /// A core in its startup phase: `take_out` returns the startup message.
    pub fn new(config: &ConnConfig) -> Core {
        let mut outbuf = BytesMut::new();
        let params = config.startup.iter().map(|(k, v)| (k.as_str(), v.as_str()));
        let _ = frontend::startup_message(params, &mut outbuf);
        Core {
            state: State::Startup,
            user: config.user.clone(),
            password: config.password.clone(),
            require_auth: config.require_auth.clone(),
            authenticated: None,
            scram: None,
            inbuf: BytesMut::new(),
            outbuf,
            ops: VecDeque::new(),
            next_statement: 0,
            closers: Rc::new(RefCell::new(Vec::new())),
            types: HashMap::new(),
            failure: None,
            notices: Vec::new(),
            txn_status: b'I',
            begin_pending: false,
        }
    }

    /// The notices the server sent since the last call, oldest first.
    pub fn take_notices(&mut self) -> Vec<String> {
        std::mem::take(&mut self.notices)
    }

    fn keep_notice(&mut self, body: &NoticeResponseBody) {
        if self.notices.len() == NOTICES_KEPT {
            self.notices.remove(0);
        }
        self.notices.push(notice_text(body));
    }

    pub fn is_ready(&self) -> bool {
        self.state == State::Ready
    }

    /// Whether the server is, or is about to be, inside a transaction block: the last
    /// ReadyForQuery said so, or a `BEGIN` sent in a flight is not yet answered by one.
    pub fn in_block(&self) -> bool {
        self.begin_pending || self.txn_status != b'I'
    }

    /// The status byte of the last ReadyForQuery (`I`, `T` or `E`).
    pub fn txn_status(&self) -> u8 {
        self.txn_status
    }

    pub fn failure(&self) -> Option<&Error> {
        self.failure.as_ref()
    }

    /// The bytes to write to the socket (empty when there are none).
    pub fn take_out(&mut self) -> Bytes {
        self.outbuf.split().freeze()
    }

    pub fn has_out(&self) -> bool {
        !self.outbuf.is_empty()
    }

    /// The server closed the connection (or it broke): everything in flight fails.
    pub fn on_eof(&mut self) {
        self.fail(Error::closed());
    }

    /// Ask the server to end the session.
    pub fn terminate(&mut self) {
        if self.state != State::Failed {
            frontend::terminate(&mut self.outbuf);
        }
    }

    fn fail(&mut self, error: Error) {
        if self.state == State::Failed {
            return;
        }
        self.state = State::Failed;
        for op in self.ops.drain(..) {
            let mut op = op.borrow_mut();
            if op.error.is_none() {
                op.error = Some(error.clone());
            }
            op.done = true;
        }
        self.failure = Some(error);
    }

    /// Whether a whole message is buffered. `Message::parse` reserves the declared length as soon
    /// as it sees a header, so a bogus length would allocate gigabytes before a single body byte
    /// arrived: lengths PostgreSQL cannot send are rejected here, and an incomplete message is not
    /// handed to the parser until its bytes are really in the buffer.
    fn frame_complete(&self) -> Result<bool, String> {
        if self.inbuf.len() < 5 {
            return Ok(false);
        }
        let declared = u32::from_be_bytes([self.inbuf[1], self.inbuf[2], self.inbuf[3], self.inbuf[4]]);
        if declared > MAX_MESSAGE_LEN {
            return Err(format!("message length {declared} exceeds the protocol limit"));
        }
        Ok(declared < 4 || self.inbuf.len() > declared as usize)
    }

    pub fn feed(&mut self, data: &[u8]) {
        if self.state == State::Failed {
            return;
        }
        self.inbuf.extend_from_slice(data);
        loop {
            match self.frame_complete() {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    self.fail(Error::protocol(e));
                    break;
                }
            }
            match Message::parse(&mut self.inbuf) {
                Ok(Some(message)) => {
                    if self.state == State::Ready {
                        self.dispatch(message);
                    } else {
                        self.startup(message);
                    }
                    if self.state == State::Failed {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    self.fail(Error::protocol(e));
                    break;
                }
            }
        }
    }

    /// Fail the connection, sending nothing, when `require_auth` does not accept the
    /// method the server asks for. Returns whether it failed.
    fn refuse(&mut self, offered: AuthMethod) -> bool {
        if self.require_auth.allows(offered) {
            return false;
        }
        self.fail(self.require_auth.refusal(offered));
        true
    }

    fn startup(&mut self, message: Message) {
        match message {
            Message::AuthenticationOk => {
                if self.scram.is_some() && self.authenticated != Some(AuthMethod::ScramSha256) {
                    // The server skipped its SCRAM signature: it never proved it knows the
                    // verifier, so this is not an authentication to trust.
                    self.fail(Error::authentication(
                        "the server accepted the connection before finishing the scram-sha-256 exchange",
                    ));
                    return;
                }
                if self.authenticated.is_none() && self.refuse(AuthMethod::None) {
                    return;
                }
            }
            Message::AuthenticationCleartextPassword => {
                if self.refuse(AuthMethod::Password) {
                    return;
                }
                match self.password.clone() {
                    Some(password) => {
                        let _ = frontend::password_message(&password, &mut self.outbuf);
                        self.authenticated = Some(AuthMethod::Password);
                    }
                    None => self.fail(Error::authentication("password missing")),
                }
            }
            Message::AuthenticationMd5Password(body) => {
                if self.refuse(AuthMethod::Md5) {
                    return;
                }
                match self.password.clone() {
                    Some(password) => {
                        let hash = authentication::md5_hash(self.user.as_bytes(), &password, body.salt());
                        let _ = frontend::password_message(hash.as_bytes(), &mut self.outbuf);
                        self.authenticated = Some(AuthMethod::Md5);
                    }
                    None => self.fail(Error::authentication("password missing")),
                }
            }
            Message::AuthenticationSasl(body) => {
                if self.refuse(AuthMethod::ScramSha256) {
                    return;
                }
                let Some(password) = self.password.clone() else {
                    self.fail(Error::authentication("password missing"));
                    return;
                };
                let mut has_scram = false;
                let mut mechanisms = body.mechanisms();
                while let Ok(Some(mechanism)) = mechanisms.next() {
                    if mechanism == sasl::SCRAM_SHA_256 {
                        has_scram = true;
                    }
                }
                if !has_scram {
                    self.fail(Error::authentication("unsupported SASL mechanism"));
                    return;
                }
                let scram = ScramSha256::new(&password, sasl::ChannelBinding::unsupported());
                let _ = frontend::sasl_initial_response(sasl::SCRAM_SHA_256, scram.message(), &mut self.outbuf);
                self.scram = Some(scram);
            }
            Message::AuthenticationSaslContinue(body) => {
                let Some(scram) = self.scram.as_mut() else {
                    self.fail(Error::unexpected());
                    return;
                };
                match scram.update(body.data()) {
                    Ok(()) => {
                        let _ = frontend::sasl_response(scram.message(), &mut self.outbuf);
                    }
                    Err(e) => self.fail(Error::authentication(e)),
                }
            }
            Message::AuthenticationSaslFinal(body) => {
                let Some(scram) = self.scram.as_mut() else {
                    self.fail(Error::unexpected());
                    return;
                };
                match scram.finish(body.data()) {
                    Ok(()) => self.authenticated = Some(AuthMethod::ScramSha256),
                    Err(e) => self.fail(Error::authentication(e)),
                }
            }
            Message::NoticeResponse(body) => self.keep_notice(&body),
            Message::BackendKeyData(_) | Message::ParameterStatus(_) => {}
            Message::ReadyForQuery(body) => {
                self.txn_status = body.status();
                self.state = State::Ready;
            }
            Message::ErrorResponse(body) => self.fail(Error::db(db_error(&body))),
            _ => self.fail(Error::unexpected()),
        }
    }

    fn dispatch(&mut self, message: Message) {
        if let Message::ReadyForQuery(body) = &message {
            self.txn_status = body.status();
            self.begin_pending = false;
        }
        match message {
            Message::NoticeResponse(body) => self.keep_notice(&body),
            Message::ParameterStatus(_) | Message::NotificationResponse(_) => {}
            Message::ErrorResponse(body) if self.ops.is_empty() => {
                // The server ended an idle session (an administrator's
                // terminate, a shutdown): the connection is gone.
                self.fail(Error::db(db_error(&body)));
            }
            message => {
                let Some(op) = self.ops.front().cloned() else {
                    return;
                };
                if op.borrow_mut().on_message(message) {
                    self.ops.pop_front();
                    if op.borrow().pipelined && op.borrow().error.is_some() {
                        self.skip_rest_of_pipeline();
                    }
                }
            }
        }
    }

    /// A pipelined statement failed: the server skips everything up to the
    /// pipeline's Sync, so the statements still queued behind it never answer.
    fn skip_rest_of_pipeline(&mut self) {
        while let Some(next) = self.ops.front() {
            let mut next = next.borrow_mut();
            if !next.pipelined {
                break;
            }
            next.error = Some(Error::aborted());
            next.done = true;
            drop(next);
            self.ops.pop_front();
        }
    }

    // -- requests ---------------------------------------------------------------------------

    fn enqueue(&mut self, kind: OpKind) -> Result<OpRef, Error> {
        if self.state != State::Ready {
            return Err(self.failure.clone().unwrap_or_else(Error::closed));
        }
        self.flush_closers();
        let op = Op::new(kind);
        self.ops.push_back(op.clone());
        Ok(op)
    }

    /// Close the statements whose last handle was dropped, in one request.
    fn flush_closers(&mut self) {
        let names: Vec<String> = std::mem::take(&mut *self.closers.borrow_mut());
        if names.is_empty() {
            return;
        }
        for name in &names {
            let _ = frontend::close(b'S', name, &mut self.outbuf);
        }
        frontend::sync(&mut self.outbuf);
        self.ops.push_back(Op::new(OpKind::Discard));
    }

    fn send_simple(&mut self, sql: &str, collect: bool) -> Result<OpRef, Error> {
        let op = self.enqueue(OpKind::Simple { collect })?;
        frontend::query(sql, &mut self.outbuf).map_err(Error::io)?;
        Ok(op)
    }

    /// `BEGIN` as the extended protocol's Parse/Bind/Execute and NO Sync: the
    /// server answers it together with whatever the caller sends next (up to and
    /// including the next Sync), instead of in a segment of its own, which is a
    /// read less for the caller. The op ends at the CommandComplete.
    fn send_begin_unsynced(&mut self) -> Result<OpRef, Error> {
        if self.state != State::Ready {
            return Err(self.failure.clone().unwrap_or_else(Error::closed));
        }
        self.flush_closers();
        let start = self.outbuf.len();
        let encoded = (|| -> Result<(), Error> {
            frontend::parse("", "BEGIN", std::iter::empty(), &mut self.outbuf).map_err(Error::io)?;
            frontend::bind(
                "",
                "",
                std::iter::empty(),
                std::iter::empty::<()>(),
                |_, _| Ok(postgres_protocol::IsNull::No),
                std::iter::empty(),
                &mut self.outbuf,
            )
            .map_err(|_| Error::io("cannot encode BEGIN"))?;
            frontend::execute("", 0, &mut self.outbuf).map_err(Error::io)
        })();
        if let Err(e) = encoded {
            self.outbuf.truncate(start);
            return Err(e);
        }
        let op = Op::pipelined(OpKind::Discard);
        self.ops.push_back(op.clone());
        self.begin_pending = true;
        Ok(op)
    }

    /// A Sync of its own, answered by one ReadyForQuery.
    fn send_sync(&mut self) -> Result<OpRef, Error> {
        if self.state != State::Ready {
            return Err(self.failure.clone().unwrap_or_else(Error::closed));
        }
        self.flush_closers();
        frontend::sync(&mut self.outbuf);
        let op = Op::new(OpKind::Discard);
        self.ops.push_back(op.clone());
        Ok(op)
    }

    fn send_prepare(&mut self, sql: &str, types: &[Type]) -> Result<(OpRef, String), Error> {
        let name = format!("s{}", self.next_statement);
        self.next_statement += 1;
        let op = self.enqueue(OpKind::Prepare)?;
        let start = self.outbuf.len();
        let encoded = (|| -> std::io::Result<()> {
            frontend::parse(&name, sql, types.iter().map(Type::oid), &mut self.outbuf)?;
            frontend::describe(b'S', &name, &mut self.outbuf)?;
            frontend::sync(&mut self.outbuf);
            Ok(())
        })();
        if let Err(e) = encoded {
            self.outbuf.truncate(start);
            self.ops.pop_back();
            return Err(Error::io(e));
        }
        Ok((op, name))
    }

    fn send_execute(
        &mut self,
        statement: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<OpRef, Error> {
        if params.len() != statement.params().len() {
            return Err(Error::parameters(params.len(), statement.params().len()));
        }
        if self.state != State::Ready {
            return Err(self.failure.clone().unwrap_or_else(Error::closed));
        }
        self.flush_closers();
        self.encode_execute(statement, params)?;
        frontend::sync(&mut self.outbuf);
        let op = Op::new(OpKind::Execute(statement.0.columns.clone()));
        self.ops.push_back(op.clone());
        Ok(op)
    }

    /// Bind and Execute of a prepared statement (no Sync). On failure nothing
    /// of it stays in the outgoing buffer.
    fn encode_execute(
        &mut self,
        statement: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<(), Error> {
        let start = self.outbuf.len();
        let formats: Vec<i16> = params
            .iter()
            .zip(statement.params())
            .map(|(p, ty)| p.encode_format(ty) as i16)
            .collect();
        let mut error_idx = 0;
        let bound = frontend::bind(
            "",
            &statement.0.name,
            formats,
            params.iter().zip(statement.params()).enumerate(),
            |(idx, (param, ty)), buf| match param.to_sql_checked(ty, buf) {
                Ok(IsNull::No) => Ok(postgres_protocol::IsNull::No),
                Ok(IsNull::Yes) => Ok(postgres_protocol::IsNull::Yes),
                Err(e) => {
                    error_idx = idx;
                    Err(e)
                }
            },
            statement
                .0
                .columns
                .iter()
                .map(|column| i16::from(column.is_binary())),
            &mut self.outbuf,
        );
        match bound {
            Ok(()) => {}
            Err(frontend::BindError::Conversion(e)) => {
                self.outbuf.truncate(start);
                return Err(Error::to_sql(e, error_idx));
            }
            Err(frontend::BindError::Serialization(e)) => {
                self.outbuf.truncate(start);
                return Err(Error::io(e));
            }
        }
        if let Err(e) = frontend::execute("", 0, &mut self.outbuf) {
            self.outbuf.truncate(start);
            return Err(Error::io(e));
        }
        Ok(())
    }

    /// Several prepared statements as one pipeline: every Bind and Execute
    /// goes out back to back, followed by ONE Sync. The server answers in order;
    /// the first error skips the statements behind it until the Sync. The ops
    /// are the statements' (each ends at its own CommandComplete) and the
    /// Sync's (ends at ReadyForQuery, where an error of the implicit
    /// transaction's commit lands).
    ///
    /// A statement that cannot be encoded fails the whole call before a byte is
    /// queued: the error carries the statement's index.
    fn send_pipeline(
        &mut self,
        items: &[(&Statement, &[&(dyn ToSql + Sync)])],
    ) -> Result<(Vec<OpRef>, OpRef), (usize, Error)> {
        if self.state != State::Ready {
            return Err((0, self.failure.clone().unwrap_or_else(Error::closed)));
        }
        for (i, (statement, params)) in items.iter().enumerate() {
            if params.len() != statement.params().len() {
                return Err((i, Error::parameters(params.len(), statement.params().len())));
            }
        }
        self.flush_closers();
        let start = self.outbuf.len();
        for (i, (statement, params)) in items.iter().enumerate() {
            if let Err(e) = self.encode_execute(statement, params) {
                self.outbuf.truncate(start);
                return Err((i, e));
            }
        }
        frontend::sync(&mut self.outbuf);
        let statements: Vec<OpRef> = items
            .iter()
            .map(|(statement, _)| Op::pipelined(OpKind::Execute(statement.0.columns.clone())))
            .collect();
        let sync = Op::new(OpKind::Discard);
        self.ops.extend(statements.iter().cloned());
        self.ops.push_back(sync.clone());
        Ok((statements, sync))
    }

    /// Several prepared statements of independent callers in one flight: every
    /// Bind and Execute is followed by its OWN Sync, so each statement is its own
    /// implicit transaction (committed or rolled back alone) and a failing one skips
    /// nothing behind it. Each op ends at its own ReadyForQuery.
    ///
    /// A statement that cannot be encoded fails the whole call before a byte is
    /// queued: the error carries the statement's index.
    fn send_independent(
        &mut self,
        items: &[(&Statement, &[&(dyn ToSql + Sync)])],
    ) -> Result<Vec<OpRef>, (usize, Error)> {
        if self.state != State::Ready {
            return Err((0, self.failure.clone().unwrap_or_else(Error::closed)));
        }
        for (i, (statement, params)) in items.iter().enumerate() {
            if params.len() != statement.params().len() {
                return Err((i, Error::parameters(params.len(), statement.params().len())));
            }
        }
        self.flush_closers();
        let start = self.outbuf.len();
        for (i, (statement, params)) in items.iter().enumerate() {
            if let Err(e) = self.encode_execute(statement, params) {
                self.outbuf.truncate(start);
                return Err((i, e));
            }
            frontend::sync(&mut self.outbuf);
        }
        let statements: Vec<OpRef> = items
            .iter()
            .map(|(statement, _)| Op::new(OpKind::Execute(statement.0.columns.clone())))
            .collect();
        self.ops.extend(statements.iter().cloned());
        Ok(statements)
    }
}

// -- the async facade ----------------------------------------------------------------------------

#[derive(Clone)]
pub struct Client {
    core: Rc<RefCell<Core>>,
}

async fn finished(op: &OpRef) -> Result<(), Error> {
    std::future::poll_fn(|_| {
        if op.borrow().done {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    match op.borrow_mut().error.take() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

impl Client {
    pub fn new(core: Core) -> Client {
        Client {
            core: Rc::new(RefCell::new(core)),
        }
    }

    pub fn core(&self) -> &Rc<RefCell<Core>> {
        &self.core
    }

    /// Run statements through the simple query protocol (no results kept).
    pub async fn batch_execute(&self, sql: &str) -> Result<(), Error> {
        let op = self.core.borrow_mut().send_simple(sql, false)?;
        finished(&op).await
    }

    /// Open a transaction block with `BEGIN` as a simple query of its own, to ride in
    /// the flight of whatever the caller sends next (a pipeline). Until the server's
    /// ReadyForQuery answers, `in_block` already says so, which is what a statement
    /// prepared in the same flight needs to know: its failure would abort the block
    /// just opened.
    pub async fn begin(&self) -> Result<(), Error> {
        let op = {
            let mut core = self.core.borrow_mut();
            let op = core.send_simple("BEGIN", false)?;
            core.begin_pending = true;
            op
        };
        finished(&op).await
    }

    /// Send `BEGIN` without waiting for it or for a Sync (see
    /// `Core::send_begin_unsynced`); `finish_begin` settles it once the statement
    /// that follows has run. `in_block` says so from here on.
    pub fn begin_unsynced(&self) -> Result<Began, Error> {
        self.core.borrow_mut().send_begin_unsynced().map(Began)
    }

    /// Whether the server is, or is about to be, inside a transaction block (see
    /// `Core::in_block`).
    pub fn in_block(&self) -> bool {
        self.core.borrow().in_block()
    }

    /// The status byte of the last ReadyForQuery (`I`, `T` or `E`).
    pub fn txn_status(&self) -> u8 {
        self.core.borrow().txn_status()
    }

    /// The outcome of `begin_unsynced`. A statement that went out after it has
    /// carried the Sync and the answer is here; when nothing followed (the
    /// statement failed before it was sent) the Sync goes out now, so that the
    /// server answers.
    pub async fn finish_begin(&self, began: Began) -> Result<(), Error> {
        let sync = if began.0.borrow().done {
            None
        } else {
            Some(self.core.borrow_mut().send_sync()?)
        };
        let outcome = finished(&began.0).await;
        if let Some(sync) = sync {
            // the answer of the Sync is the ReadyForQuery that settles the status the
            // caller reads next (`txn_status`): wait for it too
            let _ = finished(&sync).await;
        }
        outcome
    }

    pub async fn prepare(&self, sql: &str) -> Result<Statement, Error> {
        self.prepare_typed(sql, &[]).await
    }

    pub async fn prepare_typed(&self, sql: &str, types: &[Type]) -> Result<Statement, Error> {
        let (op, name) = self.core.borrow_mut().send_prepare(sql, types)?;
        finished(&op).await?;
        let (param_oids, fields) = {
            let mut op = op.borrow_mut();
            (
                std::mem::take(&mut op.param_oids),
                op.fields.take().unwrap_or_default(),
            )
        };
        let mut params = Vec::with_capacity(param_oids.len());
        for oid in param_oids {
            params.push(self.get_type(oid).await?);
        }
        let mut columns = Vec::with_capacity(fields.len());
        for (name, oid) in fields {
            columns.push(Column::new(name, self.get_type(oid).await?));
        }
        let closers = self.core.borrow().closers.clone();
        Ok(Statement(Rc::new(StatementInner {
            name,
            params,
            columns: columns.into(),
            closers,
        })))
    }

    /// Bind and run a prepared statement; the stream yields its rows.
    pub async fn query_raw<'a, I>(
        &self,
        statement: &Statement,
        params: I,
    ) -> Result<RowStream, Error>
    where
        I: IntoIterator<Item = &'a (dyn ToSql + Sync)>,
        I::IntoIter: ExactSizeIterator,
    {
        let params: Vec<&(dyn ToSql + Sync)> = params.into_iter().collect();
        let op = self.core.borrow_mut().send_execute(statement, &params)?;
        Ok(RowStream { op, finished: false })
    }

    /// Bind and run prepared statements as one pipeline (see `Core::send_pipeline`):
    /// all requests go out together and are answered after one round trip. The
    /// error of a statement that cannot be bound carries its index; nothing
    /// was sent then.
    pub fn query_pipeline(
        &self,
        items: &[(&Statement, &[&(dyn ToSql + Sync)])],
    ) -> Result<Pipeline, (usize, Error)> {
        let (statements, sync) = self.core.borrow_mut().send_pipeline(items)?;
        Ok(Pipeline {
            statements: statements
                .into_iter()
                .map(|op| RowStream { op, finished: false })
                .collect(),
            sync: Some(sync),
        })
    }

    /// Bind and run prepared statements of independent callers in one flight, each
    /// with its own Sync (see `Core::send_independent`): no statement's failure
    /// affects another, and there is no closing Sync to wait for.
    pub fn query_independent(
        &self,
        items: &[(&Statement, &[&(dyn ToSql + Sync)])],
    ) -> Result<Pipeline, (usize, Error)> {
        let statements = self.core.borrow_mut().send_independent(items)?;
        Ok(Pipeline {
            statements: statements
                .into_iter()
                .map(|op| RowStream { op, finished: false })
                .collect(),
            sync: None,
        })
    }

    // -- type lookup -----------------------------------------------------------------------------------

    fn get_type<'a>(&'a self, oid: Oid) -> Pin<Box<dyn Future<Output = Result<Type, Error>> + 'a>> {
        Box::pin(async move {
            if let Some(ty) = Type::from_oid(oid) {
                return Ok(ty);
            }
            if let Some(ty) = self.core.borrow().types.get(&oid) {
                return Ok(ty.clone());
            }
            let rows = self
                .simple_rows(&format!(
                    "SELECT t.typname, t.typtype, t.typelem, r.rngsubtype, t.typbasetype, n.nspname, t.typrelid \
                     FROM pg_catalog.pg_type t \
                     LEFT OUTER JOIN pg_catalog.pg_range r ON r.rngtypid OPERATOR(pg_catalog.=) t.oid \
                     INNER JOIN pg_catalog.pg_namespace n ON t.typnamespace OPERATOR(pg_catalog.=) n.oid \
                     WHERE t.oid OPERATOR(pg_catalog.=) {oid}"
                ))
                .await?;
            let Some(row) = rows.into_iter().next() else {
                return Err(Error::unexpected());
            };
            let cell = |i: usize| row.get(i).cloned().flatten();
            let name = cell(0).unwrap_or_default();
            let type_ = cell(1).unwrap_or_default();
            let elem: Oid = cell(2).and_then(|s| s.parse().ok()).unwrap_or(0);
            let range_sub: Option<Oid> = cell(3).and_then(|s| s.parse().ok());
            let base: Oid = cell(4).and_then(|s| s.parse().ok()).unwrap_or(0);
            let schema = cell(5).unwrap_or_default();
            let relid: Oid = cell(6).and_then(|s| s.parse().ok()).unwrap_or(0);
            let kind = if type_ == "e" {
                let labels = self
                    .simple_rows(&format!(
                        "SELECT enumlabel FROM pg_catalog.pg_enum \
                         WHERE enumtypid OPERATOR(pg_catalog.=) {oid} ORDER BY enumsortorder"
                    ))
                    .await?;
                Kind::Enum(labels.into_iter().filter_map(|r| r.into_iter().next().flatten()).collect())
            } else if type_ == "p" {
                Kind::Pseudo
            } else if base != 0 {
                Kind::Domain(self.get_type(base).await?)
            } else if elem != 0 {
                Kind::Array(self.get_type(elem).await?)
            } else if relid != 0 {
                let attrs = self
                    .simple_rows(&format!(
                        "SELECT attname, atttypid FROM pg_catalog.pg_attribute \
                         WHERE attrelid OPERATOR(pg_catalog.=) {relid} AND NOT attisdropped \
                         AND attnum OPERATOR(pg_catalog.>) 0 ORDER BY attnum"
                    ))
                    .await?;
                let mut fields = Vec::new();
                for attr in attrs {
                    let name = attr.first().cloned().flatten().unwrap_or_default();
                    let field_oid: Oid = attr.get(1).cloned().flatten().and_then(|s| s.parse().ok()).unwrap_or(0);
                    fields.push(Field::new(name, self.get_type(field_oid).await?));
                }
                Kind::Composite(fields)
            } else if let Some(sub) = range_sub {
                Kind::Range(self.get_type(sub).await?)
            } else {
                Kind::Simple
            };
            let ty = Type::new(name, oid, kind, schema);
            self.core.borrow_mut().types.insert(oid, ty.clone());
            Ok(ty)
        })
    }

    async fn simple_rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, Error> {
        let op = self.core.borrow_mut().send_simple(sql, true)?;
        finished(&op).await?;
        let rows = std::mem::take(&mut op.borrow_mut().text_rows);
        Ok(rows)
    }
}

/// A `BEGIN` sent without a Sync (see `Client::begin_unsynced`).
pub struct Began(OpRef);

/// The statements of a running pipeline, in the order they were sent.
pub struct Pipeline {
    statements: Vec<RowStream>,
    sync: Option<OpRef>,
}

impl Pipeline {
    /// One stream per statement; each ends with that statement's error, if it
    /// had one (`Error::is_aborted` for a statement the server skipped).
    pub fn statements(&mut self) -> &mut [RowStream] {
        &mut self.statements
    }

    /// Wait for the pipeline's Sync to be answered. An error here is the
    /// implicit transaction's: a deferred constraint, a serialization failure
    /// at commit; it voids every statement's result.
    pub async fn finished(&self) -> Result<(), Error> {
        match &self.sync {
            Some(sync) => finished(sync).await,
            None => Ok(()),
        }
    }
}

/// The rows of one running statement.
pub struct RowStream {
    op: OpRef,
    finished: bool,
}

impl RowStream {
    /// The affected-row count from the command tag, once the stream is exhausted.
    pub fn rows_affected(&self) -> Option<u64> {
        self.op.borrow().affected
    }
}

impl futures_util::Stream for RowStream {
    type Item = Result<Row, Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        let mut op = self.op.borrow_mut();
        if let Some(row) = op.rows.pop_front() {
            return Poll::Ready(Some(Ok(row)));
        }
        if op.done {
            let error = op.error.take();
            drop(op);
            self.finished = true;
            return Poll::Ready(error.map(Err));
        }
        Poll::Pending
    }
}

#[cfg(kani)]
#[path = "sio_proofs.rs"]
mod sio_proofs;
