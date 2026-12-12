//! sqlahydrate: a Rust port of the SQLAlchemy hydration + canonical serialization
//! path. Given a scenario (JSON), it creates the schema, seeds rows, executes ops
//! through raw tokio-postgres SQL, hydrates rows into typed values, and emits the
//! same canonical JSON bytes the oracle produces.
//!
//! Contract: `run_scenario(dsn, scenario_json) -> Result<Vec<String>, PortError>`.
//! Each op's output is a canonical JSON string. An op that would raise produces an
//! error envelope `{"error":{"type":"<ClassName>"}}` as its output (the envelope IS
//! the contract). A scenario-level failure (schema/seed) is a PortError.
//!
//! Two entry points:
//!   sqlahydrate <dsn> <scenario.json>          one scenario, one process
//!   sqlahydrate --batch <dsn> <dir-or-file>…   many scenarios, ONE connection
//!
//! The batch mode is the fast path: it opens one PostgreSQL connection and creates
//! one private schema once, then runs every scenario as BEGIN -> create -> seed ->
//! ops -> ROLLBACK on that shared connection. The per-scenario connect (~3 ms) and
//! schema setup are amortised across the whole batch; each scenario is still fully
//! isolated (its tables only ever existed inside its own rolled-back transaction).

pub mod canon;
pub mod codec;
pub mod scenario;
pub mod sql;
mod unnest;
/// The `unnest_encode` fuzz target's entry: `data[0]` the column count (1..=4), then one byte per
/// column choosing its type, the rest the batch's JSON text. Panics on a result that breaks the
/// encoder's contract (see `unnest::oracle::check`).
#[doc(hidden)]
pub fn fuzz_unnest(data: &[u8]) {
    let kinds = unnest::oracle::kinds();
    let Some((&width, rest)) = data.split_first() else { return };
    let width = 1 + usize::from(width) % 4;
    if rest.len() < width {
        return;
    }
    let picks: Vec<_> = rest[..width].iter().map(|b| kinds[usize::from(*b) % kinds.len()].clone()).collect();
    let json = String::from_utf8_lossy(&rest[width..]);
    if let Err(message) = unnest::oracle::check(&json, &picks) {
        panic!("{message}");
    }
}
mod wire;
mod jsonout;
pub mod sio;

use std::future::Future;
use std::pin::Pin;

pub use scenario::{Op, PortError, Scenario};

use serde_json::json;

/// A per-connection cache of prepared statements, keyed by SQL text.
///
/// Without it every `exec_query_rich` call pays a Parse/Describe round trip
/// (~0.35 ms measured) before the Bind/Execute round trip: the workload's
/// statements repeat (a reflection query runs once per table per scenario),
/// and re-preparing the same text on every call is pure latency. The cache
/// holds the `Statement` (which owns the server-side name and closes it on
/// drop) so a hit is Bind/Execute only.
///
/// An entry's declared parameter types were inferred from the schema at
/// prepare time, so any DDL invalidates the cache: `note_ddl` clears it.
/// That is the only invalidation there is — a fingerprint query per DDL
/// was measured slower than the cache it was protecting, because the
/// workload's DDL is per-scenario setup and a catalog round trip per DDL
/// costs more than the re-prepares it saves. A DDL that changes nothing
/// (CREATE TABLE IF NOT EXISTS on an existing table, one inside a
/// rolled-back transaction) costs a cache rebuild, not a wrong answer.
///
/// Entries are only from plain inference: the fallback and re-prepare
/// statements carry types chosen for one call's value shape, and a later
/// call with a different shape must get fresh inference, not those types.
///
/// A schema-changing DDL on ANY connection of the process invalidates every
/// connection's cache: the server rejects a cached statement whose result type
/// changed under it ("cached plan must not change result type"), and that error
/// aborts the transaction it surfaces in. `DDL_EPOCH` counts those DDLs; each
/// cache clears itself when it sees the epoch move (`sync`). A DDL from another
/// process is not seen, as with any prepared-statement driver.
pub struct StmtCache {
    entries: std::collections::HashMap<String, sio::Statement>,
    /// The `unnest` form of an `executemany` INSERT by the single-row statement's
    /// text (`None`: that statement has no such form); cleared with `entries`.
    unnest: std::collections::HashMap<String, Option<std::rc::Rc<UnnestPlan>>>,
    epoch: u64,
    /// The columns signature the caller of the statement now running already
    /// knows (see `wire::Envelope::with_known`); 0 for none.
    known_sig: u64,
    /// The same for each statement of the pipeline now running (see
    /// `pipeline_statements`).
    pipeline_known: Vec<u64>,
}

static DDL_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Default for StmtCache {
    fn default() -> Self {
        Self::new()
    }
}

impl StmtCache {
    pub fn new() -> Self {
        StmtCache {
            entries: std::collections::HashMap::new(),
            unnest: std::collections::HashMap::new(),
            epoch: DDL_EPOCH.load(std::sync::atomic::Ordering::Acquire),
            known_sig: 0,
            pipeline_known: Vec::new(),
        }
    }

    /// Drop the entries if a DDL ran on any connection since the last call.
    pub fn sync(&mut self) {
        let now = DDL_EPOCH.load(std::sync::atomic::Ordering::Acquire);
        if now != self.epoch {
            self.entries.clear();
            self.unnest.clear();
            self.epoch = now;
        }
    }

    /// The cached statement for `sql`, if one exists.
    pub fn get(&self, sql: &str) -> Option<&sio::Statement> {
        self.entries.get(sql)
    }

    /// Cache `statement` under `sql`, replacing any earlier entry.
    pub fn put(&mut self, sql: &str, statement: sio::Statement) {
        self.entries.insert(sql.to_string(), statement);
    }

    /// Note that a DDL ran: the cached entries' inferred types may no longer
    /// hold, so the cache is cleared.
    pub fn note_ddl(&mut self) {
        self.entries.clear();
        self.unnest.clear();
    }

    /// Note that a schema-changing statement has completed (not a session
    /// setting): every connection's cache is stale.
    pub fn schema_changed(&mut self) {
        self.entries.clear();
        self.unnest.clear();
        self.epoch = DDL_EPOCH.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
    }
}

/// Batch mode: one connection, one private schema, many scenarios.
///
/// One connection + one private schema for a whole batch of scenarios. Created
/// once, reused by every scenario, dropped at `finish`. The library entry point
/// (the CPython extension) and the CLI's `--batch` mode both go through this.
pub struct Batch {
    client: sql::Client,
    private: String,
    created: std::collections::HashSet<String>,
    /// The connection's transaction state at the end of the previous scenario. A
    /// scenario ends by *deferring* its `ROLLBACK`: the discard rides in front of
    /// the next scenario's seed message (`ROLLBACK;BEGIN;<INSERTs>`), which removes
    /// one round-trip per scenario from the batch.
    trailing: sql::Trailing,
}

/// The outcome of one scenario inside a batch.
pub struct BatchOutcome {
    pub scenario_id: String,
    pub outputs: Option<Vec<String>>,
    pub error: Option<String>,
}

impl Batch {
    /// Connect, create the private schema (outside any transaction, so it survives
    /// every scenario's ROLLBACK) and point the session at it. `synchronous_commit=off`
    /// removes the fsync each autocommit CREATE TABLE pays (measured: schema creation
    /// ~14 ms -> ~1.2 ms); within a session visibility is unchanged, so conformance
    /// results are identical.
    pub async fn connect(dsn: &str) -> Result<Batch, String> {
        let client = sql::connect(dsn)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        if let Err(e) = client.batch_execute("SET synchronous_commit = off").await {
            return Err(format!("set synchronous_commit: {e}"));
        }
        // Unique per Batch instance: the CLI gets a fresh pid per process, but a
        // library can open many batches in one process, and two batches must not
        // share a schema name (the second CREATE SCHEMA would collide).
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let private = format!("batch_{}_{}", std::process::id(), seq);
        sql::create_private_schema_once(&client, &private)
            .await
            .map_err(|e| format!("create schema {private}: {e}"))?;
        sql::set_session_schema(&client, &private)
            .await
            .map_err(|e| format!("set schema {private}: {e}"))?;
        Ok(Batch {
            client,
            private,
            created: std::collections::HashSet::new(),
            trailing: sql::Trailing::Nothing,
        })
    }

    /// Run every scenario on the shared connection. Shared tables: each distinct
    /// table is created ONCE per batch, then reused by every scenario that names
    /// it. Isolation comes from the per-scenario transaction, not from per-scenario
    /// DDL: a scenario seeds rows inside its transaction and its (deferred) ROLLBACK
    /// discards them, so the next scenario sees empty tables. This is sound because
    /// a table name has one consistent definition across the whole corpus; a name
    /// that reappears with a different shape is created fresh (the ensure_tables
    /// guard).
    ///
    /// HAZARD (the deferred ROLLBACK): `ensure_shared` runs autocommit DDL, so it
    /// MUST NOT run while the previous scenario's transaction is still open — the
    /// deferred `ROLLBACK` would destroy its CREATEs. It therefore runs only when
    /// `trailing == Nothing`; otherwise its statements are appended to the seed
    /// message AHEAD of that `ROLLBACK`, where the already-committed tables make
    /// every `CREATE TABLE IF NOT EXISTS` a no-op and the tables stay shared.
    pub async fn run_scenario(&mut self, scenario: &Scenario) -> BatchOutcome {
        let mut pending_ddl: Vec<String> = Vec::new();
        if let Err(e) = ensure_shared(
            &self.client,
            scenario,
            &mut self.created,
            &mut pending_ddl,
            self.trailing,
        )
        .await
        {
            // A DDL failure on the settled path leaves nothing in flight; on the
            // folded path the deferred ROLLBACK still has to be sent, which the
            // seed message of the NEXT scenario would do — but we cannot build one
            // here (the error came out of the renderer), so settle now.
            let _ = sql::rollback(&self.client).await;
            self.trailing = sql::Trailing::Nothing;
            return BatchOutcome {
                scenario_id: scenario.scenario_id.clone(),
                outputs: None,
                error: Some(e.to_string()),
            };
        }
        let trailing = self.trailing;
        let (outcome, next) = run_batched(&self.client, scenario, trailing, pending_ddl).await;
        self.trailing = next;
        outcome
    }

    /// Reclaim the whole batch schema in one statement. HAZARD: an open transaction
    /// would swallow the DROP and the batch's own state would leak, so the in-flight
    /// transaction is settled FIRST.
    pub async fn finish(&mut self) {
        if self.trailing == sql::Trailing::Open {
            let _ = sql::rollback(&self.client).await;
        }
        self.trailing = sql::Trailing::Nothing;
        let _ = sql::drop_private_schema(&self.client, &self.private).await;
    }
}

/// Collect the scenario files from the given paths (a `.json` file or a directory
/// of them, sorted for a deterministic order).
pub fn collect_files(paths: &[String]) -> Result<Vec<String>, String> {
    let mut files: Vec<String> = Vec::new();
    for path in paths {
        let p = std::path::Path::new(path);
        if p.is_dir() {
            let mut children: Vec<String> = std::fs::read_dir(p)
                .map_err(|e| format!("cannot read dir {path}: {e}"))?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|e| e.extension().map(|x| x == "json").unwrap_or(false))
                .map(|e| e.to_string_lossy().into_owned())
                .collect();
            children.sort();
            files.extend(children);
        } else if p.is_file() {
            files.push(path.clone());
        } else {
            return Err(format!("not a file or directory: {path}"));
        }
    }
    Ok(files)
}

/// Make sure every table this scenario names exists, WITHOUT spending a round-trip
/// the deferred-ROLLBACK fold would waste.
///
/// On the settled path (`trailing == Nothing`) the DDL runs in autocommit here,
/// exactly as before: the tables survive every scenario's ROLLBACK and are reused by
/// the next scenario. On a path where a transaction is open (a scenario just
/// deferred its ROLLBACK) autocommit is IMPOSSIBLE — any statement sent now would
/// land inside that transaction and be destroyed by its deferred ROLLBACK — so the
/// `CREATE TABLE` statements are handed back in `pending` and `run_batched` puts them in the preamble right AFTER the
/// deferred `ROLLBACK`, each followed by a `COMMIT`, then the `BEGIN`. The position
/// is what makes it commit: a multi-statement simple query runs in one implicit
/// transaction, so a `CREATE` before the `ROLLBACK` would be discarded by it, and one
/// after the `BEGIN` would be destroyed by the NEXT scenario's deferred `ROLLBACK`.
/// Between the two, an explicit `COMMIT` is what makes each table survive on its own.
/// Rendered `IF NOT EXISTS` because a table an earlier scenario already created must
/// not fail the message.
async fn ensure_shared(
    client: &sql::Client,
    scenario: &Scenario,
    created: &mut std::collections::HashSet<String>,
    pending: &mut Vec<String>,
    trailing: sql::Trailing,
) -> Result<(), String> {
    let settled = trailing == sql::Trailing::Nothing;
    for t in &scenario.schema.tables {
        if created.contains(&t.name) {
            continue;
        }
        let ddl = sql::create_table_sql(t);
        if settled {
            client
                .batch_execute(&ddl)
                .await
                .map_err(|e| format!("create {}: {}", t.name, sql::pg_detail(&e)))?;
        } else {
            pending.push(sql::create_table_shared_sql(t));
        }
        created.insert(t.name.clone());
    }
    Ok(())
}

/// Run one scenario on a SHARED connection inside the batch's private schema.
///
/// The tables already exist (created once per batch by `ensure_shared`); this runs
/// only the scenario's own work inside one transaction. Isolation is the
/// transaction, not per-scenario DDL: the scenario seeds rows inside it and the
/// ROLLBACK discards them, so the next scenario sees empty tables.
///
/// THE DEFERRED ROLLBACK: the trailing `ROLLBACK` is NOT sent here. The returned
/// `Trailing::Open` tells the caller the transaction is still in flight; the next
/// scenario's preamble leads with `ROLLBACK;`, so the discard rides a round-trip the
/// batch was already paying (the seed message). That removes one round-trip per
/// scenario. The failure paths are what make this safe: `Fatal` returns
/// `Trailing::Rollback` because it has already sent the ROLLBACK itself, so a
/// mid-scenario failure can never leave its seed rows live for the next scenario.
///
/// Ops run WITHOUT a savepoint while they are reads (select/count cannot mutate,
/// so they cannot abort the transaction). A write op (insert/update/delete) gets a
/// savepoint ONLY because it can raise (UNIQUE/FK/NOT NULL) and a raising
/// statement aborts the whole transaction — the savepoint lets the error-envelope
/// path roll back to the pre-op state and keep going. A write that succeeds pays
/// the savepoint round-trips but keeps the exact per-op isolation the oracle's
/// session model gives.
///
/// Returns the outcome and the connection's new transaction state.
async fn run_batched(
    client: &sql::Client,
    scenario: &Scenario,
    trailing: sql::Trailing,
    pending_ddl: Vec<String>,
) -> (BatchOutcome, sql::Trailing) {
    let sid = || BatchOutcome {
        scenario_id: scenario.scenario_id.clone(),
        outputs: None,
        error: None,
    };
    let sid_err = |msg: String| BatchOutcome {
        scenario_id: scenario.scenario_id.clone(),
        outputs: None,
        error: Some(msg),
    };
    // ONE simple-query message for the whole preamble. Its order is load-bearing:
    //   ROLLBACK; <deferred CREATEs, each with a COMMIT>; BEGIN; <seed INSERTs>
    // A multi-statement simple query runs in ONE implicit transaction, so:
    //   - the deferred discard `ROLLBACK` leads, dropping the previous scenario's
    //     open transaction (the seed rows must not stay live);
    //   - each deferred CREATE then commits with its OWN `COMMIT` before the
    //     `BEGIN` — a CREATE before the ROLLBACK is discarded by it, and one after
    //     the BEGIN would be destroyed by the NEXT scenario's deferred ROLLBACK;
    //   - the `BEGIN` opens this scenario's transaction, which the NEXT scenario's
    //     preamble defers. (Verified by probe: the kept tree's
    //     `CREATE; ROLLBACK; BEGIN` order errors, and a CREATE inside the scenario
    //     transaction vanishes on settle.)
    // Render the seed BEFORE sending anything: a seed we cannot render must not cost
    // the round-trip, and if a transaction was open its ROLLBACK has to be sent.
    let seed = match sql::seed_body(scenario) {
        Ok(s) => s,
        Err(_) => sql::bare_begin(),
    };
    let mut stmts = String::new();
    stmts.push_str(sql::discard_prefix(trailing));
    for ddl in &pending_ddl {
        stmts.push_str(ddl);
        stmts.push_str("; COMMIT;");
    }
    stmts.push_str(&seed);
    if std::env::var("SQLAHYDRATE_DEBUG").is_ok() {
        eprintln!("PREAMBLE_SQL: {stmts}");
    }
    if let Err(e) = client.batch_execute(&stmts).await {
        // The message aborted, so PostgreSQL is out of the transaction already;
        // nothing of ours is in flight.
        return (sid_err(format!("preamble: {}", sql::pg_detail(&e))), sql::Trailing::Rollback);
    }

    let mut outputs = Vec::new();
    for (i, op) in scenario.ops.iter().enumerate() {
        let can_raise = !matches!(op.op.as_str(), "select" | "count");
        if can_raise {
            if let Err(e) = sql::begin_savepoint(client, i).await {
                let mut out = sid();
                out.error = Some(e.to_string());
                return (out, sql::Trailing::Rollback);
            }
        }
        let result = sql::exec_op(client, scenario, op).await;
        match result {
            Ok(value) => {
                if can_raise {
                    if let Err(e) = sql::release_savepoint(client, i).await {
                        let mut out = sid();
                        out.error = Some(e.to_string());
                        return (out, sql::Trailing::Rollback);
                    }
                }
                let s = match canon::canonical_bytes(&value) {
                    Ok(s) => s,
                    Err(e) => {
                        let mut out = sid();
                        out.error = Some(PortError(e.to_string()).to_string());
                        return (out, sql::Trailing::Rollback);
                    }
                };
                outputs.push(s);
            }
            Err(sql::OpError::Envelope(class_name)) => {
                if can_raise {
                    if let Err(e) = sql::rollback_savepoint(client, i).await {
                        let mut out = sid();
                        out.error = Some(e.to_string());
                        return (out, sql::Trailing::Rollback);
                    }
                }
                let env = json!({"error": {"type": class_name}});
                let s = match canon::canonical_bytes(&env) {
                    Ok(s) => s,
                    Err(e) => {
                        let mut out = sid();
                        out.error = Some(PortError(e.to_string()).to_string());
                        return (out, sql::Trailing::Rollback);
                    }
                };
                outputs.push(s);
            }
            Err(sql::OpError::Fatal(e)) => {
                if can_raise {
                    let _ = sql::rollback_savepoint(client, i).await;
                }
                // Settle the transaction NOW (hazard 3): this scenario's rows must
                // not stay live for the next one, and the error path owns the
                // ROLLBACK because it cannot hand an unsettled transaction on.
                let _ = sql::rollback(client).await;
                let mut out = sid();
                out.error = Some(e.to_string());
                return (out, sql::Trailing::Nothing);
            }
        }
    }

    let mut out = sid();
    out.outputs = Some(outputs);
    (out, sql::Trailing::Open)
}

/// Load a scenario from a JSON file. A parse or IO failure is an error, not an
/// exit: the library never calls process::exit.
pub fn load_scenario(path: &str) -> Result<Scenario, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("cannot read {path}: {e}"))?;
    serde_json::from_str(&text).map_err(|e| format!("cannot parse {path}: {e}"))
}

// ---------------------------------------------------------------------------
// C FFI for the CPython extension (sqlahydrate_ext). The extension links this
// crate and calls these `extern "C"` entry points; it owns no Rust logic itself.
// A batch is an opaque pointer; the caller drives one tokio runtime per call.
// ---------------------------------------------------------------------------

/// One scenario's result, returned to C as an owned struct.
#[repr(C)]
pub struct FfiOutcome {
    /// 0 = outputs, 1 = scenario-level error.
    pub kind: i32,
    /// NUL-terminated scenario id.
    pub scenario_id: *mut u8,
    /// NUL-terminated JSON array of canonical strings (kind 0), or the error
    /// message (kind 1). Null when allocation failed.
    pub json: *mut u8,
    pub json_len: usize,
}

/// Opaque batch handle for C. Owns ONE tokio runtime for the batch's whole
/// lifetime: the connection's reactor is bound to the runtime that created it,
/// so a per-call runtime would drop the connection between calls.
pub struct FfiBatch {
    rt: tokio::runtime::Runtime,
    inner: Batch,
}


/// Byte offset of the last `VALUES` keyword in `sql` (ASCII case-insensitive).
fn rfind_values(sql: &str) -> Option<usize> {
    let b = sql.as_bytes();
    (0..b.len().checked_sub(5)?)
        .rev()
        .find(|&i| b[i..i + 6].eq_ignore_ascii_case(b"VALUES"))
}

fn message_envelope(message: &str) -> String {
    json!({ "error": { "message": message } }).to_string()
}

/// Parse an `executemany`'s parameters: a non-empty JSON array of equally long,
/// non-empty arrays, one per placeholder, each holding that parameter's value
/// in every row.
fn parse_columns(columns_json: &str) -> Result<Vec<Vec<serde_json::Value>>, String> {
    let columns: Vec<Vec<serde_json::Value>> = serde_json::from_str(columns_json)
        .map_err(|e| message_envelope(&format!("rows json: {e}")))?;
    let rows = columns.first().map_or(0, Vec::len);
    if rows == 0 {
        return Err(message_envelope("executemany with no rows"));
    }
    if columns.iter().any(|c| c.len() != rows) {
        return Err(message_envelope("executemany rows differ in length"));
    }
    Ok(columns)
}

/// Render an `executemany` as one multi-row statement: the single-row
/// statement's text after `VALUES` is repeated once per row with its `$k`
/// placeholders shifted by the row's offset, and the rows' parameters are
/// flattened in the same order. Returns the statement and its parameters.
fn expand_rows(
    sql: &str,
    columns: Vec<Vec<serde_json::Value>>,
) -> Result<(String, Vec<serde_json::Value>), String> {
    use std::fmt::Write as _;
    let n = columns.len();
    let row_count = columns[0].len();
    let at = rfind_values(sql)
        .ok_or_else(|| message_envelope("executemany batching needs a VALUES clause"))?;
    let head = &sql[..at + 6];
    let row_text = &sql[at + 6..];
    let bytes = row_text.as_bytes();
    let mut pieces: Vec<(&str, usize)> = Vec::new();
    let (mut start, mut i) = (0, 0);
    while i < bytes.len() {
        if bytes[i] == b'$' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 {
                if let Ok(k) = row_text[i + 1..j].parse::<usize>() {
                    pieces.push((&row_text[start..i], k));
                    start = j;
                    i = j;
                    continue;
                }
            }
        }
        i += 1;
    }
    let tail = &row_text[start..];
    let mut out = String::with_capacity(head.len() + row_count * (row_text.len() + 8 * n));
    out.push_str(head);
    for r in 0..row_count {
        if r > 0 {
            out.push_str(", ");
        }
        for &(literal, k) in &pieces {
            out.push_str(literal);
            let _ = write!(out, "${}", k + r * n);
        }
        out.push_str(tail);
    }
    let mut by_column: Vec<_> = columns.into_iter().map(Vec::into_iter).collect();
    let mut params = Vec::with_capacity(row_count * n);
    for _ in 0..row_count {
        params.extend(by_column.iter_mut().filter_map(Iterator::next));
    }
    Ok((out, params))
}

/// The widest INSERT run through `unnest`: a function takes at most 100
/// arguments.
const UNNEST_MAX_COLUMNS: usize = 64;

/// Fewer rows than this run as one multi-row statement: measured at 2 to 5 rows
/// it costs ~4 us less than the array form, and a small row count keeps the
/// number of distinct statements it prepares small.
const UNNEST_MIN_ROWS: usize = 8;

/// The array type `unnest` binds a column's values as, for the column types
/// whose values the engine encodes into an array element faithfully.
fn unnest_array_type(ty: &tokio_postgres::types::Type) -> Option<tokio_postgres::types::Type> {
    use tokio_postgres::types::Type;
    Some(match *ty {
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::TEXT => Type::TEXT_ARRAY,
        Type::VARCHAR => Type::VARCHAR_ARRAY,
        Type::BPCHAR => Type::BPCHAR_ARRAY,
        Type::BOOL => Type::BOOL_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::TIME => Type::TIME_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        Type::JSON => Type::JSON_ARRAY,
        Type::JSONB => Type::JSONB_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        _ => return None,
    })
}

/// Whether `value`, converted for a column of `member` type, is in the form
/// that type's array element encoding writes correctly. Anything else (a
/// number for a text column, a timestamp string the binder could not parse)
/// is left to the per-row statement, whose binder handles the mismatch.
fn unnest_fits(value: &sql::Pg, member: &tokio_postgres::types::Type) -> bool {
    use sql::Pg;
    use tokio_postgres::types::Type;
    if matches!(value, Pg::Null) {
        return true;
    }
    match *member {
        Type::INT2 | Type::INT4 | Type::INT8 => matches!(value, Pg::Int(_)),
        Type::FLOAT4 | Type::FLOAT8 => matches!(value, Pg::Int(_) | Pg::Real(_)),
        Type::NUMERIC => matches!(value, Pg::Int(_) | Pg::Real(_) | Pg::Text(_)),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => matches!(value, Pg::Text(_)),
        Type::BOOL => matches!(value, Pg::Bool(_)),
        Type::TIMESTAMP => matches!(value, Pg::Naive(_)),
        Type::TIMESTAMPTZ => matches!(value, Pg::Tz(_)),
        Type::DATE => matches!(value, Pg::NaiveDate(_)),
        Type::TIME => matches!(value, Pg::NaiveTime(_)),
        Type::UUID => matches!(value, Pg::Uuid(_)),
        Type::JSON | Type::JSONB => matches!(value, Pg::Json(_)),
        Type::BYTEA => matches!(value, Pg::Bytes(_)),
        _ => false,
    }
}

/// Rewrite the single-row `INSERT ... VALUES (<exprs>)[ tail]` as
/// `INSERT ... SELECT <exprs> FROM unnest($1, ..., $n) AS u(c1, ..., cn)[ tail]`
/// with every `$k` in the row's expressions replaced by `u.ck`, so the
/// expressions (casts, functions) evaluate per element exactly as per row.
///
/// None when the statement is not of that shape: the row is not one
/// parenthesised tuple, a `DEFAULT`, comment, backslash or dollar-quote sits
/// in it, a placeholder is missing from it or occurs outside it, or more rows
/// follow.
fn unnest_sql(sql: &str, n: usize) -> Option<String> {
    let at = rfind_values(sql)?;
    let b = sql.as_bytes();
    if at > 0 && (b[at - 1].is_ascii_alphanumeric() || b[at - 1] == b'_') {
        return None;
    }
    let mut i = at + 6;
    while i < b.len() && b[i].is_ascii_whitespace() {
        i += 1;
    }
    if b.get(i) != Some(&b'(') {
        return None;
    }
    i += 1;
    let prefix = &sql[..at];
    if prefix.contains('$') {
        return None;
    }
    let mut exprs = String::with_capacity(sql.len() - at + 4 * n);
    let mut seen = vec![false; n + 1];
    let (mut depth, mut quote, mut word_start) = (1usize, 0u8, usize::MAX);
    let mut copied = i;
    while i < b.len() {
        let c = b[i];
        if quote != 0 {
            if c == quote {
                quote = 0;
            }
            i += 1;
            continue;
        }
        let is_word = c.is_ascii_alphanumeric() || c == b'_';
        if is_word {
            if word_start == usize::MAX {
                word_start = i;
            }
        } else if word_start != usize::MAX {
            if sql[word_start..i].eq_ignore_ascii_case("default") {
                return None;
            }
            word_start = usize::MAX;
        }
        match c {
            b'\'' | b'"' => quote = c,
            b'\\' => return None,
            b'-' if b.get(i + 1) == Some(&b'-') => return None,
            b'/' if b.get(i + 1) == Some(&b'*') => return None,
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            b'$' => {
                let start = i + 1;
                let mut j = start;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                let k: usize = sql[start..j].parse().ok()?;
                if k == 0 || k > n {
                    return None;
                }
                seen[k] = true;
                exprs.push_str(&sql[copied..i]);
                exprs.push_str("u.c");
                exprs.push_str(&sql[start..j]);
                copied = j;
                i = j;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    if depth != 0 || quote != 0 || !seen[1..].iter().all(|&s| s) {
        return None;
    }
    exprs.push_str(&sql[copied..i]);
    let tail = &sql[i + 1..];
    if tail.contains('$') || tail.trim_start().starts_with(',') {
        return None;
    }
    let mut text = String::with_capacity(prefix.len() + exprs.len() + tail.len() + 16 * n + 64);
    text.push_str(prefix);
    text.push_str("SELECT ");
    text.push_str(&exprs);
    text.push_str(" FROM unnest(");
    for k in 1..=n {
        if k > 1 {
            text.push_str(", ");
        }
        text.push('$');
        text.push_str(&k.to_string());
    }
    text.push_str(") AS u(");
    for k in 1..=n {
        if k > 1 {
            text.push_str(", ");
        }
        text.push('c');
        text.push_str(&k.to_string());
    }
    text.push(')');
    if !tail.trim().is_empty() {
        text.push_str(" WHERE true");
    }
    text.push_str(tail);
    Some(text)
}

/// What an `executemany` INSERT of one statement text is run as once its `unnest`
/// form is prepared: the statement, and how each column's JSON values are written
/// as its array parameter (`None`: a column of a type `unnest::encode` does not
/// know, the general conversion does it).
struct UnnestPlan {
    statement: sio::Statement,
    kinds: Option<Vec<unnest::ColKind>>,
    oids: Vec<u32>,
}

/// For each `$k` of `sql` (k = 1..=n) whether every occurrence is followed by an
/// explicit `::` cast, so that a `text` value can stand in for it.
fn placeholder_casts(sql: &str, n: usize) -> Vec<bool> {
    let b = sql.as_bytes();
    let mut seen = vec![false; n];
    let mut cast = vec![true; n];
    let (mut i, mut quote) = (0, 0u8);
    while i < b.len() {
        let c = b[i];
        if quote != 0 {
            if c == quote {
                quote = 0;
            }
        } else if c == b'\'' || c == b'"' {
            quote = c;
        } else if c == b'$' {
            let mut j = i + 1;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            if let Ok(k) = sql[i + 1..j].parse::<usize>() {
                if (1..=n).contains(&k) {
                    seen[k - 1] = true;
                    cast[k - 1] &= b[j..].starts_with(b"::");
                }
            }
            i = j;
            continue;
        }
        i += 1;
    }
    cast.iter().zip(&seen).map(|(&c, &s)| c && s).collect()
}

/// The highest `$n` of `sql` (0 for none): the column count an `unnest` form of it needs.
fn placeholder_max(sql: &str) -> usize {
    let b = sql.as_bytes();
    let (mut max, mut i) = (0usize, 0);
    while i < b.len() {
        if b[i] == b'$' {
            let start = i + 1;
            let mut j = start;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            if let Ok(k) = sql[start..j].parse::<usize>() {
                max = max.max(k);
            }
            i = j.max(i + 1);
        } else {
            i += 1;
        }
    }
    max
}

/// The `unnest` form of the single-row `sql` with `n` placeholders, prepared and
/// cached, or None when there is none (the statement is not of that shape, or a
/// placeholder has a type no array form carries). Columns of types with an array
/// type bind as arrays of them; an enum or array placeholder that the statement
/// casts explicitly binds as `text[]` (the cast turns the text back).
async fn unnest_plan(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    n: usize,
) -> Result<Option<std::rc::Rc<UnnestPlan>>, String> {
    use tokio_postgres::types::{Kind, Type};
    if let Some(entry) = cache.unnest.get(sql) {
        return Ok(entry.clone());
    }
    let Some(text) = unnest_sql(sql, n) else {
        // a statement no `unnest` form fits stays refused; one refused only for the
        // column count of this call (a caller's mistake) must not poison the later,
        // correct calls
        if unnest_sql(sql, placeholder_max(sql)).is_none() {
            cache.unnest.insert(sql.to_string(), None);
        }
        return Ok(None);
    };
    let single = match cache.get(sql) {
        Some(cached) => cached.clone(),
        None => match client.prepare(sql).await {
            Ok(s) => {
                cache.put(sql, s.clone());
                s
            }
            Err(e) => return Err(error_envelope(&e)),
        },
    };
    let casts = placeholder_casts(sql, n);
    let mut arrays = Vec::with_capacity(n);
    let mut kinds = Some(Vec::with_capacity(n));
    for (k, ty) in single.params().iter().enumerate() {
        let carrier = if casts.get(k) == Some(&true) {
            match ty.kind() {
                Kind::Enum(_) => Some(unnest::ColKind::Carrier),
                Kind::Array(_) => Some(unnest::ColKind::CarrierArray),
                _ => None,
            }
        } else {
            None
        };
        let (array, kind) = match (unnest_array_type(ty), carrier) {
            (Some(array), _) => (array, unnest::native_kind(ty)),
            (None, Some(kind)) => (Type::TEXT_ARRAY, Some(kind)),
            (None, None) => {
                cache.unnest.insert(sql.to_string(), None);
                return Ok(None);
            }
        };
        arrays.push(array);
        kinds = match (kinds, kind) {
            (Some(mut all), Some(kind)) => {
                all.push(kind);
                Some(all)
            }
            _ => None,
        };
    }
    if arrays.len() != n {
        return Ok(None);
    }
    let statement = match client.prepare_typed(&text, &arrays).await {
        Ok(s) => s,
        Err(e) => return Err(error_envelope(&e)),
    };
    let oids = statement
        .params()
        .iter()
        .map(|array| match array.kind() {
            Kind::Array(member) => member.oid(),
            _ => array.oid(),
        })
        .collect();
    let plan = std::rc::Rc::new(UnnestPlan {
        statement,
        kinds,
        oids,
    });
    cache.unnest.insert(sql.to_string(), Some(plan.clone()));
    Ok(Some(plan))
}

/// `unnest_insert` for the common case, run straight from the JSON text of the
/// rows: when the `unnest` form is already prepared and every column's values are in
/// the form of its type (`unnest::encode`), the arrays are written without any
/// intermediate value. None otherwise: `unnest_insert` decides then.
fn unnest_fast(
    cache: &StmtCache,
    sql: &str,
    params_json: &str,
) -> Option<(sio::Statement, Vec<sql::TypedPg>)> {
    let rows = unnest::first_column_len(params_json)?;
    if rows < UNNEST_MIN_ROWS {
        return None;
    }
    let plan = cache.unnest.get(sql)?.as_ref()?;
    let kinds = plan.kinds.as_ref()?;
    let encoded = unnest::encode(params_json, kinds, &plan.oids, rows)?;
    let declared = plan.statement.params();
    let typed = encoded
        .into_iter()
        .zip(declared)
        .map(|(bytes, array)| sql::TypedPg {
            value: sql::Pg::Encoded(bytes),
            declared: Some(array.clone()),
        })
        .collect();
    Some((plan.statement.clone(), typed))
}

/// Run an `executemany` INSERT as ONE statement of a fixed shape,
/// `INSERT ... SELECT * FROM unnest($1, ..., $n)`, with each column's values
/// bound as one array. The statement text does not depend on the row count, so
/// it is prepared once per connection (the multi-row form needs a new Parse for
/// every distinct row count, and the server parses a statement of thousands of
/// placeholders), and the Bind carries n arrays rather than rows x n values.
///
/// Returns the prepared statement and its parameters, or None when the
/// statement or the values are not of the supported shape (the caller then
/// renders the multi-row statement). An error is the envelope of a failed
/// prepare, which the caller returns as the statement's error.
async fn unnest_insert(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    columns: &[Vec<serde_json::Value>],
) -> Result<Option<(sio::Statement, Vec<sql::TypedPg>)>, String> {
    let n = columns.len();
    if n > UNNEST_MAX_COLUMNS || columns[0].len() < UNNEST_MIN_ROWS {
        return Ok(None);
    }
    let Some(plan) = unnest_plan(client, cache, sql, n).await? else {
        return Ok(None);
    };
    let statement = plan.statement.clone();
    let arrays = statement.params();
    let members: Vec<tokio_postgres::types::Type> = arrays
        .iter()
        .filter_map(|ty| match ty.kind() {
            tokio_postgres::types::Kind::Array(member) => Some(member.clone()),
            _ => None,
        })
        .collect();
    if members.len() != n {
        return Ok(None);
    }
    let mut typed = Vec::with_capacity(n);
    for ((values, member), array) in columns.iter().zip(&members).zip(arrays) {
        let mut column = Vec::with_capacity(values.len());
        for value in values {
            let pg = sql::json_to_pg_typed(value, Some(member)).value;
            if !unnest_fits(&pg, member) {
                return Ok(None);
            }
            column.push(pg);
        }
        typed.push(sql::TypedPg {
            value: sql::Pg::Array(column),
            declared: Some(array.clone()),
        });
    }
    Ok(Some((statement, typed)))
}

/// Decode the statement and parameter C strings the exec entry points take.
///
/// # Safety
///
/// As `ffi_conn_exec_query`.
unsafe fn statement_args(
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
) -> Result<(String, String), &'static str> {
    let sql = unsafe { std::ffi::CStr::from_ptr(sql_ptr as *const std::os::raw::c_char) };
    let sql = match sql.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return Err("{\"error\":{\"message\":\"sql is not valid UTF-8\"}}"),
    };
    let params_json = if params_json_ptr.is_null() {
        String::from("[]")
    } else {
        let p = unsafe { std::ffi::CStr::from_ptr(params_json_ptr as *const std::os::raw::c_char) };
        match p.to_str() {
            Ok(s) => s.to_string(),
            Err(_) => return Err("{\"error\":{\"message\":\"params is not valid UTF-8\"}}"),
        }
    };
    Ok((sql, params_json))
}

/// What a deferred statement returns in place of its envelope (see `Fetched`).
const DEFERRED_ENVELOPE: &str = "{\"deferred\":true}";

/// When the caller says other statements are waiting for its thread, results of
/// at least this many cells (rows x columns) are rendered by `ffi_conn_finish`,
/// which the caller runs on a worker thread. Below it the render (~60 ns a cell)
/// costs less than the thread hop it would pay.
const DEFER_CELLS: usize = 1000;

/// The blocking transport of a connection the engine reads itself.
enum Socket {
    Tcp(std::net::TcpStream),
    Unix(std::os::unix::net::UnixStream),
}

impl Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        use std::io::Read as _;
        match self {
            Socket::Tcp(s) => s.read(buf),
            Socket::Unix(s) => s.read(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        use std::io::Write as _;
        match self {
            Socket::Tcp(s) => s.write_all(buf),
            Socket::Unix(s) => s.write_all(buf),
        }
    }
}

type PendingStatement = Pin<Box<dyn Future<Output = (Rich, StmtCache)>>>;

/// Opaque plain-connection handle for C: one sans-IO protocol core (`sio`) and
/// the statement logic over it, with NO private schema. This is the DBAPI shape:
/// the caller owns its schema, transactions and session state. The batch handle
/// (`FfiBatch`) is the scenario engine's shape (private schema, shared tables);
/// this one is for applications.
///
/// Two ways to run it. A caller that owns the socket (the asyncio driver, on its
/// event loop's transport) calls `ffi_conn_open`, connects to `ffi_conn_target`,
/// and shuttles bytes: `ffi_conn_out` to write, `ffi_conn_feed` with what it
/// reads, `ffi_conn_submit` for a statement and `ffi_conn_result` for its
/// envelope. A blocking caller (`ffi_conn_connect`) leaves the socket to the
/// engine, and `ffi_conn_exec_query` returns when the statement has.
pub struct FfiConn {
    client: sio::Client,
    cache: StmtCache,
    /// The statement `ffi_conn_submit` started: it owns the statement cache
    /// while it runs (and returns it with the result).
    pending: Option<PendingStatement>,
    /// A finished statement's rows the caller renders with `ffi_conn_finish`.
    deferred: Option<Fetched>,
    /// A finished statement's envelope the caller has not taken yet.
    result: Option<String>,
    /// The bytes `ffi_conn_out` last handed out, kept alive for the caller.
    out: bytes::Bytes,
    /// The envelope `ffi_conn_result` last handed out, kept alive for the caller.
    hold: String,
    config: sio::ConnConfig,
    socket: Option<Socket>,
    read_buf: Vec<u8>,
    /// The `find_json` specs this connection has parsed, by their text.
    specs: std::collections::HashMap<String, std::rc::Rc<jsonout::Spec>>,
}

/// What `ffi_conn_feed`, `ffi_conn_submit` and `ffi_conn_eof` return, as bits:
/// a result is ready (`ffi_conn_result`), the session is up, bytes are waiting
/// to be written (`ffi_conn_out`), the connection has failed.
const ST_RESULT: i32 = 1;
const ST_READY: i32 = 2;
const ST_OUT: i32 = 4;
const ST_FAILED: i32 = 8;

/// The connection's status bits.
///
/// The functions the event loop thread may call while a worker thread runs
/// `ffi_conn_finish` on the same handle (`ffi_conn_feed`, `_eof`, `_terminate`,
/// `_out`, `_failure`, and this and `conn_step` under them) take the handle as a
/// raw pointer and touch fields through it: a `&mut FfiConn` over the whole struct
/// would alias the fields `ffi_conn_finish` writes (`hold`, `deferred`), which is
/// undefined behaviour even though no field is used by both threads.
///
/// # Safety
///
/// `conn` must point to a live `FfiConn`.
unsafe fn conn_status(conn: *const FfiConn) -> i32 {
    let core = unsafe { (*conn).client.core().borrow() };
    i32::from(unsafe { (*conn).result.is_some() }) * ST_RESULT
        + i32::from(core.is_ready()) * ST_READY
        + i32::from(core.has_out()) * ST_OUT
        + i32::from(core.failure().is_some()) * ST_FAILED
}

/// Poll the running statement once (its futures never register wakers: the
/// caller calls this again whenever it fed the core something) and report the
/// connection's status.
///
/// # Safety
///
/// `conn` must point to a live `FfiConn`; see `conn_status`.
unsafe fn conn_step(conn: *mut FfiConn) -> i32 {
    if let Some(statement) = unsafe { (*conn).pending.as_mut() } {
        let waker = futures_util::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        if let std::task::Poll::Ready((rich, cache)) = statement.as_mut().poll(&mut cx) {
            unsafe {
                (*conn).pending = None;
                (*conn).cache = cache;
                (*conn).result = Some(match rich {
                    Rich::Done(envelope) => envelope,
                    Rich::Deferred(rows) => {
                        (*conn).deferred = Some(rows);
                        String::from(DEFERRED_ENVELOPE)
                    }
                });
            }
        }
    }
    unsafe { conn_status(conn) }
}

/// Decode the DSN and startup-parameter C strings the connect entry points take.
///
/// # Safety
///
/// `dsn` must be a NUL-terminated string; `params_json` null or a NUL-terminated
/// JSON array of `[name, value]` string pairs.
unsafe fn connect_args(
    dsn: *const u8,
    params_json: *const u8,
) -> Result<(String, Vec<(String, String)>), String> {
    let dsn = unsafe { std::ffi::CStr::from_ptr(dsn as *const std::os::raw::c_char) };
    let dsn = dsn
        .to_str()
        .map_err(|_| "dsn is not valid UTF-8".to_string())?
        .to_string();
    if params_json.is_null() {
        return Ok((dsn, Vec::new()));
    }
    let p = unsafe { std::ffi::CStr::from_ptr(params_json as *const std::os::raw::c_char) };
    let p = p
        .to_str()
        .map_err(|_| "params is not valid UTF-8".to_string())?;
    let pairs = serde_json::from_str::<Vec<[String; 2]>>(p)
        .map_err(|e| format!("params json: {e}"))?;
    Ok((dsn, pairs.into_iter().map(|[k, v]| (k, v)).collect()))
}

/// The connection option the driver passes next to the startup parameters (in the
/// `params_json` pairs of `ffi_conn_open` / `ffi_conn_connect`): libpq's `require_auth`.
/// It is not a DSN parameter here: the DSN parser of tokio-postgres does not know it.
const REQUIRE_AUTH: &str = "require_auth";

fn new_conn(dsn: &str, params: &[(String, String)]) -> Result<FfiConn, String> {
    let mut require_auth = sio::AuthPolicy::default();
    let mut param_refs: Vec<(&str, &str)> = Vec::new();
    for (key, value) in params {
        if key == REQUIRE_AUTH {
            require_auth = sio::AuthPolicy::parse(value)?;
        } else {
            param_refs.push((key.as_str(), value.as_str()));
        }
    }
    let config = sql::build_config(dsn, &param_refs).map_err(|e| format!("connect: {e}"))?;
    let mut config = sio::ConnConfig::from_config(&config)?;
    config.require_auth = require_auth;
    let core = sio::Core::new(&config);
    Ok(FfiConn {
        client: sio::Client::new(core),
        cache: StmtCache::new(),
        pending: None,
        deferred: None,
        result: None,
        out: bytes::Bytes::new(),
        hold: String::new(),
        config,
        socket: None,
        read_buf: vec![0u8; 65536],
        specs: std::collections::HashMap::new(),
    })
}

/// Open a connection whose socket the caller owns. No I/O happens here: connect
/// to what `ffi_conn_target` names, write what `ffi_conn_out` returns, and feed
/// the replies to `ffi_conn_feed` until the status has the session-up bit.
/// Returns null with `*err` set on a bad DSN: a NUL-terminated error envelope
/// `{"error":{"message","sqlstate"}}` (`connect_failure`). Free with `ffi_conn_free`.
///
/// # Safety
///
/// As `connect_args`; `err` must be a writable `*mut *mut u8`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_open(
    dsn: *const u8,
    params_json: *const u8,
    err: *mut *mut u8,
) -> *mut FfiConn {
    let opened = unsafe { connect_args(dsn, params_json) }
        .and_then(|(dsn, params)| new_conn(&dsn, &params));
    match opened {
        Ok(conn) => Box::into_raw(Box::new(conn)),
        Err(message) => {
            unsafe { *err = cstring(&connect_failure("", None, &message)) };
            std::ptr::null_mut()
        }
    }
}

/// Where `ffi_conn_open`'s caller connects, as JSON: `targets`, the servers to
/// try in order, each `{"host","port"}` or `{"unix"}` (a socket path), then
/// `connect_timeout_ms`, `tcp_user_timeout_ms` and
/// `keepalive` (`{"idle","interval","retries"}`, seconds) when set. Free the
/// string with `ffi_free_string`.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_target(handle: *mut FfiConn) -> *mut u8 {
    let config = unsafe { &(*handle).config };
    let targets: Vec<serde_json::Value> = config
        .targets
        .iter()
        .map(|(host, port)| match host {
            sio::Host::Tcp(host) => json!({ "host": host, "port": port }),
            sio::Host::Unix(dir) => {
                let path = dir.join(format!(".s.PGSQL.{port}"));
                json!({ "unix": path.to_string_lossy() })
            }
        })
        .collect();
    let mut target = json!({ "targets": targets });
    if let Some(t) = config.connect_timeout {
        target["connect_timeout_ms"] = json!(t.as_millis());
    }
    if let Some(t) = config.tcp_user_timeout {
        target["tcp_user_timeout_ms"] = json!(t.as_millis());
    }
    if let Some(k) = &config.keepalive {
        target["keepalive"] = json!({
            "idle": k.idle.as_secs(),
            "interval": k.interval.map(|i| i.as_secs()),
            "retries": k.retries,
        });
    }
    cstring(&target.to_string())
}

/// The notices the server sent since the last call (`NOTICE`, `WARNING`, ...)
/// as a JSON array of libpq-formatted strings, oldest first; null when there
/// are none. Free the string with `ffi_free_string`.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_take_notices(handle: *mut FfiConn) -> *mut u8 {
    let notices = unsafe { (*handle).client.core().borrow_mut().take_notices() };
    if notices.is_empty() {
        return std::ptr::null_mut();
    }
    cstring(&json!(notices).to_string())
}

/// Hand the engine bytes read from the socket. Returns the status bits (see
/// `ST_RESULT`).
///
/// # Safety
///
/// `handle` must be a live `FfiConn`; `data` must point to `len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_feed(handle: *mut FfiConn, data: *const u8, len: usize) -> i32 {
    let bytes: &[u8] = if data.is_null() || len == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, len) }
    };
    unsafe { (*handle).client.core().borrow_mut().feed(bytes) };
    unsafe { conn_step(handle) }
}

/// The socket closed (or broke): everything in flight fails. Returns the status.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_eof(handle: *mut FfiConn) -> i32 {
    unsafe { (*handle).client.core().borrow_mut().on_eof() };
    unsafe { conn_step(handle) }
}

/// Queue the message that ends the session. Returns the status.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_terminate(handle: *mut FfiConn) -> i32 {
    unsafe { (*handle).client.core().borrow_mut().terminate() };
    unsafe { conn_status(handle) }
}

/// The bytes to write to the socket now, or null when there are none; `*len` is
/// their length. They stay valid until the next call on the handle.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`; `len` writable.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_out(handle: *mut FfiConn, len: *mut usize) -> *const u8 {
    unsafe { (*handle).out = (*handle).client.core().borrow_mut().take_out() };
    let out = unsafe { &(*handle).out };
    unsafe { *len = out.len() };
    if out.is_empty() {
        std::ptr::null()
    } else {
        out.as_ptr()
    }
}

/// A finished statement's result envelope (see `ffi_conn_exec_query`) as a
/// pointer and `*len` bytes (not NUL-terminated, not copied: they stay valid
/// until the next call on the handle), or null with `*len` 0 when there is none.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`; `len` writable.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_result(handle: *mut FfiConn, len: *mut usize) -> *const u8 {
    let conn = unsafe { &mut *handle };
    match conn.result.take() {
        Some(envelope) => {
            conn.hold = envelope;
            unsafe { *len = conn.hold.len() };
            conn.hold.as_ptr()
        }
        None => {
            unsafe { *len = 0 };
            std::ptr::null()
        }
    }
}

/// Why the connection failed, as an error envelope `{"error":{"message","sqlstate",...}}`
/// (see `error_body`: the server's SQLSTATE, severity, detail and hint when it sent an
/// ErrorResponse), or null while it has not. The caller frees it with
/// `ffi_free_string`.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_failure(handle: *mut FfiConn) -> *mut u8 {
    let core = unsafe { (*handle).client.core().borrow() };
    match core.failure() {
        Some(error) => cstring(&error_envelope(error)),
        None => std::ptr::null_mut(),
    }
}

/// The status byte of the last ReadyForQuery the server sent: `I` (73) idle, `T` (84) in
/// a transaction block, `E` (69) in a failed one. The caller reads it after a statement
/// that carried `begin` failed, to learn whether the `BEGIN` ever went out.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_txn_status(handle: *mut FfiConn) -> i32 {
    if handle.is_null() {
        return 0;
    }
    i32::from(unsafe { (*handle).client.txn_status() })
}

/// Start a statement without blocking: its request is queued for `ffi_conn_out`
/// and the statement runs as the replies are fed in. Returns the status bits; the
/// envelope comes from `ffi_conn_result` once the result bit is set. Only one
/// statement is in flight per connection: the caller waits for (or abandons and
/// drains) the previous one first. When `begin` is nonzero `BEGIN` goes down the
/// wire in the same pipeline as the statement. With `many` the statement is an
/// `executemany`'s (see `ffi_conn_exec_many`). A nonzero `defer` says other
/// statements wait for this thread: a large result is then left to
/// `ffi_conn_finish`, which the caller runs on a worker thread.
///
/// # Safety
///
/// As `ffi_conn_exec_query`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    begin: i32,
    many: i32,
    defer: i32,
) -> i32 {
    unsafe { start_statement(handle, sql_ptr, params_json_ptr, begin, many, defer, 0) }
}

/// The status bit of `ffi_conn_submit_io` and `ffi_conn_feed_io`: the result is
/// the deferred marker; render it with `ffi_conn_finish` (as with `ffi_conn_submit`).
const ST_DEFERRED: i32 = 16;

/// `ffi_conn_submit`, `ffi_conn_out` and `ffi_conn_result` in one call. `flags`:
/// bit 0 `begin`, bit 1 `many`, bit 2 `defer`. `io` is eight `usize` the caller
/// owns. In: `io[4]`, `io[5]` an address and capacity the envelope is copied to
/// when it fits (the caller reads it there, no pointer into the engine); `io[6]`
/// the columns signature the caller already knows, or 0 (see
/// `wire::Envelope::with_known`). Out: when `fd` is not negative the request bytes
/// are written to that socket here (non-blocking, as far as the socket takes
/// them) and `io[0]` (pointer), `io[1]` (length) is what is left for the caller
/// to write; the `ST_OUT` bit is set exactly when `io[1]` is not zero. When the
/// result bit is set `io[2]` is the envelope's length and `io[3]` its pointer in
/// the engine (as `ffi_conn_result` gives it, valid until the next call on the
/// handle) or 0 when it was copied to `io[4]`. `ST_DEFERRED` marks the deferred
/// marker envelope (the rows are for `ffi_conn_finish`).
///
/// # Safety
///
/// As `ffi_conn_submit`; `io` must point to eight `usize`, `io[4]` to `io[5]`
/// writable bytes; `fd` must be negative or an open socket nothing else is
/// writing to at this moment.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_io(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    flags: i32,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let status = unsafe {
        start_statement(
            handle,
            sql_ptr,
            params_json_ptr,
            flags & 1,
            (flags >> 1) & 1,
            (flags >> 2) & 1,
            *io.add(6) as u64,
        )
    };
    unsafe { report_io(handle, status, fd, io) }
}

/// `ffi_conn_feed`, then what `ffi_conn_submit_io` reports (`len` is an `i32`: the
/// caller passes it without a declared signature; a null `data` or a `len` that is
/// not positive feeds nothing).
///
/// # Safety
///
/// As `ffi_conn_feed` and `ffi_conn_submit_io`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_feed_io(
    handle: *mut FfiConn,
    data: *const u8,
    len: i32,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let bytes: &[u8] = if data.is_null() || len <= 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(data, len as usize) }
    };
    unsafe { (*handle).client.core().borrow_mut().feed(bytes) };
    let status = unsafe { conn_step(handle) };
    unsafe { report_io(handle, status, fd, io) }
}

/// The part of `ffi_conn_submit_io` and `ffi_conn_feed_io` after the engine ran:
/// hand the request bytes to the socket and the result to the caller.
///
/// # Safety
///
/// As `ffi_conn_submit_io`.
unsafe fn report_io(handle: *mut FfiConn, mut status: i32, fd: i32, io: *mut usize) -> i32 {
    unsafe {
        *io.add(1) = 0;
        *io.add(2) = 0;
        *io.add(3) = 0;
    }
    if status & ST_OUT != 0 {
        unsafe { (*handle).out = (*handle).client.core().borrow_mut().take_out() };
        let out = unsafe { &(*handle).out };
        let mut sent = 0usize;
        if fd >= 0 {
            while sent < out.len() {
                let n = unsafe {
                    libc::send(
                        fd,
                        out.as_ptr().add(sent) as *const std::os::raw::c_void,
                        out.len() - sent,
                        libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                    )
                };
                if n > 0 {
                    sent += n as usize;
                } else if n < 0
                    && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                {
                    continue;
                } else {
                    break;
                }
            }
        }
        if sent == out.len() {
            status &= !ST_OUT;
        } else {
            unsafe {
                *io = out.as_ptr().add(sent) as usize;
                *io.add(1) = out.len() - sent;
            }
        }
    }
    if status & ST_RESULT != 0 {
        let conn = unsafe { &mut *handle };
        if let Some(envelope) = conn.result.take() {
            if conn.deferred.is_some() {
                status |= ST_DEFERRED;
            }
            let (dest, capacity) = unsafe { (*io.add(4) as *mut u8, *io.add(5)) };
            unsafe { *io.add(2) = envelope.len() };
            if status & ST_DEFERRED == 0 && envelope.len() <= capacity {
                unsafe { std::ptr::copy_nonoverlapping(envelope.as_ptr(), dest, envelope.len()) };
            } else {
                conn.hold = envelope;
                unsafe { *io.add(3) = conn.hold.as_ptr() as usize };
            }
        }
    }
    status
}

/// The body of `ffi_conn_submit`. `known` is the columns signature the caller
/// already has (0 for none).
///
/// # Safety
///
/// As `ffi_conn_exec_query`.
unsafe fn start_statement(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    begin: i32,
    many: i32,
    defer: i32,
    known: u64,
) -> i32 {
    let conn = unsafe { &mut *handle };
    let (sql, params_json) = match unsafe { statement_args(sql_ptr, params_json_ptr) } {
        Ok(args) => args,
        Err(envelope) => {
            conn.result = Some(envelope.to_string());
            return unsafe { conn_status(conn) };
        }
    };
    if conn.pending.is_some() {
        conn.result = Some(message_envelope("a statement is already in flight"));
        return unsafe { conn_status(conn) };
    }
    conn.deferred = None;
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    cache.known_sig = known;
    let defer_cells = if defer != 0 { DEFER_CELLS } else { usize::MAX };
    conn.pending = Some(Box::pin(async move {
        let result = exec_begin_deferrable(
            &client,
            &mut cache,
            &sql,
            &params_json,
            defer_cells,
            begin != 0,
            many != 0,
            None,
        )
        .await;
        cache.known_sig = 0;
        (result, cache)
    }));
    unsafe { conn_step(conn) }
}

/// The spec `spec_ptr` names (a NUL-terminated JSON text, see `jsonout::Spec`),
/// parsed once per connection.
unsafe fn json_spec(
    conn: &mut FfiConn,
    spec_ptr: *const u8,
) -> Result<std::rc::Rc<jsonout::Spec>, String> {
    let text = unsafe { std::ffi::CStr::from_ptr(spec_ptr as *const std::os::raw::c_char) }
        .to_str()
        .map_err(|_| message_envelope("spec is not valid UTF-8"))?;
    if let Some(spec) = conn.specs.get(text) {
        return Ok(spec.clone());
    }
    let spec = jsonout::Spec::parse(text).map_err(|e| message_envelope(&e))?;
    let spec = std::rc::Rc::new(spec);
    if conn.specs.len() >= 256 {
        conn.specs.clear();
    }
    conn.specs.insert(text.to_string(), spec.clone());
    Ok(spec)
}

/// `ffi_conn_submit` for `find_json`: the result is not the envelope but the final
/// JSON array of the rows rendered by `spec` (see `jsonout`), which starts with `[`.
/// An error comes back as the usual `{"error":...}` envelope, and a result the
/// renderer does not cover as `{"json_unsupported":true}` (the caller then runs the
/// general path). The reply is fed and reported as any statement's.
///
/// # Safety
///
/// As `ffi_conn_submit`; `spec_ptr` a NUL-terminated JSON text.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_json(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    begin: i32,
    spec_ptr: *const u8,
) -> i32 {
    unsafe { start_json(handle, sql_ptr, params_json_ptr, begin, spec_ptr) }
}

/// `ffi_conn_submit_json` with the combined call's reporting (see
/// `ffi_conn_submit_io`; `io[6]` is not read: a JSON result has no columns to omit).
///
/// # Safety
///
/// As `ffi_conn_submit_json` and `ffi_conn_submit_io`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_json_io(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    begin: i32,
    spec_ptr: *const u8,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let status = unsafe { start_json(handle, sql_ptr, params_json_ptr, begin, spec_ptr) };
    unsafe { report_io(handle, status, fd, io) }
}

/// The body of `ffi_conn_submit_json`.
///
/// # Safety
///
/// As `ffi_conn_submit_json`.
unsafe fn start_json(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    begin: i32,
    spec_ptr: *const u8,
) -> i32 {
    let conn = unsafe { &mut *handle };
    let (sql, params_json) = match unsafe { statement_args(sql_ptr, params_json_ptr) } {
        Ok(args) => args,
        Err(envelope) => {
            conn.result = Some(envelope.to_string());
            return unsafe { conn_status(conn) };
        }
    };
    let spec = match unsafe { json_spec(conn, spec_ptr) } {
        Ok(spec) => spec,
        Err(envelope) => {
            conn.result = Some(envelope);
            return unsafe { conn_status(conn) };
        }
    };
    if spec.len() != 1 {
        conn.result = Some(message_envelope("find_json needs a one-node spec"));
        return unsafe { conn_status(conn) };
    }
    if conn.pending.is_some() {
        conn.result = Some(message_envelope("a statement is already in flight"));
        return unsafe { conn_status(conn) };
    }
    conn.deferred = None;
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    cache.known_sig = 0;
    conn.pending = Some(Box::pin(async move {
        let result = exec_begin_deferrable(
            &client,
            &mut cache,
            &sql,
            &params_json,
            usize::MAX,
            begin != 0,
            false,
            Some(spec),
        )
        .await;
        (result, cache)
    }));
    unsafe { conn_step(conn) }
}

/// `ffi_conn_submit_pipeline` for `find_json`: the flight's statements are rendered
/// and assembled by `spec` (one node per statement, root first); see
/// `ffi_conn_submit_json` for the result.
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline`; `spec_ptr` a NUL-terminated JSON text.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_pipeline_json(
    handle: *mut FfiConn,
    payload: *const u8,
    begin: i32,
    spec_ptr: *const u8,
) -> i32 {
    unsafe { start_pipeline_json(handle, payload, begin, spec_ptr) }
}

/// `ffi_conn_submit_pipeline_json` with the combined call's reporting (see
/// `ffi_conn_submit_io`; `io[6]` is not read).
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline_json` and `ffi_conn_submit_io`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_pipeline_json_io(
    handle: *mut FfiConn,
    payload: *const u8,
    begin: i32,
    spec_ptr: *const u8,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let status = unsafe { start_pipeline_json(handle, payload, begin, spec_ptr) };
    unsafe { report_io(handle, status, fd, io) }
}

/// The body of `ffi_conn_submit_pipeline_json`.
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline_json`.
unsafe fn start_pipeline_json(
    handle: *mut FfiConn,
    payload: *const u8,
    begin: i32,
    spec_ptr: *const u8,
) -> i32 {
    let conn = unsafe { &mut *handle };
    let statements = unsafe { std::ffi::CStr::from_ptr(payload as *const std::os::raw::c_char) }
        .to_str()
        .map_err(|_| message_envelope("pipeline is not valid UTF-8"))
        .and_then(pipeline_statements);
    let (statements, _) = match statements {
        Ok(parsed) => parsed,
        Err(envelope) => {
            conn.result = Some(envelope);
            return unsafe { conn_status(conn) };
        }
    };
    let spec = match unsafe { json_spec(conn, spec_ptr) } {
        Ok(spec) => spec,
        Err(envelope) => {
            conn.result = Some(envelope);
            return unsafe { conn_status(conn) };
        }
    };
    if spec.len() != statements.len() {
        conn.result = Some(message_envelope("spec and pipeline differ in length"));
        return unsafe { conn_status(conn) };
    }
    if conn.pending.is_some() {
        conn.result = Some(message_envelope("a statement is already in flight"));
        return unsafe { conn_status(conn) };
    }
    conn.deferred = None;
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    cache.pipeline_known = Vec::new();
    conn.pending = Some(Box::pin(async move {
        let envelope =
            run_pipeline_begin(&client, &mut cache, &statements, begin != 0, Some(&spec)).await;
        (Rich::Done(envelope), cache)
    }));
    unsafe { conn_step(conn) }
}

/// Start a pipeline without blocking, as `ffi_conn_submit` starts a statement:
/// `payload` is a JSON array of `[sql, params]` pairs (`params` an array or
/// null; placeholders already `$n`). The statements are sent back to back with
/// one Sync and answered after one round trip; the envelope (see `run_pipeline`)
/// carries every statement's result or error. With `begin` nonzero `BEGIN`
/// goes down the wire in the same flight.
///
/// # Safety
///
/// `handle` must be a live `FfiConn`; `payload` a NUL-terminated UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_pipeline(
    handle: *mut FfiConn,
    payload: *const u8,
    begin: i32,
) -> i32 {
    unsafe { start_pipeline(handle, payload, begin) }
}

/// `ffi_conn_submit_pipeline` with the combined call's reporting (see
/// `ffi_conn_submit_io`; `io[6]` is not read).
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline` and `ffi_conn_submit_io`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_pipeline_io(
    handle: *mut FfiConn,
    payload: *const u8,
    begin: i32,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let status = unsafe { start_pipeline(handle, payload, begin) };
    unsafe { report_io(handle, status, fd, io) }
}

/// The body of `ffi_conn_submit_pipeline`.
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline`.
unsafe fn start_pipeline(handle: *mut FfiConn, payload: *const u8, begin: i32) -> i32 {
    let conn = unsafe { &mut *handle };
    let statements = unsafe { std::ffi::CStr::from_ptr(payload as *const std::os::raw::c_char) }
        .to_str()
        .map_err(|_| message_envelope("pipeline is not valid UTF-8"))
        .and_then(pipeline_statements);
    let (statements, known) = match statements {
        Ok(parsed) => parsed,
        Err(envelope) => {
            conn.result = Some(envelope);
            return unsafe { conn_status(conn) };
        }
    };
    if conn.pending.is_some() {
        conn.result = Some(message_envelope("a statement is already in flight"));
        return unsafe { conn_status(conn) };
    }
    conn.deferred = None;
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    cache.pipeline_known = known;
    conn.pending = Some(Box::pin(async move {
        let envelope =
            run_pipeline_begin(&client, &mut cache, &statements, begin != 0, None).await;
        cache.pipeline_known = Vec::new();
        (Rich::Done(envelope), cache)
    }));
    unsafe { conn_step(conn) }
}

/// Start independent statements without blocking, as `ffi_conn_submit_pipeline`
/// does, but every statement has its own Sync: each is its own implicit transaction
/// (the callers of the statements do not know each other), one that fails skips
/// nothing behind it, and its envelope in `{"results":[...]}` is its own. Outside a
/// transaction only: no `BEGIN` goes down the wire.
///
/// # Safety
///
/// As `ffi_conn_submit_pipeline`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_independent(
    handle: *mut FfiConn,
    payload: *const u8,
) -> i32 {
    unsafe { start_independent(handle, payload) }
}

/// `ffi_conn_submit_independent` with the combined call's reporting (see
/// `ffi_conn_submit_io`; `io[6]` is not read).
///
/// # Safety
///
/// As `ffi_conn_submit_independent` and `ffi_conn_submit_io`.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_submit_independent_io(
    handle: *mut FfiConn,
    payload: *const u8,
    fd: i32,
    io: *mut usize,
) -> i32 {
    let status = unsafe { start_independent(handle, payload) };
    unsafe { report_io(handle, status, fd, io) }
}

/// The body of `ffi_conn_submit_independent`.
///
/// # Safety
///
/// As `ffi_conn_submit_independent`.
unsafe fn start_independent(handle: *mut FfiConn, payload: *const u8) -> i32 {
    let conn = unsafe { &mut *handle };
    let statements = unsafe { std::ffi::CStr::from_ptr(payload as *const std::os::raw::c_char) }
        .to_str()
        .map_err(|_| message_envelope("pipeline is not valid UTF-8"))
        .and_then(pipeline_statements);
    let (statements, known) = match statements {
        Ok(parsed) => parsed,
        Err(envelope) => {
            conn.result = Some(envelope);
            return unsafe { conn_status(conn) };
        }
    };
    if conn.pending.is_some() {
        conn.result = Some(message_envelope("a statement is already in flight"));
        return unsafe { conn_status(conn) };
    }
    conn.deferred = None;
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    cache.pipeline_known = known;
    conn.pending = Some(Box::pin(async move {
        let envelope = run_pipeline(&client, &mut cache, &statements, true, None).await;
        cache.pipeline_known = Vec::new();
        (Rich::Done(envelope), cache)
    }));
    unsafe { conn_step(conn) }
}

/// Render the rows `ffi_conn_submit` deferred (it reported `{"deferred":true}`):
/// the same envelope `ffi_conn_exec_query` returns, as `ffi_conn_result` hands
/// it out (pointer and `*len`, valid until the next call on the handle). Pure
/// CPU, no I/O, so the caller may run it on a worker thread.
///
/// # Safety
///
/// `handle` must be a live `FfiConn` whose last statement returned the deferred
/// envelope; `len` writable. Until this returns the caller may call only
/// `ffi_conn_feed`, `_eof`, `_terminate`, `_out` and `_failure` on the handle, from
/// one other thread at a time: they touch no field this one does.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_finish(handle: *mut FfiConn, len: *mut usize) -> *const u8 {
    let deferred = unsafe { (*handle).deferred.take() };
    let rendered = match deferred {
        Some(rows) => rows.render(),
        None => String::from("{\"error\":{\"message\":\"no deferred result\"}}"),
    };
    unsafe { (*handle).hold = rendered };
    let hold = unsafe { &(*handle).hold };
    unsafe { *len = hold.len() };
    hold.as_ptr()
}

/// Run `statement` to completion over the connection's own socket: write what
/// it asks to send, block for the reply, feed it back, until it finishes.
fn drive_blocking<T>(
    socket: &mut Socket,
    client: &sio::Client,
    read_buf: &mut [u8],
    statement: Pin<&mut dyn Future<Output = T>>,
) -> T {
    let mut statement = statement;
    let waker = futures_util::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    loop {
        let ready = statement.as_mut().poll(&mut cx);
        let out = client.core().borrow_mut().take_out();
        if !out.is_empty() && socket.write_all(&out).is_err() {
            client.core().borrow_mut().on_eof();
        }
        if let std::task::Poll::Ready(value) = ready {
            return value;
        }
        match socket.read(read_buf) {
            Ok(0) | Err(_) => client.core().borrow_mut().on_eof(),
            Ok(n) => client.core().borrow_mut().feed(&read_buf[..n]),
        }
    }
}

fn open_socket(config: &sio::ConnConfig) -> Result<Socket, String> {
    let mut last = String::new();
    for (host, port) in &config.targets {
        match open_target(config, host, *port) {
            Ok(socket) => return Ok(socket),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn open_target(config: &sio::ConnConfig, host: &sio::Host, port: u16) -> Result<Socket, String> {
    use std::net::ToSocketAddrs as _;
    match host {
        sio::Host::Unix(dir) => {
            let path = dir.join(format!(".s.PGSQL.{port}"));
            std::os::unix::net::UnixStream::connect(&path)
                .map(Socket::Unix)
                .map_err(|e| format!("{}: {e}", path.display()))
        }
        sio::Host::Tcp(host) => {
            let addrs = (host.as_str(), port)
                .to_socket_addrs()
                .map_err(|e| format!("{host}: {e}"))?;
            let mut last = format!("{host}: no address");
            for addr in addrs {
                let stream = match config.connect_timeout {
                    Some(t) => std::net::TcpStream::connect_timeout(&addr, t),
                    None => std::net::TcpStream::connect(addr),
                };
                match stream {
                    Ok(stream) => {
                        let _ = stream.set_nodelay(true);
                        let sock = socket2::SockRef::from(&stream);
                        if let Some(k) = &config.keepalive {
                            let mut ka = socket2::TcpKeepalive::new().with_time(k.idle);
                            if let Some(i) = k.interval {
                                ka = ka.with_interval(i);
                            }
                            if let Some(r) = k.retries {
                                ka = ka.with_retries(r);
                            }
                            let _ = sock.set_tcp_keepalive(&ka);
                        }
                        if let Some(t) = config.tcp_user_timeout {
                            let _ = sock.set_tcp_user_timeout(Some(t));
                        }
                        return Ok(Socket::Tcp(stream));
                    }
                    Err(e) => last = format!("{addr}: {e}"),
                }
            }
            Err(last)
        }
    }
}

/// Connect a plain PostgreSQL connection over a socket the engine reads itself
/// (blocking). Returns a handle, or null with `*err` set to a NUL-terminated
/// error envelope (`{"error":{"message","sqlstate",...}}`, see `connect_failure`). The caller must `ffi_conn_free` it.
///
/// `params_json` is a JSON array of `[name, value]` pairs (may be null): server
/// startup parameters such as `application_name`, sent in the connection
/// startup packet so they survive every ROLLBACK (a post-connect `SET` does
/// not — a transaction rollback undoes it). The pair `["require_auth", value]` is
/// not a startup parameter: it is libpq's `require_auth` connection option (see
/// `sio::AuthPolicy`).
///
/// # Safety
///
/// `dsn` must be a NUL-terminated UTF-8 connection string; `err` must be a
/// writable `*mut *mut u8` the function may set on failure; `params_json` must
/// be null or a NUL-terminated UTF-8 JSON array of two-element string arrays.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_connect(
    dsn: *const u8,
    params_json: *const u8,
    err: *mut *mut u8,
) -> *mut FfiConn {
    let connected = (|| -> Result<FfiConn, String> {
        let (dsn, params) = unsafe { connect_args(dsn, params_json) }
            .map_err(|e| connect_failure("", None, &e))?;
        let mut conn = new_conn(&dsn, &params).map_err(|e| connect_failure("", None, &e))?;
        let mut socket = open_socket(&conn.config)
            .map_err(|e| connect_failure("connect: ", None, &e))?;
        let client = conn.client.clone();
        let handshake = std::future::poll_fn(|_| {
            let core = client.core().borrow();
            if core.is_ready() {
                std::task::Poll::Ready(Ok(()))
            } else if let Some(error) = core.failure() {
                std::task::Poll::Ready(Err(error.clone()))
            } else {
                std::task::Poll::Pending
            }
        });
        let mut handshake = std::pin::pin!(handshake);
        drive_blocking(&mut socket, &client, &mut conn.read_buf, handshake.as_mut())
            .map_err(|e: sio::Error| connect_failure("connect: ", Some(&e), ""))?;
        conn.socket = Some(socket);
        Ok(conn)
    })();
    match connected {
        Ok(conn) => Box::into_raw(Box::new(conn)),
        Err(envelope) => {
            unsafe { *err = cstring(&envelope) };
            std::ptr::null_mut()
        }
    }
}

/// Run one statement on a plain connection and return the rich envelope the
/// DBAPI layer needs: `{"columns":[{"name","oid"}], "rows":[[...],...],
/// "rows_affected":N}` for a query/DML, or `{"error":{"message","sqlstate"}}`
/// on failure. Parameters bind with the types the server declared for the
/// statement's `$n` placeholders (see `exec_query_rich`).
///
/// # Safety
///
/// `handle` must be a live `FfiConn` from `ffi_conn_connect`; `sql_ptr` must be
/// a NUL-terminated UTF-8 statement; `params_json_ptr` must be null or a
/// NUL-terminated UTF-8 JSON array.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_exec_query(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
) -> *mut u8 {
    unsafe { conn_exec(handle, sql_ptr, params_json_ptr, false) }
}

/// `ffi_conn_exec_query` for `executemany`: `sql_ptr` is the single-row
/// `INSERT ... VALUES (...)` and `rows_json_ptr` a JSON array of parameter
/// columns (one array per placeholder, a value per row). The engine renders
/// the rows as one statement.
///
/// # Safety
///
/// As `ffi_conn_exec_query`, with `rows_json_ptr` non-null.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_exec_many(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    rows_json_ptr: *const u8,
) -> *mut u8 {
    unsafe { conn_exec(handle, sql_ptr, rows_json_ptr, true) }
}

unsafe fn conn_exec(
    handle: *mut FfiConn,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
    many: bool,
) -> *mut u8 {
    let (sql, params_json) = match unsafe { statement_args(sql_ptr, params_json_ptr) } {
        Ok(args) => args,
        Err(envelope) => return cstring(envelope),
    };
    let conn = unsafe { &mut (*handle) };
    let Some(mut socket) = conn.socket.take() else {
        return cstring(&message_envelope("connection has no socket"));
    };
    let client = conn.client.clone();
    let mut cache = std::mem::take(&mut conn.cache);
    let envelope = {
        let statement = exec_query_rich(&client, &mut cache, &sql, &params_json, many);
        let mut statement = std::pin::pin!(statement);
        drive_blocking(&mut socket, &client, &mut conn.read_buf, statement.as_mut())
    };
    conn.cache = cache;
    conn.socket = Some(socket);
    cstring(&envelope)
}

/// Execute raw SQL on a batch connection. Returns a NUL-terminated JSON string:
/// for a query, an array of row objects; for a DML/DDL statement, `{"rows":N}`
/// or `{"ok":true}`. Errors are `{"error":"..."}`. The caller frees with
/// `ffi_free_string`.
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `sql_ptr` must
/// be a NUL-terminated UTF-8 statement.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_exec_sql(handle: *mut FfiBatch, sql_ptr: *const u8) -> *mut u8 {
    let sql = unsafe { std::ffi::CStr::from_ptr(sql_ptr as *const std::os::raw::c_char) };
    let sql = match sql.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("{\"error\":\"sql is not valid UTF-8\"}"),
    };
    let batch = unsafe { &mut (*handle).inner };
    let result = unsafe { (*handle).rt.block_on(exec_raw_sql(&batch.client, &sql)) };
    cstring(&result)
}

/// Execute raw SQL with parameters. `params_json` is a JSON array of values
/// (strings, numbers, bools, null). Returns the same shape as `ffi_batch_exec_sql`.
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `sql_ptr` and
/// `params_json_ptr` must be NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_exec_sql_params(
    handle: *mut FfiBatch,
    sql_ptr: *const u8,
    params_json_ptr: *const u8,
) -> *mut u8 {
    let sql = unsafe { std::ffi::CStr::from_ptr(sql_ptr as *const std::os::raw::c_char) };
    let sql = match sql.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("{\"error\":\"sql is not valid UTF-8\"}"),
    };
    let params_json =
        unsafe { std::ffi::CStr::from_ptr(params_json_ptr as *const std::os::raw::c_char) };
    let params_json = match params_json.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("{\"error\":\"params is not valid UTF-8\"}"),
    };
    let batch = unsafe { &mut (*handle).inner };
    let result = unsafe {
        (*handle)
            .rt
            .block_on(exec_raw_sql_params(&batch.client, &sql, &params_json))
    };
    cstring(&result)
}

/// The first keyword of a statement (case as written), stripped of leading
/// whitespace and comments. Used to route transaction control to the simple
/// query protocol.
fn first_keyword(sql: &str) -> &str {
    let mut s = sql.trim_start();
    // Skip leading line and block comments so a commented statement still
    // classifies by its first real keyword.
    loop {
        if let Some(rest) = s.strip_prefix("--") {
            s = rest.split_once('\n').map(|(_, r)| r).unwrap_or("").trim_start();
            continue;
        }
        if let Some(rest) = s.strip_prefix("/*") {
            s = rest
                .split_once("*/")
                .map(|(_, r)| r)
                .unwrap_or("")
                .trim_start();
            continue;
        }
        break;
    }
    s.split(|c: char| c.is_whitespace() || c == ';' || c == '(')
        .next()
        .unwrap_or("")
}

fn keyword_in(sql: &str, words: &[&str]) -> bool {
    let kw = first_keyword(sql);
    words.iter().any(|w| kw.eq_ignore_ascii_case(w))
}

/// Whether a statement is transaction control, which the extended protocol
/// silently ignores and the simple protocol executes.
fn is_tx_control(sql: &str) -> bool {
    keyword_in(
        sql,
        &["BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE"],
    )
}

/// Whether a statement changes the schema (or the session's name
/// resolution), so a cached statement's declared parameter types — inferred
/// from the schema at prepare time — may no longer hold.
fn is_ddl(sql: &str) -> bool {
    keyword_in(sql, &["CREATE", "DROP", "ALTER", "TRUNCATE", "SET", "RESET"])
}

/// Whether a statement changes the schema, as opposed to the session's own
/// settings (`SET`/`RESET`): every connection's cached statements go stale.
fn is_schema_ddl(sql: &str) -> bool {
    keyword_in(sql, &["CREATE", "DROP", "ALTER", "TRUNCATE"])
}

/// Run one statement through the SIMPLE query protocol and return the rich
/// envelope. Transaction control (BEGIN/COMMIT/ROLLBACK/...) must go through
/// this path: the extended protocol's Parse/Bind/Execute of a bare
/// transaction-control statement is a no-op on the server. Transaction
/// control returns no rows, so the envelope carries only `rows_affected`.
async fn exec_simple(client: &sio::Client, sql: &str) -> String {
    match client.batch_execute(sql).await {
        Ok(()) => json!({
            "columns": [],
            "rows": [],
            "rows_affected": 0,
        })
        .to_string(),
        Err(e) => error_envelope(&e),
    }
}

/// Whether a cached statement's declared parameter types fit the values: a
/// Number or Bool against a TEXT-declared placeholder does not fit (it would
/// bind as text), so that call must re-prepare with the value's type. A null
/// fits any declared type; a String fits anything (the server inferred the
/// type from the statement's context, so the value belongs there).
fn params_fit(values: &[serde_json::Value], declared: &[tokio_postgres::types::Type]) -> bool {
    values.len() == declared.len()
        && values.iter().zip(declared.iter()).all(|(v, ty)| {
            !(matches!(v, serde_json::Value::Number(_) | serde_json::Value::Bool(_))
                && ty.oid() == 25)
        })
}

/// Prepare `sql` for `params`, reproducing the binding rules of the non-cached
/// path: the server's inference first (an INSERT's null binds as the column's
/// type); on a failed inference — a null, or a parameter whose only context
/// gives the server no type to infer (a value inside `jsonb_build_object`,
/// SQLSTATE 42P18 "could not determine data type") — undo the aborted
/// transaction and prepare with TEXT declared for every parameter (the shape
/// psycopg2 sends None as); and when a Number or Bool would bind to a
/// TEXT-declared placeholder, re-prepare with the value's type.
///
/// Undoing the failed Parse is a `ROLLBACK` outside a transaction block, where
/// the failure aborted only the statement's own implicit transaction. Inside a
/// block (`Client::in_block`) a `ROLLBACK` would end the caller's transaction
/// and discard every write it made, so the first prepare runs behind a
/// `SAVEPOINT` and a failed inference is undone with `ROLLBACK TO SAVEPOINT`,
/// which leaves the block alive and its earlier writes in place. A statement
/// that fails for any other reason aborts the block as PostgreSQL has it (the
/// caller rolls back); a statement without parameters has no recovery to try,
/// so it needs no savepoint.
///
/// Returns the statement and whether it came from plain inference: only those
/// are safe to cache. A fallback or re-prepare produced types for THIS call's
/// value shape; a later call with a different shape must get fresh inference,
/// not those types (a String binding to an INT8 the re-prepare declared would
/// fail where fresh inference would have declared TEXT).
async fn prepare_fitting(
    client: &sio::Client,
    sql: &str,
    params: &[serde_json::Value],
    has_null: bool,
) -> Result<(sio::Statement, bool), sio::Error> {
    if !client.in_block() {
        let first = client.prepare(sql).await;
        return prepare_fitting_after(client, sql, params, has_null, first, Some("ROLLBACK")).await;
    }
    if params.is_empty() {
        let first = client.prepare(sql).await;
        return prepare_fitting_after(client, sql, params, has_null, first, None).await;
    }
    let (savepoint, first) =
        futures_util::future::join(client.batch_execute(FIT_SAVEPOINT), client.prepare(sql)).await;
    savepoint?;
    let result = prepare_fitting_after(
        client,
        sql,
        params,
        has_null,
        first,
        Some(FIT_ROLLBACK_TO),
    )
    .await;
    if result.is_ok() {
        client.batch_execute(FIT_RELEASE).await?;
    }
    result
}

/// The savepoint `prepare_fitting` takes inside a transaction block, and the
/// statements that undo to it and release it. The name is the driver's own;
/// a RELEASE or ROLLBACK TO names the most recent savepoint of that name, which
/// is always the one taken here.
const FIT_SAVEPOINT: &str = "SAVEPOINT pgflowrs_fit";
const FIT_ROLLBACK_TO: &str = "ROLLBACK TO SAVEPOINT pgflowrs_fit";
const FIT_RELEASE: &str = "RELEASE SAVEPOINT pgflowrs_fit";

/// `prepare_fitting` once the plain first prepare (`first`) has run. `undo` is the
/// statement that clears the failed Parse before a retry; `None` when nothing can
/// clear it without ending the caller's transaction: the failure is returned.
async fn prepare_fitting_after(
    client: &sio::Client,
    sql: &str,
    params: &[serde_json::Value],
    has_null: bool,
    first: Result<sio::Statement, sio::Error>,
    undo: Option<&str>,
) -> Result<(sio::Statement, bool), sio::Error> {
    let statement = match first {
        Ok(s) => s,
        Err(e) => {
            // Only an inference failure is recoverable by declaring types:
            // 42P18 "could not determine data type" (a parameter whose only
            // context gives the server nothing to infer, e.g. a value inside
            // jsonb_build_object) or a null parameter. A syntax error, a
            // constraint violation or any other failure must surface as-is.
            let code = e.code().map(|c| c.code().to_string()).unwrap_or_default();
            let recoverable = code == "42P18" || has_null;
            let Some(undo) = undo.filter(|_| recoverable) else {
                return Err(e);
            };
            // The failed PREPARE aborted the transaction; the retry needs a
            // live one. ROLLBACK is simple-protocol only.
            if client.batch_execute(undo).await.is_err() {
                return Err(e);
            }
            // First: TEXT for every parameter (the shape psycopg2 sends None
            // as; a jsonb value or a null binds as text and the server
            // coerces). If that fails — a parameter in a numeric context the
            // text type does not fit (LIMIT $n, an arithmetic operand) —
            // declare each parameter's type from its value instead.
            let text_types: Vec<tokio_postgres::types::Type> = (0..params.len())
                .map(|_| tokio_postgres::types::Type::TEXT)
                .collect();
            match client.prepare_typed(sql, &text_types).await {
                Ok(s) => return Ok((s, false)),
                Err(_) => {}
            }
            if client.batch_execute(undo).await.is_err() {
                return Err(e);
            }
            let value_types: Vec<tokio_postgres::types::Type> = params
                .iter()
                .map(|v| match v {
                    serde_json::Value::Number(n) if n.as_i64().is_some() => {
                        tokio_postgres::types::Type::INT8
                    }
                    serde_json::Value::Number(_) => tokio_postgres::types::Type::FLOAT8,
                    serde_json::Value::Bool(_) => tokio_postgres::types::Type::BOOL,
                    serde_json::Value::String(s) => {
                        // A string whose shape names a SQL type binds as that
                        // type: the statement's context (a `uuid = $n`
                        // comparison, a `>= $n` timestamp compare) needs the
                        // typed form, and the engine's binder parses the text
                        // into the typed value when the declared type is the
                        // one parsed. The order matters: a date-only string
                        // must not be mistaken for a timestamp.
                        if uuid::Uuid::parse_str(s).is_ok() {
                            tokio_postgres::types::Type::UUID
                        } else if s.len() >= 10
                            && s.as_bytes()[4] == b'-'
                            && s.as_bytes()[7] == b'-'
                        {
                            if s.len() == 10 {
                                tokio_postgres::types::Type::DATE
                            } else if sql::parse_timestamptz(s).is_some() {
                                tokio_postgres::types::Type::TIMESTAMPTZ
                            } else if sql::parse_timestamp(s).is_some() {
                                tokio_postgres::types::Type::TIMESTAMP
                            } else {
                                tokio_postgres::types::Type::TEXT
                            }
                        } else {
                            tokio_postgres::types::Type::TEXT
                        }
                    }
                    _ => tokio_postgres::types::Type::TEXT,
                })
                .collect();
            match client.prepare_typed(sql, &value_types).await {
                Ok(s) => s,
                Err(_) => return Err(e),
            }
        }
    };
    let declared = statement.params().to_vec();
    let needs_reprepare = !has_null
        && params.iter().zip(declared.iter()).any(|(v, ty)| {
            matches!(
                (v, ty),
                (serde_json::Value::Number(_), t) if t.oid() == 25
            ) || matches!(
                (v, ty),
                (serde_json::Value::Bool(_), t) if t.oid() == 25
            )
        });
    if !needs_reprepare {
        return Ok((statement, true));
    }
    let declared_types: Vec<tokio_postgres::types::Type> = params
        .iter()
        .zip(declared.iter())
        .map(|(v, ty)| {
            if ty.oid() == 25 {
                return match v {
                    serde_json::Value::Number(n) if n.as_i64().is_some() => {
                        tokio_postgres::types::Type::INT8
                    }
                    serde_json::Value::Number(_) => tokio_postgres::types::Type::FLOAT8,
                    serde_json::Value::Bool(_) => tokio_postgres::types::Type::BOOL,
                    _ => tokio_postgres::types::Type::TEXT,
                };
            }
            ty.clone()
        })
        .collect();
    match client.prepare_typed(sql, &declared_types).await {
        Ok(s) => Ok((s, false)),
        Err(e) => Err(e),
    }
}

/// Run one statement, returning the rich envelope. A statement that returns rows
/// (SELECT/WITH/SHOW/RETURNING) carries `columns` + `rows`; a DML/DDL statement
/// carries `rows_affected`. Errors carry `{"error":{"message","sqlstate"}}`.
///
/// Parameters bind with the types the server declared for the statement's `$n`
/// placeholders (from the Parse response), so a JSON number binds as int2/int4/
/// int8 to match the column instead of a fixed-width i64 the driver would refuse.
async fn exec_query_rich(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    params_json: &str,
    many: bool,
) -> String {
    match exec_query_deferrable(client, cache, sql, params_json, usize::MAX, many, None).await {
        Rich::Done(envelope) => envelope,
        Rich::Deferred(rows) => rows.render(),
    }
}

/// A statement's result as `exec_query_rich` would render it, or the fetched
/// rows when rendering them is left to the caller (see `Fetched`).
enum Rich {
    Done(String),
    Deferred(Fetched),
}

/// The rows of a query still as the wire's `Row`s, behind the envelope that
/// already holds any rows rendered before them. Rendering rows
/// (decode every cell, serialise the JSON) is pure CPU, ~30 ns a cell: a
/// result of thousands of cells is worth rendering on a worker thread so
/// concurrent connections' renders run in parallel instead of queueing on the
/// event-loop thread.
struct Fetched {
    envelope: wire::Envelope,
    rows: Vec<sio::Row>,
    rows_affected: u64,
}

impl Fetched {
    fn render(mut self) -> String {
        for row in std::mem::take(&mut self.rows) {
            self.envelope.push_row(row);
        }
        self.envelope.finish(self.rows_affected)
    }
}

/// `exec_query_deferrable`, opening a transaction first in the same pipeline
/// when `begin`.
#[allow(clippy::too_many_arguments)]
async fn exec_begin_deferrable(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    params_json: &str,
    defer_cells: usize,
    begin: bool,
    many: bool,
    json: Option<std::rc::Rc<jsonout::Spec>>,
) -> Rich {
    if !begin {
        return exec_query_deferrable(client, cache, sql, params_json, defer_cells, many, json)
            .await;
    }
    let began = match client.begin_unsynced() {
        Ok(began) => began,
        Err(e) => return Rich::Done(error_envelope(&e)),
    };
    let result =
        exec_query_deferrable(client, cache, sql, params_json, defer_cells, many, json).await;
    match client.finish_begin(began).await {
        Ok(()) => result,
        Err(e) => {
            // statements prepared in the flight of a BEGIN that failed may be bogus
            cache.note_ddl();
            Rich::Done(error_envelope(&e))
        }
    }
}

/// `exec_query_rich`, but a result with at least `defer_cells` cells comes
/// back as `Rich::Deferred` instead of rendered.
async fn exec_query_deferrable(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    params_json: &str,
    defer_cells: usize,
    many: bool,
    json: Option<std::rc::Rc<jsonout::Spec>>,
) -> Rich {
    cache.sync();
    let rich = run_statement(client, cache, sql, params_json, defer_cells, many, json).await;
    // After the statement, not before: another connection that re-prepares
    // between the epoch moving and the DDL completing would cache the old
    // schema's statement again.
    if is_schema_ddl(sql) {
        cache.schema_changed();
    }
    rich
}

async fn run_statement(
    client: &sio::Client,
    cache: &mut StmtCache,
    sql: &str,
    params_json: &str,
    defer_cells: usize,
    many: bool,
    json: Option<std::rc::Rc<jsonout::Spec>>,
) -> Rich {
    let (many_sql, params) = if many {
        if let Some((statement, typed)) = unnest_fast(cache, sql, params_json) {
            let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = typed
                .iter()
                .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect();
            return run_prepared(client, statement, &refs, defer_cells, cache.known_sig, None)
                .await;
        }
        let columns = match parse_columns(params_json) {
            Ok(columns) => columns,
            Err(envelope) => return Rich::Done(envelope),
        };
        match unnest_insert(client, cache, sql, &columns).await {
            Ok(Some((statement, typed))) => {
                let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = typed
                    .iter()
                    .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
                    .collect();
                return run_prepared(client, statement, &refs, defer_cells, cache.known_sig, None)
                    .await;
            }
            Ok(None) => {}
            Err(envelope) => return Rich::Done(envelope),
        }
        match expand_rows(sql, columns) {
            Ok((sql, params)) => (Some(sql), params),
            Err(envelope) => return Rich::Done(envelope),
        }
    } else {
        (None, serde_json::from_str(params_json).unwrap_or_default())
    };
    let sql = many_sql.as_deref().unwrap_or(sql);

    // Transaction control must go through the SIMPLE query protocol: through
    // the extended protocol (prepare + Bind + Execute) a bare BEGIN/COMMIT/
    // ROLLBACK is silently a no-op on the server (the statement is prepared
    // and executed, but the transaction block never opens or closes), which
    // left connections idle-in-transaction forever. The DBAPI's
    // commit()/rollback() and its explicit BEGIN are the only senders of these
    // statements, and none of them carries parameters.
    if params.is_empty() && is_tx_control(sql) {
        return Rich::Done(exec_simple(client, sql).await);
    }
    // A DDL invalidates the cache's inferred types: clear it. The DDL
    // itself is not cached (its own prepare is a one-shot), so clearing
    // before it runs is free; a statement that runs after it re-prepares.
    if is_ddl(sql) {
        cache.note_ddl();
    }
    // Parameter types: let the server infer them (an empty type list) so an
    // INSERT into a numeric column declares NUMERIC and a null binds as the
    // column's type. A null parameter in a bare SELECT cannot be inferred
    // ("could not determine data type"), and a failed PREPARE aborts the
    // transaction, so on a failed inference with a null the statement is
    // rolled back and prepared again with TEXT declared for every parameter
    // (the shape psycopg2 sends None as). Declaring TEXT for everything up
    // front would bind a NULL as text, which a typed column rejects
    // ("column modified_at is of type timestamp with time zone but expression
    // is of type text"), so the inference is tried first.
    //
    // The prepared statement is cached per connection: the workload repeats
    // its statements (a reflection query per table per scenario), and a hit
    // skips the Parse/Describe round trip. A hit is used only when its
    // declared parameter types fit these values (a Number or Bool against a
    // TEXT placeholder would bind as text); otherwise the statement is
    // re-prepared for these values.
    let has_null = params.iter().any(|v| matches!(v, serde_json::Value::Null));
    let statement = match cache.get(sql) {
        Some(cached) if params_fit(&params, cached.params()) => cached.clone(),
        _ => match prepare_fitting(client, sql, &params, has_null).await {
            Ok((s, true)) => {
                cache.put(sql, s.clone());
                s
            }
            Ok((s, false)) => s,
            Err(e) => return Rich::Done(error_envelope(&e)),
        },
    };
    // Bind each parameter with the type the server declared for that `$n`, so a
    // JSON number binds as int2/int4/int8 to match the column instead of a
    // fixed-width i64 the driver would refuse (the width mismatch that made a
    // SMALLINT insert fail with "incorrect binary data format").
    let declared = statement.params();
    let typed: Vec<sql::TypedPg> = params
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let ty = declared.get(i).cloned();
            sql::json_to_pg_typed(v, ty.as_ref())
        })
        .collect();
    let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = typed
        .iter()
        .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect();

    run_prepared(client, statement, &refs, defer_cells, cache.known_sig, json).await
}

/// Bind `refs` to `statement`, run it and collect its rows and affected-row count.
/// With `json` the rows are rendered by that one-node spec (see `jsonout`) and the
/// result is the finished JSON array instead of the envelope.
async fn run_prepared(
    client: &sio::Client,
    statement: sio::Statement,
    refs: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    defer_cells: usize,
    known_sig: u64,
    json: Option<std::rc::Rc<jsonout::Spec>>,
) -> Rich {
    // query_raw + manual iteration: `client.query` collects the rows but drops
    // the CommandComplete tag, and the DBAPI's `rowcount` for a DML statement
    // must be PG's affected-row count (UPDATE 3 -> 3), not the row count.
    let stream = match client.query_raw(&statement, refs.iter().copied()).await {
        Ok(s) => s,
        Err(e) => return Rich::Done(error_envelope(&e)),
    };
    use futures_util::StreamExt as _;
    if let Some(spec) = json {
        if spec.len() != 1 {
            return Rich::Done(message_envelope("find_json needs a one-node spec"));
        }
        let node = spec.node(0);
        let mut out = jsonout::NodeOut::new(node, &statement, true);
        let mut pinned = std::pin::pin!(stream);
        while let Some(item) = pinned.as_mut().next().await {
            match item {
                Ok(row) => {
                    out.push_row(node, &row);
                }
                Err(e) => return Rich::Done(error_envelope(&e)),
            }
        }
        return Rich::Done(jsonout::finish(&spec, vec![out]));
    }
    // With no other statement in flight (`defer_cells` unbounded) each row is
    // rendered as it arrives: the work overlaps the server still producing
    // the next rows, and no row is held. Otherwise the rows are kept, so a
    // large result can be rendered on a worker thread (`Fetched`) and the
    // event-loop thread only parses.
    let columns = statement.columns().len();
    let streamed_cells = if defer_cells == usize::MAX { usize::MAX } else { 0 };
    let mut envelope = wire::Envelope::with_known(&statement, known_sig);
    let mut rows = Vec::new();
    let mut pinned = std::pin::pin!(stream);
    let mut stream_err: Option<sio::Error> = None;
    while let Some(item) = pinned.as_mut().next().await {
        match item {
            Ok(row) => {
                if rows.is_empty() && envelope.rows().saturating_mul(columns) < streamed_cells {
                    envelope.push_row(row);
                } else {
                    rows.push(row);
                }
            }
            Err(e) => {
                stream_err = Some(e);
                break;
            }
        }
    }
    if let Some(e) = stream_err {
        return Rich::Done(error_envelope(&e));
    }
    let rows_affected = pinned
        .as_ref()
        .get_ref()
        .rows_affected()
        .unwrap_or((envelope.rows() + rows.len()) as u64);
    let fetched = Fetched {
        envelope,
        rows,
        rows_affected,
    };
    if fetched.rows.len().saturating_mul(columns) < defer_cells {
        Rich::Done(fetched.render())
    } else {
        Rich::Deferred(fetched)
    }
}

/// What one statement of a pipeline is: its SQL (placeholders already `$n`) and
/// its parameters.
type PipelineStatement = (String, Vec<serde_json::Value>);

/// `[[sql, [params...] | null], ...]`, the payload of `ffi_conn_submit_pipeline`.
fn pipeline_statements(payload: &str) -> Result<(Vec<PipelineStatement>, Vec<u64>), String> {
    let parsed: Vec<PipelineItem> = serde_json::from_str(payload)
        .map_err(|e| message_envelope(&format!("pipeline json: {e}")))?;
    let known = parsed.iter().map(|item| item.2).collect();
    Ok((
        parsed.into_iter().map(|item| (item.0, item.1)).collect(),
        known,
    ))
}

/// One statement of a pipeline payload: `[sql, params]` or `[sql, params, known]`,
/// `known` being the columns signature its caller already has (see
/// `wire::Envelope::with_known`), 0 when the item has none.
struct PipelineItem(String, Vec<serde_json::Value>, u64);

impl<'de> serde::Deserialize<'de> for PipelineItem {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Items;
        impl<'de> serde::de::Visitor<'de> for Items {
            type Value = PipelineItem;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("[sql, params] or [sql, params, known]")
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<PipelineItem, A::Error> {
                let sql: String = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                let params: Option<Vec<serde_json::Value>> = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                let known: Option<Option<u64>> = seq.next_element()?;
                Ok(PipelineItem(
                    sql,
                    params.unwrap_or_default(),
                    known.flatten().unwrap_or(0),
                ))
            }
        }
        deserializer.deserialize_seq(Items)
    }
}

/// The envelope of a pipeline that was not sent: statement `failed` carries
/// `error`, every other statement is reported as skipped.
fn unsent_pipeline(count: usize, failed: usize, error: &sio::Error) -> String {
    let skipped = error_body(&sio::Error::aborted()).to_string();
    let mut out = String::from("{\"results\":[");
    for i in 0..count {
        if i > 0 {
            out.push(',');
        }
        if i == failed {
            out.push_str(&json!({ "error": error_body(error) }).to_string());
        } else {
            out.push_str(&format!("{{\"error\":{skipped}}}"));
        }
    }
    out.push_str("]}");
    out
}

/// `futures_util::future::join_all` for futures nobody wakes: the connection's futures never register
/// a waker (the caller polls the statement again whenever it fed the core something), and `join_all` of
/// more than 30 futures polls only the ones a waker named, so a flight with that many statements to
/// prepare would wait forever. This polls every unfinished future each time.
async fn join_all_polled<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let mut futures: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = futures.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (future, output) in futures.iter_mut().zip(outputs.iter_mut()) {
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    std::task::Poll::Ready(value) => *output = Some(value),
                    std::task::Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            std::task::Poll::Pending
        } else {
            std::task::Poll::Ready(())
        }
    })
    .await;
    outputs.into_iter().map(|o| o.expect("polled to completion")).collect()
}

/// The prepared statement for each statement of a pipeline: the cached one
/// when it fits the values, otherwise prepared (every distinct SQL text that
/// misses the cache in one round trip, `prepare_fitting`'s recovery for the
/// ones that need it). Statement `i` failing to prepare is `Err((i, error))`.
async fn prepare_pipeline(
    client: &sio::Client,
    cache: &mut StmtCache,
    statements: &[PipelineStatement],
) -> Result<Vec<sio::Statement>, (usize, sio::Error)> {
    let mut resolved: Vec<Option<sio::Statement>> = statements
        .iter()
        .map(|(sql, params)| match cache.get(sql) {
            Some(cached) if params_fit(params, cached.params()) => Some(cached.clone()),
            _ => None,
        })
        .collect();
    let mut missing: Vec<&str> = Vec::new();
    for (i, (sql, _)) in statements.iter().enumerate() {
        if resolved[i].is_none() && !missing.contains(&sql.as_str()) {
            missing.push(sql);
        }
    }
    // Inside a transaction block one statement the server cannot infer would fail its
    // Parse and abort the block, taking every Parse behind it down too, and the
    // recovery of `prepare_fitting` cannot end an aborted block without discarding the
    // caller's writes. So when a missing statement has parameters the flight runs
    // behind a savepoint: released when every Parse succeeded; otherwise undone, and
    // the statements that failed are prepared again one at a time by `prepare_fitting`,
    // which recovers the ones that can be and fails the rest as PostgreSQL would.
    let guarded = client.in_block()
        && statements
            .iter()
            .zip(&resolved)
            .any(|((_, params), done)| done.is_none() && !params.is_empty());
    let prepared = if guarded {
        let (savepoint, prepared) = futures_util::future::join(
            client.batch_execute(FIT_SAVEPOINT),
            join_all_polled(missing.iter().map(|sql| client.prepare(sql))),
        )
        .await;
        let first_missing = resolved.iter().position(Option::is_none).unwrap_or(0);
        savepoint.map_err(|e| (first_missing, e))?;
        prepared
    } else {
        join_all_polled(missing.iter().map(|sql| client.prepare(sql))).await
    };
    let undone = guarded && prepared.iter().any(Result::is_err);
    if guarded {
        let settle = if undone {
            format!("{FIT_ROLLBACK_TO}; {FIT_RELEASE}")
        } else {
            FIT_RELEASE.to_string()
        };
        let first_missing = resolved.iter().position(Option::is_none).unwrap_or(0);
        client
            .batch_execute(&settle)
            .await
            .map_err(|e| (first_missing, e))?;
    }
    let mut by_sql: std::collections::HashMap<&str, Result<sio::Statement, sio::Error>> =
        std::collections::HashMap::new();
    for (sql, result) in missing.into_iter().zip(prepared) {
        if let Ok(statement) = &result {
            cache.put(sql, statement.clone());
        }
        // After an undo the failures are echoes of the block the first one aborted:
        // they are prepared again below, each on its own.
        if undone && result.is_err() {
            continue;
        }
        by_sql.insert(sql, result);
    }
    let mut out = Vec::with_capacity(statements.len());
    for (i, (sql, params)) in statements.iter().enumerate() {
        if let Some(statement) = resolved[i].take() {
            out.push(statement);
            continue;
        }
        let has_null = params.iter().any(|v| matches!(v, serde_json::Value::Null));
        let statement = match by_sql.get(sql.as_str()) {
            Some(Ok(statement)) if params_fit(params, statement.params()) => statement.clone(),
            Some(Err(e)) if e.code().map(|c| c.code()) != Some("42P18") && !has_null => {
                return Err((i, e.clone()));
            }
            _ => match prepare_fitting(client, sql, params, has_null).await {
                Ok((statement, cacheable)) => {
                    if cacheable {
                        cache.put(sql, statement.clone());
                    }
                    statement
                }
                Err(e) => return Err((i, e)),
            },
        };
        out.push(statement);
    }
    Ok(out)
}

/// Run `statements` as one pipeline and return `{"results":[...]}`: per statement
/// the envelope `run_prepared` renders, or `{"error":...}` (the statement's own
/// error, or `aborted` for one the server skipped behind a failed statement).
/// `"sync_error"` appears when the closing Sync failed (the implicit
/// transaction's commit): every result is void then.
///
/// Statements are prepared first (see `prepare_pipeline`); a statement the
/// server rejects at Parse, or one whose parameters cannot be bound, fails the
/// pipeline before anything runs. The server's own errors at Execute are
/// reported in place.
async fn run_pipeline(
    client: &sio::Client,
    cache: &mut StmtCache,
    statements: &[PipelineStatement],
    independent: bool,
    json: Option<&jsonout::Spec>,
) -> String {
    cache.sync();
    if let Some(i) = statements
        .iter()
        .position(|(sql, _)| is_tx_control(sql) || is_ddl(sql))
    {
        return json!({ "error": {
            "message": format!(
                "statement {i}: transaction control and DDL cannot run inside a pipeline"
            ),
            "sqlstate": "0A000",
        } })
        .to_string();
    }
    let prepared = match prepare_pipeline(client, cache, statements).await {
        Ok(prepared) => prepared,
        Err((i, e)) => return unsent_pipeline(statements.len(), i, &e),
    };
    let typed: Vec<Vec<sql::TypedPg>> = statements
        .iter()
        .zip(&prepared)
        .map(|((_, params), statement)| {
            params
                .iter()
                .enumerate()
                .map(|(i, v)| sql::json_to_pg_typed(v, statement.params().get(i)))
                .collect()
        })
        .collect();
    let refs: Vec<Vec<&(dyn tokio_postgres::types::ToSql + Sync)>> = typed
        .iter()
        .map(|values| {
            values
                .iter()
                .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect()
        })
        .collect();
    let items: Vec<(&sio::Statement, &[&(dyn tokio_postgres::types::ToSql + Sync)])> =
        prepared.iter().zip(&refs).map(|(s, r)| (s, r.as_slice())).collect();
    let started = if independent {
        client.query_independent(&items)
    } else {
        client.query_pipeline(&items)
    };
    let mut pipeline = match started {
        Ok(pipeline) => pipeline,
        Err((i, e)) => return unsent_pipeline(statements.len(), i, &e),
    };
    use futures_util::StreamExt as _;
    if let Some(spec) = json {
        let mut nodes: Vec<jsonout::NodeOut> = Vec::with_capacity(prepared.len());
        let mut entries: Vec<String> = Vec::with_capacity(prepared.len());
        let mut failed = false;
        for (i, (statement, stream)) in prepared.iter().zip(pipeline.statements()).enumerate() {
            let docs_node;
            let node: &jsonout::NodeSpec = if spec.is_docs() {
                docs_node = jsonout::NodeSpec::all_columns(statement);
                &docs_node
            } else {
                spec.node(i)
            };
            let mut out =
                jsonout::NodeOut::new(node, statement, spec.len() == 1 || spec.is_docs());
            let mut failure = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(row) => {
                        out.push_row(node, &row);
                    }
                    Err(e) => {
                        failure = Some(e);
                        break;
                    }
                }
            }
            match failure {
                Some(e) => {
                    failed = true;
                    entries.push(error_envelope(&e));
                }
                None => entries.push(String::from("{}")),
            }
            nodes.push(out);
        }
        let sync_error = pipeline.finished().await.err();
        if !failed && sync_error.is_none() {
            return if spec.is_docs() {
                jsonout::finish_docs(nodes)
            } else {
                jsonout::finish(spec, nodes)
            };
        }
        let mut out = format!("{{\"results\":[{}]", entries.join(","));
        if let Some(e) = sync_error {
            out.push_str(",\"sync_error\":");
            out.push_str(&error_body(&e).to_string());
        }
        out.push('}');
        return out;
    }
    let mut out = String::from("{\"results\":[");
    for (i, (statement, stream)) in prepared.iter().zip(pipeline.statements()).enumerate() {
        if i > 0 {
            out.push(',');
        }
        let known = cache.pipeline_known.get(i).copied().unwrap_or(0);
        let mut envelope = wire::Envelope::with_known(statement, known);
        let mut failure = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(row) => envelope.push_row(row),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
        match failure {
            Some(e) => out.push_str(&error_envelope(&e)),
            None => {
                let rows_affected = stream.rows_affected().unwrap_or(envelope.rows() as u64);
                out.push_str(&envelope.finish(rows_affected));
            }
        }
    }
    out.push(']');
    if let Err(e) = pipeline.finished().await {
        out.push_str(",\"sync_error\":");
        out.push_str(&error_body(&e).to_string());
    }
    out.push('}');
    out
}

/// `run_pipeline`, opening a transaction first in the same flight when `begin`.
async fn run_pipeline_begin(
    client: &sio::Client,
    cache: &mut StmtCache,
    statements: &[PipelineStatement],
    begin: bool,
    json: Option<&jsonout::Spec>,
) -> String {
    if !begin {
        return run_pipeline(client, cache, statements, false, json).await;
    }
    let (began, result) = futures_util::future::join(
        client.begin(),
        run_pipeline(client, cache, statements, false, json),
    )
    .await;
    match began {
        Ok(()) => result,
        Err(e) => error_envelope(&e),
    }
}

/// An error envelope carrying the SQLSTATE, so the DBAPI layer maps it to the
/// right PEP 249 exception (IntegrityError, ProgrammingError, ...).
fn error_envelope(e: &sio::Error) -> String {
    json!({ "error": error_body(e) }).to_string()
}

fn error_body(e: &sio::Error) -> serde_json::Value {
    let sqlstate = e.code().map(|c| c.code().to_string()).unwrap_or_default();
    let mut body = json!({
        "message": e.detail(),
        "sqlstate": sqlstate,
    });
    if e.is_aborted() {
        body["aborted"] = json!(true);
    }
    if let Some(db) = e.as_db_error() {
        body["severity"] = json!(db.severity);
        body["message_primary"] = json!(db.message);
        if let Some(detail) = &db.detail {
            body["detail"] = json!(detail);
        }
        if let Some(hint) = &db.hint {
            body["hint"] = json!(hint);
        }
    }
    body
}

/// The envelope of a failed connect: the server's fields when it answered with an
/// ErrorResponse (a bad password, a missing database, too many connections), the text
/// alone with no SQLSTATE for everything else (a bad DSN, DNS, a refused connection).
/// `prefix` goes before the error's own text.
fn connect_failure(prefix: &str, e: Option<&sio::Error>, message: &str) -> String {
    match e {
        Some(e) => {
            let mut body = error_body(e);
            body["message"] = json!(format!("{prefix}{}", e.detail()));
            json!({ "error": body }).to_string()
        }
        None => json!({ "error": { "message": format!("{prefix}{message}"), "sqlstate": "" } }).to_string(),
    }
}

/// Execute raw SQL and return rows as a JSON array of arrays (for bulk reads).
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `sql_ptr` must
/// be a NUL-terminated UTF-8 statement.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_query_sql(handle: *mut FfiBatch, sql_ptr: *const u8) -> *mut u8 {
    let sql = unsafe { std::ffi::CStr::from_ptr(sql_ptr as *const std::os::raw::c_char) };
    let sql = match sql.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("{\"error\":\"sql is not valid UTF-8\"}"),
    };
    let batch = unsafe { &mut (*handle).inner };
    let result = unsafe { (*handle).rt.block_on(query_raw_sql(&batch.client, &sql)) };
    cstring(&result.unwrap_or_else(|e| format!("{{\"error\":{}}}", serde_json::Value::String(e))))
}

/// Execute a batch of statements (BEGIN + INSERTs as one round-trip).
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `script_ptr`
/// must be a NUL-terminated UTF-8 script.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_execute_script(
    handle: *mut FfiBatch,
    script_ptr: *const u8,
) -> *mut u8 {
    let script = unsafe { std::ffi::CStr::from_ptr(script_ptr as *const std::os::raw::c_char) };
    let script = match script.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("{\"error\":\"script is not valid UTF-8\"}"),
    };
    let batch = unsafe { &mut (*handle).inner };
    let result = unsafe {
        (*handle)
            .rt
            .block_on(execute_raw_script(&batch.client, &script))
    };
    cstring(&result)
}

async fn exec_raw_sql(client: &sql::Client, sql: &str) -> String {
    let upper = sql.trim().to_uppercase();
    if upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("SHOW") {
        match query_raw_sql(client, sql).await {
            Ok(rows) => rows,
            Err(e) => format!("{{\"error\":{}}}", serde_json::Value::String(e)),
        }
    } else {
        match client.execute(sql, &[]).await {
            Ok(n) => format!("{{\"rows\":{n}}}"),
            Err(e) => format!(
                "{{\"error\":{}}}",
                serde_json::Value::String(sql::pg_detail(&e))
            ),
        }
    }
}

async fn exec_raw_sql_params(client: &sql::Client, sql: &str, params_json: &str) -> String {
    let params: Vec<serde_json::Value> = serde_json::from_str(params_json).unwrap_or_default();
    // The same binding as the rich path: the server's inferred types for the
    // statement's placeholders, so a null binds as the column's type. A bare
    // SELECT $1 IS NULL cannot be inferred, so on a failed inference with a
    // null parameter the statement is prepared again with TEXT declared for
    // every parameter (the shape psycopg2 sends None as).
    let has_null = params.iter().any(|v| matches!(v, serde_json::Value::Null));
    let statement = match client.prepare(sql).await {
        Ok(s) => s,
        Err(e) => {
            if !has_null {
                return format!(
                    "{{\"error\":{}}}",
                    serde_json::Value::String(sql::pg_detail(&e))
                );
            }
            let declared_types: Vec<tokio_postgres::types::Type> = (0..params.len())
                .map(|_| tokio_postgres::types::Type::TEXT)
                .collect();
            match client.prepare_typed(sql, &declared_types).await {
                Ok(s) => s,
                Err(_) => {
                    return format!(
                        "{{\"error\":{}}}",
                        serde_json::Value::String(sql::pg_detail(&e))
                    )
                }
            }
        }
    };
    let declared = statement.params();
    let typed: Vec<sql::TypedPg> = params
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let ty = declared.get(i).cloned();
            sql::json_to_pg_typed(v, ty.as_ref())
        })
        .collect();
    let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = typed
        .iter()
        .map(|v| v as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect();
    let stream = match client.query_raw(&statement, refs.iter().copied()).await {
        Ok(s) => s,
        Err(e) => {
            return format!(
                "{{\"error\":{}}}",
                serde_json::Value::String(sql::pg_detail(&e))
            )
        }
    };
    use futures_util::StreamExt as _;
    let mut pinned = std::pin::pin!(stream);
    let mut out = Vec::new();
    let mut stream_err: Option<tokio_postgres::Error> = None;
    while let Some(item) = pinned.as_mut().next().await {
        match item {
            Ok(row) => {
                let mut m = serde_json::Map::new();
                for (i, col) in row.columns().iter().enumerate() {
                    let name = col.name().to_string();
                    let val = hydrate_column_tokio(&row, i);
                    m.insert(name, val);
                }
                out.push(serde_json::Value::Object(m));
            }
            Err(e) => {
                stream_err = Some(e);
                break;
            }
        }
    }
    if let Some(e) = stream_err {
        return format!(
            "{{\"error\":{}}}",
            serde_json::Value::String(sql::pg_detail(&e))
        );
    }
    serde_json::to_string(&out).unwrap_or_else(|_| "[]".into())
}

async fn query_raw_sql(client: &sql::Client, sql: &str) -> Result<String, String> {
    match client.query(sql, &[]).await {
        Ok(rows) => {
            let mut out = Vec::new();
            for row in &rows {
                let mut m = serde_json::Map::new();
                for (i, col) in row.columns().iter().enumerate() {
                    let name = col.name().to_string();
                    let val = hydrate_column_tokio(row, i);
                    m.insert(name, val);
                }
                out.push(serde_json::Value::Object(m));
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        Err(e) => Err(sql::pg_detail(&e)),
    }
}

async fn execute_raw_script(client: &sql::Client, script: &str) -> String {
    match client.batch_execute(script).await {
        Ok(()) => "{\"ok\":true}".into(),
        Err(e) => format!(
            "{{\"error\":{}}}",
            serde_json::Value::String(sql::pg_detail(&e))
        ),
    }
}

/// Decode a PostgreSQL NUMERIC binary value to its text form (`numeric_out`):
/// a sign, a base-10000 weight, digits and a display scale. The wire layout is
/// `ndigits:i16, weight:i16, sign:i16, dscale:i16, digits:u16[ndigits]`; sign
/// 0x0000 pos / 0x4000 neg / 0xC000 NaN / 0xD000 +Inf / 0xF000 -Inf. The DBAPI
/// layer turns the string into a Decimal, so this must match `numeric_out`
/// byte for byte (the scenario path renders NUMERIC the same way).
fn numeric_to_text(raw: &[u8]) -> Option<String> {
    if raw.len() < 8 {
        return None;
    }
    let ndigits = i16::from_be_bytes([raw[0], raw[1]]);
    let weight = i16::from_be_bytes([raw[2], raw[3]]);
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let dscale = u16::from_be_bytes([raw[6], raw[7]]);
    if ndigits < 0 || 8 + 2 * usize::try_from(ndigits).unwrap_or(usize::MAX) != raw.len() {
        return None;
    }
    let count = usize::try_from(ndigits).unwrap_or(0);
    let mut digits = Vec::with_capacity(count);
    for i in 0..count {
        digits.push(u16::from_be_bytes([raw[8 + 2 * i], raw[9 + 2 * i]]));
    }
    let nan = |s: &str| Some(s.to_string());
    match sign {
        0xc000 => return nan("NaN"),
        0xd000 => return nan("Infinity"),
        0xf000 => return nan("-Infinity"),
        _ => {}
    }
    let negative = sign == 0x4000;
    // digit at base-10000 exponent `weight` (0 = the units group); missing or
    // negative weights are 0, which is what makes 0.5 and 1000000.5 render.
    let digit_at = |w: i32| -> u16 {
        let at = i32::from(weight) - w;
        usize::try_from(at)
            .ok()
            .and_then(|at| digits.get(at).copied())
            .unwrap_or(0)
    };
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if weight < 0 {
        out.push('0');
    } else {
        for w in (0..=i32::from(weight)).rev() {
            let d = digit_at(w);
            if w == i32::from(weight) {
                out.push_str(&d.to_string());
            } else {
                out.push_str(&format!("{d:04}"));
            }
        }
    }
    if dscale > 0 {
        out.push('.');
        let mut written = 0u16;
        let mut w: i32 = -1;
        while written < dscale {
            let group = format!("{:04}", digit_at(w));
            let take = (dscale - written).min(4);
            out.push_str(&group[..usize::from(take)]);
            written += take;
            w -= 1;
        }
    }
    Some(out)
}

/// A NUMERIC column decoded to its text form: postgres-types has no FromSql for
/// NUMERIC, so the raw binary is decoded by `numeric_to_text` instead.
struct NumericText<'a>(&'a [u8]);

impl<'a> tokio_postgres::types::FromSql<'a> for NumericText<'a> {
    fn from_sql(
        _ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(NumericText(raw))
    }
    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::NUMERIC
    }
}

/// A column of a type the driver has no FromSql for (a user-defined enum, a
/// domain, a composite, ...) handed back as its raw bytes decoded as UTF-8.
/// PostgreSQL transmits such values in text form (an enum's binary form is
/// its label text), so this recovers the value the scalar fallback's String
/// could not accept.
struct TextFallback<'a>(&'a [u8]);

impl<'a> tokio_postgres::types::FromSql<'a> for TextFallback<'a> {
    fn from_sql(
        _ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(TextFallback(raw))
    }
    fn accepts(_ty: &tokio_postgres::types::Type) -> bool {
        true
    }
}

macro_rules! hydrate_row_fns {
    ($row:ty, $hydrate:ident, $array:ident) => {
fn $hydrate(row: &$row, idx: usize) -> serde_json::Value {
    use tokio_postgres::types::Type;
    let col = &row.columns()[idx];
    // Try each integer width: PG INTEGER is int4, BIGINT is int8, SMALLSERIAL is
    // int2. A single try_get::<i64> fails on int4 columns (the driver refuses the
    // width mismatch), which is why SERIAL columns hydrated as null.
    match col.type_() {
        &Type::INT2 => row
            .try_get::<_, Option<i16>>(idx)
            .ok()
            .flatten()
            .map(|i| serde_json::Value::Number(i.into()))
            .unwrap_or(serde_json::Value::Null),
        &Type::INT4 => row
            .try_get::<_, Option<i32>>(idx)
            .ok()
            .flatten()
            .map(|i| serde_json::Value::Number(i.into()))
            .unwrap_or(serde_json::Value::Null),
        &Type::INT8 => row
            .try_get::<_, Option<i64>>(idx)
            .ok()
            .flatten()
            .map(|i| serde_json::Value::Number(i.into()))
            .unwrap_or(serde_json::Value::Null),
        &Type::OID => row
            .try_get::<_, Option<u32>>(idx)
            .ok()
            .flatten()
            .map(|i| serde_json::Value::Number(i.into()))
            .unwrap_or(serde_json::Value::Null),
        &Type::NUMERIC => row
            .try_get::<_, Option<NumericText>>(idx)
            .ok()
            .flatten()
            .and_then(|n| numeric_to_text(n.0))
            .map(serde_json::Value::String)
            .unwrap_or(serde_json::Value::Null),
        &Type::FLOAT4 => row
            .try_get::<_, Option<f32>>(idx)
            .ok()
            .flatten()
            .and_then(|f| serde_json::Number::from_f64(f64::from(f)))
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        &Type::FLOAT8 => row
            .try_get::<_, Option<f64>>(idx)
            .ok()
            .flatten()
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        &Type::BOOL => row
            .try_get::<_, Option<bool>>(idx)
            .ok()
            .flatten()
            .map(serde_json::Value::Bool)
            .unwrap_or(serde_json::Value::Null),
        &Type::BYTEA => row
            .try_get::<_, Option<&[u8]>>(idx)
            .ok()
            .flatten()
            .map(|b| {
                serde_json::Value::String(b.to_vec().iter().map(|x| format!("{x:02x}")).collect())
            })
            .unwrap_or(serde_json::Value::Null),
        &Type::UUID => row
            .try_get::<_, Option<uuid::Uuid>>(idx)
            .ok()
            .flatten()
            .map(|u| serde_json::Value::String(u.to_string()))
            .unwrap_or(serde_json::Value::Null),
        &Type::JSON | &Type::JSONB => row
            .try_get::<_, Option<serde_json::Value>>(idx)
            .ok()
            .flatten()
            .unwrap_or(serde_json::Value::Null),
        &Type::DATE => row
            .try_get::<_, Option<time::Date>>(idx)
            .ok()
            .flatten()
            .map(|d| {
                serde_json::Value::String(
                    d.format(&time::format_description::well_known::Iso8601::DATE)
                        .unwrap_or_default(),
                )
            })
            .unwrap_or_else(|| infinite_cell(row.try_get::<_, Option<TextFallback>>(idx), col.type_())),
        &Type::TIME => row
            .try_get::<_, Option<time::Time>>(idx)
            .ok()
            .flatten()
            .map(|t| serde_json::Value::String(fmt_time(t)))
            .unwrap_or(serde_json::Value::Null),
        &Type::TIMESTAMP => row
            .try_get::<_, Option<time::PrimitiveDateTime>>(idx)
            .ok()
            .flatten()
            .map(|t| serde_json::Value::String(fmt_timestamp(t)))
            .unwrap_or_else(|| infinite_cell(row.try_get::<_, Option<TextFallback>>(idx), col.type_())),
        &Type::TIMESTAMPTZ => row
            .try_get::<_, Option<time::OffsetDateTime>>(idx)
            .ok()
            .flatten()
            .map(|t| serde_json::Value::String(fmt_timestamptz(t)))
            .unwrap_or_else(|| infinite_cell(row.try_get::<_, Option<TextFallback>>(idx), col.type_())),
        &Type::INTERVAL => row
            .try_get::<_, Option<IntervalText>>(idx)
            .ok()
            .flatten()
            .map(|t| serde_json::Value::String(interval_binary_to_text(t.0)))
            .unwrap_or(serde_json::Value::Null),
        // Any array type: hydrate each element by the member type the server
        // declared, so an int4[] is a list of ints, a uuid[] a list of strings,
        // a numeric[] a list of decimal strings, a date[] a list of ISO dates.
        // The old "try each element type until one parses" chain silently
        // produced null for any element type it did not list (uuid[], int2[],
        // numeric[], date[], time[], timestamp[], json[], bytea[], float4[]).
        _ if matches!(col.type_().kind(), tokio_postgres::types::Kind::Array(_)) => {
            $array(row, idx)
        }
        _ => row
            .try_get::<_, Option<TextFallback>>(idx)
            .ok()
            .flatten()
            .map(|t| {
                serde_json::Value::String(String::from_utf8_lossy(t.0).into_owned())
            })
            .unwrap_or(serde_json::Value::Null),
    }
}

/// Hydrate one array column: read the raw array, then decode each element by
/// the member type the server declared for the column.
fn $array(row: &$row, idx: usize) -> serde_json::Value {
    use tokio_postgres::types::Kind;
    let member = match row.columns()[idx].type_().kind() {
        Kind::Array(m) => m.clone(),
        _ => return serde_json::Value::Null,
    };
    // The array's raw bytes. Row::try_get only hands back a type whose
    // FromSql accepts the column's type, and no scalar type accepts an array,
    // so a wrapper that accepts any array hands back the raw buffer.
    match row.try_get::<_, Option<ArrayRaw>>(idx).ok().flatten() {
        Some(raw) => array_value(&member, raw.0),
        None => serde_json::Value::Null,
    }
}
    };
}

/// A binary array as nested JSON arrays, one level per dimension (the lower
/// bounds are dropped, as every client does). A NULL element is JSON null;
/// an element whose type has no binary decoder falls back to its text form
/// (see `hydro_scalar`), so no element type is silently dropped.
fn array_value(member: &tokio_postgres::types::Type, raw: &[u8]) -> serde_json::Value {
    use fallible_iterator::FallibleIterator as _;
    let Ok(array) = postgres_protocol::types::array_from_sql(raw) else {
        return serde_json::Value::Null;
    };
    let Ok(dimensions) = array.dimensions().collect::<Vec<_>>() else {
        return serde_json::Value::Null;
    };
    let mut level = Vec::new();
    let mut values = array.values();
    while let Ok(Some(elem)) = values.next() {
        level.push(hydro_scalar(member, elem));
    }
    for len in dimensions.iter().skip(1).rev().map(|d| d.len.max(0) as usize) {
        let mut grouped = Vec::with_capacity(level.len() / len.max(1));
        let mut items = level.into_iter();
        loop {
            let chunk: Vec<serde_json::Value> = items.by_ref().take(len).collect();
            if chunk.is_empty() {
                break;
            }
            grouped.push(serde_json::Value::Array(chunk));
        }
        level = grouped;
    }
    serde_json::Value::Array(level)
}

hydrate_row_fns!(sio::Row, hydrate_column, hydrate_array);
// The batch engine's connection is a tokio-postgres one.
hydrate_row_fns!(sql::Row, hydrate_column_tokio, hydrate_array_tokio);

/// Decode one array element (its raw bytes in the member type's binary wire
/// form, or None for NULL) by the member type. Numbers, bools, strings, uuids,
/// dates and times decode to their JSON form; json/jsonb decode to their
/// parsed value; anything else (numeric, bytea, interval, and the exotic
/// types) decodes to its PostgreSQL text form, the same fallback a scalar
/// column of that type uses.
fn hydro_scalar(member: &tokio_postgres::types::Type, raw: Option<&[u8]>) -> serde_json::Value {
    use tokio_postgres::types::{FromSql, Type};
    // A domain's elements travel in the wire form of its base type.
    if let tokio_postgres::types::Kind::Domain(base) = member.kind() {
        return hydro_scalar(base, raw);
    }
    let raw = match raw {
        Some(r) => r,
        None => return serde_json::Value::Null,
    };
    // Each arm decodes the member type's binary wire form with that type's own
    // FromSql, so the element comes back exactly as a scalar column of the
    // same type would.
    match *member {
        Type::BOOL => <bool as FromSql>::from_sql(member, raw)
            .map(serde_json::Value::Bool)
            .unwrap_or(serde_json::Value::Null),
        Type::INT2 => <i16 as FromSql>::from_sql(member, raw)
            .map(|v| serde_json::Value::from(i64::from(v)))
            .unwrap_or(serde_json::Value::Null),
        Type::INT4 => <i32 as FromSql>::from_sql(member, raw)
            .map(|v| serde_json::Value::from(i64::from(v)))
            .unwrap_or(serde_json::Value::Null),
        Type::INT8 => <i64 as FromSql>::from_sql(member, raw)
            .map(serde_json::Value::from)
            .unwrap_or(serde_json::Value::Null),
        Type::OID => <u32 as FromSql>::from_sql(member, raw)
            .map(|v| serde_json::Value::from(i64::from(v)))
            .unwrap_or(serde_json::Value::Null),
        Type::FLOAT4 => <f32 as FromSql>::from_sql(member, raw)
            .map(|v| float_value(f64::from(v)))
            .unwrap_or(serde_json::Value::Null),
        Type::FLOAT8 => <f64 as FromSql>::from_sql(member, raw)
            .map(float_value)
            .unwrap_or(serde_json::Value::Null),
        Type::NUMERIC => numeric_to_text(raw)
            .map(serde_json::Value::String)
            .unwrap_or(serde_json::Value::Null),
        Type::BYTEA => serde_json::Value::String(
            postgres_protocol::types::bytea_from_sql(raw)
                .iter()
                .map(|x| format!("{x:02x}"))
                .collect::<String>(),
        ),
        Type::UUID => <uuid::Uuid as FromSql>::from_sql(member, raw)
            .map(|u| serde_json::Value::String(u.to_string()))
            .unwrap_or(serde_json::Value::Null),
        Type::DATE => <time::Date as FromSql>::from_sql(member, raw)
            .map(|d| {
                serde_json::Value::String(
                    d.format(&time::format_description::well_known::Iso8601::DATE)
                        .unwrap_or_default(),
                )
            })
            .unwrap_or_else(|_| infinite_value(member, raw)),
        Type::TIME => <time::Time as FromSql>::from_sql(member, raw)
            .map(|t| serde_json::Value::String(fmt_time(t)))
            .unwrap_or(serde_json::Value::Null),
        Type::TIMESTAMP => <time::PrimitiveDateTime as FromSql>::from_sql(member, raw)
            .map(|t| serde_json::Value::String(fmt_timestamp(t)))
            .unwrap_or_else(|_| infinite_value(member, raw)),
        Type::TIMESTAMPTZ => <time::OffsetDateTime as FromSql>::from_sql(member, raw)
            .map(|t| serde_json::Value::String(fmt_timestamptz(t)))
            .unwrap_or_else(|_| infinite_value(member, raw)),
        Type::JSON | Type::JSONB => {
            // A json/jsonb element carries a one-byte version prefix (1 for
            // jsonb); the rest is the JSON text.
            let body = if raw.first() == Some(&1) { &raw[1..] } else { raw };
            serde_json::from_slice::<serde_json::Value>(body).unwrap_or(serde_json::Value::Null)
        }
        Type::INTERVAL => serde_json::Value::String(interval_binary_to_text(raw)),
        _ => {
            // Every other type (text, varchar, char, name, inet, cidr,
            // macaddr, point, a user-defined enum, ...) has no binary decoder
            // here: its wire form is the PostgreSQL text representation, so
            // hand it back as text (the scalar fallback's behaviour).
            serde_json::Value::String(String::from_utf8_lossy(raw).into_owned())
        }
    }
}

/// A float array element: a number, or for a non-finite one the string the
/// Python layer converts back (`NaN`, `Infinity`, `-Infinity`; JSON has no number
/// for them, and the scenario encoder never sees an array element as text).
fn float_value(v: f64) -> serde_json::Value {
    match serde_json::Number::from_f64(v) {
        Some(n) => serde_json::Value::Number(n),
        None if v.is_nan() => serde_json::Value::String("NaN".to_string()),
        None if v > 0.0 => serde_json::Value::String("Infinity".to_string()),
        None => serde_json::Value::String("-Infinity".to_string()),
    }
}

/// The JSON form of an infinite DATE/TIMESTAMP/TIMESTAMPTZ (see
/// `codec::infinite_temporal`), null for anything else the `time` crate refused.
fn infinite_value(ty: &tokio_postgres::types::Type, raw: &[u8]) -> serde_json::Value {
    codec::infinite_temporal(ty, raw)
        .map(|text| serde_json::Value::String(text.to_string()))
        .unwrap_or(serde_json::Value::Null)
}

fn infinite_cell<E>(
    raw: Result<Option<TextFallback>, E>,
    ty: &tokio_postgres::types::Type,
) -> serde_json::Value {
    match raw {
        Ok(Some(raw)) => infinite_value(ty, raw.0),
        _ => serde_json::Value::Null,
    }
}

/// An INTERVAL column's raw 16-byte binary form: postgres-types has no
/// FromSql for INTERVAL, so the buffer is handed back untouched for
/// `interval_binary_to_text` to decode. The layout is PostgreSQL's
/// `TimeIntervalADT`: `int64 time` (microseconds), `int32 day`, `int32 month`,
/// big-endian.
struct IntervalText<'a>(&'a [u8]);

impl<'a> tokio_postgres::types::FromSql<'a> for IntervalText<'a> {
    fn from_sql(
        _ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(IntervalText(raw))
    }
    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        *ty == tokio_postgres::types::Type::INTERVAL
    }
}

/// Decode PostgreSQL's 16-byte binary interval to its text form
/// (`"1 year 1 mon 1 day 02:03:04"`), the form the server's `interval_out`
/// produces ("postgres" style) and the DBAPI parses into a
/// `datetime.timedelta`. A month count of 12 or more is rendered as years plus
/// remaining months (PostgreSQL's own split), so 13 months reads "1 year 1 mon".
/// Every field carries its own sign, and a positive field after a negative one
/// gets an explicit `+` (`"-1 days +01:00:00"`), exactly as `interval_out`
/// writes it. The two infinite values read `infinity` and `-infinity`.
fn interval_binary_to_text(raw: &[u8]) -> String {
    if raw.len() < 16 {
        return String::new();
    }
    let us = i64::from_be_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    let day = i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
    let month = i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
    if us == i64::MAX && day == i32::MAX && month == i32::MAX {
        return "infinity".to_string();
    }
    if us == i64::MIN && day == i32::MIN && month == i32::MIN {
        return "-infinity".to_string();
    }
    let mut out = String::new();
    let mut before = false;
    for (value, unit) in [(month / 12, "year"), (month % 12, "mon"), (day, "day")] {
        if value == 0 {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
            if before && value > 0 {
                out.push('+');
            }
        }
        out.push_str(&format!("{value} {unit}"));
        if value != 1 {
            out.push('s');
        }
        before = value < 0;
    }
    if us != 0 || out.is_empty() {
        if !out.is_empty() {
            out.push(' ');
        }
        if us < 0 {
            out.push('-');
        } else if before {
            out.push('+');
        }
        let us = us.unsigned_abs();
        let hours = us / 3_600_000_000;
        let minutes = (us % 3_600_000_000) / 60_000_000;
        let seconds = (us % 60_000_000) / 1_000_000;
        let micros = us % 1_000_000;
        out.push_str(&format!("{:02}:{:02}:{:02}", hours, minutes, seconds));
        if micros != 0 {
            out.push_str(&format!(".{micros:06}"));
        }
    }
    out
}

/// An array column's raw bytes: no scalar FromSql accepts an array type, so
/// this wrapper accepts any array and hands back the buffer untouched, for
/// `postgres_protocol::types::array_from_sql` to parse.
struct ArrayRaw<'a>(&'a [u8]);

impl<'a> tokio_postgres::types::FromSql<'a> for ArrayRaw<'a> {
    fn from_sql(
        _ty: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(ArrayRaw(raw))
    }
    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        matches!(
            ty.kind(),
            tokio_postgres::types::Kind::Array(_)
        )
    }
}

/// Format a time the way Python's `time.isoformat` does: `HH:MM:SS` always,
/// `.ffffff` only when the microsecond is nonzero. Mirrors `sql.rs fmt_time`.
fn fmt_time(t: time::Time) -> String {
    let micros = t.microsecond();
    let mut s = format!("{:02}:{:02}:{:02}", t.hour(), t.minute(), t.second());
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    s
}

/// Format a naive timestamp like Python's `datetime.isoformat`:
/// `YYYY-MM-DDTHH:MM:SS[.ffffff]`, no offset. Mirrors `sql.rs fmt_timestamp`.
fn fmt_timestamp(t: time::PrimitiveDateTime) -> String {
    let date_str = t
        .date()
        .format(&time::format_description::well_known::Iso8601::DATE)
        .unwrap_or_default();
    let time = t.time();
    let micros = time.microsecond();
    let mut s = format!(
        "{date_str}T{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    );
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    s
}

/// Format a timestamptz like Python's `datetime.isoformat` with UTC offset:
/// `YYYY-MM-DDTHH:MM:SS[.ffffff]+HH:MM` (or `Z` for UTC). Mirrors `sql.rs
/// fmt_timestamptz`.
fn fmt_timestamptz(t: time::OffsetDateTime) -> String {
    let date_str = t
        .date()
        .format(&time::format_description::well_known::Iso8601::DATE)
        .unwrap_or_default();
    let time = t.time();
    let micros = time.microsecond();
    let mut s = format!(
        "{date_str}T{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    );
    if micros != 0 {
        s.push_str(&format!(".{micros:06}"));
    }
    let offset = t.offset();
    let mins = offset.whole_minutes() as i32;
    if mins == 0 {
        s.push('Z');
    } else {
        let sign = if mins < 0 { '-' } else { '+' };
        let am = mins.abs();
        s.push_str(&format!("{sign}{:02}:{:02}", am / 60, am % 60));
    }
    s
}

/// Connect a batch. Returns a handle, or null with `*err` set to a NUL-terminated
/// message. The caller must `ffi_batch_free` it.
///
/// # Safety
///
/// `dsn` must be a NUL-terminated UTF-8 connection string; `err` must be a
/// writable `*mut *mut u8` the function may set on failure.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_connect(dsn: *const u8, err: *mut *mut u8) -> *mut FfiBatch {
    let dsn = unsafe { std::ffi::CStr::from_ptr(dsn as *const std::os::raw::c_char) };
    let dsn = match dsn.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => {
            unsafe { *err = cstring("dsn is not valid UTF-8") };
            return std::ptr::null_mut();
        }
    };
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            unsafe { *err = cstring(&format!("tokio runtime: {e}")) };
            return std::ptr::null_mut();
        }
    };
    match rt.block_on(Batch::connect(&dsn)) {
        Ok(b) => Box::into_raw(Box::new(FfiBatch { rt, inner: b })),
        Err(e) => {
            unsafe { *err = cstring(&e) };
            std::ptr::null_mut()
        }
    }
}

/// Run one scenario (a path to a .json file) on the batch. Returns an owned
/// `FfiOutcome`; the caller frees it with `ffi_outcome_free`. Null only on a
/// fatal allocation failure.
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `path` must be
/// a NUL-terminated UTF-8 file path.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_run(handle: *mut FfiBatch, path: *const u8) -> *mut FfiOutcome {
    let path = unsafe { std::ffi::CStr::from_ptr(path as *const std::os::raw::c_char) };
    let path = match path.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return Box::into_raw(Box::new(ffi_error("path is not valid UTF-8"))),
    };
    let scenario = match load_scenario(&path) {
        Ok(s) => s,
        Err(e) => return Box::into_raw(Box::new(ffi_error(&e))),
    };
    let batch = unsafe { &mut (*handle).inner };
    let outcome = unsafe { (*handle).rt.block_on(batch.run_scenario(&scenario)) };
    Box::into_raw(Box::new(ffi_from_outcome(outcome)))
}

/// Run every scenario under `dir` (its *.json children, sorted) on the batch.
/// Returns a NUL-terminated JSON array of `FfiOutcome`-shaped objects
/// (`{"id":..,"outputs":[..]}` or `{"id":..,"error":..}`); the caller frees it
/// with `ffi_free_string`. Null on a fatal failure.
///
/// # Safety
///
/// `handle` must be a live `FfiBatch` from `ffi_batch_connect`; `dir` must be
/// a NUL-terminated UTF-8 path.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_run_dir(handle: *mut FfiBatch, dir: *const u8) -> *mut u8 {
    let dir = unsafe { std::ffi::CStr::from_ptr(dir as *const std::os::raw::c_char) };
    let dir = match dir.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return cstring("dir is not valid UTF-8"),
    };
    let files = match collect_files(&[dir]) {
        Ok(f) => f,
        Err(e) => return cstring(&e),
    };
    let batch = unsafe { &mut (*handle).inner };
    let mut results = Vec::new();
    for f in &files {
        let scenario = match load_scenario(f) {
            Ok(s) => s,
            Err(e) => {
                results.push(json!({"id": f, "error": e}));
                continue;
            }
        };
        let outcome = unsafe { (*handle).rt.block_on(batch.run_scenario(&scenario)) };
        results.push(match outcome.outputs {
            Some(outputs) => json!({"id": outcome.scenario_id, "outputs": outputs}),
            None => json!({"id": outcome.scenario_id, "error": outcome.error}),
        });
    }
    unsafe { (*handle).rt.block_on(batch.finish()) };
    cstring(&serde_json::to_string(&results).unwrap_or_else(|_| "[]".into()))
}

/// Free a batch handle.
///
/// # Safety
///
/// `handle` must be null or an `FfiBatch` returned by `ffi_batch_connect`
/// and not yet freed.
#[no_mangle]
pub unsafe extern "C" fn ffi_batch_free(handle: *mut FfiBatch) {
    if !handle.is_null() {
        unsafe { drop(Box::from_raw(handle)) };
    }
}

/// Free a plain-connection handle (`ffi_conn_connect`). The DBAPI layer owns
/// one of these per `dbapi.Connection`; freeing it as an `FfiBatch` (the
/// batch's handle type) would drop a `Client` as a `Batch` and crash, so the
/// two free functions are distinct.
///
/// # Safety
///
/// `handle` must be null or an `FfiConn` returned by `ffi_conn_connect` and
/// not yet freed.
#[no_mangle]
pub unsafe extern "C" fn ffi_conn_free(handle: *mut FfiConn) {
    if !handle.is_null() {
        unsafe { drop(Box::from_raw(handle)) };
    }
}

/// Free an `FfiOutcome`.
///
/// # Safety
///
/// `out` must be null or an `FfiOutcome` returned by `ffi_batch_run` and not
/// yet freed.
#[no_mangle]
pub unsafe extern "C" fn ffi_outcome_free(out: *mut FfiOutcome) {
    if out.is_null() {
        return;
    }
    let o = unsafe { Box::from_raw(out) };
    if !o.scenario_id.is_null() {
        unsafe { free_cstring(o.scenario_id) };
    }
    if !o.json.is_null() {
        unsafe { free_cstring(o.json) };
    }
}

/// Free a NUL-terminated string returned by an `ffi_*` function.
///
/// # Safety
///
/// `s` must be null or a string returned by an `ffi_*` function (from
/// `cstring`) and not yet freed.
#[no_mangle]
pub unsafe extern "C" fn ffi_free_string(s: *mut u8) {
    if !s.is_null() {
        unsafe { free_cstring(s) };
    }
}

/// Reclaim a `cstring` allocation. The layout is rebuilt from the NUL-terminated
/// length, which is exact for the JSON/text these functions return (no interior
/// NULs: serde_json escapes control characters and the scenario ids are UUIDs).
///
/// SAFETY: `s` must come from `cstring` and not yet be freed.
unsafe fn free_cstring(s: *mut u8) {
    let len = unsafe { std::ffi::CStr::from_ptr(s as *const std::os::raw::c_char) }
        .to_bytes()
        .len();
    let layout = std::alloc::Layout::from_size_align_unchecked(len + 1, 1);
    std::alloc::dealloc(s, layout);
}

fn ffi_error(msg: &str) -> FfiOutcome {
    FfiOutcome {
        kind: 1,
        scenario_id: std::ptr::null_mut(),
        json: cstring(msg),
        json_len: msg.len(),
    }
}

fn ffi_from_outcome(o: BatchOutcome) -> FfiOutcome {
    let (kind, json) = match o.outputs {
        Some(outputs) => (
            0,
            cstring(&serde_json::to_string(&outputs).unwrap_or_else(|_| "[]".into())),
        ),
        None => (1, cstring(&o.error.unwrap_or_default())),
    };
    FfiOutcome {
        kind,
        scenario_id: cstring(&o.scenario_id),
        json,
        json_len: 0,
    }
}

/// A NUL-terminated copy of `s`, allocated with `std::alloc` so the matching
/// `free_cstring` can reclaim it with the layout rebuilt from its length.
/// (Freeing a `Vec`'s pointer with `Box::from_raw`, or vice versa, is UB and
/// corrupts the allocator — the intermittent segfaults this replaces.)
fn cstring(s: &str) -> *mut u8 {
    let bytes = s.as_bytes();
    let layout = unsafe { std::alloc::Layout::from_size_align_unchecked(bytes.len() + 1, 1) };
    let ptr = unsafe { std::alloc::alloc(layout) };
    if ptr.is_null() {
        return std::ptr::null_mut();
    }
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len());
        *ptr.add(bytes.len()) = 0;
    }
    ptr
}

#[cfg(test)]
mod executemany_tests {
    use super::{expand_rows, parse_columns, unnest_sql};

    #[test]
    fn the_first_keyword_skips_line_and_block_comments() {
        assert_eq!(crate::first_keyword("-- c\nrollback;"), "rollback");
        assert_eq!(crate::first_keyword("  -- a\n-- b\n /* c */ BEGIN"), "BEGIN");
        assert_eq!(crate::first_keyword("-- only a comment"), "");
        assert_eq!(crate::first_keyword("/* c */select 1"), "select");
    }

    #[test]
    fn unnest_rewrites_casts_and_keeps_the_tail() {
        let sql = "INSERT INTO t (a, b, c) VALUES ($1::INTEGER, lower($2), $3::NUMERIC(10, 2)) ON CONFLICT (a) DO NOTHING";
        assert_eq!(
            unnest_sql(sql, 3).as_deref(),
            Some(
                "INSERT INTO t (a, b, c) SELECT u.c1::INTEGER, lower(u.c2), u.c3::NUMERIC(10, 2) \
                 FROM unnest($1, $2, $3) AS u(c1, c2, c3) WHERE true ON CONFLICT (a) DO NOTHING"
            )
        );
    }

    #[test]
    fn unnest_handles_a_reused_placeholder() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, $1 + 1)";
        assert_eq!(
            unnest_sql(sql, 1).as_deref(),
            Some("INSERT INTO t (a, b) SELECT u.c1, u.c1 + 1 FROM unnest($1) AS u(c1)")
        );
    }

    #[test]
    fn unnest_declines_what_values_alone_can_express() {
        assert!(unnest_sql("INSERT INTO t (a, b) VALUES ($1, DEFAULT)", 1).is_none());
        assert!(unnest_sql("INSERT INTO t (a) VALUES ($1), ($2)", 1).is_none());
        assert!(unnest_sql("INSERT INTO t (a, b) VALUES ($1, 'x\\'y')", 1).is_none());
        assert!(unnest_sql("INSERT INTO t (a) VALUES ($1) ON CONFLICT (a) DO UPDATE SET a = $2", 2).is_none());
        assert!(unnest_sql("INSERT INTO t (a, b) VALUES ($1, 2)", 2).is_none());
        assert!(unnest_sql("INSERT INTO t (a) VALUES (now())", 1).is_none());
    }

    #[test]
    fn unnest_ignores_placeholders_inside_quotes() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, '$9 (x')";
        assert_eq!(
            unnest_sql(sql, 1).as_deref(),
            Some("INSERT INTO t (a, b) SELECT u.c1, '$9 (x' FROM unnest($1) AS u(c1)")
        );
    }

    #[test]
    fn expand_rows_repeats_the_row_and_flattens_by_row() {
        let columns = parse_columns("[[1,2,3],[\"a\",\"b\",\"c\"]]").unwrap();
        let (sql, params) = expand_rows("INSERT INTO t (a, b) VALUES ($1, $2)", columns).unwrap();
        assert_eq!(
            sql,
            "INSERT INTO t (a, b) VALUES ($1, $2),  ($3, $4),  ($5, $6)"
        );
        let flat: Vec<String> = params.iter().map(|v| v.to_string()).collect();
        assert_eq!(flat, ["1", "\"a\"", "2", "\"b\"", "3", "\"c\""]);
    }

    #[test]
    fn parse_columns_rejects_ragged_input() {
        assert!(parse_columns("[[1,2],[3]]").is_err());
        assert!(parse_columns("[]").is_err());
        assert!(parse_columns("[[]]").is_err());
    }

    fn interval_bytes(us: i64, day: i32, month: i32) -> Vec<u8> {
        let mut raw = us.to_be_bytes().to_vec();
        raw.extend_from_slice(&day.to_be_bytes());
        raw.extend_from_slice(&month.to_be_bytes());
        raw
    }

    #[test]
    fn interval_text_signs_each_field_like_interval_out() {
        let text = |us, day, month| crate::interval_binary_to_text(&interval_bytes(us, day, month));
        assert_eq!(text(0, 0, 0), "00:00:00");
        assert_eq!(text(3_661_000_000, 1, 14), "1 year 2 mons 1 day 01:01:01");
        assert_eq!(text(-3_600_000_000, 1, 0), "1 day -01:00:00");
        assert_eq!(text(3_600_000_000, -1, 0), "-1 days +01:00:00");
        assert_eq!(text(45_045_500_000, -45, 0), "-45 days +12:30:45.500000");
        assert_eq!(text(-1, -1, -13), "-1 years -1 mons -1 days -00:00:00.000001");
        assert_eq!(text(0, 3, -3), "-3 mons +3 days");
    }

    #[test]
    fn interval_text_names_the_infinities() {
        let text = |us, day, month| crate::interval_binary_to_text(&interval_bytes(us, day, month));
        assert_eq!(text(i64::MAX, i32::MAX, i32::MAX), "infinity");
        assert_eq!(text(i64::MIN, i32::MIN, i32::MIN), "-infinity");
    }
}
