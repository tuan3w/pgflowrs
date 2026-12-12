//! Property tests of `sio::Core` against generated backend transcripts (no server).
//!
//! A *script* is a list of request groups (one request, or two pipelined with
//! `join`), each with the exact server reply in legal order for its kind
//! (startup, Parse/Describe/Sync, Bind/Execute/Sync, simple Query, type lookups
//! through pg_type, Close batches), noise messages (Notice, ParameterStatus,
//! Notification) between any two messages, and the outcome the model expects.
//! The properties:
//!   * the outcome equals the model's, under whole / byte-at-a-time / random splits,
//!   * every request is finished once its ReadyForQuery has been fed and the core
//!     is in sync afterwards (a probe request still works),
//!   * mutated or garbage bytes never panic and, after EOF, leave no request pending.
mod common;

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use common::backend as be;
use common::Rng;
use common::*;
use futures_util::StreamExt as _;
use proptest::prelude::*;
use sqlahydrate::sio::{Client, Core, Kind, Statement, ToSql, Type};

// -- script model ---------------------------------------------------------------------------

const BUILTIN: &[u32] = &[16, 17, 20, 21, 23, 25, 700, 701, 1043, 1082, 1114, 1184, 1700, 2950, 3802, 1007, 1009];
const ENUM_OID: u32 = 70001;
const DOMAIN_OID: u32 = 70002;
const MISSING_OID: u32 = 70003;

#[derive(Clone, Debug)]
enum Spec {
    Simple,
    Prepare,
    Exec { id: usize, nparams: usize },
}

#[derive(Clone, Debug)]
struct Round {
    out: String,
    reply: Vec<u8>,
}

#[derive(Clone, Debug)]
struct ScriptOp {
    spec: Spec,
    rounds: Vec<Round>,
    expect: String,
}

#[derive(Clone, Debug)]
struct Group {
    drops: Vec<usize>,
    ops: Vec<ScriptOp>,
}

#[derive(Clone, Debug)]
struct Script {
    groups: Vec<Group>,
}

struct Builder {
    rng: Rng,
    known: HashSet<u32>,
    alive: Vec<(usize, usize, usize)>, // id, ncols, nparams
    next_id: usize,
    allow_lookup: bool,
}

const WORDS: &[&str] = &["alpha", "bêta", "γ", "line\nbreak", "tab\there", "", "x y z", "quote\"s"];

impl Builder {
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.rng.below(items.len())]
    }

    fn word(&mut self) -> String {
        self.pick(WORDS).to_string()
    }

    fn chance(&mut self, one_in: usize) -> bool {
        self.rng.below(one_in) == 0
    }

    fn noise(&mut self) -> Vec<u8> {
        match self.rng.below(3) {
            0 => be::notice("noise"),
            1 => be::parameter_status("TimeZone", "UTC"),
            _ => be::notification(9, "chan", "payload"),
        }
    }

    fn interleave(&mut self, messages: Vec<Vec<u8>>) -> Vec<u8> {
        let mut out = Vec::new();
        for m in messages {
            while self.chance(4) {
                let n = self.noise();
                out.extend(n);
            }
            out.extend(m);
        }
        while self.chance(4) {
            let n = self.noise();
            out.extend(n);
        }
        out
    }

    /// An ErrorResponse and the `Error::detail()` text it must produce.
    fn error(&mut self) -> (Vec<u8>, String) {
        let sev = *self.pick(&["ERROR", "FATAL", "PANIC"]);
        let code = format!("{:05}", self.rng.below(99999));
        let msg = format!("{} {}", self.word(), self.rng.below(1000));
        let detail = self.chance(2).then(|| self.word());
        let hint = self.chance(2).then(|| self.word());
        let mut expect = format!("db error: {sev}: {msg}");
        if let Some(d) = &detail {
            expect.push_str(&format!("\nDETAIL: {d}"));
        }
        if let Some(h) = &hint {
            expect.push_str(&format!("\nHINT: {h}"));
        }
        (be::error(sev, &code, &msg, detail.as_deref(), hint.as_deref()), expect)
    }

    fn cells(&mut self, n: usize) -> Vec<Option<Vec<u8>>> {
        (0..n)
            .map(|_| {
                if self.chance(4) {
                    None
                } else {
                    let len = self.rng.below(12);
                    Some((0..len).map(|_| self.rng.below(256) as u8).collect())
                }
            })
            .collect()
    }

    fn oid(&mut self) -> u32 {
        if self.allow_lookup && self.chance(5) {
            *self.pick(&[ENUM_OID, DOMAIN_OID, MISSING_OID])
        } else {
            *self.pick(BUILTIN)
        }
    }

    fn drops_for_group(&mut self) -> Vec<usize> {
        let mut drops = Vec::new();
        while !self.alive.is_empty() && self.chance(5) {
            let at = self.rng.below(self.alive.len());
            drops.push(self.alive.remove(at).0);
        }
        drops
    }

    fn render_type(oid: u32) -> String {
        match oid {
            ENUM_OID => "70001:mood:enum[a|b]".to_string(),
            DOMAIN_OID => "70002:posint:domain(23)".to_string(),
            _ => {
                let t = Type::from_oid(oid).expect("builtin");
                format!("{}:{}", t.oid(), t.name())
            }
        }
    }

    fn prepare(&mut self) -> ScriptOp {
        if self.chance(5) {
            let (err, expect) = self.error();
            let mut reply = err;
            reply.extend(be::ready(b'I'));
            return ScriptOp {
                spec: Spec::Prepare,
                rounds: vec![Round { out: "PDS".into(), reply }],
                expect: format!("P err {expect}"),
            };
        }
        let nparams = self.rng.below(4);
        let ncols = self.rng.below(4);
        let params: Vec<u32> = (0..nparams).map(|_| self.oid()).collect();
        let cols: Vec<u32> = (0..ncols).map(|_| self.oid()).collect();
        let names: Vec<String> = (0..ncols).map(|i| format!("col{i}")).collect();
        let mut msgs = vec![be::parse_complete(), be::param_desc(&params)];
        if ncols == 0 {
            msgs.push(be::no_data());
        } else {
            let fields: Vec<(&str, u32)> = names.iter().map(String::as_str).zip(cols.iter().copied()).collect();
            msgs.push(be::row_desc(&fields));
        }
        msgs.push(be::ready(b'I'));
        let mut rounds = vec![Round { out: "PDS".into(), reply: self.interleave(msgs) }];
        let mut failed: Option<String> = None;
        for oid in params.iter().chain(cols.iter()).copied().collect::<Vec<_>>() {
            if BUILTIN.contains(&oid) || self.known.contains(&oid) {
                continue;
            }
            let type_row_desc = be::row_desc(&[
                ("typname", 25),
                ("typtype", 18),
                ("typelem", 26),
                ("rngsubtype", 26),
                ("typbasetype", 26),
                ("nspname", 19),
                ("typrelid", 26),
            ]);
            if oid == MISSING_OID {
                let mut r = vec![type_row_desc, be::command_complete("SELECT 0"), be::ready(b'I')];
                if self.chance(3) {
                    r.insert(0, be::notice("lookup"));
                }
                rounds.push(Round { out: "Q".into(), reply: r.concat() });
                failed = Some("unexpected message from server".to_string());
                break;
            }
            if self.chance(8) {
                let (err, expect) = self.error();
                let mut r = err;
                r.extend(be::ready(b'I'));
                rounds.push(Round { out: "Q".into(), reply: r });
                failed = Some(expect);
                break;
            }
            if oid == ENUM_OID {
                let mut r = vec![type_row_desc];
                r.push(be::data_row(&[Some(b"mood"), Some(b"e"), Some(b"0"), None, Some(b"0"), Some(b"public"), Some(b"0")]));
                r.push(be::command_complete("SELECT 1"));
                r.push(be::ready(b'I'));
                rounds.push(Round { out: "Q".into(), reply: self.interleave(r) });
                let r = vec![
                    be::row_desc(&[("enumlabel", 19)]),
                    be::data_row(&[Some(b"a")]),
                    be::data_row(&[Some(b"b")]),
                    be::command_complete("SELECT 2"),
                    be::ready(b'I'),
                ];
                rounds.push(Round { out: "Q".into(), reply: self.interleave(r) });
            } else {
                let r = vec![
                    type_row_desc,
                    be::data_row(&[Some(b"posint"), Some(b"d"), Some(b"0"), None, Some(b"23"), Some(b"public"), Some(b"0")]),
                    be::command_complete("SELECT 1"),
                    be::ready(b'I'),
                ];
                rounds.push(Round { out: "Q".into(), reply: self.interleave(r) });
            }
            self.known.insert(oid);
        }
        let expect = match failed {
            Some(e) => format!("P err {e}"),
            None => {
                let p: Vec<String> = params.iter().map(|&o| Self::render_type(o)).collect();
                let c: Vec<String> = names
                    .iter()
                    .zip(&cols)
                    .map(|(n, &o)| format!("{n}={}", Self::render_type(o)))
                    .collect();
                // The statement exists server-side only when everything resolved.
                self.alive.push((usize::MAX, ncols, nparams));
                format!("P ok params=[{}] cols=[{}]", p.join(","), c.join(","))
            }
        };
        ScriptOp { spec: Spec::Prepare, rounds, expect }
    }

    fn simple(&mut self) -> ScriptOp {
        let mut msgs = Vec::new();
        let mut expect = "S ok".to_string();
        for _ in 0..self.rng.below(4) {
            match self.rng.below(3) {
                0 => {
                    msgs.push(be::row_desc(&[("a", 25), ("b", 23)]));
                    for _ in 0..self.rng.below(4) {
                        let cells = self.cells(2);
                        let refs: Vec<Option<&[u8]>> = cells.iter().map(|c| c.as_deref()).collect();
                        msgs.push(be::data_row(&refs));
                    }
                    msgs.push(be::command_complete("SELECT 3"));
                }
                1 => msgs.push(be::command_complete("INSERT 0 1")),
                _ => msgs.push(be::empty_query()),
            }
        }
        if self.chance(3) {
            let (err, e) = self.error();
            msgs.push(err);
            expect = format!("S err {e}");
        }
        msgs.push(be::ready(b'I'));
        ScriptOp { spec: Spec::Simple, rounds: vec![Round { out: "Q".into(), reply: self.interleave(msgs) }], expect }
    }

    fn exec(&mut self, id: usize, ncols: usize, nparams: usize) -> ScriptOp {
        let mut msgs = Vec::new();
        let mut rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        let mut affected: Option<u64> = None;
        let mut err: Option<String> = None;
        let mode = self.rng.below(5);
        if mode == 0 {
            let (e, text) = self.error();
            msgs.push(e);
            err = Some(text);
        } else {
            msgs.push(be::bind_complete());
            for _ in 0..self.rng.below(6) {
                let cells = self.cells(ncols);
                let refs: Vec<Option<&[u8]>> = cells.iter().map(|c| c.as_deref()).collect();
                msgs.push(be::data_row(&refs));
                rows.push(cells);
            }
            if mode == 1 {
                let (e, text) = self.error();
                msgs.push(e);
                err = Some(text);
            } else {
                let n = self.rng.below(1000) as u64;
                let tag = *self.pick(&["SELECT", "INSERT 0", "UPDATE", "DELETE", "COPY"]);
                msgs.push(be::command_complete(&format!("{tag} {n}")));
                affected = Some(n);
            }
        }
        msgs.push(be::ready(b'I'));
        ScriptOp {
            spec: Spec::Exec { id, nparams },
            rounds: vec![Round { out: "BES".into(), reply: self.interleave(msgs) }],
            expect: format!("E rows={rows:?} affected={affected:?} err={err:?}"),
        }
    }
}

fn build_script(seed: u64, plan: &[(u8, u64)], allow_lookup: bool) -> Script {
    let mut b = Builder { rng: Rng(seed | 1), known: HashSet::new(), alive: vec![], next_id: 0, allow_lookup };
    let mut groups = Vec::new();
    for &(kind, s) in plan {
        b.rng = Rng((seed ^ s.rotate_left(17)) | 1);
        let drops = b.drops_for_group();
        let closers = drops.len();
        let want_pair = kind % 4 == 3;
        let mut ops: Vec<ScriptOp> = Vec::new();
        let count = if want_pair { 2 } else { 1 };
        let mut new_alive: Vec<(usize, usize, usize)> = Vec::new();
        let alive_at_start = b.alive.clone();
        for _ in 0..count {
            let known_before = b.known.clone();
            let new_alive_before = new_alive.len();
            let before_alive = b.alive.len();
            let op = match (kind % 4, b.rng.below(3)) {
                (0, _) | (3, 0) => b.simple(),
                (1, _) | (3, 1) => {
                    let before = b.alive.len();
                    let op = b.prepare();
                    if b.alive.len() > before {
                        // Assign the real id at the end; move out of the exec-visible set.
                        let entry = b.alive.pop().unwrap();
                        new_alive.push(entry);
                    }
                    op
                }
                _ => {
                    if alive_at_start.is_empty() {
                        let op = b.prepare();
                        if b.alive.len() > before_alive {
                            new_alive.push(b.alive.pop().unwrap());
                        }
                        op
                    } else {
                        let (id, ncols, nparams) = alive_at_start[b.rng.below(alive_at_start.len())];
                        b.exec(id, ncols, nparams)
                    }
                }
            };
            // Multi-round ops (type lookups) cannot be pipelined with a partner.
            if want_pair && (op.rounds.len() != 1 || (ops.len() == 1 && ops[0].rounds.len() != 1)) {
                if ops.is_empty() {
                    ops.push(op);
                } else {
                    b.known = known_before;
                    new_alive.truncate(new_alive_before);
                }
                break;
            }
            ops.push(op);
        }
        // Statement ids follow completion order: only successful prepares get one.
        for entry in new_alive {
            let id = b.next_id;
            b.next_id += 1;
            b.alive.push((id, entry.1, entry.2));
        }
        // The closers' request rides in front of the group's first request.
        if closers > 0 {
            let mut prefix = "C".repeat(closers);
            prefix.push('S');
            let mut reply: Vec<u8> = (0..closers).flat_map(|_| be::close_complete()).collect();
            reply.extend(be::ready(b'I'));
            ops[0].rounds[0].out = format!("{prefix}{}", ops[0].rounds[0].out);
            let mut full = reply;
            full.extend(std::mem::take(&mut ops[0].rounds[0].reply));
            ops[0].rounds[0].reply = full;
        }
        groups.push(Group { drops, ops });
    }
    Script { groups }
}

// -- driver -----------------------------------------------------------------------------------------

type Pool = Rc<RefCell<HashMap<usize, Statement>>>;

fn render_type(t: &Type) -> String {
    match t.kind() {
        Kind::Enum(labels) => format!("{}:{}:enum[{}]", t.oid(), t.name(), labels.join("|")),
        Kind::Domain(base) => format!("{}:{}:domain({})", t.oid(), t.name(), base.oid()),
        _ => format!("{}:{}", t.oid(), t.name()),
    }
}

async fn issue(client: Client, spec: Spec, pool: Pool, next_id: Rc<Cell<usize>>) -> String {
    match spec {
        Spec::Simple => match client.batch_execute("select").await {
            Ok(()) => "S ok".to_string(),
            Err(e) => format!("S err {}", e.detail()),
        },
        Spec::Prepare => match client.prepare("select").await {
            Ok(st) => {
                let p: Vec<String> = st.params().iter().map(render_type).collect();
                let c: Vec<String> = st.columns().iter().map(|c| format!("{}={}", c.name(), render_type(c.type_()))).collect();
                let text = format!("P ok params=[{}] cols=[{}]", p.join(","), c.join(","));
                let id = next_id.get();
                next_id.set(id + 1);
                pool.borrow_mut().insert(id, st);
                text
            }
            Err(e) => format!("P err {}", e.detail()),
        },
        Spec::Exec { id, nparams } => {
            let Some(st) = pool.borrow().get(&id).cloned() else {
                return "E missing statement".to_string();
            };
            let params: Vec<RawBytes> = (0..nparams).map(|i| RawBytes(vec![i as u8])).collect();
            let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
            let mut rows = Vec::new();
            let mut err: Option<String> = None;
            let mut affected = None;
            match client.query_raw(&st, refs).await {
                Err(e) => err = Some(e.detail()),
                Ok(stream) => {
                    let mut stream = Box::pin(stream);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(row) => rows.push(raw_row(&row)),
                            Err(e) => {
                                err = Some(e.detail());
                                break;
                            }
                        }
                    }
                    if err.is_none() {
                        affected = stream.rows_affected();
                    }
                }
            }
            format!("E rows={rows:?} affected={affected:?} err={err:?}")
        }
    }
}

struct Harness {
    client: Client,
    pool: Pool,
    next_id: Rc<Cell<usize>>,
    rng: Rng,
    plan: Plan,
}

impl Harness {
    fn new(plan: Plan) -> Harness {
        let mut core = Core::new(&scripted_config("u", None));
        core.take_out();
        let client = Client::new(core);
        client.core().borrow_mut().feed(&be::greeting());
        assert!(client.core().borrow().is_ready());
        Harness { client, pool: Rc::default(), next_id: Rc::default(), rng: Rng(plan.seed()), plan }
    }

    fn out_tags(&self) -> String {
        tags(&split_tagged(&self.client.core().borrow_mut().take_out()))
    }

    fn feed_pieces<F: Future + Unpin>(&mut self, bytes: &[u8], fut: &mut F) -> Option<F::Output> {
        let mut done = None;
        for piece in self.plan.split(&mut self.rng, bytes) {
            self.client.core().borrow_mut().feed(piece);
            if done.is_none() {
                if let Poll::Ready(v) = poll_once(fut) {
                    done = Some(v);
                }
            }
        }
        done
    }

    fn issue_group(&mut self, group: &Group) -> Pin<Box<dyn Future<Output = Vec<String>>>> {
        for id in &group.drops {
            self.pool.borrow_mut().remove(id);
        }
        let futs: Vec<_> = group
            .ops
            .iter()
            .map(|op| issue(self.client.clone(), op.spec.clone(), self.pool.clone(), self.next_id.clone()))
            .collect();
        Box::pin(async move {
            let mut out = Vec::new();
            if futs.len() == 2 {
                let mut it = futs.into_iter();
                let (a, b) = futures_util::future::join(it.next().unwrap(), it.next().unwrap()).await;
                out.push(a);
                out.push(b);
            } else {
                for f in futs {
                    out.push(f.await);
                }
            }
            out
        })
    }

    /// Run a legal script, asserting the request bytes and completion at every round.
    fn run(&mut self, script: &Script) -> Result<Vec<String>, String> {
        let mut results = Vec::new();
        for (gi, group) in script.groups.iter().enumerate() {
            let mut fut = self.issue_group(group);
            if let Poll::Ready(_) = poll_once(&mut fut) {
                return Err(format!("group {gi}: finished before any reply"));
            }
            let rounds = if group.ops.len() == 2 {
                let out: String = group.ops.iter().map(|o| o.rounds[0].out.clone()).collect();
                let reply: Vec<u8> = group.ops.iter().flat_map(|o| o.rounds[0].reply.clone()).collect();
                // closers' prefix is on the first op only; the merge above keeps its order.
                vec![Round { out, reply }]
            } else {
                group.ops[0].rounds.clone()
            };
            let mut finished = None;
            for (ri, round) in rounds.iter().enumerate() {
                let got = self.out_tags();
                if got != round.out {
                    return Err(format!("group {gi} round {ri}: client sent {got:?}, expected {:?}", round.out));
                }
                if let Some(v) = self.feed_pieces(&round.reply, &mut fut) {
                    if ri + 1 != rounds.len() {
                        return Err(format!("group {gi}: finished early at round {ri}"));
                    }
                    finished = Some(v);
                }
                if ri + 1 == rounds.len() {
                    if finished.is_none() {
                        finished = match poll_once(&mut fut) {
                            Poll::Ready(v) => Some(v),
                            Poll::Pending => return Err(format!("group {gi}: still pending after its ReadyForQuery")),
                        };
                    }
                } else if finished.is_some() {
                    return Err(format!("group {gi}: finished early"));
                }
            }
            let got = finished.unwrap();
            let want: Vec<String> = group.ops.iter().map(|o| o.expect.clone()).collect();
            if got != want {
                return Err(format!("group {gi}: outcome {got:?}, expected {want:?}"));
            }
            results.extend(got);
        }
        // The core is in sync: a probe request completes with exactly its own reply.
        let client = self.client.clone();
        let mut probe = Box::pin(client.batch_execute("probe"));
        if poll_once(&mut probe).is_ready() {
            return Err("probe finished without a reply".into());
        }
        let leftover = self.out_tags();
        if !leftover.ends_with('Q') {
            return Err(format!("probe request not sent: {leftover:?}"));
        }
        let mut reply = be::command_complete("SELECT 1");
        reply.extend(be::ready(b'I'));
        let r = self.feed_pieces(&reply, &mut probe);
        match r {
            Some(Ok(())) => {}
            other => return Err(format!("probe failed: {:?}", other.map(|r| r.map_err(|e| e.detail())))),
        }
        if !self.client.core().borrow().is_ready() || self.client.core().borrow().failure().is_some() {
            return Err("core left in a failed state".into());
        }
        Ok(results)
    }
}

// -- properties ------------------------------------------------------------------------------------------

fn plan_strategy() -> impl Strategy<Value = Vec<(u8, u64)>> {
    prop::collection::vec((0u8..8, any::<u64>()), 1..9)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 400, max_shrink_iters: 2000, ..ProptestConfig::default() })]

    #[test]
    fn scripts_finish_with_the_modelled_outcome_under_any_split(seed in any::<u64>(), plan in plan_strategy(), split_seed in any::<u64>(), max in 1usize..40) {
        let script = build_script(seed, &plan, true);
        let whole = Harness::new(Plan::Whole).run(&script).map_err(|e| TestCaseError::fail(format!("whole: {e}")))?;
        let bytes = Harness::new(Plan::Each(1)).run(&script).map_err(|e| TestCaseError::fail(format!("each(1): {e}")))?;
        let random = Harness::new(Plan::Random { seed: split_seed, max }).run(&script).map_err(|e| TestCaseError::fail(format!("random: {e}")))?;
        prop_assert_eq!(&whole, &bytes);
        prop_assert_eq!(&whole, &random);
    }
}

// -- garbage and mutation ---------------------------------------------------------------------------------

fn mutate(bytes: &[u8], rng: &mut Rng) -> Vec<u8> {
    let mut out = bytes.to_vec();
    for _ in 0..1 + rng.below(3) {
        if out.is_empty() {
            out.push(rng.below(256) as u8);
            continue;
        }
        match rng.below(6) {
            0 => {
                let i = rng.below(out.len());
                out[i] ^= 1 << rng.below(8);
            }
            1 => out.truncate(rng.below(out.len())),
            2 => {
                let i = rng.below(out.len() + 1);
                let n = 1 + rng.below(8);
                let junk: Vec<u8> = (0..n).map(|_| rng.below(256) as u8).collect();
                out.splice(i..i, junk);
            }
            3 => {
                let i = rng.below(out.len());
                let j = (i + 1 + rng.below(16)).min(out.len());
                out.drain(i..j);
            }
            4 => {
                let i = rng.below(out.len());
                let j = (i + 1 + rng.below(32)).min(out.len());
                let dup = out[i..j].to_vec();
                out.splice(j..j, dup);
            }
            _ => {
                let i = rng.below(out.len());
                out[i] = rng.below(256) as u8;
            }
        }
    }
    out
}

/// Feed (possibly mutated) replies to a script's requests; whatever happens, after
/// EOF no request may be pending, and nothing may panic. Returns the outcomes and
/// the connection's final failure text.
fn run_mutated(script: &Script, plan: Plan, mutation_seed: u64, mutate_on: bool) -> (Vec<String>, Option<String>, bool) {
    let mut h = Harness::new(plan);
    let mut results = Vec::new();
    let mut mrng = Rng(mutation_seed | 1);
    for group in &script.groups {
        let mut fut = h.issue_group(group);
        let mut done = match poll_once(&mut fut) {
            Poll::Ready(v) => Some(v),
            Poll::Pending => None,
        };
        let _ = h.out_tags();
        let reply: Vec<u8> = if group.ops.len() == 2 {
            group.ops.iter().flat_map(|o| o.rounds[0].reply.clone()).collect()
        } else {
            group.ops[0].rounds.iter().flat_map(|r| r.reply.clone()).collect()
        };
        let reply = if mutate_on { mutate(&reply, &mut mrng) } else { reply };
        if done.is_none() {
            done = h.feed_pieces(&reply, &mut fut);
        }
        if done.is_none() {
            h.client.core().borrow_mut().on_eof();
            done = match poll_once(&mut fut) {
                Poll::Ready(v) => Some(v),
                Poll::Pending => panic!("a request is still pending after EOF"),
            };
        }
        results.extend(done.unwrap());
    }
    let failure = h.client.core().borrow().failure().map(|e| e.detail());
    let ready = h.client.core().borrow().is_ready();
    assert!(!(ready && failure.is_some()));
    (results, failure, ready)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 600, max_shrink_iters: 2000, ..ProptestConfig::default() })]

    /// The outcome of a corrupted transcript may legitimately depend on how it is chunked: the
    /// client reacts to what it has read (e.g. it sends a `pg_type` lookup once a ParameterDescription
    /// names an unknown OID), so a stray ReadyForQuery after that message is discarded when everything
    /// arrives at once but answers the lookup when it arrives later. (proptest found exactly this at
    /// 20000 cases.) What must hold for every chunking is `run_mutated`'s own checks: no panic, no hang,
    /// no request pending after EOF, never ready and failed at once. Split-invariance of the *valid*
    /// transcripts is asserted by `scripts_finish_with_the_modelled_outcome_under_any_split`.
    #[test]
    fn mutated_transcripts_never_panic_or_hang_under_any_split(seed in any::<u64>(), plan in plan_strategy(), mseed in any::<u64>(), split_seed in any::<u64>(), max in 1usize..30) {
        let script = build_script(seed, &plan, false);
        let a = run_mutated(&script, Plan::Whole, mseed, true);
        let b = run_mutated(&script, Plan::Each(1), mseed, true);
        let c = run_mutated(&script, Plan::Random { seed: split_seed, max }, mseed, true);
        prop_assert_eq!(a.0.len(), b.0.len());
        prop_assert_eq!(a.0.len(), c.0.len());
    }
}

fn framed_message() -> impl Strategy<Value = Vec<u8>> {
    let tags = prop::sample::select(vec![
        b'R', b'K', b'S', b'Z', b'1', b'2', b'3', b'C', b'D', b'E', b'I', b'N', b'T', b'n', b't', b'A', b's', b'c', b'd', b'G', b'H', b'W', b'v',
    ]);
    (tags, prop::collection::vec(any::<u8>(), 0..48)).prop_map(|(tag, body)| be::msg(tag, &body))
}

fn garbage_stream() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        prop::collection::vec(any::<u8>(), 0..400),
        prop::collection::vec(framed_message(), 0..12).prop_map(|m| m.concat()),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 1500, max_shrink_iters: 2000, ..ProptestConfig::default() })]

    #[test]
    fn garbage_during_startup_never_panics_and_fails_cleanly(data in garbage_stream(), split_seed in any::<u64>(), max in 1usize..64) {
        let mut core = Core::new(&scripted_config("u", Some("p")));
        core.take_out();
        let mut rng = Rng(split_seed | 1);
        for piece in (Plan::Random { seed: split_seed, max }).split(&mut rng, &data) {
            core.feed(piece);
            let _ = core.take_out();
            prop_assert!(!(core.is_ready() && core.failure().is_some()));
        }
        core.on_eof();
        prop_assert!(core.failure().is_some());
        prop_assert!(!core.is_ready());
        // Nothing resurrects a failed core.
        let first = core.failure().unwrap().detail();
        core.feed(&be::greeting());
        prop_assert_eq!(core.failure().unwrap().detail(), first);
        prop_assert!(!core.is_ready());
    }

    #[test]
    fn garbage_in_ready_state_never_leaves_a_request_pending(data in garbage_stream(), kind in 0u8..3, split_seed in any::<u64>(), max in 1usize..64) {
        let h = Harness::new(Plan::Whole);
        // Statements to execute against.
        let st = {
            let mut fut = Box::pin(h.client.prepare("select"));
            prop_assert!(poll_once(&mut fut).is_pending());
            let mut reply = be::parse_complete();
            reply.extend(be::param_desc(&[25]));
            reply.extend(be::row_desc(&[("a", 25), ("b", 23)]));
            reply.extend(be::ready(b'I'));
            h.client.core().borrow_mut().feed(&reply);
            match poll_once(&mut fut) { Poll::Ready(r) => r.unwrap(), _ => panic!("setup prepare") }
        };
        let _ = h.out_tags();
        let client = h.client.clone();
        let mut fut: Pin<Box<dyn Future<Output = String>>> = match kind {
            0 => Box::pin(issue(client, Spec::Simple, h.pool.clone(), h.next_id.clone())),
            1 => Box::pin(issue(client, Spec::Prepare, h.pool.clone(), h.next_id.clone())),
            _ => {
                h.pool.borrow_mut().insert(0, st);
                Box::pin(issue(client, Spec::Exec { id: 0, nparams: 1 }, h.pool.clone(), h.next_id.clone()))
            }
        };
        let mut done = match poll_once(&mut fut) { Poll::Ready(v) => Some(v), _ => None };
        let mut rng = Rng(split_seed | 1);
        for piece in (Plan::Random { seed: split_seed, max }).split(&mut rng, &data) {
            h.client.core().borrow_mut().feed(piece);
            if done.is_none() {
                if let Poll::Ready(v) = poll_once(&mut fut) { done = Some(v); }
            }
            let _ = h.client.core().borrow_mut().take_out();
        }
        if done.is_none() {
            h.client.core().borrow_mut().on_eof();
            prop_assert!(poll_once(&mut fut).is_ready(), "request pending after EOF");
        }
    }
}

#[test]
fn generator_covers_every_request_kind() {
    let mut kinds: HashMap<String, usize> = HashMap::new();
    let mut rng = Rng(12345);
    for _ in 0..300 {
        let plan: Vec<(u8, u64)> = (0..8).map(|_| (rng.below(8) as u8, rng.next())).collect();
        let script = build_script(rng.next(), &plan, true);
        for g in &script.groups {
            *kinds.entry(format!("pair={} drops={}", g.ops.len() == 2, !g.drops.is_empty())).or_default() += 1;
            for o in &g.ops {
                let k = format!("{} err={}", &o.expect[..1], o.expect.contains(" err ") || o.expect.contains("err=Some"));
                *kinds.entry(format!("{k} rounds={}", o.rounds.len())).or_default() += 1;
            }
        }
    }
    for wanted in [
        "E err=false rounds=1",
        "E err=true rounds=1",
        "P err=false rounds=1",
        "P err=false rounds=3",
        "P err=true rounds=2",
        "S err=false rounds=1",
        "S err=true rounds=1",
        "pair=true drops=true",
        "pair=false drops=true",
    ] {
        assert!(kinds.get(wanted).copied().unwrap_or(0) > 10, "generator never produced {wanted}: {kinds:?}");
    }
}
