//! Randomised, deterministic (seeded) tests of the `find_json` renderer through the C interface:
//!
//! 1. random spec shapes (one statement, one-to-many, to-one, three levels, a fan, composite
//!    keys) over random rows - NULLs, duplicates, orphans, integer widths that differ between
//!    parent and child - must equal what a straightforward model of the contract builds;
//! 2. random DataRow bytes (well-typed, truncated, NULL, wrong width, huge claimed lengths,
//!    wrong cell counts) for random column types must never panic (a panic in an `extern "C"`
//!    function aborts the process) and always end in an array that is valid JSON, the
//!    unsupported marker or an error envelope - the same bytes through the separate and the
//!    combined entries and however the reply is cut.
mod common;
mod ffi_script;

use common::Rng;
use ffi_script::*;
use serde_json::{json, Map, Value};

// -- the model -----------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum Ty {
    I2,
    I4,
    I8,
    Text,
    Varchar,
    Bool,
    F8,
}

impl Ty {
    fn oid(self) -> u32 {
        match self {
            Ty::I2 => oid::INT2,
            Ty::I4 => oid::INT4,
            Ty::I8 => oid::INT8,
            Ty::Text => oid::TEXT,
            Ty::Varchar => oid::VARCHAR,
            Ty::Bool => oid::BOOL,
            Ty::F8 => oid::FLOAT8,
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
enum Val {
    I(i64),
    T(String),
    B(bool),
    F(f64),
}

fn encode(ty: Ty, v: &Val) -> Vec<u8> {
    match (ty, v) {
        (Ty::I2, Val::I(i)) => enc::i2(*i as i16),
        (Ty::I4, Val::I(i)) => enc::i4(*i as i32),
        (Ty::I8, Val::I(i)) => enc::i8(*i),
        (Ty::Text | Ty::Varchar, Val::T(s)) => enc::text(s),
        (Ty::Bool, Val::B(b)) => enc::bool(*b),
        (Ty::F8, Val::F(f)) => enc::f8(*f),
        other => panic!("{other:?}"),
    }
}

fn render(v: &Option<Val>) -> Value {
    match v {
        None => Value::Null,
        Some(Val::I(i)) => json!(i),
        Some(Val::T(s)) => json!(s),
        Some(Val::B(b)) => json!(b),
        Some(Val::F(f)) => json!(f),
    }
}

struct Node {
    rendered: Vec<Ty>,
    own: Vec<Ty>,
    /// Per relationship: the child, whether it is a list, the local key's column types.
    rels: Vec<(usize, bool, Vec<Ty>)>,
    kind: u8,
    rows: Vec<Vec<Option<Val>>>,
}

impl Node {
    fn columns(&self) -> Vec<Ty> {
        let mut cols = self.rendered.clone();
        cols.extend(self.own.iter().copied());
        for (_, _, local) in &self.rels {
            cols.extend(local.iter().copied());
        }
        cols
    }

    fn own_positions(&self) -> Vec<usize> {
        (self.rendered.len()..self.rendered.len() + self.own.len()).collect()
    }

    fn local_positions(&self, rel: usize) -> Vec<usize> {
        let mut at = self.rendered.len() + self.own.len();
        for (_, _, local) in &self.rels[..rel] {
            at += local.len();
        }
        (at..at + self.rels[rel].2.len()).collect()
    }
}

struct Case {
    nodes: Vec<Node>,
}

fn random_text(rng: &mut Rng) -> String {
    const ALPHABET: &[char] = &['a', 'b', 'c', '"', '\\', '\n', 'é', '😀', ' ', '/', '\u{1}'];
    (0..rng.below(5)).map(|_| ALPHABET[rng.below(ALPHABET.len())]).collect()
}

fn random_value(rng: &mut Rng, ty: Ty) -> Val {
    match ty {
        Ty::I2 => Val::I(rng.below(65536) as i64 - 32768),
        Ty::I4 => Val::I(rng.next() as u32 as i32 as i64),
        Ty::I8 => Val::I(rng.next() as i64),
        Ty::Text | Ty::Varchar => Val::T(random_text(rng)),
        Ty::Bool => Val::B(rng.below(2) == 0),
        Ty::F8 => Val::F([0.0, 1.5, -2.25, 1e10, 0.1, 123456.789][rng.below(6)]),
    }
}

/// A small domain, so that keys collide and some match nothing.
fn key_value(rng: &mut Rng, ty: Ty, domain: usize) -> Val {
    let k = rng.below(domain);
    match ty {
        Ty::I2 | Ty::I4 | Ty::I8 => Val::I(k as i64 - 1),
        Ty::Text | Ty::Varchar => Val::T(["", "k1", "é", "\"q\"", "k4"][k % 5].to_string()),
        _ => unreachable!(),
    }
}

fn rendered_types(rng: &mut Rng) -> Vec<Ty> {
    const ALL: [Ty; 7] = [Ty::I2, Ty::I4, Ty::I8, Ty::Text, Ty::Varchar, Ty::Bool, Ty::F8];
    (0..1 + rng.below(3)).map(|_| ALL[rng.below(ALL.len())]).collect()
}

fn key_types(rng: &mut Rng, arity: usize) -> Vec<Vec<Ty>> {
    // per column a class; the parent and the child pick their own widths
    let mut classes = Vec::new();
    for _ in 0..arity {
        classes.push(rng.below(2) == 0);
    }
    let pick = |rng: &mut Rng, int: bool| -> Ty {
        if int {
            [Ty::I2, Ty::I4, Ty::I8][rng.below(3)]
        } else {
            [Ty::Text, Ty::Varchar][rng.below(2)]
        }
    };
    let parent: Vec<Ty> = classes.iter().map(|c| pick(rng, *c)).collect();
    let child: Vec<Ty> = classes.iter().map(|c| pick(rng, *c)).collect();
    vec![parent, child]
}

fn random_case(rng: &mut Rng) -> Case {
    // shape: 0 single, 1 one-to-many, 2 to-one, 3 three levels, 4 composite, 5 fan
    let shape = rng.below(6);
    let (edges, composite): (Vec<(usize, usize, bool)>, bool) = match shape {
        0 => (vec![], false),
        1 => (vec![(0, 1, true)], false),
        2 => (vec![(0, 1, false)], false),
        3 => (vec![(0, 1, rng.below(2) == 0), (1, 2, rng.below(2) == 0)], false),
        4 => (vec![(0, 1, rng.below(2) == 0)], true),
        _ => (vec![(0, 1, true), (0, 2, rng.below(2) == 0)], false),
    };
    let count = edges.iter().map(|e| e.1).max().unwrap_or(0) + 1;
    let mut nodes: Vec<Node> = (0..count)
        .map(|_| Node { rendered: rendered_types(rng), own: vec![], rels: vec![], kind: rng.below(3) as u8, rows: vec![] })
        .collect();
    for (parent, child, many) in edges {
        let arity = if composite { 2 } else { 1 };
        let types = key_types(rng, arity);
        nodes[parent].rels.push((child, many, types[0].clone()));
        nodes[child].own = types[1].clone();
    }
    let domain = 2 + rng.below(3);
    let max_rows = 1 + rng.below(9);
    for node in &mut nodes {
        let columns = node.columns();
        let rendered = node.rendered.len();
        for _ in 0..rng.below(max_rows + 1) {
            let row: Vec<Option<Val>> = columns
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    if rng.below(8) == 0 {
                        None
                    } else if i < rendered {
                        Some(random_value(rng, *ty))
                    } else {
                        Some(key_value(rng, *ty, domain))
                    }
                })
                .collect();
            node.rows.push(row);
        }
    }
    Case { nodes }
}

fn spec_of(case: &Case) -> String {
    let nodes: Vec<Value> = case
        .nodes
        .iter()
        .map(|n| {
            let keys: Vec<String> = (0..n.rendered.len()).map(|i| format!("c{i}")).collect();
            let rels: Vec<Value> = n
                .rels
                .iter()
                .enumerate()
                .map(|(k, (child, many, _))| json!({"name": format!("r{k}"), "child": child, "local": n.local_positions(k), "many": many}))
                .collect();
            json!({"keys": keys, "own": n.own_positions(), "kind": n.kind, "rels": rels})
        })
        .collect();
    json!({"nodes": nodes}).to_string()
}

/// A key as the matcher sees it: values compare by value across integer widths; a NULL never matches.
fn key_of(row: &[Option<Val>], positions: &[usize]) -> Option<Vec<Val>> {
    positions.iter().map(|p| row[*p].clone()).collect()
}

/// What the contract says the result is: `None` for "the general path must run".
fn model(case: &Case) -> Option<Value> {
    // every row of every node is built, children before parents
    let mut built: Vec<Option<Vec<Value>>> = vec![None; case.nodes.len()];
    for index in (0..case.nodes.len()).rev() {
        let node = &case.nodes[index];
        let mut rows = Vec::new();
        for row in &node.rows {
            let mut obj = Map::new();
            for i in 0..node.rendered.len() {
                obj.insert(format!("c{i}"), render(&row[i]));
            }
            for (k, (child, many, _)) in node.rels.iter().enumerate() {
                let local = key_of(row, &node.local_positions(k));
                let child_node = &case.nodes[*child];
                let child_built = built[*child].as_ref().unwrap();
                let matches: Vec<usize> = match &local {
                    None => vec![],
                    Some(key) => (0..child_node.rows.len())
                        .filter(|r| key_of(&child_node.rows[*r], &child_node.own_positions()).as_ref() == Some(key))
                        .collect(),
                };
                let value = if *many {
                    Value::Array(matches.iter().map(|r| child_built[*r].clone()).collect())
                } else {
                    match matches.len() {
                        0 => Value::Null,
                        1 => child_built[matches[0]].clone(),
                        _ if child_node.kind >= 2 => child_built[*matches.last().unwrap()].clone(),
                        _ => return None,
                    }
                };
                obj.insert(format!("r{k}"), value);
            }
            rows.push(Value::Object(obj));
        }
        built[index] = Some(rows);
    }
    Some(Value::Array(built[0].take().unwrap()))
}

fn server_of(case: &Case) -> FakeServer {
    let mut server = FakeServer::new();
    for (i, node) in case.nodes.iter().enumerate() {
        let columns = node.columns();
        let names: Vec<String> = (0..columns.len()).map(|c| format!("col{c}")).collect();
        let cols: Vec<(&str, u32)> = names.iter().zip(&columns).map(|(n, t)| (n.as_str(), t.oid())).collect();
        let rows: Vec<Vec<Option<Vec<u8>>>> = node
            .rows
            .iter()
            .map(|r| r.iter().zip(&columns).map(|(v, t)| v.as_ref().map(|v| encode(*t, v))).collect())
            .collect();
        server.query(&format!("select n{i}"), &cols, &rows);
    }
    server
}

fn run(case: &Case, mode: Mode, chunk: usize) -> Vec<u8> {
    let mut conn = Conn::open(server_of(case), mode);
    conn.chunk = chunk;
    let spec = spec_of(case);
    if case.nodes.len() == 1 {
        conn.run(&Call::json("select n0", &spec))
    } else {
        let payload = Value::Array((0..case.nodes.len()).map(|i| json!([format!("select n{i}"), null])).collect()).to_string();
        conn.run(&Call::pipeline_json(&payload, &spec))
    }
}

fn describe(case: &Case) -> String {
    let nodes: Vec<String> = case
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| format!("node {i}: rendered {:?} own {:?} rels {:?} kind {} rows {:?}", n.rendered, n.own, n.rels, n.kind, n.rows))
        .collect();
    format!("{}\nspec {}", nodes.join("\n"), spec_of(case))
}

#[test]
fn random_specs_and_rows_equal_the_model() {
    let mut unsupported = 0;
    let mut nonempty = 0;
    for seed in 1..=600u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let case = random_case(&mut rng);
        let want = model(&case);
        let mode = if seed % 3 == 0 { Mode::Io } else { Mode::Plain };
        let chunk = [0, 1, 7][(seed % 3) as usize];
        let got = run(&case, mode, chunk);
        let text = std::str::from_utf8(&got).unwrap_or_else(|e| panic!("seed {seed}: not UTF-8 ({e})"));
        match want {
            Some(expected) => {
                let value: Value = serde_json::from_str(text).unwrap_or_else(|e| panic!("seed {seed}: not JSON ({e}): {text:.300}\n{}", describe(&case)));
                assert_eq!(value, expected, "seed {seed}\n{}", describe(&case));
                if expected.as_array().is_some_and(|a| !a.is_empty()) {
                    nonempty += 1;
                }
            }
            None => {
                assert_eq!(text, "{\"json_unsupported\":true}", "seed {seed}\n{}", describe(&case));
                unsupported += 1;
            }
        }
    }
    assert!(nonempty > 200, "the generator made only {nonempty} non-empty results");
    assert!(unsupported > 0, "the generator never made a to-one conflict");
}

#[test]
fn the_same_case_gives_the_same_bytes_through_every_entry_and_split() {
    for seed in 1000..1060u64 {
        let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
        let case = random_case(&mut rng);
        let reference = run(&case, Mode::Plain, 0);
        for (mode, chunk) in [(Mode::Io, 0), (Mode::Plain, 1), (Mode::Io, 1), (Mode::Plain, 13), (Mode::Io, 64)] {
            assert_eq!(run(&case, mode, chunk), reference, "seed {seed} {mode:?} chunk {chunk}");
        }
    }
}

// -- random DataRow bytes --------------------------------------------------------------------------------------

const TYPES: &[u32] = &[
    oid::BOOL,
    oid::INT2,
    oid::INT4,
    oid::INT8,
    oid::OID,
    oid::FLOAT4,
    oid::FLOAT8,
    oid::NUMERIC,
    oid::TEXT,
    oid::VARCHAR,
    oid::BPCHAR,
    oid::NAME,
    oid::UUID,
    oid::DATE,
    oid::TIME,
    oid::TIMESTAMP,
    oid::TIMESTAMPTZ,
    oid::JSON,
    oid::JSONB,
    oid::BOOL_ARRAY,
    oid::INT2_ARRAY,
    oid::INT4_ARRAY,
    oid::INT8_ARRAY,
    oid::TEXT_ARRAY,
    oid::FLOAT8_ARRAY,
    oid::NUMERIC_ARRAY,
    oid::UUID_ARRAY,
    oid::DATE_ARRAY,
    oid::TIMESTAMPTZ_ARRAY,
    oid::JSONB_ARRAY,
    oid::INTERVAL,
    oid::BYTEA,
    oid::INET,
    oid::TIMETZ,
    oid::INT4RANGE,
    oid::CHAR,
];

const JSON_SNIPPETS: &[&str] = &["1", "-0.5", "\"s\"", "null", "true", "[]", "{}", "[1, 2, {\"a\": [null]}]", "{\"k\": \"v\", \"n\": 1e3}", "\"\\u00e9\\n\""];

fn array_element(oid: u32) -> Option<u32> {
    Some(match oid {
        oid::BOOL_ARRAY => oid::BOOL,
        oid::INT2_ARRAY => oid::INT2,
        oid::INT4_ARRAY => oid::INT4,
        oid::INT8_ARRAY => oid::INT8,
        oid::TEXT_ARRAY => oid::TEXT,
        oid::FLOAT8_ARRAY => oid::FLOAT8,
        oid::NUMERIC_ARRAY => oid::NUMERIC,
        oid::UUID_ARRAY => oid::UUID,
        oid::DATE_ARRAY => oid::DATE,
        oid::TIMESTAMPTZ_ARRAY => oid::TIMESTAMPTZ,
        oid::JSONB_ARRAY => oid::JSONB,
        _ => return None,
    })
}

fn bytes(rng: &mut Rng, n: usize) -> Vec<u8> {
    (0..n).map(|_| rng.next() as u8).collect()
}

/// 0 to `max - 1` random bytes.
fn some_bytes(rng: &mut Rng, max: usize) -> Vec<u8> {
    let n = rng.below(max);
    bytes(rng, n)
}

/// A cell the type's binary form allows - or close to it.
fn typed_cell(rng: &mut Rng, ty: u32) -> Vec<u8> {
    if let Some(elem) = array_element(ty) {
        let ndim = [1, 1, 1, 2, 3, 0, 7, 6][rng.below(8)];
        let dims: Vec<i32> = (0..ndim).map(|_| rng.below(4) as i32).collect();
        let total: i32 = dims.iter().product();
        let cells: Vec<Option<Vec<u8>>> = (0..total.min(60)).map(|_| if rng.below(6) == 0 { None } else { Some(typed_cell(rng, elem)) }).collect();
        let mut dims = dims;
        if rng.below(10) == 0 {
            dims.push(1);
        }
        return enc::array(elem, &dims, &cells);
    }
    match ty {
        oid::BOOL => vec![rng.below(3) as u8],
        oid::INT2 => bytes(rng, 2),
        oid::INT4 | oid::OID | oid::FLOAT4 => bytes(rng, 4),
        oid::INT8 | oid::FLOAT8 => bytes(rng, 8),
        oid::UUID => bytes(rng, 16),
        oid::DATE => enc::i4((rng.below(4_000_000) as i32 - 2_000_000) * if rng.below(20) == 0 { 1000 } else { 1 }),
        oid::TIME => enc::i8(rng.below(90_000_000_000) as i64 - 2_000_000_000),
        oid::TIMESTAMP | oid::TIMESTAMPTZ => enc::i8((rng.next() as i64) % 400_000_000_000_000_000),
        oid::NUMERIC => {
            let ndigits = rng.below(6) as i16;
            let digits: Vec<u16> = (0..ndigits).map(|_| if rng.below(30) == 0 { rng.next() as u16 } else { rng.below(10000) as u16 }).collect();
            let sign = [0u16, 0, 0, 0x4000, 0xC000, 0xD000, 0xF000, 0x1234][rng.below(8)];
            let weight = [0i16, 1, 2, -1, -3, 5, i16::MIN, i16::MAX, 40][rng.below(9)];
            let dscale = [0u16, 1, 2, 4, 7, 20, 100, 16383, u16::MAX][rng.below(9)];
            enc::numeric_raw(if rng.below(15) == 0 { ndigits + 1 } else { ndigits }, weight, sign, dscale, &digits)
        }
        oid::TEXT | oid::VARCHAR | oid::BPCHAR | oid::NAME => {
            if rng.below(8) == 0 {
                some_bytes(rng, 20)
            } else {
                random_text(rng).into_bytes()
            }
        }
        oid::JSON => JSON_SNIPPETS[rng.below(JSON_SNIPPETS.len())].as_bytes().to_vec(),
        oid::JSONB => enc::jsonb(JSON_SNIPPETS[rng.below(JSON_SNIPPETS.len())]),
        _ => some_bytes(rng, 24),
    }
}

fn mutated(rng: &mut Rng, mut cell: Vec<u8>) -> Vec<u8> {
    match rng.below(6) {
        0 if !cell.is_empty() => {
            let at = rng.below(cell.len());
            cell[at] ^= 1 << rng.below(8);
        }
        1 if !cell.is_empty() => {
            cell.truncate(rng.below(cell.len()));
        }
        2 => {
            let extra = 1 + rng.below(4);
            cell.extend(bytes(rng, extra));
        }
        3 if !cell.is_empty() => {
            let at = rng.below(cell.len());
            cell[at] = rng.next() as u8;
        }
        _ => {}
    }
    cell
}

fn json_like(ty: u32) -> bool {
    matches!(ty, oid::JSON | oid::JSONB | oid::JSON_ARRAY | oid::JSONB_ARRAY)
}

/// The server validates json / jsonb on input and the renderer passes their text through, so a
/// column of those types only ever gets well-formed text here (`json_text_is_passed_through_exactly`
/// in `ffi_json.rs` pins the pass-through).
fn random_row(rng: &mut Rng, types: &[u32]) -> Vec<u8> {
    let has_json = types.iter().any(|t| json_like(*t));
    let mut cells: Vec<Option<Vec<u8>>> = types
        .iter()
        .map(|t| match rng.below(10) {
            0 => None,
            _ if json_like(*t) => Some(typed_cell(rng, *t)),
            1 | 2 => {
                let cell = typed_cell(rng, *t);
                Some(mutated(rng, cell))
            }
            3 => Some(some_bytes(rng, 30)),
            _ => Some(typed_cell(rng, *t)),
        })
        .collect();
    let mut message = row(&cells.iter().cloned().collect::<Vec<_>>());
    match if has_json { 12 } else { rng.below(14) } {
        // a cell that claims more than there is, an enormous one, a negative one that is not NULL
        0 | 1 | 2 => {
            let at = 7 + rng.below(message.len().saturating_sub(7).max(1));
            let claim = [100i32, i32::MAX, -7, i32::MIN, 1 << 30][rng.below(5)].to_be_bytes();
            for (i, b) in claim.iter().enumerate() {
                if let Some(slot) = message.get_mut(at + i) {
                    *slot = *b;
                }
            }
        }
        // the wrong number of cells
        3 | 4 => {
            let n = [0usize, 1, 2, types.len() + 1, types.len() + 5][rng.below(5)];
            cells.resize(n, Some(vec![1, 2]));
            message = row(&cells);
        }
        // a few bytes cut from the end of the body, the length field kept consistent
        5 => {
            let cut = 1 + rng.below(4);
            if message.len() > 7 + cut {
                message.truncate(message.len() - cut);
                let len = (message.len() - 1) as u32;
                message[1..5].copy_from_slice(&len.to_be_bytes());
            }
        }
        _ => {}
    }
    message
}

fn acceptable(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|e| panic!("not UTF-8 ({e}): {bytes:.100?}"));
    if text.starts_with('[') {
        // NaN and Infinity are written as Python's json reads them
        let value = tolerant(text);
        assert!(value.is_array());
    } else {
        let value: Value = serde_json::from_str(text).unwrap_or_else(|e| panic!("not JSON ({e}): {text:.300}"));
        assert!(value.is_object(), "{text:.200}");
        assert!(
            value.get("error").is_some() || value.get("json_unsupported").is_some() || value.get("results").is_some(),
            "{text:.200}"
        );
    }
}

fn tolerant(text: &str) -> Value {
    if let Ok(v) = serde_json::from_str(text) {
        return v;
    }
    let mut out = String::with_capacity(text.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut rest = text;
    while let Some(ch) = rest.chars().next() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        } else if ch == '"' {
            in_string = true;
            out.push(ch);
            rest = &rest[1..];
        } else if let Some(r) = rest.strip_prefix("-Infinity") {
            out.push_str("null");
            rest = r;
        } else if let Some(r) = rest.strip_prefix("Infinity") {
            out.push_str("null");
            rest = r;
        } else if let Some(r) = rest.strip_prefix("NaN") {
            out.push_str("null");
            rest = r;
        } else {
            out.push(ch);
            rest = &rest[ch.len_utf8()..];
        }
    }
    serde_json::from_str(&out).unwrap_or_else(|e| panic!("not JSON ({e}): {text:.300}"))
}

fn random_server(rng: &mut Rng, sqls: &[String], types: &[Vec<u32>]) -> FakeServer {
    let mut server = FakeServer::new();
    for (sql, cols) in sqls.iter().zip(types) {
        let names: Vec<String> = (0..cols.len()).map(|i| format!("c{i}")).collect();
        let columns: Vec<(&str, u32)> = names.iter().zip(cols).map(|(n, o)| (n.as_str(), *o)).collect();
        let rows: Vec<Vec<u8>> = (0..rng.below(6)).map(|_| random_row(rng, cols)).collect();
        let outcome = match rng.below(12) {
            0 => {
                let mut tail = some_bytes(rng, 30);
                tail.truncate(rng.below(31));
                Outcome::Raw([rows.concat(), tail].concat())
            }
            1 => Outcome::Error { rows, code: "22012".into(), message: "boom".into() },
            _ => rows_of(rows),
        };
        server.script(sql, &[], &columns, vec![outcome]);
    }
    server
}

#[test]
fn random_data_rows_never_panic_and_always_give_a_valid_answer() {
    let mut arrays = 0usize;
    let mut markers = 0usize;
    for seed in 1..=2500u64 {
        let mut rng = Rng(seed.wrapping_mul(0xBF58_476D_1CE4_E5B9) | 1);
        let statements = 1 + rng.below(3);
        let types: Vec<Vec<u32>> = (0..statements)
            .map(|_| (0..rng.below(5)).map(|_| TYPES[rng.below(TYPES.len())]).collect())
            .collect();
        let sqls: Vec<String> = (0..statements).map(|i| format!("select s{i}")).collect();
        let seed_state = rng.0;
        // the same server twice, so that the entries can be compared
        let make = |state: u64| random_server(&mut Rng(state), &sqls, &types);

        // a spec over these columns: names for the first columns, a key on the next two when they exist
        let spec = {
            let nodes: Vec<Value> = (0..statements)
                .map(|i| {
                    let ncols = types[i].len();
                    let rendered = ncols.min(1 + (seed as usize + i) % 3);
                    let keys: Vec<String> = (0..rendered).map(|c| format!("k{c}")).collect();
                    // a node below another always has a key (a node without one is its own test)
                    let own: Vec<usize> = if i > 0 { vec![ncols.saturating_sub(1)] } else { vec![] };
                    let rels: Vec<Value> = if i + 1 < statements && ncols > 0 { vec![json!({"name": "next", "child": i + 1, "local": [ncols - 1], "many": (seed + i as u64) % 2 == 0})] } else { vec![] };
                    json!({"keys": keys, "own": own, "kind": (seed % 3) as u8, "rels": rels})
                })
                .collect();
            json!({"nodes": nodes}).to_string()
        };
        let mut reference: Option<Vec<u8>> = None;
        for (mode, chunk) in [(Mode::Plain, 0usize), (Mode::Io, 0), (Mode::Plain, 1), (Mode::Io, 5)] {
            let mut conn = Conn::open(make(seed_state), mode);
            conn.chunk = chunk;
            conn.eof_on_stall = true;
            let out = if statements == 1 {
                conn.run(&Call::json("select s0", &spec))
            } else {
                let payload = Value::Array(sqls.iter().map(|s| json!([s, null])).collect()).to_string();
                conn.run(&Call::pipeline_json(&payload, &spec))
            };
            acceptable(&out);
            match &reference {
                Some(r) => assert_eq!(&out, r, "seed {seed} {mode:?} chunk {chunk}: the bytes depend on the entry or the split"),
                None => {
                    if out.starts_with(b"[") {
                        arrays += 1;
                    } else if out == b"{\"json_unsupported\":true}" {
                        markers += 1;
                    }
                    reference = Some(out);
                }
            }
        }
    }
    assert!(arrays > 100 && markers > 100, "the generator reached {arrays} arrays and {markers} markers");
}

#[test]
fn random_cells_of_one_type_at_a_time_over_many_rows() {
    // each supported type alone with many random rows: the renderer must agree with itself on the
    // second rendering of the same row (rows are independent) and never mix rows up
    for (n, ty) in TYPES.iter().enumerate() {
        let mut rng = Rng(0x7E57_0000 + n as u64);
        let rows: Vec<Vec<u8>> = (0..40).map(|_| row(&[Some(typed_cell(&mut rng, *ty))])).collect();
        let mut server = FakeServer::new();
        server.script("select t", &[], &[("v", *ty)], vec![rows_of(rows.clone())]);
        let mut conn = Conn::open(server, Mode::Plain);
        conn.eof_on_stall = true;
        let all = conn.run(&Call::json("select t", &json!({"nodes": [{"keys": ["v"], "own": [], "kind": 0, "rels": []}]}).to_string()));
        acceptable(&all);
        if let Value::Array(all_rows) = tolerant(std::str::from_utf8(&all).unwrap_or("null")) {
            // when everything rendered, each row rendered alone gives the same object
            for (i, r) in rows.iter().enumerate() {
                let mut server = FakeServer::new();
                server.script("select t", &[], &[("v", *ty)], vec![rows_of(vec![r.clone()])]);
                let mut conn = Conn::open(server, Mode::Plain);
                let one = conn.run(&Call::json("select t", &json!({"nodes": [{"keys": ["v"], "own": [], "kind": 0, "rels": []}]}).to_string()));
                let one = tolerant(std::str::from_utf8(&one).unwrap());
                assert_eq!(one, Value::Array(vec![all_rows[i].clone()]), "type {ty} row {i}");
            }
        }
    }
}
