//! `find_json` through the C interface: `ffi_conn_submit_json`, `ffi_conn_submit_json_io`,
//! `ffi_conn_submit_pipeline_json` and `ffi_conn_submit_pipeline_json_io` render rows straight from
//! the wire cells (`src/jsonout.rs`) by a spec. The scripted tests (no server) hand-build the
//! RowDescription / DataRow bytes, so every supported type, every unsupported one and every
//! malformed cell is exercised; the `need_db!` tests run the same statements on a real server.
//!
//! Every output is checked with serde_json (UTF-8 and JSON), and what the envelope path renders
//! for the same data is the reference for ints, floats, bools, text, uuid and json.
mod common;
mod ffi_script;

use ffi_script::*;
use serde_json::{json, Value};
use sqlahydrate::*;

const UNSUPPORTED: &str = "{\"json_unsupported\":true}";

fn node(keys: &[&str], own: &[usize], kind: u8, rels: Vec<Value>) -> Value {
    json!({"keys": keys, "own": own, "kind": kind, "rels": rels})
}

fn rel(name: &str, child: usize, local: &[usize], many: bool) -> Value {
    json!({"name": name, "child": child, "local": local, "many": many})
}

fn spec(nodes: Vec<Value>) -> String {
    json!({"nodes": nodes}).to_string()
}

fn one(keys: &[&str]) -> String {
    spec(vec![node(keys, &[], 0, vec![])])
}

/// UTF-8 JSON bytes of an array, as a value.
fn array_of(bytes: &[u8]) -> Value {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|e| panic!("not UTF-8 ({e}): {bytes:?}"));
    assert!(text.starts_with('[') && text.ends_with(']'), "not an array: {text:.200}");
    serde_json::from_str(text).unwrap_or_else(|e| panic!("not JSON ({e}): {text:.400}"))
}

fn object_of(bytes: &[u8]) -> Value {
    let v: Value = serde_json::from_slice(bytes).unwrap_or_else(|e| panic!("not JSON ({e}): {:?}", String::from_utf8_lossy(bytes)));
    assert!(v.is_object(), "not an object: {v}");
    v
}

/// What every call must give: a JSON array, the unsupported marker, or an error envelope.
fn any_outcome(bytes: &[u8]) -> Value {
    let text = std::str::from_utf8(bytes).unwrap_or_else(|e| panic!("not UTF-8 ({e})"));
    serde_json::from_str(text).unwrap_or_else(|e| panic!("not JSON ({e}): {text:.400}"))
}

/// The JSON Python's `json` reads: `NaN` and `Infinity` literals included.
fn tolerant(text: &str) -> Value {
    let mut out = String::with_capacity(text.len());
    let mut in_string = false;
    let mut escaped = false;
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            out.push(b as char);
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_string = true;
            out.push('"');
            i += 1;
        } else if text[i..].starts_with("-Infinity") {
            out.push_str("\"-Infinity\"");
            i += 9;
        } else if text[i..].starts_with("Infinity") {
            out.push_str("\"Infinity\"");
            i += 8;
        } else if text[i..].starts_with("NaN") {
            out.push_str("\"NaN\"");
            i += 3;
        } else {
            let ch = text[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    serde_json::from_str(&out).unwrap_or_else(|e| panic!("not JSON ({e}): {text:.400}"))
}

const MODES: [Mode; 2] = [Mode::Plain, Mode::Io];

/// One `find_json` statement through both sets of entries: the bytes must agree.
fn run_json(make: &dyn Fn() -> FakeServer, sql: &str, spec: &str) -> Vec<u8> {
    let mut first: Option<Vec<u8>> = None;
    for mode in MODES {
        let mut conn = Conn::open(make(), mode);
        let got = conn.run(&Call::json(sql, spec));
        match &first {
            Some(f) => assert_eq!(&got, f, "{mode:?} differs from the separate entries"),
            None => first = Some(got),
        }
    }
    first.unwrap()
}

/// A flight of statements rendered by `spec` through both sets of entries.
fn run_graph(make: &dyn Fn() -> FakeServer, sqls: &[&str], spec: &str) -> Vec<u8> {
    let payload = serde_json::to_string(&sqls.iter().map(|s| json!([s, null])).collect::<Vec<_>>()).unwrap();
    let mut first: Option<Vec<u8>> = None;
    for mode in MODES {
        let mut conn = Conn::open(make(), mode);
        let got = conn.run(&Call::pipeline_json(&payload, spec));
        match &first {
            Some(f) => assert_eq!(&got, f, "{mode:?} differs from the separate entries"),
            None => first = Some(got),
        }
    }
    first.unwrap()
}

/// The envelope the general path renders for the same statement.
fn envelope(make: &dyn Fn() -> FakeServer, sql: &str) -> Value {
    let mut conn = Conn::open(make(), Mode::Plain);
    object_of(&conn.run(&Call::stmt(sql, None)))
}

fn one_row_server(columns: &[(&str, u32)], rows: &[Vec<Option<Vec<u8>>>]) -> impl Fn() -> FakeServer {
    let columns: Vec<(String, u32)> = columns.iter().map(|(n, o)| (n.to_string(), *o)).collect();
    let rows = rows.to_vec();
    move || {
        let cols: Vec<(&str, u32)> = columns.iter().map(|(n, o)| (n.as_str(), *o)).collect();
        let mut server = FakeServer::new();
        server.query("select t", &cols, &rows);
        server
    }
}

// -- every supported type -------------------------------------------------------------------------------

struct Case {
    name: &'static str,
    oid: u32,
    cell: Vec<u8>,
    expect: Value,
}

fn case(name: &'static str, oid: u32, cell: Vec<u8>, expect: Value) -> Case {
    Case { name, oid, cell, expect }
}

fn int_cells(vals: &[Option<i32>]) -> Vec<Option<Vec<u8>>> {
    vals.iter().map(|v| v.map(enc::i4)).collect()
}

fn supported_cases() -> Vec<Case> {
    use oid::*;
    let text = "héllo \"q\" \\ \n\t\r\u{8}\u{c}\u{1}\u{1f}😀/ end";
    vec![
        case("i2", INT2, enc::i2(-5), json!(-5)),
        case("i2min", INT2, enc::i2(i16::MIN), json!(i16::MIN)),
        case("i4", INT4, enc::i4(123456), json!(123456)),
        case("i4min", INT4, enc::i4(i32::MIN), json!(i32::MIN)),
        case("i8", INT8, enc::i8(-9007199254740993), json!(-9007199254740993i64)),
        case("i8max", INT8, enc::i8(i64::MAX), json!(i64::MAX)),
        case("i8min", INT8, enc::i8(i64::MIN), json!(i64::MIN)),
        case("oid", OID, enc::u4(u32::MAX), json!(u32::MAX)),
        case("f4", FLOAT4, enc::f4(1.5), json!(1.5)),
        case("f4frac", FLOAT4, enc::f4(0.1), json!(f64::from(0.1f32))),
        case("f8", FLOAT8, enc::f8(0.1), json!(0.1)),
        case("f8big", FLOAT8, enc::f8(1e300), json!(1e300)),
        case("f8tiny", FLOAT8, enc::f8(5e-324), json!(5e-324)),
        case("f8max", FLOAT8, enc::f8(f64::MAX), json!(f64::MAX)),
        case("f8third", FLOAT8, enc::f8(1.0 / 3.0), json!(1.0 / 3.0)),
        case("true", BOOL, enc::bool(true), json!(true)),
        case("false", BOOL, enc::bool(false), json!(false)),
        case("text", TEXT, enc::text(text), json!(text)),
        case("empty", TEXT, enc::text(""), json!("")),
        case("varchar", VARCHAR, enc::text("vc \"x\""), json!("vc \"x\"")),
        case("bpchar", BPCHAR, enc::text("ab  "), json!("ab  ")),
        case("name", NAME, enc::text("pg_class"), json!("pg_class")),
        case("long", TEXT, enc::text(&"é\"\\".repeat(5000)), json!("é\"\\".repeat(5000))),
        case("uuid", UUID, enc::uuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), json!("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")),
        case("uuid_upper_hex", UUID, enc::uuid("FFFFFFFF-0000-ABCD-0123-456789ABCDEF"), json!("ffffffff-0000-abcd-0123-456789abcdef")),
        case("date", DATE, enc::date(2024, 2, 29), json!("2024-02-29")),
        case("date_epoch", DATE, enc::date(2000, 1, 1), json!("2000-01-01")),
        case("date_min", DATE, enc::date(1, 1, 1), json!("0001-01-01")),
        case("date_max", DATE, enc::date(9999, 12, 31), json!("9999-12-31")),
        case("date_1900", DATE, enc::date(1900, 3, 1), json!("1900-03-01")),
        case("time", TIME, enc::time(12, 34, 56, 789012), json!("12:34:56.789012")),
        case("time_whole", TIME, enc::time(12, 34, 56, 0), json!("12:34:56")),
        case("time_micro", TIME, enc::time(0, 0, 0, 1), json!("00:00:00.000001")),
        case("time_midnight", TIME, enc::time(0, 0, 0, 0), json!("00:00:00")),
        case("time_last", TIME, enc::time(23, 59, 59, 999999), json!("23:59:59.999999")),
        case("ts", TIMESTAMP, enc::timestamp(2024, 2, 29, 23, 59, 59, 500000), json!("2024-02-29T23:59:59.500000")),
        case("ts_epoch", TIMESTAMP, enc::timestamp(2000, 1, 1, 0, 0, 0, 0), json!("2000-01-01T00:00:00")),
        case("ts_before", TIMESTAMP, enc::timestamp(1999, 12, 31, 23, 59, 59, 999999), json!("1999-12-31T23:59:59.999999")),
        case("ts_min", TIMESTAMP, enc::timestamp(1, 1, 1, 0, 0, 0, 0), json!("0001-01-01T00:00:00")),
        case("ts_max", TIMESTAMP, enc::timestamp(9999, 12, 31, 23, 59, 59, 999999), json!("9999-12-31T23:59:59.999999")),
        case("tstz", TIMESTAMPTZ, enc::timestamp(2024, 2, 29, 23, 59, 59, 500000), json!("2024-02-29T23:59:59.500000+00:00")),
        case("tstz_whole", TIMESTAMPTZ, enc::timestamp(2021, 6, 1, 12, 0, 0, 0), json!("2021-06-01T12:00:00+00:00")),
        case("num", NUMERIC, enc::numeric_of("123.45"), json!("123.45")),
        case("num_neg", NUMERIC, enc::numeric_of("-123.4500"), json!("-123.4500")),
        case("num_int", NUMERIC, enc::numeric_of("100000"), json!("100000")),
        case("num_big", NUMERIC, enc::numeric_of("1234567890123456789.0123456789"), json!("1234567890123456789.0123456789")),
        case("num_zero", NUMERIC, enc::numeric_of("0"), json!("0")),
        case("num_zero_scale", NUMERIC, enc::numeric_of("0.00"), json!("0.00")),
        case("json", JSON, enc::text(r#"{"a": [1, 2.50, {"b": null}], "s": "x\"y"}"#), json!({"a": [1, 2.50, {"b": null}], "s": "x\"y"})),
        case("json_scalar", JSON, enc::text("42"), json!(42)),
        case("json_string", JSON, enc::text(r#""é""#), json!("é")),
        case("jsonb", JSONB, enc::jsonb(r#"{"a": [1, 2], "z": true}"#), json!({"a": [1, 2], "z": true})),
        case("jsonb_null", JSONB, enc::jsonb("null"), Value::Null),
        case("int4_array", INT4_ARRAY, enc::array1(INT4, &int_cells(&[Some(1), None, Some(3)])), json!([1, null, 3])),
        case("int4_matrix", INT4_ARRAY, enc::array(INT4, &[2, 2], &int_cells(&[Some(1), Some(2), Some(3), Some(4)])), json!([[1, 2], [3, 4]])),
        case("int4_cube", INT4_ARRAY, enc::array(INT4, &[2, 1, 2], &int_cells(&[Some(1), Some(2), Some(3), Some(4)])), json!([[[1, 2]], [[3, 4]]])),
        case("int4_empty", INT4_ARRAY, enc::array(INT4, &[], &[]), json!([])),
        case("int4_zero_dim", INT4_ARRAY, enc::array(INT4, &[0], &[]), json!([])),
        case("int2_array", INT2_ARRAY, enc::array1(INT2, &[some(enc::i2(-1)), some(enc::i2(7))]), json!([-1, 7])),
        case("int8_array", INT8_ARRAY, enc::array1(INT8, &[some(enc::i8(i64::MAX))]), json!([i64::MAX])),
        case("oid_array", OID_ARRAY, enc::array1(OID, &[some(enc::u4(u32::MAX))]), json!([u32::MAX])),
        case("bool_array", BOOL_ARRAY, enc::array1(BOOL, &[some(enc::bool(true)), None, some(enc::bool(false))]), json!([true, null, false])),
        case("float4_array", FLOAT4_ARRAY, enc::array1(FLOAT4, &[some(enc::f4(1.5)), None]), json!([1.5, null])),
        case("float8_array", FLOAT8_ARRAY, enc::array1(FLOAT8, &[some(enc::f8(0.25)), some(enc::f8(-2.0))]), json!([0.25, -2.0])),
        case("text_array", TEXT_ARRAY, enc::array1(TEXT, &[some(enc::text("a")), some(enc::text("b\"c")), None, some(enc::text(""))]), json!(["a", "b\"c", null, ""])),
        case("varchar_array", VARCHAR_ARRAY, enc::array1(VARCHAR, &[some(enc::text("é"))]), json!(["é"])),
        case("bpchar_array", BPCHAR_ARRAY, enc::array1(BPCHAR, &[some(enc::text("x "))]), json!(["x "])),
        case("name_array", NAME_ARRAY, enc::array1(NAME, &[some(enc::text("n"))]), json!(["n"])),
        case("numeric_array", NUMERIC_ARRAY, enc::array1(NUMERIC, &[some(enc::numeric_of("1.50")), None]), json!(["1.50", null])),
        case("uuid_array", UUID_ARRAY, enc::array1(UUID, &[some(enc::uuid("00000000-0000-0000-0000-000000000001"))]), json!(["00000000-0000-0000-0000-000000000001"])),
        case("date_array", DATE_ARRAY, enc::array1(DATE, &[some(enc::date(2024, 1, 2)), None]), json!(["2024-01-02", null])),
        case("time_array", TIME_ARRAY, enc::array1(TIME, &[some(enc::time(1, 2, 3, 0))]), json!(["01:02:03"])),
        case("timestamp_array", TIMESTAMP_ARRAY, enc::array1(TIMESTAMP, &[some(enc::timestamp(2024, 1, 2, 3, 4, 5, 6))]), json!(["2024-01-02T03:04:05.000006"])),
        case("timestamptz_array", TIMESTAMPTZ_ARRAY, enc::array1(TIMESTAMPTZ, &[some(enc::timestamp(2024, 1, 2, 3, 4, 5, 0))]), json!(["2024-01-02T03:04:05+00:00"])),
        case("json_array", JSON_ARRAY, enc::array1(JSON, &[some(enc::text(r#"{"a": 1}"#)), None]), json!([{"a": 1}, null])),
        case("jsonb_array", JSONB_ARRAY, enc::array1(JSONB, &[some(enc::jsonb(r#"[1, "x"]"#))]), json!([[1, "x"]])),
    ]
}

/// The reference: what the envelope path renders for the same cell, in the JSON of the contract.
fn canon(v: &Value) -> Value {
    match v {
        Value::String(s) if s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()) => {
            let s = s.to_ascii_lowercase();
            json!(format!("{}-{}-{}-{}-{}", &s[..8], &s[8..12], &s[12..16], &s[16..20], &s[20..]))
        }
        Value::String(s) if s.len() >= 20 && s.contains('T') && s.ends_with('Z') => json!(format!("{}+00:00", &s[..s.len() - 1])),
        Value::Array(items) => Value::Array(items.iter().map(canon).collect()),
        Value::Object(map) => Value::Object(map.iter().map(|(k, v)| (k.clone(), canon(v))).collect()),
        other => other.clone(),
    }
}

#[test]
fn every_supported_type_is_rendered_as_the_contract_says() {
    let cases = supported_cases();
    for case in &cases {
        let make = one_row_server(&[("v", case.oid)], &[vec![some(case.cell.clone())]]);
        let out = run_json(&make, "select t", &one(&["v"]));
        let got = array_of(&out);
        assert_eq!(got, json!([{"v": case.expect}]), "{}", case.name);
    }
}

#[test]
fn what_the_envelope_path_renders_for_the_same_cell_is_the_same_value() {
    for case in &supported_cases() {
        let make = one_row_server(&[("v", case.oid)], &[vec![some(case.cell.clone())]]);
        let env = envelope(&make, "select t");
        assert!(env.get("error").is_none(), "{}: {env}", case.name);
        let reference = canon(&env["rows"][0][0]);
        let got = array_of(&run_json(&make, "select t", &one(&["v"])));
        assert_eq!(canon(&got[0]["v"]), reference, "{}", case.name);
    }
}

#[test]
fn all_types_together_in_several_rows_with_nulls() {
    let cases = supported_cases();
    let names: Vec<String> = (0..cases.len()).map(|i| format!("c{i}")).collect();
    let columns: Vec<(&str, u32)> = names.iter().zip(&cases).map(|(n, c)| (n.as_str(), c.oid)).collect();
    let full: Vec<Option<Vec<u8>>> = cases.iter().map(|c| some(c.cell.clone())).collect();
    let nulls: Vec<Option<Vec<u8>>> = cases.iter().map(|_| None).collect();
    let make = one_row_server(&columns, &[full.clone(), nulls, full]);
    let keys: Vec<&str> = names.iter().map(String::as_str).collect();
    let got = array_of(&run_json(&make, "select t", &one(&keys)));
    let rows = got.as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for (i, case) in cases.iter().enumerate() {
        assert_eq!(rows[0][&names[i]], case.expect, "{}", case.name);
        assert_eq!(rows[1][&names[i]], Value::Null, "{} NULL", case.name);
        assert_eq!(rows[2][&names[i]], case.expect, "{}", case.name);
    }
    // the keys come out in column order
    let text = String::from_utf8(run_json(&make, "select t", &one(&keys))).unwrap();
    let mut last = 0;
    for name in &names {
        let at = text.find(&format!("\"{name}\":")).unwrap();
        assert!(at >= last, "{name} out of order");
        last = at;
    }
}

#[test]
fn non_finite_floats_are_written_as_python_json_reads_them() {
    for (oid, cell, text) in [
        (oid::FLOAT8, enc::f8(f64::NAN), "NaN"),
        (oid::FLOAT8, enc::f8(f64::INFINITY), "Infinity"),
        (oid::FLOAT8, enc::f8(f64::NEG_INFINITY), "-Infinity"),
        (oid::FLOAT4, enc::f4(f32::NAN), "NaN"),
        (oid::FLOAT4, enc::f4(f32::INFINITY), "Infinity"),
    ] {
        let make = one_row_server(&[("v", oid)], &[vec![some(cell)]]);
        let out = String::from_utf8(run_json(&make, "select t", &one(&["v"]))).unwrap();
        assert_eq!(out, format!("[{{\"v\":{text}}}]"));
        let env = common_envelope_text(&make);
        assert!(env.contains(&format!("[[{text}]]")), "{env}");
    }
    let arr = enc::array1(oid::FLOAT8, &[some(enc::f8(f64::NAN)), some(enc::f8(1.0))]);
    let make = one_row_server(&[("v", oid::FLOAT8_ARRAY)], &[vec![some(arr)]]);
    let out = String::from_utf8(run_json(&make, "select t", &one(&["v"]))).unwrap();
    assert_eq!(out, "[{\"v\":[NaN,1.0]}]");
    assert_eq!(tolerant(&out), json!([{"v": ["NaN", 1.0]}]));
}

fn common_envelope_text(make: &dyn Fn() -> FakeServer) -> String {
    let mut conn = Conn::open(make(), Mode::Plain);
    conn.run_str(&Call::stmt("select t", None))
}

// -- numeric ---------------------------------------------------------------------------------------------

#[test]
fn numerics_print_as_python_str_of_a_decimal() {
    // each expected text is `str(Decimal(literal))`
    let table = [
        ("0", "0"),
        ("0.0", "0.0"),
        ("0.00", "0.00"),
        ("0.000000", "0.000000"),
        ("0.0000000", "0E-7"),
        ("0.000001", "0.000001"),
        ("0.0000001", "1E-7"),
        ("0.0000010", "0.0000010"),
        ("0.00000010", "1.0E-7"),
        ("0.00000001234", "1.234E-8"),
        ("123.45", "123.45"),
        ("-123.4500", "-123.4500"),
        ("1234567890123456789.0123456789", "1234567890123456789.0123456789"),
        ("100000", "100000"),
        ("0.5", "0.5"),
        ("-0.5", "-0.5"),
        ("1.0000000001", "1.0000000001"),
        ("0.0000000000000000000000000001", "1E-28"),
        ("99999999.99999999", "99999999.99999999"),
        ("10000", "10000"),
        ("10000.00000001", "10000.00000001"),
        ("0.00010000", "0.00010000"),
        ("1", "1"),
        ("-1", "-1"),
        ("9999", "9999"),
        ("10000.5", "10000.5"),
        ("123456789", "123456789"),
    ];
    for (literal, expected) in table {
        let make = one_row_server(&[("v", oid::NUMERIC)], &[vec![some(enc::numeric_of(literal))]]);
        let got = array_of(&run_json(&make, "select t", &one(&["v"])));
        assert_eq!(got[0]["v"], json!(expected), "{literal}");
    }
}

#[test]
fn numeric_specials_and_extreme_display_scales() {
    let cases: Vec<(Vec<u8>, String)> = vec![
        (enc::numeric_raw(0, 0, 0xC000, 0, &[]), "NaN".into()),
        (enc::numeric_raw(0, 0, 0xD000, 0, &[]), "Infinity".into()),
        (enc::numeric_raw(0, 0, 0xF000, 0, &[]), "-Infinity".into()),
        // zero with the largest display scale PostgreSQL allows (16383) and the largest the wire can say (65535)
        (enc::numeric(false, 0, 16383, &[]), "0E-16383".into()),
        (enc::numeric(false, 0, 65535, &[]), "0E-65535".into()),
        (enc::numeric(false, 0, 1, &[]), "0.0".into()),
        (enc::numeric(false, 0, 6, &[]), "0.000000".into()),
        // 1E-16380 shown with three more places than it has digits: 1.000E-16380
        (enc::numeric(false, -4095, 16383, &[1]), "1.000E-16380".into()),
        (enc::numeric_raw(0, 0, 0x4000, 7, &[]), "-0E-7".into()),
        // 1 followed by 1535 zeros of display scale, 64000 places down
        (enc::numeric(false, -16000, 65535, &[1]), format!("1.{}E-64000", "0".repeat(1535))),
        // the largest weight with one digit: 1 and 131068 more zeros
        (enc::numeric(false, 32767, 0, &[1]), format!("1{}", "0".repeat(4 * 32767))),
        (enc::numeric(true, 3, 0, &[1, 2, 3, 4]), "-1000200030004".to_string()),
    ];
    for (cell, expected) in cases {
        let make = one_row_server(&[("v", oid::NUMERIC)], &[vec![some(cell.clone())]]);
        let out = run_json(&make, "select t", &one(&["v"]));
        let got = array_of(&out);
        assert_eq!(got[0]["v"], json!(expected), "{:?}", &cell[..cell.len().min(12)]);
    }
}

#[test]
fn malformed_numerics_make_the_result_unsupported() {
    let bad: Vec<(&str, Vec<u8>)> = vec![
        ("short", vec![0, 0, 0, 0, 0, 0, 0]),
        ("empty", vec![]),
        ("ndigits too big", enc::numeric_raw(3, 0, 0, 0, &[1])),
        ("ndigits too small", enc::numeric_raw(1, 0, 0, 0, &[1, 2])),
        ("negative ndigits", enc::numeric_raw(-1, 0, 0, 0, &[])),
        ("bad sign", enc::numeric_raw(1, 0, 0x1234, 0, &[1])),
        ("digit over 9999", enc::numeric_raw(1, 0, 0, 0, &[10000])),
        ("digit u16 max", enc::numeric_raw(1, 0, 0, 0, &[u16::MAX])),
    ];
    for (what, cell) in bad {
        let make = one_row_server(&[("v", oid::NUMERIC)], &[vec![some(cell)]]);
        assert_eq!(String::from_utf8(run_json(&make, "select t", &one(&["v"]))).unwrap(), UNSUPPORTED, "{what}");
    }
}

#[test]
fn date_and_timestamp_rendering_matches_calendar_arithmetic_over_random_values() {
    let mut rng = common::Rng(0xDA7E_0001);
    let days_in = |y: i64, m: i64| match m {
        2 if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    for i in 0..1500 {
        let y = match i % 5 {
            0 => 1 + rng.below(9999) as i64,
            1 => 1990 + rng.below(40) as i64,
            2 => [1, 4, 100, 400, 1600, 1900, 2000, 2100, 9999][rng.below(9)],
            _ => 1 + rng.below(9999) as i64,
        };
        let m = 1 + rng.below(12) as i64;
        let d = 1 + rng.below(days_in(y, m) as usize) as i64;
        let (h, mi, s) = (rng.below(24) as i64, rng.below(60) as i64, rng.below(60) as i64);
        let us = if rng.below(2) == 0 { 0 } else { rng.below(1_000_000) as i64 };
        let date = format!("{y:04}-{m:02}-{d:02}");
        let time = if us == 0 { format!("{h:02}:{mi:02}:{s:02}") } else { format!("{h:02}:{mi:02}:{s:02}.{us:06}") };
        rows.push(vec![
            some(enc::date(y, m, d)),
            some(enc::time(h, mi, s, us)),
            some(enc::timestamp(y, m, d, h, mi, s, us)),
            some(enc::timestamp(y, m, d, h, mi, s, us)),
        ]);
        expected.push(json!({"d": date, "t": time, "ts": format!("{date}T{time}"), "tz": format!("{date}T{time}+00:00")}));
    }
    let make = one_row_server(
        &[("d", oid::DATE), ("t", oid::TIME), ("ts", oid::TIMESTAMP), ("tz", oid::TIMESTAMPTZ)],
        &rows,
    );
    let got = array_of(&run_json(&make, "select t", &one(&["d", "t", "ts", "tz"])));
    assert_eq!(got.as_array().unwrap().len(), expected.len());
    for (i, (g, e)) in got.as_array().unwrap().iter().zip(&expected).enumerate() {
        assert_eq!(g, e, "row {i}");
    }
}

// -- what the renderer does not cover ----------------------------------------------------------------

fn unsupported_cases() -> Vec<(&'static str, u32, Vec<u8>)> {
    use oid::*;
    let int_elems = |n: usize| -> Vec<Option<Vec<u8>>> { (0..n).map(|i| some(enc::i4(i as i32))).collect() };
    vec![
        ("interval", INTERVAL, vec![0u8; 16]),
        ("bytea", BYTEA, vec![1, 2, 3]),
        ("inet (text form)", INET, b"10.0.0.1/32".to_vec()),
        ("timetz", TIMETZ, vec![0u8; 12]),
        ("int4range", INT4RANGE, b"[1,5)".to_vec()),
        ("char", CHAR, b"x".to_vec()),
        ("date +infinity", DATE, enc::i4(i32::MAX)),
        ("date -infinity", DATE, enc::i4(i32::MIN)),
        ("date year 10000", DATE, enc::date(10000, 1, 1)),
        ("date year 0", DATE, enc::date(0, 12, 31)),
        ("date 5874897 AD", DATE, enc::i4(i32::MAX - 1)),
        ("timestamp +infinity", TIMESTAMP, enc::i8(i64::MAX)),
        ("timestamp -infinity", TIMESTAMP, enc::i8(i64::MIN)),
        ("timestamptz +infinity", TIMESTAMPTZ, enc::i8(i64::MAX)),
        ("timestamptz -infinity", TIMESTAMPTZ, enc::i8(i64::MIN)),
        ("timestamp year 10000", TIMESTAMP, enc::timestamp(10000, 1, 1, 0, 0, 0, 0)),
        ("timestamp year 0", TIMESTAMP, enc::timestamp(0, 6, 1, 0, 0, 0, 0)),
        ("timestamp 4713 BC", TIMESTAMPTZ, enc::i8(-211_813_488_000_000_000)),
        ("timestamp near i64 limits", TIMESTAMP, enc::i8(i64::MAX - 1)),
        ("time 24:00:00", TIME, enc::time(24, 0, 0, 0)),
        ("time negative", TIME, enc::i8(-1)),
        ("time over a day", TIME, enc::time(24, 0, 0, 1)),
        ("time i64 max", TIME, enc::i8(i64::MAX)),
        ("interval array", 1187, enc::array1(INTERVAL, &[some(vec![0u8; 16])])),
        ("bytea array", 1001, enc::array1(BYTEA, &[some(vec![1u8])])),
        ("date array with infinity", DATE_ARRAY, enc::array1(DATE, &[some(enc::date(2024, 1, 1)), some(enc::i4(i32::MAX))])),
        ("timestamptz array with infinity", TIMESTAMPTZ_ARRAY, enc::array1(TIMESTAMPTZ, &[some(enc::i8(i64::MIN))])),
        ("time array with 24:00", TIME_ARRAY, enc::array1(TIME, &[some(enc::time(24, 0, 0, 0))])),
        // malformed cells
        ("int4 of 3 bytes", INT4, vec![0, 0, 1]),
        ("int4 of 8 bytes", INT4, vec![0; 8]),
        ("int2 of 4 bytes", INT2, vec![0; 4]),
        ("int8 of 4 bytes", INT8, vec![0; 4]),
        ("oid of 8 bytes", OID, vec![0; 8]),
        ("float8 of 4 bytes", FLOAT8, vec![0; 4]),
        ("float4 of 8 bytes", FLOAT4, vec![0; 8]),
        ("bool of 2 bytes", BOOL, vec![1, 1]),
        ("bool of 0 bytes", BOOL, vec![]),
        ("uuid of 15 bytes", UUID, vec![7; 15]),
        ("uuid of 17 bytes", UUID, vec![7; 17]),
        ("date of 8 bytes", DATE, vec![0; 8]),
        ("time of 4 bytes", TIME, vec![0; 4]),
        ("timestamp of 4 bytes", TIMESTAMP, vec![0; 4]),
        ("jsonb version 2", JSONB, vec![2, b'1']),
        ("jsonb version 0", JSONB, vec![0, b'1']),
        ("jsonb empty", JSONB, vec![]),
        ("jsonb version only", JSONB, vec![1]),
        ("json empty", JSON, vec![]),
        ("text with invalid UTF-8", TEXT, vec![b'a', 0xff, 0xfe]),
        ("name with a truncated sequence", NAME, vec![0xe2, 0x82]),
        ("array header truncated", INT4_ARRAY, vec![0, 0, 0, 1, 0, 0]),
        ("array of 7 dimensions", INT4_ARRAY, enc::array(INT4, &[1; 7], &int_elems(1))),
        ("array with a negative dimension", INT4_ARRAY, enc::array(INT4, &[-1], &[])),
        ("array with fewer elements than dims", INT4_ARRAY, enc::array(INT4, &[3], &int_elems(2))),
        ("array with trailing bytes", INT4_ARRAY, {
            let mut a = enc::array(INT4, &[1], &int_elems(1));
            a.extend_from_slice(&[0, 0]);
            a
        }),
        ("array element longer than the cell", INT4_ARRAY, {
            let mut a = enc::array(INT4, &[1], &[]);
            a.extend_from_slice(&i32::MAX.to_be_bytes());
            a
        }),
        ("array element of 3 bytes", INT4_ARRAY, enc::array(INT4, &[1], &[some(vec![1, 2, 3])])),
        ("array dimension product overflows", INT4_ARRAY, enc::array(INT4, &[i32::MAX, i32::MAX, i32::MAX, i32::MAX], &[])),
        ("array claiming 2^31 elements", INT4_ARRAY, enc::array(INT4, &[i32::MAX], &[])),
        ("text array with an invalid UTF-8 element", TEXT_ARRAY, enc::array1(TEXT, &[some(vec![0xff])])),
    ]
}

#[test]
fn what_the_renderer_does_not_cover_is_the_marker_and_nothing_else() {
    for (what, oid, cell) in unsupported_cases() {
        let make = one_row_server(&[("v", oid)], &[vec![some(cell)]]);
        let out = run_json(&make, "select t", &one(&["v"]));
        assert_eq!(String::from_utf8(out).unwrap(), UNSUPPORTED, "{what}");
    }
}

#[test]
fn one_unsupported_value_anywhere_makes_the_whole_result_unsupported() {
    let good = |i: i32| vec![some(enc::i4(i)), some(enc::text("t"))];
    // in the last row, in the middle, and in a column that is not first
    for bad_row in 0..3 {
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..3)
            .map(|i| if i == bad_row { vec![some(enc::i4(9)), some(enc::i8(i64::MAX).iter().take(3).copied().collect())] } else { good(i) })
            .collect();
        // the second column claims to be an interval: 3 bytes are no interval either way
        let make = one_row_server(&[("a", oid::INT4), ("b", oid::INTERVAL)], &rows);
        assert_eq!(String::from_utf8(run_json(&make, "select t", &one(&["a", "b"]))).unwrap(), UNSUPPORTED);
    }
    // an unsupported column the spec does not render is no problem
    let rows: Vec<Vec<Option<Vec<u8>>>> = (0..3).map(|i| vec![some(enc::i4(i)), some(vec![0u8; 16])]).collect();
    let make = one_row_server(&[("a", oid::INT4), ("b", oid::INTERVAL)], &rows);
    assert_eq!(array_of(&run_json(&make, "select t", &one(&["a"]))), json!([{"a": 0}, {"a": 1}, {"a": 2}]));
    // NULL in an unsupported column is fine too, there is nothing to render
    let rows = vec![vec![some(enc::i4(1)), None]];
    let make = one_row_server(&[("a", oid::INT4), ("b", oid::INTERVAL)], &rows);
    assert_eq!(String::from_utf8(run_json(&make, "select t", &one(&["a", "b"]))).unwrap(), UNSUPPORTED);
    assert_eq!(array_of(&run_json(&make, "select t", &one(&["a"]))), json!([{"a": 1}]));
}

// -- enums -------------------------------------------------------------------------------------------------

fn enum_server() -> FakeServer {
    let mut server = FakeServer::new();
    server.enum_type(70001, "mood", &["happy", "sad", "it's \"complicated\""]);
    server.array_type(70002, "_mood", 70001);
    server.query(
        "select t",
        &[("m", 70001), ("ms", 70002), ("n", oid::INT4)],
        &[
            vec![some(b"happy".to_vec()), some(br#"{happy,sad,"it's \"complicated\"",NULL}"#.to_vec()), some(enc::i4(1))],
            vec![some(b"it's \"complicated\"".to_vec()), some(b"{}".to_vec()), some(enc::i4(2))],
            vec![None, None, some(enc::i4(3))],
        ],
    );
    server
}

#[test]
fn enum_labels_and_arrays_of_enums_are_rendered_from_their_text_form() {
    let got = array_of(&run_json(&enum_server, "select t", &one(&["m", "ms", "n"])));
    assert_eq!(
        got,
        json!([
            {"m": "happy", "ms": ["happy", "sad", "it's \"complicated\"", null], "n": 1},
            {"m": "it's \"complicated\"", "ms": [], "n": 2},
            {"m": null, "ms": null, "n": 3},
        ])
    );
    let env = envelope(&enum_server, "select t");
    assert_eq!(env["rows"][0][0], "happy");
    assert_eq!(env["rows"][0][1], json!(["happy", "sad", "it's \"complicated\"", null]));
}

#[test]
fn an_unparsable_enum_array_is_unsupported() {
    for literal in [&b"not an array"[..], b"{unterminated", b"{a,b}}", b"\xff\xfe"] {
        let mut server = FakeServer::new();
        server.enum_type(70001, "mood", &["a"]);
        server.array_type(70002, "_mood", 70001);
        server.query("select t", &[("ms", 70002)], &[vec![some(literal.to_vec())]]);
        let mut conn = Conn::open(server, Mode::Plain);
        assert_eq!(conn.run_str(&Call::json("select t", &one(&["ms"]))), UNSUPPORTED, "{literal:?}");
    }
}

// -- shapes of the result ------------------------------------------------------------------------------------

#[test]
fn empty_results_statements_without_columns_and_spec_subsets() {
    let make = one_row_server(&[("a", oid::INT4), ("b", oid::TEXT)], &[]);
    assert_eq!(run_json(&make, "select t", &one(&["a", "b"])), b"[]");
    // a statement without columns and a spec without keys: rows of `{}`
    let make = one_row_server(&[], &[]);
    assert_eq!(run_json(&make, "select t", &one(&[])), b"[]");
    // fewer keys than columns: the first columns are rendered
    let rows: Vec<Vec<Option<Vec<u8>>>> = (0..3).map(|i| vec![some(enc::i4(i)), some(enc::text("x")), some(enc::bool(true))]).collect();
    let make = one_row_server(&[("a", oid::INT4), ("b", oid::TEXT), ("c", oid::BOOL)], &rows);
    assert_eq!(array_of(&run_json(&make, "select t", &one(&["a"]))), json!([{"a": 0}, {"a": 1}, {"a": 2}]));
    // the key names are the spec's, not the columns'
    assert_eq!(array_of(&run_json(&make, "select t", &one(&["x\"y", "é\n"]))), json!([{"x\"y": 0, "é\n": "x"}, {"x\"y": 1, "é\n": "x"}, {"x\"y": 2, "é\n": "x"}]));
    // more keys than columns cannot be rendered
    assert_eq!(String::from_utf8(run_json(&make, "select t", &one(&["a", "b", "c", "d"]))).unwrap(), UNSUPPORTED);
    // a statement that returns rows of no columns with keys asked for
    let make = one_row_server(&[], &[vec![], vec![]]);
    assert_eq!(array_of(&run_json(&make, "select t", &one(&[]))), json!([{}, {}]));
}

#[test]
fn many_rows_keep_their_order_and_their_commas() {
    let rows: Vec<Vec<Option<Vec<u8>>>> = (0..5000).map(|i| vec![some(enc::i4(i)), some(enc::text(&format!("row {i}")))]).collect();
    let make = one_row_server(&[("n", oid::INT4), ("s", oid::TEXT)], &rows);
    let got = array_of(&run_json(&make, "select t", &one(&["n", "s"])));
    let got = got.as_array().unwrap();
    assert_eq!(got.len(), 5000);
    for (i, row) in got.iter().enumerate() {
        assert_eq!(row, &json!({"n": i, "s": format!("row {i}")}));
    }
}

#[test]
fn a_reply_cut_into_single_bytes_renders_the_same() {
    let cases = supported_cases();
    let columns: Vec<(String, u32)> = cases.iter().take(40).enumerate().map(|(i, c)| (format!("c{i}"), c.oid)).collect();
    let cols: Vec<(&str, u32)> = columns.iter().map(|(n, o)| (n.as_str(), *o)).collect();
    let row: Vec<Option<Vec<u8>>> = cases.iter().take(40).map(|c| some(c.cell.clone())).collect();
    let keys: Vec<&str> = columns.iter().map(|(n, _)| n.as_str()).collect();
    let mut want = None;
    for chunk in [0usize, 1, 3, 17] {
        for mode in MODES {
            let mut server = FakeServer::new();
            server.query("select t", &cols, &[row.clone(), row.clone()]);
            let mut conn = Conn::open(server, mode);
            conn.chunk = chunk;
            let got = conn.run(&Call::json("select t", &one(&keys)));
            array_of(&got);
            match &want {
                Some(w) => assert_eq!(&got, w, "{mode:?} chunk {chunk}"),
                None => want = Some(got),
            }
        }
    }
}

// -- relationships ---------------------------------------------------------------------------------------------

const USERS: &str = "select users";
const POSTS: &str = "select posts";
const COMMENTS: &str = "select comments";

fn text_cell(s: &str) -> Option<Vec<u8>> {
    some(enc::text(s))
}

fn graph_server() -> FakeServer {
    let mut server = FakeServer::new();
    server.query(
        USERS,
        &[("id", oid::INT4), ("name", oid::TEXT)],
        &[vec![some(enc::i4(1)), text_cell("ann")], vec![some(enc::i4(2)), text_cell("bob")], vec![some(enc::i4(3)), text_cell("cy")]],
    );
    server.query(
        POSTS,
        &[("id", oid::INT4), ("title", oid::TEXT), ("user_id", oid::INT4)],
        &[
            vec![some(enc::i4(10)), text_cell("p10"), some(enc::i4(1))],
            vec![some(enc::i4(11)), text_cell("p11"), some(enc::i4(1))],
            vec![some(enc::i4(12)), text_cell("p12"), some(enc::i4(2))],
            vec![some(enc::i4(13)), text_cell("p13"), None],
            vec![some(enc::i4(14)), text_cell("p14"), some(enc::i4(99))],
        ],
    );
    server.query(
        COMMENTS,
        &[("id", oid::INT4), ("body", oid::TEXT), ("post_id", oid::INT4)],
        &[
            vec![some(enc::i4(100)), text_cell("c100"), some(enc::i4(10))],
            vec![some(enc::i4(101)), text_cell("c101"), some(enc::i4(10))],
            vec![some(enc::i4(102)), text_cell("c102"), some(enc::i4(12))],
            vec![some(enc::i4(103)), text_cell("c103"), some(enc::i4(555))],
        ],
    );
    server
}

#[test]
fn a_one_to_many_relationship_groups_children_by_key_in_arrival_order() {
    let spec = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0], true)]),
        node(&["id", "title"], &[2], 0, vec![]),
    ]);
    let got = array_of(&run_graph(&graph_server, &[USERS, POSTS], &spec));
    assert_eq!(
        got,
        json!([
            {"id": 1, "name": "ann", "posts": [{"id": 10, "title": "p10"}, {"id": 11, "title": "p11"}]},
            {"id": 2, "name": "bob", "posts": [{"id": 12, "title": "p12"}]},
            {"id": 3, "name": "cy", "posts": []},
        ])
    );
}

#[test]
fn a_to_one_relationship_picks_the_row_or_null_and_repeats_a_shared_child() {
    let spec = spec(vec![
        node(&["id", "title"], &[], 0, vec![rel("author", 1, &[2], false)]),
        node(&["id", "name"], &[0], 2, vec![]),
    ]);
    let got = array_of(&run_graph(&graph_server, &[POSTS, USERS], &spec));
    let ann = json!({"id": 1, "name": "ann"});
    assert_eq!(
        got,
        json!([
            {"id": 10, "title": "p10", "author": ann},
            {"id": 11, "title": "p11", "author": ann},
            {"id": 12, "title": "p12", "author": {"id": 2, "name": "bob"}},
            {"id": 13, "title": "p13", "author": null},
            {"id": 14, "title": "p14", "author": null},
        ])
    );
}

fn users_with_duplicate_ids() -> FakeServer {
    let mut server = graph_server();
    server.query(
        USERS,
        &[("id", oid::INT4), ("name", oid::TEXT)],
        &[vec![some(enc::i4(1)), text_cell("ann"), ], vec![some(enc::i4(1)), text_cell("ann again")], vec![some(enc::i4(2)), text_cell("bob")]],
    );
    server
}

#[test]
fn a_to_one_relationship_with_duplicate_keys() {
    let by = |kind: u8| {
        spec(vec![
            node(&["id", "title"], &[], 0, vec![rel("author", 1, &[2], false)]),
            node(&["id", "name"], &[0], kind, vec![]),
        ])
    };
    // many-to-one (the last row of a key wins, as selectin loading does)
    let got = array_of(&run_graph(&users_with_duplicate_ids, &[POSTS, USERS], &by(2)));
    assert_eq!(got[0]["author"], json!({"id": 1, "name": "ann again"}));
    assert_eq!(got[1]["author"], json!({"id": 1, "name": "ann again"}));
    assert_eq!(got[2]["author"], json!({"id": 2, "name": "bob"}));
    // one-to-one with more than one row: the general path must run (it warns)
    for kind in [0, 1] {
        assert_eq!(String::from_utf8(run_graph(&users_with_duplicate_ids, &[POSTS, USERS], &by(kind))).unwrap(), UNSUPPORTED, "kind {kind}");
    }
    // a duplicated key nobody points at is no conflict
    let spec_unused = spec(vec![
        node(&["id", "title"], &[], 0, vec![rel("author", 1, &[2], false)]),
        node(&["id", "name"], &[0], 1, vec![]),
    ]);
    let make = || {
        let mut s = FakeServer::new();
        s.query(POSTS, &[("id", oid::INT4), ("title", oid::TEXT), ("user_id", oid::INT4)], &[vec![some(enc::i4(10)), text_cell("p10"), some(enc::i4(2))]]);
        s.query(
            USERS,
            &[("id", oid::INT4), ("name", oid::TEXT)],
            &[vec![some(enc::i4(1)), text_cell("a")], vec![some(enc::i4(1)), text_cell("b")], vec![some(enc::i4(2)), text_cell("bob")]],
        );
        s
    };
    let got = array_of(&run_graph(&make, &[POSTS, USERS], &spec_unused));
    assert_eq!(got, json!([{"id": 10, "title": "p10", "author": {"id": 2, "name": "bob"}}]));
}

#[test]
fn three_levels_nest_and_unmatched_rows_are_dropped() {
    let spec = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0], true)]),
        node(&["id", "title"], &[2], 0, vec![rel("comments", 2, &[0], true)]),
        node(&["id", "body"], &[2], 0, vec![]),
    ]);
    let got = array_of(&run_graph(&graph_server, &[USERS, POSTS, COMMENTS], &spec));
    assert_eq!(
        got,
        json!([
            {"id": 1, "name": "ann", "posts": [
                {"id": 10, "title": "p10", "comments": [{"id": 100, "body": "c100"}, {"id": 101, "body": "c101"}]},
                {"id": 11, "title": "p11", "comments": []},
            ]},
            {"id": 2, "name": "bob", "posts": [{"id": 12, "title": "p12", "comments": [{"id": 102, "body": "c102"}]}]},
            {"id": 3, "name": "cy", "posts": []},
        ])
    );
}

#[test]
fn a_node_with_two_relationships_and_one_child_used_twice() {
    let two = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0], true), rel("things", 2, &[0], true)]),
        node(&["id", "title"], &[2], 0, vec![]),
        node(&["id", "body"], &[2], 0, vec![]),
    ]);
    let make = || {
        let mut s = graph_server();
        s.query(COMMENTS, &[("id", oid::INT4), ("body", oid::TEXT), ("user_id", oid::INT4)], &[vec![some(enc::i4(7)), text_cell("by ann"), some(enc::i4(1))]]);
        s
    };
    let got = array_of(&run_graph(&make, &[USERS, POSTS, COMMENTS], &two));
    assert_eq!(got[0]["posts"].as_array().unwrap().len(), 2);
    assert_eq!(got[0]["things"], json!([{"id": 7, "body": "by ann"}]));
    assert_eq!(got[1]["things"], json!([]));

    let twice = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("a", 1, &[0], true), rel("b", 1, &[0], false)]),
        node(&["id", "title"], &[2], 2, vec![]),
    ]);
    let got = array_of(&run_graph(&graph_server, &[USERS, POSTS], &twice));
    assert_eq!(got[0]["a"].as_array().unwrap().len(), 2);
    assert_eq!(got[0]["b"], json!({"id": 11, "title": "p11"}));
    assert_eq!(got[2]["b"], Value::Null);
}

#[test]
fn composite_keys_match_on_every_column() {
    let make = || {
        let mut s = FakeServer::new();
        s.query(
            "select parents",
            &[("name", oid::TEXT), ("a", oid::INT4), ("b", oid::TEXT)],
            &[vec![text_cell("P1"), some(enc::i4(1)), text_cell("x")], vec![text_cell("P2"), some(enc::i4(1)), text_cell("y")], vec![text_cell("P3"), some(enc::i4(2)), None]],
        );
        s.query(
            "select children",
            &[("v", oid::TEXT), ("a", oid::INT4), ("b", oid::TEXT)],
            &[
                vec![text_cell("c1"), some(enc::i4(1)), text_cell("x")],
                vec![text_cell("c2"), some(enc::i4(1)), text_cell("y")],
                vec![text_cell("c3"), some(enc::i4(1)), text_cell("x")],
                vec![text_cell("c4"), some(enc::i4(2)), text_cell("x")],
                vec![text_cell("c5"), some(enc::i4(2)), None],
            ],
        );
        s
    };
    let spec = spec(vec![
        node(&["name"], &[], 0, vec![rel("kids", 1, &[1, 2], true)]),
        node(&["v"], &[1, 2], 0, vec![]),
    ]);
    let got = array_of(&run_graph(&make, &["select parents", "select children"], &spec));
    assert_eq!(
        got,
        json!([
            {"name": "P1", "kids": [{"v": "c1"}, {"v": "c3"}]},
            {"name": "P2", "kids": [{"v": "c2"}]},
            {"name": "P3", "kids": []},
        ]),
        "a NULL in any key column never matches"
    );
}

#[test]
fn keys_of_different_widths_and_types_match_by_value() {
    // int2 against int8, int4 against int2 (negative values included)
    let make = || {
        let mut s = FakeServer::new();
        s.query("select parents", &[("n", oid::TEXT), ("id", oid::INT2)], &[vec![text_cell("neg"), some(enc::i2(-3))], vec![text_cell("pos"), some(enc::i2(300))]]);
        s.query("select children", &[("v", oid::TEXT), ("pid", oid::INT8)], &[vec![text_cell("a"), some(enc::i8(-3))], vec![text_cell("b"), some(enc::i8(300))], vec![text_cell("c"), some(enc::i8(300 + (1 << 32)))]]);
        s
    };
    let spec = spec(vec![node(&["n"], &[], 0, vec![rel("kids", 1, &[1], true)]), node(&["v"], &[1], 0, vec![])]);
    let got = array_of(&run_graph(&make, &["select parents", "select children"], &spec));
    assert_eq!(got, json!([{"n": "neg", "kids": [{"v": "a"}]}, {"n": "pos", "kids": [{"v": "b"}]}]));
}

#[test]
fn uuid_text_date_bool_timestamp_and_enum_keys() {
    type Gen = (&'static str, u32, Vec<Vec<u8>>);
    let keys: Vec<Gen> = vec![
        ("uuid", oid::UUID, vec![enc::uuid("00000000-0000-0000-0000-000000000001"), enc::uuid("ffffffff-ffff-ffff-ffff-ffffffffffff")]),
        ("text", oid::TEXT, vec![enc::text("a"), enc::text("é\"x")]),
        ("varchar", oid::VARCHAR, vec![enc::text("a"), enc::text("b")]),
        ("date", oid::DATE, vec![enc::date(2024, 1, 1), enc::date(2024, 1, 2)]),
        ("bool", oid::BOOL, vec![enc::bool(true), enc::bool(false)]),
        ("time", oid::TIME, vec![enc::time(1, 2, 3, 4), enc::time(5, 6, 7, 8)]),
        ("timestamp", oid::TIMESTAMP, vec![enc::timestamp(2024, 1, 1, 0, 0, 0, 1), enc::timestamp(2024, 1, 1, 0, 0, 0, 2)]),
        ("timestamptz", oid::TIMESTAMPTZ, vec![enc::timestamp(2024, 1, 1, 0, 0, 0, 1), enc::timestamp(2024, 1, 1, 0, 0, 0, 2)]),
        ("int8", oid::INT8, vec![enc::i8(i64::MAX), enc::i8(i64::MIN)]),
        ("oid", oid::OID, vec![enc::u4(u32::MAX), enc::u4(0)]),
    ];
    for (name, ty, values) in keys {
        let values = values.clone();
        let make = move || {
            let mut s = FakeServer::new();
            s.query("select parents", &[("n", oid::TEXT), ("k", ty)], &[vec![text_cell("first"), some(values[0].clone())], vec![text_cell("second"), some(values[1].clone())], vec![text_cell("null"), None]]);
            s.query(
                "select children",
                &[("v", oid::TEXT), ("pk", ty)],
                &[vec![text_cell("c0"), some(values[1].clone())], vec![text_cell("c1"), some(values[0].clone())], vec![text_cell("c2"), some(values[1].clone())], vec![text_cell("c3"), None]],
            );
            s
        };
        let spec = spec(vec![node(&["n"], &[], 0, vec![rel("kids", 1, &[1], true)]), node(&["v"], &[1], 0, vec![])]);
        let got = array_of(&run_graph(&make, &["select parents", "select children"], &spec));
        assert_eq!(
            got,
            json!([
                {"n": "first", "kids": [{"v": "c1"}]},
                {"n": "second", "kids": [{"v": "c0"}, {"v": "c2"}]},
                {"n": "null", "kids": []},
            ]),
            "{name}"
        );
    }
}

#[test]
fn enum_keys_match_by_label() {
    let make = || {
        let mut s = FakeServer::new();
        s.enum_type(70001, "mood", &["happy", "sad"]);
        s.query("select parents", &[("n", oid::TEXT), ("m", 70001)], &[vec![text_cell("h"), some(b"happy".to_vec())], vec![text_cell("s"), some(b"sad".to_vec())]]);
        s.query("select children", &[("v", oid::TEXT), ("m", 70001)], &[vec![text_cell("c"), some(b"sad".to_vec())]]);
        s
    };
    let spec = spec(vec![node(&["n"], &[], 0, vec![rel("kids", 1, &[1], true)]), node(&["v"], &[1], 0, vec![])]);
    let got = array_of(&run_graph(&make, &["select parents", "select children"], &spec));
    assert_eq!(got, json!([{"n": "h", "kids": []}, {"n": "s", "kids": [{"v": "c"}]}]));
}

#[test]
fn keys_that_cannot_be_matched_exactly_make_the_result_unsupported() {
    for (what, ty, cell) in [
        ("float8", oid::FLOAT8, enc::f8(1.0)),
        ("numeric", oid::NUMERIC, enc::numeric_of("1.0")),
        ("jsonb", oid::JSONB, enc::jsonb("1")),
        ("text array", oid::TEXT_ARRAY, enc::array1(oid::TEXT, &[some(enc::text("a"))])),
    ] {
        let cell2 = cell.clone();
        let make = move || {
            let mut s = FakeServer::new();
            s.query("select parents", &[("k", ty)], &[vec![some(cell2.clone())]]);
            s.query("select children", &[("v", oid::TEXT), ("pk", ty)], &[vec![text_cell("c"), some(cell2.clone())]]);
            s
        };
        let spec = spec(vec![node(&["k"], &[], 0, vec![rel("kids", 1, &[0], true)]), node(&["v"], &[1], 0, vec![])]);
        assert_eq!(String::from_utf8(run_graph(&make, &["select parents", "select children"], &spec)).unwrap(), UNSUPPORTED, "{what}");
        let _ = &cell;
    }
}

#[test]
fn spec_positions_outside_the_statements_columns_make_the_result_unsupported() {
    let nodes = |own: usize, local: usize| {
        spec(vec![
            node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[local], true)]),
            node(&["id", "title"], &[own], 0, vec![]),
        ])
    };
    // in range: works
    assert_ne!(String::from_utf8(run_graph(&graph_server, &[USERS, POSTS], &nodes(2, 0))).unwrap(), UNSUPPORTED);
    for (own, local) in [(3, 0), (2, 2), (usize::MAX / 2, 0), (2, usize::MAX / 2), (1 << 40, 0)] {
        let out = run_graph(&graph_server, &[USERS, POSTS], &nodes(own, local));
        assert_eq!(String::from_utf8(out).unwrap(), UNSUPPORTED, "own {own} local {local}");
    }
    // more names than columns
    let wide = spec(vec![node(&["a", "b", "c"], &[], 0, vec![rel("posts", 1, &[0], true)]), node(&["id", "title"], &[2], 0, vec![])]);
    assert_eq!(String::from_utf8(run_graph(&graph_server, &[USERS, POSTS], &wide)).unwrap(), UNSUPPORTED);
    // the own key of the root is not used by anybody and is range-checked too
    let root_own = spec(vec![node(&["id", "name"], &[7], 0, vec![rel("posts", 1, &[0], true)]), node(&["id", "title"], &[2], 0, vec![])]);
    assert_eq!(String::from_utf8(run_graph(&graph_server, &[USERS, POSTS], &root_own)).unwrap(), UNSUPPORTED);
}

#[test]
fn a_node_that_is_not_below_anything_is_rendered_but_unused() {
    let spec = spec(vec![node(&["id", "name"], &[], 0, vec![]), node(&["id", "title"], &[2], 0, vec![])]);
    let got = array_of(&run_graph(&graph_server, &[USERS, POSTS], &spec));
    assert_eq!(got, json!([{"id": 1, "name": "ann"}, {"id": 2, "name": "bob"}, {"id": 3, "name": "cy"}]));
}

// -- errors of the flight ----------------------------------------------------------------------------------------

fn failing_graph(fail_second: bool, fail_third: bool) -> FakeServer {
    let mut server = graph_server();
    if fail_second {
        server.script(POSTS, &[], &[("id", oid::INT4), ("title", oid::TEXT), ("user_id", oid::INT4)], vec![error_of("22012", "posts boom")]);
    }
    if fail_third {
        server.script(COMMENTS, &[], &[("id", oid::INT4), ("body", oid::TEXT), ("post_id", oid::INT4)], vec![error_of("23505", "comments boom")]);
    }
    server
}

fn three_level_spec() -> String {
    spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0], true)]),
        node(&["id", "title"], &[2], 0, vec![rel("comments", 2, &[0], true)]),
        node(&["id", "body"], &[2], 0, vec![]),
    ])
}

#[test]
fn an_error_in_a_flight_is_the_results_envelope_with_empty_objects_for_the_others() {
    let spec = three_level_spec();
    let out = object_of(&run_graph(&|| failing_graph(true, false), &[USERS, POSTS, COMMENTS], &spec));
    let results = out["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], json!({}));
    assert_eq!(results[1]["error"]["sqlstate"], "22012");
    assert!(results[1]["error"]["message"].as_str().unwrap().contains("posts boom"));
    assert_eq!(results[2]["error"]["aborted"], true, "the statement behind a failure is skipped");
    assert!(out.get("sync_error").is_none());

    let out = object_of(&run_graph(&|| failing_graph(false, true), &[USERS, POSTS, COMMENTS], &spec));
    assert_eq!(out["results"][0], json!({}));
    assert_eq!(out["results"][1], json!({}));
    assert_eq!(out["results"][2]["error"]["sqlstate"], "23505");
}

#[test]
fn a_commit_error_at_the_sync_voids_the_flight() {
    let make = || {
        let mut s = graph_server();
        let mut raw = common::backend::command_complete("SELECT 4");
        raw.extend(common::backend::error("ERROR", "23505", "deferred constraint", None, None));
        s.script(COMMENTS, &[], &[("id", oid::INT4), ("body", oid::TEXT), ("post_id", oid::INT4)], vec![Outcome::Raw(raw)]);
        s
    };
    let out = object_of(&run_graph(&make, &[USERS, POSTS, COMMENTS], &three_level_spec()));
    assert_eq!(out["results"], json!([{}, {}, {}]));
    assert_eq!(out["sync_error"]["sqlstate"], "23505");
}

#[test]
fn a_statement_the_server_refuses_to_parse_fails_the_flight_before_anything_runs() {
    let make = || {
        let mut s = graph_server();
        s.parse_error(COMMENTS, "42P01", "relation \"comments\" does not exist");
        s
    };
    let out = object_of(&run_graph(&make, &[USERS, POSTS, COMMENTS], &three_level_spec()));
    let results = out["results"].as_array().unwrap();
    assert_eq!(results[2]["error"]["sqlstate"], "42P01");
    assert_eq!(results[0]["error"]["aborted"], true);
    assert_eq!(results[1]["error"]["aborted"], true);
}

#[test]
fn transaction_control_and_ddl_cannot_be_part_of_a_flight() {
    for sql in ["begin", "commit", "create table x (a int)"] {
        let spec = spec(vec![node(&["a"], &[], 0, vec![rel("r", 1, &[0], true)]), node(&["b"], &[0], 0, vec![])]);
        let out = object_of(&run_graph(&graph_server, &[USERS, sql], &spec));
        assert_eq!(out["error"]["sqlstate"], "0A000", "{sql}: {out}");
        assert!(out["error"]["message"].as_str().unwrap().contains("statement 1"));
    }
}

#[test]
fn begin_goes_down_the_wire_with_the_flight_and_the_statement() {
    for mode in MODES {
        let mut conn = Conn::open(graph_server(), mode);
        let payload = json!([[USERS, null], [POSTS, null]]).to_string();
        let spec = spec(vec![node(&["id"], &[], 0, vec![rel("p", 1, &[0], true)]), node(&["id"], &[2], 0, vec![])]);
        let out = conn.run(&Call::PipelineJson { payload: &payload, begin: true, spec: &spec });
        array_of(&out);
        assert!(conn.server.messages.iter().any(|(t, b)| *t == b'Q' && b == b"BEGIN\0"), "{mode:?}");
        let mut conn = Conn::open(graph_server(), mode);
        let out = conn.run(&Call::Json { sql: USERS, params: None, begin: true, spec: &one(&["id"]) });
        assert_eq!(array_of(&out), json!([{"id": 1}, {"id": 2}, {"id": 3}]));
        // a statement's BEGIN is an unsynced Parse / Bind / Execute in its flight (no `Q`)
        assert!(conn.server.messages.iter().any(|(t, b)| *t == b'P' && b.starts_with(b"\0BEGIN\0")), "{mode:?}");
        assert!(conn.server.tags().starts_with("PBE"), "{mode:?}: {}", conn.server.tags());
    }
}

#[test]
fn a_server_error_is_the_usual_envelope_and_the_connection_goes_on() {
    let make = || {
        let mut s = graph_server();
        s.script("select boom", &[], &[("x", oid::INT4)], vec![error_of("22012", "division by zero")]);
        s
    };
    for mode in MODES {
        let mut conn = Conn::open(make(), mode);
        let out = object_of(&conn.run(&Call::json("select boom", &one(&["x"]))));
        assert_eq!(out["error"]["sqlstate"], "22012");
        assert!(out["error"]["message"].as_str().unwrap().contains("division by zero"));
        let again = conn.run(&Call::json(USERS, &one(&["id"])));
        assert_eq!(array_of(&again), json!([{"id": 1}, {"id": 2}, {"id": 3}]));
    }
}

#[test]
fn a_data_row_with_the_wrong_cell_count_is_an_error_envelope_not_a_crash() {
    for cells in [0usize, 1, 3, 4] {
        let make = move || {
            let mut s = FakeServer::new();
            let rows = vec![row(&[some(enc::i4(1)), some(enc::i4(2))]), row(&vec![some(enc::i4(5)); cells]), row(&[some(enc::i4(3)), some(enc::i4(4))])];
            s.script("select t", &[], &[("a", oid::INT4), ("b", oid::INT4)], vec![rows_of(rows)]);
            s
        };
        let out = object_of(&run_json(&make, "select t", &one(&["a", "b"])));
        assert!(out["error"]["message"].as_str().unwrap().contains("DataRow does not match the statement's 2 columns"), "{cells}: {out}");

        let spec = spec(vec![node(&["a"], &[], 0, vec![rel("k", 1, &[0], true)]), node(&["b"], &[0], 0, vec![])]);
        let out = object_of(&run_graph(&make, &["select t", "select t"], &spec));
        assert!(out["results"][0]["error"]["message"].as_str().unwrap().contains("DataRow does not match"), "{cells}: {out}");
        // the connection stays usable
        let mut conn = Conn::open(make(), Mode::Plain);
        conn.run(&Call::json("select t", &one(&["a"])));
        let ok = conn.run(&Call::stmt("select t", None));
        assert!(object_of(&ok).get("error").is_some());
    }
}

#[test]
fn a_cell_longer_than_its_row_or_a_row_cut_short_is_an_error_envelope() {
    let mut claims_too_much = common::backend::data_row(&[Some(&[0, 0, 0, 1][..]), Some(&[0, 0, 0, 2][..])]);
    // the second cell's length field claims 100 bytes
    let at = claims_too_much.len() - 8;
    claims_too_much[at..at + 4].copy_from_slice(&100i32.to_be_bytes());
    let mut huge = common::backend::data_row(&[Some(&[0, 0, 0, 1][..]), Some(&[0, 0, 0, 2][..])]);
    huge[at..at + 4].copy_from_slice(&i32::MAX.to_be_bytes());
    let mut negative = common::backend::data_row(&[Some(&[0, 0, 0, 1][..]), Some(&[0, 0, 0, 2][..])]);
    negative[at..at + 4].copy_from_slice(&(-7i32).to_be_bytes());
    for (what, bad) in [("claims 100", claims_too_much), ("claims i32::MAX", huge), ("negative length", negative)] {
        let bad2 = bad.clone();
        let make = move || {
            let mut s = FakeServer::new();
            s.script("select t", &[], &[("a", oid::INT4), ("b", oid::INT4)], vec![rows_of(vec![bad2.clone()])]);
            s
        };
        let out = any_outcome(&run_json(&make, "select t", &one(&["a", "b"])));
        assert!(out.get("error").is_some() || out.get("json_unsupported").is_some(), "{what}: {out}");
    }
}

#[test]
fn eof_in_the_middle_of_a_json_flight_is_an_error_envelope() {
    for mode in MODES {
        let mut conn = Conn::open(graph_server(), mode);
        let status = conn.dispatch(&Call::json(USERS, &one(&["id"])));
        assert_eq!(status & ST_OUT, ST_OUT);
        let status = conn.eof();
        assert_eq!(status & (ST_RESULT | ST_FAILED), ST_RESULT | ST_FAILED);
        let status = if mode == Mode::Io { conn.feed(&[]) } else { status };
        let out = conn.grab_result(status).unwrap();
        assert_eq!(object_of(&out)["error"]["message"], "connection closed");

        let mut conn = Conn::open(graph_server(), mode);
        let payload = json!([[USERS, null], [POSTS, null]]).to_string();
        let spec = spec(vec![node(&["id"], &[], 0, vec![rel("p", 1, &[0], true)]), node(&["id"], &[2], 0, vec![])]);
        conn.dispatch(&Call::pipeline_json(&payload, &spec));
        let status = conn.eof();
        let status = if mode == Mode::Io { conn.feed(&[]) } else { status };
        let out = object_of(&conn.grab_result(status).unwrap());
        assert!(out.get("error").is_some() || out.get("results").is_some(), "{out}");
    }
}

#[test]
fn non_query_statements_have_a_json_answer_too() {
    let make = || {
        let mut s = FakeServer::new();
        s.script("insert into t values (1)", &[], &[], vec![Outcome::Rows { rows: vec![], tag: "INSERT 0 1".into() }]);
        s
    };
    assert_eq!(run_json(&make, "insert into t values (1)", &one(&[])), b"[]");
    // transaction control takes the simple protocol: its answer is an envelope, not an array
    let out = object_of(&run_json(&make, "commit", &one(&[])));
    assert!(out.get("rows").is_some(), "{out}");
}

// -- the spec -------------------------------------------------------------------------------------------------------

#[test]
fn bad_specs_are_error_envelopes_and_leave_the_connection_usable() {
    let deep = format!("{}{}", "[".repeat(200_000), "]".repeat(200_000));
    let bad: Vec<(&str, String)> = vec![
        ("not json", "this is not json".into()),
        ("empty", "".into()),
        ("not an object", "[1,2]".into()),
        ("no nodes", "{}".into()),
        ("nodes not an array", r#"{"nodes": 5}"#.into()),
        ("node not an object", r#"{"nodes": [5]}"#.into()),
        ("no keys", r#"{"nodes": [{"own": [], "rels": []}]}"#.into()),
        ("keys not an array", r#"{"nodes": [{"keys": "a", "own": [], "rels": []}]}"#.into()),
        ("key not a string", r#"{"nodes": [{"keys": [1], "own": [], "rels": []}]}"#.into()),
        ("no rels", r#"{"nodes": [{"keys": ["a"], "own": []}]}"#.into()),
        ("no own", r#"{"nodes": [{"keys": ["a"], "rels": []}]}"#.into()),
        ("own not positions", r#"{"nodes": [{"keys": ["a"], "own": ["x"], "rels": []}]}"#.into()),
        ("own negative", r#"{"nodes": [{"keys": ["a"], "own": [-1], "rels": []}]}"#.into()),
        ("own a float", r#"{"nodes": [{"keys": ["a"], "own": [1.5], "rels": []}]}"#.into()),
        ("own beyond u64", r#"{"nodes": [{"keys": ["a"], "own": [18446744073709551616], "rels": []}]}"#.into()),
        ("rel without a name", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"child": 1, "local": [0]}]}, {"keys": [], "own": [0], "rels": []}]}"#.into()),
        ("rel without a child", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "local": [0]}]}]}"#.into()),
        ("rel without local", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": 1}]}, {"keys": [], "own": [0], "rels": []}]}"#.into()),
        ("child is the node itself", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": 0, "local": [0]}]}]}"#.into()),
        ("child comes before its parent", r#"{"nodes": [{"keys": [], "own": [], "rels": []}, {"keys": ["a"], "own": [0], "rels": [{"name": "x", "child": 0, "local": [0]}]}]}"#.into()),
        ("child past the end", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": 5, "local": [0]}]}]}"#.into()),
        ("child a float", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": 1.0, "local": [0]}]}, {"keys": [], "own": [0], "rels": []}]}"#.into()),
        ("child negative", r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": -1, "local": [0]}]}]}"#.into()),
        ("nested 200000 deep", deep),
    ];
    for (what, bad_spec) in &bad {
        for mode in MODES {
            let mut conn = Conn::open(graph_server(), mode);
            let out = object_of(&conn.run(&Call::json(USERS, bad_spec)));
            assert!(out["error"]["message"].is_string(), "{what}: {out}");
            // not remembered as a good spec, and the connection is intact
            let again = object_of(&conn.run(&Call::json(USERS, bad_spec)));
            assert_eq!(again, out, "{what}");
            assert_eq!(array_of(&conn.run(&Call::json(USERS, &one(&["id"])))), json!([{"id": 1}, {"id": 2}, {"id": 3}]), "{what}");
            assert!(conn.server.tags().is_empty() || conn.server.tags().starts_with("PDS"), "a bad spec sends no statement");
        }
    }
    // the parse errors of the spec say what is wrong
    let mut conn = Conn::open(graph_server(), Mode::Plain);
    let out = object_of(&conn.run(&Call::json(USERS, r#"{"nodes": [{"keys": ["a"], "own": [], "rels": [{"name": "x", "child": 0, "local": [0]}]}]}"#)));
    assert_eq!(out["error"]["message"], "spec: a child must come after its parent");
    let out = object_of(&conn.run(&Call::json(USERS, "{}")));
    assert_eq!(out["error"]["message"], "spec: no nodes");
}

#[test]
fn a_spec_that_is_not_valid_utf8_and_trailing_bytes_after_the_terminator() {
    let mut conn = Conn::open(graph_server(), Mode::Plain);
    let sql = c(USERS);
    let bad = std::ffi::CString::new(vec![b'{', 0xff, 0xfe]).unwrap();
    let status = unsafe { ffi_conn_submit_json(conn.h, sql.as_ptr() as *const u8, std::ptr::null(), 0, bad.as_ptr() as *const u8) };
    let out = object_of(&conn.grab_result(status).unwrap());
    assert_eq!(out["error"]["message"], "spec is not valid UTF-8");

    // only what comes before the NUL is the spec
    let mut text = one(&["id"]).into_bytes();
    text.push(0);
    text.extend_from_slice(b"{this is garbage after the terminator");
    let status = unsafe { ffi_conn_submit_json(conn.h, sql.as_ptr() as *const u8, std::ptr::null(), 0, text.as_ptr()) };
    let out = conn.settle(status);
    assert_eq!(array_of(&out), json!([{"id": 1}, {"id": 2}, {"id": 3}]));
}

#[test]
fn a_spec_that_is_not_one_node_is_refused_for_a_single_statement_before_it_is_sent() {
    let two = spec(vec![node(&["id"], &[], 0, vec![rel("p", 1, &[0], true)]), node(&["id"], &[2], 0, vec![])]);
    for mode in MODES {
        for bad in [&two[..], r#"{"nodes": []}"#] {
            let mut conn = Conn::open(graph_server(), mode);
            let out = object_of(&conn.run(&Call::json(USERS, bad)));
            assert_eq!(out["error"]["message"], "find_json needs a one-node spec", "{bad}");
            // the statement must not have run (a DML with RETURNING would have written)
            assert!(!conn.server.tags().contains('B'), "{mode:?}: the statement was bound and executed before the spec was refused: {}", conn.server.tags());
            assert!(conn.server.tags().is_empty(), "{mode:?}: nothing should be sent for a refused call: {}", conn.server.tags());
        }
    }
}

#[test]
fn the_spec_must_match_the_flights_statement_count() {
    let two = spec(vec![node(&["id"], &[], 0, vec![rel("p", 1, &[0], true)]), node(&["id"], &[2], 0, vec![])]);
    let none = r#"{"nodes": []}"#;
    for mode in MODES {
        let mut conn = Conn::open(graph_server(), mode);
        // a flight takes a spec of the flight's length
        let three = json!([[USERS, null], [POSTS, null], [COMMENTS, null]]).to_string();
        let two_sql = json!([[USERS, null], [POSTS, null]]).to_string();
        let one_sql = json!([[USERS, null]]).to_string();
        for (payload, spec) in [(&three, &two), (&one_sql, &two), (&two_sql, &one(&["id"])), (&two_sql, &none.to_string())] {
            let out = object_of(&conn.run(&Call::pipeline_json(payload, spec)));
            assert_eq!(out["error"]["message"], "spec and pipeline differ in length");
        }
        assert!(conn.server.tags().is_empty(), "nothing was sent: {}", conn.server.tags());
        // the right length works afterwards
        let out = conn.run(&Call::pipeline_json(&two_sql, &two));
        array_of(&out);
        // an empty flight with an empty spec is an empty flight
        let out = conn.run(&Call::pipeline_json("[]", none));
        assert_eq!(String::from_utf8(out).unwrap(), UNSUPPORTED, "no statement, no root to render");
        // a payload that is not a pipeline
        for bad in ["not json", "{}", "[[1, []]]", "[[\"select 1\", 5]]"] {
            let out = object_of(&conn.run(&Call::pipeline_json(bad, &two)));
            assert!(out["error"]["message"].is_string(), "{bad}");
        }
    }
}

#[test]
fn the_spec_cache_holds_256_specs_and_everything_works_across_its_resets() {
    let mut server = FakeServer::new();
    server.query("select one", &[("v", oid::INT4)], &[vec![some(enc::i4(1))]]);
    let mut conn = Conn::open(server, Mode::Io);
    let render = |conn: &mut Conn, i: usize| {
        let out = conn.run(&Call::json("select one", &one(&[&format!("k{i}")])));
        assert_eq!(array_of(&out), json!([{format!("k{i}"): 1}]), "spec {i}");
    };
    // 700 distinct specs: the cache is emptied at the 257th and the 513th, and results never change
    for i in 0..700 {
        render(&mut conn, i);
    }
    // the first ones were dropped long ago and parse again; the last ones are still known
    for i in (0..60).chain(640..700).chain(250..270) {
        render(&mut conn, i);
    }
    // alternating between two specs over and over
    for round in 0..300 {
        render(&mut conn, round % 2 + 1000);
    }
    // an invalid spec between valid ones does not disturb the cache
    for i in 0..300 {
        let out = object_of(&conn.run(&Call::json("select one", &format!("{{\"nodes\": {i}}}"))));
        assert!(out["error"].is_object());
        render(&mut conn, i);
    }
}

#[test]
fn json_entries_are_refused_while_a_statement_is_in_flight() {
    for mode in MODES {
        let mut conn = Conn::open(graph_server(), mode);
        let status = conn.dispatch(&Call::json(USERS, &one(&["id"])));
        let out = conn.grab_out(status);
        let status = conn.dispatch(&Call::json(USERS, &one(&["id"])));
        let refused = object_of(&conn.grab_result(status).unwrap());
        assert!(refused["error"]["message"].as_str().unwrap().contains("already in flight"));
        let payload = json!([[USERS, null]]).to_string();
        let status = conn.dispatch(&Call::pipeline_json(&payload, &one(&["id"])));
        let refused = object_of(&conn.grab_result(status).unwrap());
        assert!(refused["error"]["message"].as_str().unwrap().contains("already in flight"));
        // the first one finishes as if nothing had happened
        let mut out = out;
        let mut result = None;
        while result.is_none() {
            let reply = conn.server.respond(&out);
            let status = conn.feed(&reply);
            out = conn.grab_out(status);
            result = conn.grab_result(status);
        }
        assert_eq!(array_of(&result.unwrap()), json!([{"id": 1}, {"id": 2}, {"id": 3}]));
    }
}

// -- crafted specs: no crash ---------------------------------------------------------------------------------------

/// Run a crafted spec in a child process: whatever the answer is, the process must live.
fn crafted(name: &str, spec: String, sqls: Vec<&'static str>) {
    probe(name, move || {
        let payload = serde_json::to_string(&sqls.iter().map(|s| json!([s, null])).collect::<Vec<_>>()).unwrap();
        for mode in MODES {
            let mut conn = Conn::open(graph_server(), mode);
            let out = conn.run(&Call::pipeline_json(&payload, &spec));
            any_outcome(&out);
        }
    });
}

#[test]
fn a_child_node_without_an_own_key_does_not_crash_the_process() {
    // the child's rows have no key to be grouped by: the spec is unusable, whatever is said about it
    crafted(
        "a_child_node_without_an_own_key_does_not_crash_the_process",
        spec(vec![node(&["id"], &[], 0, vec![rel("posts", 1, &[0], true)]), node(&["id", "title"], &[], 0, vec![])]),
        vec![USERS, POSTS],
    );
}

#[test]
fn a_child_node_without_own_key_or_relationships_and_with_rows_does_not_crash() {
    crafted(
        "a_child_node_without_own_key_or_relationships_and_with_rows_does_not_crash",
        spec(vec![node(&["id"], &[], 0, vec![rel("posts", 1, &[0], true), rel("more", 2, &[0], true)]), node(&["id"], &[2], 0, vec![]), node(&["id", "body"], &[], 0, vec![])]),
        vec![USERS, POSTS, COMMENTS],
    );
}

#[test]
fn a_relationship_whose_local_key_has_another_arity_than_the_childs_does_not_match_by_accident() {
    // two local columns against a one-column child key: matching the first column only would be wrong
    let spec = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0, 0], true)]),
        node(&["id", "title"], &[2], 0, vec![]),
    ]);
    let out = any_outcome(&run_graph(&graph_server, &[USERS, POSTS], &spec));
    if let Value::Array(rows) = out {
        for r in rows {
            assert_eq!(r["posts"], json!([]), "a two-column key cannot equal a one-column key");
        }
    }
}

#[test]
fn a_node_without_names_but_with_relationships_still_renders_valid_json() {
    let spec = spec(vec![
        node(&[], &[], 0, vec![rel("posts", 1, &[0], true)]),
        node(&["id"], &[2], 0, vec![]),
    ]);
    let out = run_graph(&graph_server, &[USERS, POSTS], &spec);
    let text = std::str::from_utf8(&out).unwrap();
    assert!(serde_json::from_str::<Value>(text).is_ok(), "not JSON: {text}");
}

#[test]
fn a_flight_with_a_wide_fan_of_children_and_deep_chains_does_not_overflow_anything() {
    // 28 levels chained one below the other, each its own statement (a flight of more than 30 distinct
    // statements has its own test: `a_flight_of_many_distinct_statements_is_prepared_and_run`)
    const LEVELS: usize = 28;
    let make = || {
        let mut s = FakeServer::new();
        for level in 0..LEVELS {
            let sql = format!("select level {level}");
            s.query(&sql, &[("id", oid::INT4), ("parent", oid::INT4)], &[vec![some(enc::i4(1)), some(enc::i4(1))]]);
        }
        s
    };
    let sqls: Vec<String> = (0..LEVELS).map(|l| format!("select level {l}")).collect();
    let sql_refs: Vec<&str> = sqls.iter().map(String::as_str).collect();
    let nodes: Vec<Value> = (0..LEVELS)
        .map(|l| {
            let rels = if l + 1 < LEVELS { vec![rel("next", l + 1, &[0], l % 2 == 0)] } else { vec![] };
            // statements below the root are keyed by their parent column; a to-one level takes the last row
            node(&["id"], if l == 0 { &[] } else { &[1] }, 2, rels)
        })
        .collect();
    let got = run_graph(&make, &sql_refs, &spec(nodes));
    let text = std::str::from_utf8(&got).unwrap();
    // one row per level, each the child of the row above: the depth is what is checked
    let parsed: Value = serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {:.200}", text));
    let mut depth = 0;
    let mut cursor = &parsed;
    loop {
        let next = match cursor {
            Value::Array(items) => items.first().and_then(|o| o.get("next")),
            Value::Object(o) => o.get("next"),
            _ => None,
        };
        match next {
            Some(n) => {
                depth += 1;
                cursor = n;
            }
            None => break,
        }
    }
    assert_eq!(depth, LEVELS - 1, "{text:.200}");
}

// -- the same against a server ------------------------------------------------------------------------------------

mod live {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    pub struct Pump {
        h: *mut FfiConn,
        stream: TcpStream,
        buf: Vec<u8>,
    }

    impl Drop for Pump {
        fn drop(&mut self) {
            unsafe { ffi_conn_free(self.h) };
        }
    }

    impl Pump {
        pub fn open(dsn: &str) -> Pump {
            let dsn_c = c(dsn);
            let mut err: *mut u8 = std::ptr::null_mut();
            let h = unsafe { ffi_conn_open(dsn_c.as_ptr() as *const u8, std::ptr::null(), &mut err) };
            assert!(!h.is_null());
            let target = unsafe { ffi_conn_target(h) };
            let target: Value = serde_json::from_str(unsafe { std::ffi::CStr::from_ptr(target as *const _) }.to_str().unwrap()).unwrap();
            let host = target["targets"][0]["host"].as_str().unwrap().to_string();
            let port = target["targets"][0]["port"].as_u64().unwrap() as u16;
            let stream = TcpStream::connect((host.as_str(), port)).unwrap();
            stream.set_nodelay(true).ok();
            stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
            let mut p = Pump { h, stream, buf: vec![0; 65536] };
            let mut status = unsafe { ffi_conn_feed(h, [].as_ptr(), 0) };
            loop {
                p.flush();
                if status & (ST_READY | ST_FAILED) != 0 {
                    break;
                }
                let n = p.stream.read(&mut p.buf).unwrap();
                assert!(n > 0);
                status = unsafe { ffi_conn_feed(h, p.buf.as_ptr(), n) };
            }
            assert_ne!(status & ST_READY, 0);
            p
        }

        fn flush(&mut self) {
            let mut len = 0usize;
            let out = unsafe { ffi_conn_out(self.h, &mut len) };
            if !out.is_null() {
                self.stream.write_all(unsafe { std::slice::from_raw_parts(out, len) }).unwrap();
            }
        }

        fn wait(&mut self, mut status: i32) -> Vec<u8> {
            loop {
                self.flush();
                if status & ST_RESULT != 0 {
                    let mut len = 0usize;
                    let ptr = unsafe { ffi_conn_result(self.h, &mut len) };
                    return unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
                }
                assert_eq!(status & ST_FAILED, 0);
                let n = self.stream.read(&mut self.buf).unwrap();
                assert!(n > 0);
                status = unsafe { ffi_conn_feed(self.h, self.buf.as_ptr(), n) };
            }
        }

        pub fn sql(&mut self, sql: &str, params: Option<&str>) -> Vec<u8> {
            let sql = c(sql);
            let params = params.map(c);
            let status = unsafe { ffi_conn_submit(self.h, sql.as_ptr() as *const u8, params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8), 0, 0, 0) };
            self.wait(status)
        }

        pub fn json(&mut self, sql: &str, params: Option<&str>, begin: bool, spec: &str) -> Vec<u8> {
            let (sql, spec) = (c(sql), c(spec));
            let params = params.map(c);
            let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
            let status = unsafe { ffi_conn_submit_json(self.h, sql.as_ptr() as *const u8, p, begin as i32, spec.as_ptr() as *const u8) };
            self.wait(status)
        }

        pub fn graph_plain(&mut self, payload: &Value) -> Vec<u8> {
            let payload = c(&payload.to_string());
            let status = unsafe { ffi_conn_submit_pipeline(self.h, payload.as_ptr() as *const u8, 0) };
            self.wait(status)
        }

        pub fn graph(&mut self, payload: &Value, begin: bool, spec: &str) -> Vec<u8> {
            let (payload, spec) = (c(&payload.to_string()), c(spec));
            let status = unsafe { ffi_conn_submit_pipeline_json(self.h, payload.as_ptr() as *const u8, begin as i32, spec.as_ptr() as *const u8) };
            self.wait(status)
        }
    }
}

#[test]
fn live_every_type_matches_the_envelope_path() {
    let dsn = need_db!();
    let mut p = live::Pump::open(&dsn);
    let sql = "select 1::int2 a, -2::int4 b, 3::int8 c, 4.5::float4 d, 0.1::float8 e, true f, 'héllo \"q\"\n'::text g, \
        'abc'::varchar h, 'ab '::char(4) i, 'nm'::name j, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid k, \
        '2024-02-29'::date l, '12:34:56.789012'::time m, '2024-02-29 23:59:59.5'::timestamp n, \
        '2024-02-29 23:59:59.5+00'::timestamptz o, 123.450::numeric p, '{\"a\": [1, 2.50]}'::json q, \
        '{\"a\": [1, 2.50]}'::jsonb r, array[1,2,null]::int4[] s, array['x','y\"']::text[] t, \
        array[[1,2],[3,4]]::int8[] u, 5::oid v, null::int4 w, 0.0000001::numeric x, array[true,null]::bool[] y";
    let keys: Vec<String> = "abcdefghijklmnopqrstuvwxy".chars().map(|c| c.to_string()).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    let out = p.json(sql, None, false, &one(&key_refs));
    let got = array_of(&out);
    let env = object_of(&p.sql(sql, None));
    assert!(env.get("error").is_none(), "{env}");
    for (i, k) in keys.iter().enumerate() {
        // a numeric below 1E-6 is `str(Decimal)`'s scientific form here and the plain text form there
        if k != "x" {
            assert_eq!(canon(&got[0][k]), canon(&env["rows"][0][i]), "column {k}");
        }
    }
    assert_eq!(env["rows"][0][23], "0.0000001");
    assert_eq!(got[0]["o"], "2024-02-29T23:59:59.500000+00:00");
    assert_eq!(got[0]["x"], "1E-7");
    assert_eq!(got[0]["p"], "123.450");
    assert_eq!(got[0]["k"], "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
}

#[test]
fn live_unsupported_results_and_errors() {
    let dsn = need_db!();
    let mut p = live::Pump::open(&dsn);
    for sql in [
        "select '1 day'::interval a",
        "select 'x'::bytea a",
        "select 'infinity'::date a",
        "select '-infinity'::timestamp a",
        "select 'infinity'::timestamptz a",
        "select int4range(1, 5) a",
        "select '24:00:00'::time a",
        "select '10.0.0.1'::inet a",
        "select '0001-01-01 BC'::date a",
        "select '12:00+02'::timetz a",
        "select array['1 day'::interval] a",
        "select array['infinity'::date] a",
        "select 1 a, '2 days'::interval b",
    ] {
        let out = p.json(sql, None, false, &one(&["a"]));
        let keys_two = p.json(sql, None, false, &one(&["a", "b"]));
        if sql.ends_with("b") {
            assert_eq!(String::from_utf8(out).unwrap(), "[{\"a\":1}]", "{sql}: the interval column is not rendered");
            assert_eq!(String::from_utf8(keys_two).unwrap(), UNSUPPORTED, "{sql}");
        } else {
            assert_eq!(String::from_utf8(out).unwrap(), UNSUPPORTED, "{sql}");
        }
    }
    let out = object_of(&p.json("select 1/0 a", None, false, &one(&["a"])));
    assert_eq!(out["error"]["sqlstate"], "22012");
    let out = object_of(&p.json("select * from pgf_orm_eng_no_such_table", None, false, &one(&["a"])));
    assert_eq!(out["error"]["sqlstate"], "42P01");
    // the connection is fine
    assert_eq!(array_of(&p.json("select 7::int4 a", None, false, &one(&["a"]))), json!([{"a": 7}]));
}

#[test]
fn live_relationships_through_a_flight() {
    let dsn = need_db!();
    let mut p = live::Pump::open(&dsn);
    p.sql("create temp table pgf_orm_eng_u(id int4 primary key, name text)", None);
    p.sql("create temp table pgf_orm_eng_p(id int8 primary key, user_id int2, title text)", None);
    p.sql("insert into pgf_orm_eng_u values (1, 'ann'), (2, 'bob'), (3, 'cy')", None);
    p.sql("insert into pgf_orm_eng_p values (10, 1, 'p10'), (11, 1, 'p11'), (12, 2, 'p12'), (13, null, 'p13'), (14, 99, 'p14')", None);
    let payload = json!([["select id, name from pgf_orm_eng_u order by id", null], ["select id, title, user_id from pgf_orm_eng_p where id > $1 order by id", [10]]]);
    let users_posts = spec(vec![node(&["id", "name"], &[], 0, vec![rel("posts", 1, &[0], true)]), node(&["id", "title"], &[2], 0, vec![])]);
    let got = array_of(&p.graph(&payload, false, &users_posts));
    assert_eq!(
        got,
        json!([
            {"id": 1, "name": "ann", "posts": [{"id": 11, "title": "p11"}]},
            {"id": 2, "name": "bob", "posts": [{"id": 12, "title": "p12"}]},
            {"id": 3, "name": "cy", "posts": []},
        ])
    );
    // the same through the general path's envelopes
    let env = object_of(&p.graph_plain(&payload));
    assert_eq!(env["results"][0]["rows"], json!([[1, "ann"], [2, "bob"], [3, "cy"]]));
    // a failing statement in the middle
    let payload = json!([["select id, name from pgf_orm_eng_u", null], ["select 1/0", null], ["select 1", null]]);
    let spec3 = spec(vec![
        node(&["id", "name"], &[], 0, vec![rel("a", 1, &[0], true), rel("b", 2, &[0], true)]),
        node(&["a"], &[0], 0, vec![]),
        node(&["a"], &[0], 0, vec![]),
    ]);
    let out = object_of(&p.graph(&payload, false, &spec3));
    assert_eq!(out["results"][0], json!({}));
    assert_eq!(out["results"][1]["error"]["sqlstate"], "22012");
    assert_eq!(out["results"][2]["error"]["aborted"], true);
    // begin joins the flight to a new transaction the caller can roll back
    let payload = json!([["insert into pgf_orm_eng_u values (4, 'dee') returning id, name", null]]);
    let out = p.graph(&payload, true, &one(&["id", "name"]));
    assert_eq!(array_of(&out), json!([{"id": 4, "name": "dee"}]));
    let rolled = object_of(&p.sql("rollback", None));
    assert!(rolled.get("error").is_none(), "{rolled}");
    let n = object_of(&p.sql("select count(*)::int4 from pgf_orm_eng_u", None));
    assert_eq!(n["rows"], json!([[3]]));
}

// -- json text is copied through ---------------------------------------------------------------------------------------

#[test]
fn json_text_is_passed_through_exactly() {
    // PostgreSQL validates json / jsonb on input and the renderer copies the text without parsing it: numbers
    // past 64 bits and 1e1000, whitespace, duplicate keys and escapes stay as the database holds them (a
    // malformed text, which a conforming server never sends, would be copied as it is as well).
    let texts = [
        "123456789012345678901234567890",
        "1e1000",
        "-0",
        "{\"a\" :  1, \"a\":2}",
        "[ 1 ,2 ]",
        "\"\\u0000\\ud83d\\ude00\"",
        "null",
    ];
    for text in texts {
        for (what, ty, cell) in [
            ("json", oid::JSON, enc::text(text)),
            ("jsonb", oid::JSONB, enc::jsonb(text)),
            ("json[]", oid::JSON_ARRAY, enc::array1(oid::JSON, &[some(enc::text(text))])),
            ("jsonb[]", oid::JSONB_ARRAY, enc::array1(oid::JSONB, &[some(enc::jsonb(text))])),
        ] {
            let make = one_row_server(&[("v", ty)], &[vec![some(cell)]]);
            let out = run_json(&make, "select t", &one(&["v"]));
            let text_out = std::str::from_utf8(&out).unwrap();
            let want = if what.ends_with("[]") {
                format!("[{{\"v\":[{text}]}}]")
            } else {
                format!("[{{\"v\":{text}}}]")
            };
            assert_eq!(text_out, want, "{what} {text:?}");
        }
    }
}
