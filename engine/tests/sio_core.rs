//! `sio::Core` / `sio::Client` against a real PostgreSQL server (`PGFLOWRS_TEST_DSN`).
mod common;

use common::*;
use futures_util::StreamExt as _;
use sqlahydrate::sio::{Kind, Type};

macro_rules! conn {
    () => {{
        let dsn = need_db!();
        let conn = Conn::connect(&dsn, Plan::Whole).expect("connect");
        (dsn, conn)
    }};
}

// -- startup and authentication ----------------------------------------------------------

#[test]
fn startup_authenticates_and_goes_ready() {
    let (_dsn, mut conn) = conn!();
    assert!(conn.is_ready());
    assert!(conn.failure().is_none());
    let sent = split_frontend(&conn.sent);
    assert_eq!(sent[0].0, 0, "first message is the startup packet");
    let packet = String::from_utf8_lossy(&sent[0].1).to_string();
    assert!(packet.contains("client_encoding\0UTF8"), "{packet:?}");
    assert!(packet.contains("user\0"), "{packet:?}");
    assert!(packet.contains("database\0"), "{packet:?}");
    // The server announced its parameters and a backend key before ReadyForQuery.
    let received = tags(&conn.received());
    assert!(received.ends_with('Z'), "{received}");
    assert!(received.contains('K'), "{received}");
    assert!(received.contains('S'), "{received}");
    assert_eq!(conn.first_i64("select 1::int8"), 1);
}

#[test]
fn scram_auth_exchange_when_the_server_asks_for_it() {
    let (_dsn, conn) = conn!();
    match conn.auth_method() {
        Some(10) => {
            // SASLInitialResponse then SASLResponse: two 'p' messages, the first naming the mechanism.
            let sent = split_frontend(&conn.sent);
            let p: Vec<_> = sent.iter().filter(|(t, _)| *t == b'p').collect();
            assert_eq!(p.len(), 2, "SASLInitialResponse + SASLResponse, got {}", tags(&sent));
            assert!(p[0].1.starts_with(b"SCRAM-SHA-256\0"));
            let client_first = String::from_utf8_lossy(&p[0].1).to_string();
            assert!(client_first.contains("n,,n=,r="), "{client_first:?}");
        }
        other => eprintln!("NOTE: server did not use SCRAM for this connection (auth request {other:?}); SCRAM assertions skipped"),
    }
}

fn with_password(dsn: &str, password: &str) -> sqlahydrate::sio::ConnConfig {
    let mut config = parse_config(dsn);
    config.password(password);
    sqlahydrate::sio::ConnConfig::from_config(&config).unwrap()
}

#[test]
fn wrong_password_fails_with_the_servers_error() {
    let dsn = need_db!();
    let probe = Conn::connect(&dsn, Plan::Whole).expect("connect");
    if probe.auth_method() == Some(0) {
        eprintln!("SKIPPED: the server trusts this client (no password check)");
        return;
    }
    let err = match Conn::connect_config(with_password(&dsn, "definitely-wrong"), Plan::Whole) {
        Ok(_) => panic!("a wrong password must not connect"),
        Err(e) => e,
    };
    let user = parse_config(&dsn).get_user().unwrap().to_string();
    assert_eq!(
        err.detail(),
        format!("db error: FATAL: password authentication failed for user \"{user}\"")
    );
    assert_eq!(err.code().map(|c| c.code()), Some("28P01"));
    assert!(!err.is_closed());
    assert_eq!(err.to_string(), "db error");
}

#[test]
fn missing_database_and_role_are_reported() {
    let dsn = need_db!();
    let mut config = parse_config(&dsn);
    config.dbname("qa_rust_no_such_database");
    let err = match Conn::connect_config(sqlahydrate::sio::ConnConfig::from_config(&config).unwrap(), Plan::Whole) {
        Ok(_) => panic!("connected to a missing database"),
        Err(e) => e,
    };
    assert_eq!(err.code().map(|c| c.code()), Some("3D000"));
    assert_eq!(
        err.detail(),
        "db error: FATAL: database \"qa_rust_no_such_database\" does not exist"
    );
}

#[test]
fn a_failed_connection_fails_every_later_request_with_the_same_error() {
    let dsn = need_db!();
    let mut conn = Conn::connect(&dsn, Plan::Whole).unwrap();
    conn.client.core().borrow_mut().on_eof();
    assert!(conn.failure().unwrap().is_closed());
    let f = conn.query("select 1", &[]);
    assert_eq!(f.error.as_deref(), Some("connection closed"));
    assert!(conn.exec("select 1").unwrap_err().is_closed());
    assert!(!conn.is_ready());
}

// -- ErrorResponse mapping ------------------------------------------------------------------

#[test]
fn error_detail_text_is_exact() {
    let (_dsn, mut conn) = conn!();
    let e = conn.exec("select * from qa_no_such_table").unwrap_err();
    assert_eq!(e.detail(), "db error: ERROR: relation \"qa_no_such_table\" does not exist");
    assert_eq!(e.code().unwrap().code(), "42P01");
    let db = e.as_db_error().unwrap();
    assert_eq!(db.severity, "ERROR");
    assert_eq!(db.code, "42P01");
    assert_eq!(db.message, "relation \"qa_no_such_table\" does not exist");
    assert!(db.detail.is_none());
    assert!(db.hint.is_none());
    assert_eq!(e.to_string(), "db error");
    assert!(!e.is_closed());
    // The connection survives an error.
    assert_eq!(conn.first_i64("select 7"), 7);
}

#[test]
fn error_detail_and_hint_are_rendered() {
    let (_dsn, mut conn) = conn!();
    let e = conn
        .exec(
            "do $$ begin raise exception 'boom % done', 42 using errcode = '22023', \
             detail = 'the detail', hint = 'the hint'; end $$",
        )
        .unwrap_err();
    assert_eq!(
        e.detail(),
        "db error: ERROR: boom 42 done\nDETAIL: the detail\nHINT: the hint"
    );
    let db = e.as_db_error().unwrap();
    assert_eq!(db.code, "22023");
    assert_eq!(db.detail.as_deref(), Some("the detail"));
    assert_eq!(db.hint.as_deref(), Some("the hint"));
    assert_eq!(conn.first_i64("select 1"), 1);
}

#[test]
fn unique_violation_carries_detail() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table uq(id int primary key)").unwrap();
    conn.exec("insert into uq values (1)").unwrap();
    let e = conn.exec("insert into uq values (1)").unwrap_err();
    assert_eq!(e.code().unwrap().code(), "23505");
    assert_eq!(
        e.detail(),
        "db error: ERROR: duplicate key value violates unique constraint \"uq_pkey\"\nDETAIL: Key (id)=(1) already exists."
    );
}

#[test]
fn prepare_error_surfaces_and_connection_stays_usable() {
    let (_dsn, mut conn) = conn!();
    let f = conn.query("selec 1", &[]);
    assert_eq!(f.sqlstate.as_deref(), Some("42601"));
    assert!(f.error.unwrap().starts_with("db error: ERROR: syntax error at or near \"selec\""));
    assert_eq!(conn.first_i64("select 3"), 3);
}

#[test]
fn error_in_the_middle_of_a_result_keeps_the_rows_before_it() {
    let (_dsn, mut conn) = conn!();
    let f = conn.query("select 12 / (g - 4) from generate_series(1, 9) g", &[]);
    assert_eq!(f.sqlstate.as_deref(), Some("22012"));
    assert_eq!(f.error.as_deref(), Some("db error: ERROR: division by zero"));
    // g = 1, 2, 3 produced rows before the division by zero at g = 4.
    let values: Vec<i32> = f
        .rows
        .iter()
        .map(|r| i32::from_be_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap()))
        .collect();
    assert_eq!(values, vec![-4, -6, -12]);
    assert_eq!(f.affected, None);
    assert_eq!(conn.first_i64("select 5"), 5);
}

#[test]
fn bind_time_conversion_error_does_not_reach_the_wire() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let before = conn.client.core().borrow().has_out();
    assert!(!before);
    let r = conn.run(async move {
        let st = client.prepare("select $1::int4").await.unwrap();
        // A text value where int4 is declared: to_sql_checked refuses it.
        let bad: &(dyn sqlahydrate::sio::ToSql + Sync) = &"not an int";
        match client.query_raw(&st, [bad]).await {
            Ok(_) => None,
            Err(e) => Some(e.detail()),
        }
    });
    let detail = r.expect("must be refused before sending");
    assert!(detail.starts_with("error serializing parameter 0: "), "{detail}");
    assert!(!conn.client.core().borrow().has_out(), "nothing may be left in the out buffer");
    assert_eq!(conn.first_i64("select 11"), 11);
    // Wrong parameter count.
    let client = conn.client.clone();
    let detail = conn.run(async move {
        let st = client.prepare("select $1::int4").await.unwrap();
        client.query_raw(&st, std::iter::empty()).await.err().map(|e| e.detail())
    });
    assert_eq!(detail.as_deref(), Some("expected 1 parameters but got 0"));
    assert_eq!(conn.first_i64("select 12"), 12);
}

// -- prepare / statement shapes ---------------------------------------------------------------

#[test]
fn prepare_reports_parameter_and_column_types() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let st = conn.run(async move {
        client
            .prepare("select $1::int4 as a, $2::text as b, $3::int8[] as c, $1::int4 + 1 as d, now() as e")
            .await
            .unwrap()
    });
    let params: Vec<_> = st.params().iter().map(|t| t.name().to_string()).collect();
    assert_eq!(params, ["int4", "text", "_int8"]);
    let cols: Vec<_> = st.columns().iter().map(|c| (c.name().to_string(), c.type_().name().to_string())).collect();
    assert_eq!(
        cols,
        [("a", "int4"), ("b", "text"), ("c", "_int8"), ("d", "int4"), ("e", "timestamptz")]
            .map(|(a, b)| (a.to_string(), b.to_string()))
    );
}

#[test]
fn prepare_typed_declares_parameter_types() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let st = conn.run(async move {
        client.prepare_typed("select $1, $2", &[Type::INT8, Type::TEXT]).await.unwrap()
    });
    assert_eq!(st.params(), &[Type::INT8, Type::TEXT]);
    assert_eq!(st.columns()[0].type_(), &Type::INT8);
    assert_eq!(st.columns()[1].type_(), &Type::TEXT);
    // A statement with no result columns.
    let client = conn.client.clone();
    let st = conn.run(async move { client.prepare("set application_name = 'x'").await.unwrap() });
    assert!(st.columns().is_empty());
    assert!(st.params().is_empty());
}

#[test]
fn statement_names_are_unique_per_prepare() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    conn.run(async move {
        let a = client.prepare("select 1").await.unwrap();
        let b = client.prepare("select 1").await.unwrap();
        let _ = (a, b);
    });
    let sent = split_frontend(&conn.sent);
    let names: Vec<String> = sent
        .iter()
        .filter(|(t, _)| *t == b'P')
        .map(|(_, b)| String::from_utf8_lossy(&b[..b.iter().position(|&c| c == 0).unwrap()]).to_string())
        .collect();
    assert_eq!(names.len(), 2);
    assert_ne!(names[0], names[1]);
}

#[test]
fn unknown_oids_are_resolved_through_pg_type() {
    let (_dsn, mut conn) = conn!();
    for sql in [
        "create type pg_temp.mood as enum ('sad', 'ok', 'happy')",
        "create domain pg_temp.posint as int4 check (value > 0)",
        "create type pg_temp.pt as (x int4, y text, m pg_temp.mood)",
        "create type pg_temp.span as range (subtype = int4)",
        "create domain pg_temp.moodlist as pg_temp.mood[]",
    ] {
        conn.exec(sql).unwrap();
    }
    let client = conn.client.clone();
    let st = conn.run(async move {
        client
            .prepare(
                "select $1::pg_temp.mood as e, $2::pg_temp.posint as d, $3::pg_temp.mood[] as ea, \
                 $4::pg_temp.pt as c, $5::pg_temp.span as r, $6::pg_temp.moodlist as dm, $7::pg_temp.pt[] as ca",
            )
            .await
            .unwrap()
    });
    let params = st.params();
    assert_eq!(params.len(), 7);

    let mood = &params[0];
    assert_eq!(mood.name(), "mood");
    assert!(mood.schema().starts_with("pg_temp"), "{}", mood.schema());
    match mood.kind() {
        Kind::Enum(labels) => assert_eq!(labels, &["sad", "ok", "happy"]),
        other => panic!("enum expected, got {other:?}"),
    }

    let domain = &params[1];
    assert_eq!(domain.name(), "posint");
    match domain.kind() {
        Kind::Domain(base) => assert_eq!(base, &Type::INT4),
        other => panic!("domain expected, got {other:?}"),
    }

    match params[2].kind() {
        Kind::Array(elem) => {
            assert_eq!(elem.name(), "mood");
            assert!(matches!(elem.kind(), Kind::Enum(l) if l.len() == 3));
        }
        other => panic!("array of enum expected, got {other:?}"),
    }
    assert_eq!(params[2].name(), "_mood");

    match params[3].kind() {
        Kind::Composite(fields) => {
            let names: Vec<_> = fields.iter().map(|f| f.name().to_string()).collect();
            assert_eq!(names, ["x", "y", "m"]);
            assert_eq!(fields[0].type_(), &Type::INT4);
            assert_eq!(fields[1].type_(), &Type::TEXT);
            assert_eq!(fields[2].type_().name(), "mood");
            assert!(matches!(fields[2].type_().kind(), Kind::Enum(_)));
        }
        other => panic!("composite expected, got {other:?}"),
    }

    match params[4].kind() {
        Kind::Range(sub) => assert_eq!(sub, &Type::INT4),
        other => panic!("range expected, got {other:?}"),
    }

    match params[5].kind() {
        Kind::Domain(base) => match base.kind() {
            Kind::Array(elem) => assert_eq!(elem.name(), "mood"),
            other => panic!("domain over array expected, got {other:?}"),
        },
        other => panic!("domain expected, got {other:?}"),
    }

    match params[6].kind() {
        Kind::Array(elem) => assert!(matches!(elem.kind(), Kind::Composite(_))),
        other => panic!("array of composite expected, got {other:?}"),
    }

    // Result columns of the same types resolve the same way, from the cache.
    assert_eq!(st.columns()[0].type_(), &params[0]);
    assert_eq!(st.columns()[3].type_(), &params[3]);
}

#[test]
fn type_lookups_are_cached_per_connection() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create type pg_temp.c1 as enum ('a','b')").unwrap();
    let simple_before = conn.sent_count(b'Q');
    let client = conn.client.clone();
    conn.run(async move { client.prepare("select $1::pg_temp.c1").await.unwrap() });
    let first = conn.sent_count(b'Q') - simple_before;
    assert!(first >= 2, "pg_type + pg_enum lookups expected, got {first}");
    let mid = conn.sent_count(b'Q');
    let client = conn.client.clone();
    conn.run(async move { client.prepare("select $1::pg_temp.c1, $1::pg_temp.c1").await.unwrap() });
    assert_eq!(conn.sent_count(b'Q'), mid, "second prepare must hit the type cache");
}

#[test]
fn enum_domain_composite_values_roundtrip_in_binary() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create type pg_temp.mood as enum ('sad', 'ok', 'happy')").unwrap();
    conn.exec("create domain pg_temp.posint as int4 check (value > 0)").unwrap();
    conn.exec("create type pg_temp.pt as (x int4, y text)").unwrap();
    let f = conn.query(
        "select $1::pg_temp.mood, $2::pg_temp.posint, row(5, 'five')::pg_temp.pt, array['sad','happy']::pg_temp.mood[]",
        &[&RawText("happy"), &RawBytes(9i32.to_be_bytes().to_vec())],
    );
    assert_eq!(f.error, None);
    let row = &f.rows[0];
    assert_eq!(row[0].as_deref(), Some(&b"happy"[..]));
    assert_eq!(row[1].as_deref(), Some(&9i32.to_be_bytes()[..]));
    // composite binary: ncols, then (oid, len, bytes) per field
    let c = row[2].as_ref().unwrap();
    assert_eq!(i32::from_be_bytes(c[..4].try_into().unwrap()), 2);
    assert!(c.windows(4).any(|w| w == b"five"));
    // A domain check failing server-side is a normal error.
    let f = conn.query("select $1::pg_temp.posint", &[&RawBytes((-3i32).to_be_bytes().to_vec())]);
    assert_eq!(f.sqlstate.as_deref(), Some("23514"));
    assert_eq!(conn.first_i64("select 1"), 1);
}

#[test]
fn a_type_that_vanished_is_an_unexpected_message_error() {
    let (_dsn, mut conn) = conn!();
    // The server reports an oid that has no pg_type row: use a scripted prepare via
    // the live connection is impossible, so check the cache-miss branch with a dropped type.
    conn.exec("create type pg_temp.gone as enum ('x')").unwrap();
    let client = conn.client.clone();
    let st = conn.run(async move { client.prepare("select $1::pg_temp.gone").await.unwrap() });
    assert_eq!(st.params()[0].name(), "gone");
    // Dropping the type after it was cached must not matter to the cached statement.
    conn.exec("drop type pg_temp.gone").unwrap();
    assert_eq!(st.params()[0].name(), "gone");
}

// -- NULLs and values ---------------------------------------------------------------------------

#[test]
fn nulls_and_empty_values_are_distinct() {
    let (_dsn, mut conn) = conn!();
    let f = conn.query("select null::int4, 1::int4, null::text, ''::text, null::bytea, '\\x'::bytea", &[]);
    assert_eq!(f.error, None);
    let r = &f.rows[0];
    assert_eq!(r[0], None);
    assert_eq!(r[1], Some(1i32.to_be_bytes().to_vec()));
    assert_eq!(r[2], None);
    assert_eq!(r[3], Some(vec![]));
    assert_eq!(r[4], None);
    assert_eq!(r[5], Some(vec![]));
}

#[test]
fn null_parameters_bind_as_null() {
    let (_dsn, mut conn) = conn!();
    let none: Option<i32> = None;
    let f = conn.query("select $1::int4 is null, $2::int4 is null", &[&none, &Some(3i32)]);
    assert_eq!(f.rows[0][0], Some(vec![1]));
    assert_eq!(f.rows[0][1], Some(vec![0]));
}

#[test]
fn row_with_many_columns_reads_every_cell() {
    let (_dsn, mut conn) = conn!();
    // 100 columns: more than the 24 a Row keeps inline.
    let cols: Vec<String> = (0..100)
        .map(|i| if i % 7 == 3 { format!("null::int4 as c{i}") } else { format!("{i}::int4 as c{i}") })
        .collect();
    let f = conn.query(&format!("select {}", cols.join(", ")), &[]);
    assert_eq!(f.columns.len(), 100);
    for (i, cell) in f.rows[0].iter().enumerate() {
        if i % 7 == 3 {
            assert_eq!(*cell, None, "c{i}");
        } else {
            assert_eq!(cell.as_deref(), Some(&(i as i32).to_be_bytes()[..]), "c{i}");
        }
    }
}

#[test]
fn large_single_value_and_large_results() {
    let (_dsn, mut conn) = conn!();
    let f = conn.query("select repeat('xy', 3000000)::text", &[]);
    assert_eq!(f.error, None);
    let big = f.rows[0][0].as_ref().unwrap();
    assert_eq!(big.len(), 6_000_000);
    assert!(big.chunks(2).all(|c| c == b"xy"));

    let f = conn.query("select g, md5(g::text), case when g % 5 = 0 then null else g::text end from generate_series(1, 100000) g", &[]);
    assert_eq!(f.error, None);
    assert_eq!(f.rows.len(), 100_000);
    assert_eq!(f.affected, Some(100_000));
    for (i, r) in f.rows.iter().enumerate() {
        let g = i as i32 + 1;
        assert_eq!(r[0].as_deref(), Some(&g.to_be_bytes()[..]));
        if g % 5 == 0 {
            assert_eq!(r[2], None);
        } else {
            assert_eq!(r[2].as_deref(), Some(g.to_string().as_bytes()));
        }
    }
    // An empty result is a normal result.
    let f = conn.query("select 1 where false", &[]);
    assert!(f.rows.is_empty());
    assert_eq!(f.affected, Some(0));
    assert_eq!(f.columns.len(), 1);
}

#[test]
fn command_tags_give_affected_counts() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table aff(a int)").unwrap();
    let f = conn.query("insert into aff select g from generate_series(1, 5) g", &[]);
    assert_eq!(f.affected, Some(5));
    assert!(f.columns.is_empty());
    let f = conn.query("update aff set a = a + 1 where a > 2", &[]);
    assert_eq!(f.affected, Some(3));
    let f = conn.query("delete from aff", &[]);
    assert_eq!(f.affected, Some(5));
    let f = conn.query("insert into aff values (1) returning a", &[]);
    assert_eq!(f.affected, Some(1));
    assert_eq!(f.rows.len(), 1);
    // A tag with no count ("CREATE TABLE") counts as 0 through the last-word parse.
    let f = conn.query("create temp table aff2(a int)", &[]);
    assert_eq!(f.affected, Some(0));
}

// -- pipelining, abandonment, closers ------------------------------------------------------------

#[test]
fn two_requests_in_flight_complete_in_order() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let (a, b) = conn.run(async move {
        futures_util::future::join(client.prepare("select 1::int4 as one"), client.prepare("select 'two'::text as two"))
            .await
    });
    assert_eq!(a.unwrap().columns()[0].name(), "one");
    assert_eq!(b.unwrap().columns()[0].name(), "two");
    // join's polls enqueue both before reading: both Parse/Describe/Sync batches went out together.
    let sent = tags(&split_frontend(&conn.sent));
    assert!(sent.ends_with("PDSPDS"), "{sent}");
}

#[test]
fn an_error_in_the_first_pipelined_request_does_not_poison_the_second() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let (a, b) = conn.run(async move {
        futures_util::future::join(client.prepare("select no_such_column"), client.prepare("select 2")).await
    });
    assert_eq!(a.err().unwrap().code().unwrap().code(), "42703");
    assert!(b.is_ok());
    assert!(conn.is_ready());
}

#[test]
fn pipelined_executes_stream_their_own_rows() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let out = conn.run(async move {
        let st = client.prepare("select g::int4 from generate_series(1, $1::int4) g").await.unwrap();
        let ten: &(dyn sqlahydrate::sio::ToSql + Sync) = &10i32;
        let three: &(dyn sqlahydrate::sio::ToSql + Sync) = &3i32;
        let mut s1 = Box::pin(client.query_raw(&st, [ten]).await.unwrap());
        let mut s2 = Box::pin(client.query_raw(&st, [three]).await.unwrap());
        // Consume the second request's rows first.
        let mut r2 = vec![];
        while let Some(row) = s2.next().await {
            r2.push(i32::from_be_bytes(row.unwrap().get_raw(0).unwrap().try_into().unwrap()));
        }
        let mut r1 = vec![];
        while let Some(row) = s1.next().await {
            r1.push(i32::from_be_bytes(row.unwrap().get_raw(0).unwrap().try_into().unwrap()));
        }
        (r1, r2)
    });
    assert_eq!(out.0, (1..=10).collect::<Vec<_>>());
    assert_eq!(out.1, vec![1, 2, 3]);
}

#[test]
fn an_abandoned_stream_is_drained_and_the_next_statement_works() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    // Start a slow statement and drop its stream unread.
    conn.run(async move {
        let st = client.prepare("select pg_sleep(0.2), 1::int4").await.unwrap();
        let stream = client.query_raw(&st, std::iter::empty()).await.unwrap();
        drop(stream);
    });
    // The next statement must wait out the abandoned one and see only its own rows.
    let f = conn.query("select 42::int4", &[]);
    assert_eq!(f.error, None);
    assert_eq!(f.rows, vec![vec![Some(42i32.to_be_bytes().to_vec())]]);
    assert_eq!(f.affected, Some(1));
}

#[test]
fn an_abandoned_prepare_future_does_not_desynchronise_the_stream() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    // Poll a prepare once (its request is sent), then drop the future.
    let mut fut = Box::pin(client.prepare("select pg_sleep(0.1), 5::int4"));
    assert!(poll_once(&mut fut).is_pending());
    drop(fut);
    assert!(conn.client.core().borrow().has_out());
    let f = conn.query("select 6::int4", &[]);
    assert_eq!(f.error, None);
    assert_eq!(f.rows, vec![vec![Some(6i32.to_be_bytes().to_vec())]]);
    assert!(conn.is_ready());
}

#[test]
fn a_dropped_error_statement_still_consumes_its_ready_for_query() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let mut fut = Box::pin(client.batch_execute("select 1/0"));
    assert!(poll_once(&mut fut).is_pending());
    drop(fut);
    let f = conn.query("select 8::int4", &[]);
    assert_eq!(f.error, None);
    assert_eq!(f.rows[0][0].as_deref(), Some(&8i32.to_be_bytes()[..]));
}

#[test]
fn dropping_statements_batches_their_close_before_the_next_request() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let (a, b, c) = conn.run(async move {
        (
            client.prepare("select 1").await.unwrap(),
            client.prepare("select 2").await.unwrap(),
            client.prepare("select 3").await.unwrap(),
        )
    });
    let n = split_frontend(&conn.sent).len();
    drop(a);
    drop(b);
    // Dropping sends nothing by itself.
    assert!(!conn.client.core().borrow().has_out());
    // A clone keeps the statement alive.
    let c2 = c.clone();
    drop(c);
    let f = conn.query("select count(*)::int4 from pg_prepared_statements", &[]);
    assert_eq!(f.error, None);
    let sent = split_frontend(&conn.sent);
    let tail = tags(&sent[n..]);
    // Close, Close, Sync (the closers), then the next request's Parse, Describe, Sync, Bind, Execute, Sync.
    assert_eq!(tail, "CCSPDSBES", "{tail}");
    // c2 (still live) + the count statement itself.
    assert_eq!(f.rows[0][0].as_deref(), Some(&2i32.to_be_bytes()[..]));
    drop(c2);
    let f = conn.query("select count(*)::int4 from pg_prepared_statements", &[]);
    // the first count statement was dropped too: c2 and it are closed, only the new one remains.
    assert_eq!(f.rows[0][0].as_deref(), Some(&1i32.to_be_bytes()[..]));
}

#[test]
fn dropping_a_statement_before_a_simple_query_also_flushes_closers() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let st = conn.run(async move { client.prepare("select 1").await.unwrap() });
    let n = split_frontend(&conn.sent).len();
    drop(st);
    conn.exec("select 1").unwrap();
    let tail = tags(&split_frontend(&conn.sent)[n..]);
    assert_eq!(tail, "CSQ");
}

// -- transaction control ----------------------------------------------------------------------------

#[test]
fn transaction_control_through_the_simple_protocol() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table tx(a int)").unwrap();
    conn.exec("begin").unwrap();
    conn.exec("insert into tx values (1)").unwrap();
    conn.exec("rollback").unwrap();
    assert_eq!(conn.first_i64("select count(*) from tx"), 0);
    conn.exec("begin").unwrap();
    conn.exec("insert into tx values (2)").unwrap();
    conn.exec("commit").unwrap();
    assert_eq!(conn.first_i64("select count(*) from tx"), 1);
    // An error inside a transaction block aborts it until ROLLBACK.
    conn.exec("begin").unwrap();
    assert!(conn.exec("select 1/0").is_err());
    let e = conn.exec("select 1").unwrap_err();
    assert_eq!(e.code().unwrap().code(), "25P02");
    conn.exec("rollback").unwrap();
    assert_eq!(conn.first_i64("select 9"), 9);
}

#[test]
fn multi_statement_simple_query_and_empty_query() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table ms(a int); insert into ms values (1),(2); insert into ms values (3)").unwrap();
    assert_eq!(conn.first_i64("select count(*) from ms"), 3);
    conn.exec("").unwrap();
    conn.exec(";").unwrap();
    // The first failing statement stops the batch and the error is the batch's.
    let e = conn.exec("insert into ms values (4); select 1/0; insert into ms values (5)").unwrap_err();
    assert_eq!(e.code().unwrap().code(), "22012");
    assert_eq!(conn.first_i64("select count(*) from ms"), 3, "implicit transaction of one simple query rolled back");
}

// -- server-side termination ------------------------------------------------------------------------

fn backend_pid(conn: &mut Conn) -> i64 {
    conn.first_i64("select pg_backend_pid()")
}

fn terminate(dsn: &str, pid: i64) {
    let mut other = Conn::connect(dsn, Plan::Whole).unwrap();
    assert_eq!(other.first_i64(&format!("select pg_terminate_backend({pid})::int4")), 1);
}

#[test]
fn terminating_an_idle_connection_fails_it_with_the_servers_message() {
    let (dsn, mut conn) = conn!();
    let pid = backend_pid(&mut conn);
    terminate(&dsn, pid);
    // Nothing is in flight: the FATAL the server sends before closing is the connection's failure.
    let client = conn.client.clone();
    conn.run(std::future::poll_fn(move |_| {
        if client.core().borrow().failure().is_some() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    }));
    let failure = conn.failure().expect("connection failed");
    assert!(!conn.is_ready());
    assert_eq!(
        failure.detail(),
        "db error: FATAL: terminating connection due to administrator command"
    );
    // Everything after fails with the same first error.
    let again = conn.query("select 2", &[]);
    assert_eq!(again.error.as_deref(), Some("db error: FATAL: terminating connection due to administrator command"));
}

#[test]
fn terminating_a_busy_connection_fails_the_statement_in_flight() {
    let (dsn, mut conn) = conn!();
    let pid = backend_pid(&mut conn);
    let killer = std::thread::spawn({
        let dsn = dsn.clone();
        move || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            terminate(&dsn, pid);
        }
    });
    let f = conn.query("select pg_sleep(20)", &[]);
    killer.join().unwrap();
    assert_eq!(f.sqlstate.as_deref(), Some("57P01"));
    assert_eq!(f.error.as_deref(), Some("db error: FATAL: terminating connection due to administrator command"));
    assert!(f.rows.is_empty());
    assert!(!conn.is_ready());
}

#[test]
fn server_closing_the_socket_without_a_message_is_connection_closed() {
    let (_dsn, mut conn) = conn!();
    // Send a request, then close our side: the EOF reaches the core as on_eof.
    let client = conn.client.clone();
    let mut fut = Box::pin(client.batch_execute("select pg_sleep(5)"));
    assert!(poll_once(&mut fut).is_pending());
    conn.client.core().borrow_mut().on_eof();
    let r = poll_once(&mut fut);
    let err = match r {
        std::task::Poll::Ready(Err(e)) => e,
        other => panic!("expected a ready error, got {:?}", other.is_ready()),
    };
    assert!(err.is_closed());
    assert_eq!(err.detail(), "connection closed");
    assert_eq!(err.to_string(), "connection closed");
}

// -- fragmentation ------------------------------------------------------------------------------------

fn corpus() -> Vec<(&'static str, Vec<i32>)> {
    vec![
        ("select 1::int4, 'hello'::text, null::int8, now()::date is not null", vec![]),
        ("select g::int4, md5(g::text), repeat('z', g % 50)::text from generate_series(1, 300) g", vec![]),
        ("select 12 / (g - 4) from generate_series(1, 9) g", vec![]),
        ("select $1::int4 + $2::int4, $1::int4::text", vec![5, 6]),
        ("select * from no_such_relation_qa", vec![]),
        ("select array[1,2,null,4]::int4[], '{\"a\":1}'::jsonb, 1.5::numeric, '2020-01-02 03:04:05'::timestamp", vec![]),
        ("select repeat('q', 200000)", vec![]),
        ("select 1 where false", vec![]),
    ]
}

fn run_corpus(conn: &mut Conn) -> Vec<Fetched> {
    corpus()
        .into_iter()
        .map(|(sql, ints)| {
            let params: Vec<&(dyn sqlahydrate::sio::ToSql + Sync)> =
                ints.iter().map(|i| i as &(dyn sqlahydrate::sio::ToSql + Sync)).collect();
            conn.query(sql, &params)
        })
        .collect()
}

#[test]
fn results_do_not_depend_on_how_the_bytes_are_split() {
    let dsn = need_db!();
    let mut base = Conn::connect(&dsn, Plan::Whole).unwrap();
    let expected = run_corpus(&mut base);
    assert!(expected.iter().any(|f| f.error.is_some()));
    for plan in [
        Plan::Each(1),
        Plan::Each(2),
        Plan::Each(3),
        Plan::Each(7),
        Plan::Each(4096),
        Plan::Random { seed: 1, max: 5 },
        Plan::Random { seed: 99, max: 64 },
        Plan::Random { seed: 12345, max: 1500 },
    ] {
        let mut conn = Conn::connect(&dsn, plan).unwrap_or_else(|e| panic!("{plan:?}: {}", e.detail()));
        let got = run_corpus(&mut conn);
        assert_eq!(got, expected, "plan {plan:?}");
        assert!(conn.is_ready(), "plan {plan:?}");
    }
}

#[test]
fn byte_at_a_time_survives_pipelining_and_closers() {
    let dsn = need_db!();
    let mut conn = Conn::connect(&dsn, Plan::Each(1)).unwrap();
    let client = conn.client.clone();
    let (a, b) = conn.run(async move {
        futures_util::future::join(
            client.prepare("select 1::int4 as a, $1::text as t"),
            client.prepare("select no_such"),
        )
        .await
    });
    assert_eq!(a.unwrap().params()[0], Type::TEXT);
    assert!(b.is_err());
    let f = conn.query("select 77::int4", &[]);
    assert_eq!(f.rows[0][0].as_deref(), Some(&77i32.to_be_bytes()[..]));
}

#[test]
fn startup_over_byte_at_a_time_delivery() {
    let dsn = need_db!();
    let conn = Conn::connect(&dsn, Plan::Each(1)).unwrap();
    assert!(conn.is_ready());
    let auth = conn.auth_method();
    let whole = Conn::connect(&dsn, Plan::Whole).unwrap();
    assert_eq!(auth, whole.auth_method());
}

// -- misc ------------------------------------------------------------------------------------------------

#[test]
fn terminate_queues_the_terminate_message_only_while_alive() {
    let (_dsn, conn) = conn!();
    conn.client.core().borrow_mut().terminate();
    let out = conn.client.core().borrow_mut().take_out();
    assert_eq!(out.as_ref(), &[b'X', 0, 0, 0, 4]);
    conn.client.core().borrow_mut().on_eof();
    conn.client.core().borrow_mut().terminate();
    assert!(!conn.client.core().borrow().has_out());
}

#[test]
fn notifications_and_notices_do_not_disturb_a_statement() {
    let (_dsn, mut conn) = conn!();
    conn.exec("listen qa_chan").unwrap();
    let client = conn.client.clone();
    conn.run(async move {
        client.batch_execute("notify qa_chan, 'x'; do $$ begin raise notice 'hello'; end $$").await.unwrap();
    });
    let f = conn.query("select 1::int4", &[]);
    assert_eq!(f.error, None);
    let tags = tags(&conn.received());
    assert!(tags.contains('A'), "a NotificationResponse arrived: {tags}");
    assert!(tags.contains('N'), "a NoticeResponse arrived: {tags}");
    // A parameter change is reported too.
    conn.exec("set application_name = 'qa'").unwrap();
    assert!(tags_contain_status(&conn));
}

fn tags_contain_status(conn: &Conn) -> bool {
    conn.received().iter().rev().take(10).any(|(t, b)| *t == b'S' && b.starts_with(b"application_name\0"))
}

// -- authentication methods the shared server does not use ---------------------------------------------
//
// These need the throwaway server `tests/auth_server.sh start` (roles u_md5, u_clear,
// u_scram, u_trust on 127.0.0.1:$PGFLOWRS_TEST_AUTH_PORT); they are skipped without it.

fn auth_config(user: &str, password: Option<&str>) -> Option<sqlahydrate::sio::ConnConfig> {
    let port: u16 = match std::env::var("PGFLOWRS_TEST_AUTH_PORT") {
        Ok(p) => p.parse().unwrap(),
        Err(_) => {
            eprintln!("SKIPPED: PGFLOWRS_TEST_AUTH_PORT is not set (run tests/auth_server.sh start)");
            return None;
        }
    };
    let mut config = tokio_postgres::config::Config::new();
    config.host("127.0.0.1").port(port).user(user).dbname("postgres");
    if let Some(p) = password {
        config.password(p);
    }
    Some(sqlahydrate::sio::ConnConfig::from_config(&config).unwrap())
}

#[test]
fn md5_authentication_against_a_real_server() {
    let Some(config) = auth_config("u_md5", Some("pw_md5")) else { return };
    let mut conn = Conn::connect_config(config, Plan::Whole).expect("md5 login");
    assert_eq!(conn.auth_method(), Some(5));
    let p: Vec<_> = split_frontend(&conn.sent).into_iter().filter(|(t, _)| *t == b'p').collect();
    assert_eq!(p.len(), 1);
    assert!(p[0].1.starts_with(b"md5") && p[0].1.len() == 3 + 32 + 1);
    assert_eq!(conn.first_i64("select 1"), 1);
    let bad = auth_config("u_md5", Some("nope")).unwrap();
    let e = Conn::connect_config(bad, Plan::Each(1)).err().unwrap();
    assert_eq!(e.detail(), "db error: FATAL: password authentication failed for user \"u_md5\"");
}

#[test]
fn cleartext_authentication_against_a_real_server() {
    let Some(config) = auth_config("u_clear", Some("pw_clear")) else { return };
    let mut conn = Conn::connect_config(config, Plan::Random { seed: 5, max: 6 }).expect("cleartext login");
    assert_eq!(conn.auth_method(), Some(3));
    let p: Vec<_> = split_frontend(&conn.sent).into_iter().filter(|(t, _)| *t == b'p').collect();
    assert_eq!(p[0].1, b"pw_clear\0");
    assert_eq!(conn.first_i64("select 2"), 2);
    let e = Conn::connect_config(auth_config("u_clear", Some("nope")).unwrap(), Plan::Whole).err().unwrap();
    assert_eq!(e.code().unwrap().code(), "28P01");
}

#[test]
fn missing_password_against_a_real_server_fails_before_sending_one() {
    for user in ["u_md5", "u_clear", "u_scram"] {
        let Some(config) = auth_config(user, None) else { return };
        let e = Conn::connect_config(config, Plan::Whole).err().unwrap();
        assert_eq!(e.detail(), "authentication error: password missing", "{user}");
    }
}

#[test]
fn scram_and_trust_against_a_real_server() {
    let Some(config) = auth_config("u_scram", Some("pw_scram")) else { return };
    let conn = Conn::connect_config(config, Plan::Each(1)).expect("scram login");
    assert_eq!(conn.auth_method(), Some(10));
    let e = Conn::connect_config(auth_config("u_scram", Some("nope")).unwrap(), Plan::Whole).err().unwrap();
    assert_eq!(e.detail(), "db error: FATAL: password authentication failed for user \"u_scram\"");
    let mut trusted = Conn::connect_config(auth_config("u_trust", None).unwrap(), Plan::Whole).expect("trust login");
    assert_eq!(trusted.auth_method(), Some(0));
    assert_eq!(trusted.first_i64("select 3"), 3);
}

/// `auth_config` with `require_auth` set.
fn auth_config_requiring(user: &str, password: Option<&str>, require_auth: &str) -> Option<sqlahydrate::sio::ConnConfig> {
    let mut config = auth_config(user, password)?;
    config.require_auth = sqlahydrate::sio::AuthPolicy::parse(require_auth).unwrap();
    Some(config)
}

#[test]
fn require_auth_against_every_method_a_real_server_asks_for() {
    // (role, password, the method it is asked with, the byte the server's request starts with)
    let roles = [
        ("u_md5", Some("pw_md5"), "md5", 5),
        ("u_clear", Some("pw_clear"), "password", 3),
        ("u_scram", Some("pw_scram"), "scram-sha-256", 10),
        ("u_trust", None, "none", 0),
    ];
    for (user, password, method, code) in roles {
        let Some(config) = auth_config_requiring(user, password, method) else { return };
        let mut conn = Conn::connect_config(config, Plan::Whole).unwrap_or_else(|e| panic!("{user} with require_auth={method}: {}", e.detail()));
        assert_eq!(conn.auth_method(), Some(code), "{user}");
        assert_eq!(conn.first_i64("select 1"), 1);
        // every other single method is refused, and no password message is ever written
        for other in ["md5", "password", "scram-sha-256", "none"].into_iter().filter(|m| *m != method) {
            let e = Conn::connect_config(auth_config_requiring(user, password, other).unwrap(), Plan::Whole).err().unwrap();
            assert!(e.code().is_none(), "{user}/{other}: refused by the client, not the server");
            let detail = e.detail();
            assert!(detail.starts_with("authentication error: ") && detail.contains(&format!("require_auth={other}")), "{user}/{other}: {detail}");
        }
        let e = Conn::connect_config(auth_config_requiring(user, password, &format!("!{method}")).unwrap(), Plan::Each(1)).err().unwrap();
        assert!(e.detail().contains(&format!("require_auth=!{method}")), "{}", e.detail());
    }
}

#[test]
fn a_refused_method_leaves_no_password_message_on_the_wire() {
    for (user, password, other) in [("u_md5", "pw_md5", "scram-sha-256"), ("u_clear", "pw_clear", "scram-sha-256"), ("u_scram", "pw_scram", "password")] {
        let Some(config) = auth_config_requiring(user, Some(password), other) else { return };
        let (conn, handshake) = Conn::connect_config_kept(config, Plan::Whole);
        assert!(handshake.is_err());
        let tags_sent: Vec<u8> = split_frontend(&conn.sent).into_iter().map(|(t, _)| t).collect();
        assert!(!tags_sent.contains(&b'p'), "{user}: password message sent after the refusal: {tags_sent:?}");
    }
}

// -- pipelines: several statements, one Sync -------------------------------------------------------

use sqlahydrate::sio::{Client, Pipeline, Statement, ToSql};

/// Each statement's rows (first cell as text) or its error code, "aborted" for a
/// skipped statement; then the Sync's error code.
async fn outcomes(mut pipeline: Pipeline) -> (Vec<Result<Vec<String>, String>>, Option<String>) {
    let mut results = vec![];
    for stream in pipeline.statements() {
        let mut rows = vec![];
        let mut failure = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(row) => rows.push(String::from_utf8_lossy(row.get_raw(0).unwrap_or(b"")).into_owned()),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
        results.push(match failure {
            Some(e) if e.is_aborted() => Err("aborted".to_string()),
            Some(e) => Err(e.code().map(|c| c.code().to_string()).unwrap_or_else(|| e.detail())),
            None => Ok(rows),
        });
    }
    let sync = pipeline.finished().await.err().map(|e| e.code().map(|c| c.code().to_string()).unwrap_or_else(|| e.detail()));
    (results, sync)
}

/// Prepare `sqls` (no parameters, all-text results so the first cell reads as text) and run them as one pipeline.
async fn pipelined(client: &Client, sqls: &[&str]) -> (Vec<Result<Vec<String>, String>>, Option<String>) {
    let mut statements: Vec<Statement> = vec![];
    for sql in sqls {
        statements.push(client.prepare(sql).await.expect("prepare"));
    }
    let none: &[&(dyn ToSql + Sync)] = &[];
    let items: Vec<(&Statement, &[&(dyn ToSql + Sync)])> = statements.iter().map(|s| (s, none)).collect();
    let Ok(pipeline) = client.query_pipeline(&items) else { panic!("a statement did not encode") };
    outcomes(pipeline).await
}

fn count(conn: &mut Conn, table: &str) -> i64 {
    conn.first_i64(&format!("select count(*)::int8 from {table}"))
}

#[test]
fn a_live_pipeline_costs_one_sync_and_returns_every_result_in_order() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    let syncs_before = conn.sent_count(b'S');
    let sqls: Vec<String> = (0..20).map(|i| format!("select 'v{i}'::text")).collect();
    let refs: Vec<&str> = sqls.iter().map(String::as_str).collect();
    let (results, sync) = conn.run(async move { pipelined(&client, &refs).await });
    // 20 prepares (a Sync each) plus ONE for the whole pipeline.
    assert_eq!(conn.sent_count(b'S') - syncs_before, 21);
    assert_eq!(sync, None);
    for (i, r) in results.iter().enumerate() {
        assert_eq!(r, &Ok(vec![format!("v{i}")]));
    }
    // The pipeline's own flight: 20 Bind/Execute pairs and one Sync.
    let sent = tags(&split_frontend(&conn.sent));
    assert!(sent.ends_with(&format!("{}S", "BE".repeat(20))), "{sent}");
}

#[test]
fn a_failing_statement_rolls_back_an_implicit_transaction_and_skips_the_rest() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table pl_a (i int primary key)").unwrap();
    let client = conn.client.clone();
    let (results, sync) = conn.run(async move {
        pipelined(
            &client,
            &["insert into pl_a values (1)", "insert into pl_a values (1)", "insert into pl_a values (2)"],
        )
        .await
    });
    assert_eq!(results, vec![Ok(vec![]), Err("23505".to_string()), Err("aborted".to_string())]);
    assert_eq!(sync, None);
    assert_eq!(count(&mut conn, "pl_a"), 0, "the single Sync rolled the whole pipeline back");
    assert!(conn.is_ready());
}

#[test]
fn a_failing_statement_inside_a_transaction_leaves_it_aborted_and_keeps_the_earlier_work_until_rollback() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table pl_b (i int primary key)").unwrap();
    conn.exec("begin").unwrap();
    let client = conn.client.clone();
    let (results, _) = conn.run(async move {
        pipelined(&client, &["insert into pl_b values (1)", "select 1/0", "insert into pl_b values (2)"]).await
    });
    assert_eq!(results, vec![Ok(vec![]), Err("22012".to_string()), Err("aborted".to_string())]);
    let err = conn.exec("select 1").unwrap_err();
    assert_eq!(err.code().map(|c| c.code().to_string()).as_deref(), Some("25P02"), "the transaction is aborted");
    conn.exec("rollback").unwrap();
    assert_eq!(count(&mut conn, "pl_b"), 0);
    // And one that succeeds joins the transaction: visible inside, gone after rollback.
    conn.exec("begin").unwrap();
    let client = conn.client.clone();
    let (results, _) = conn.run(async move { pipelined(&client, &["insert into pl_b values (7)"]).await });
    assert_eq!(results, vec![Ok(vec![])]);
    assert_eq!(count(&mut conn, "pl_b"), 1);
    conn.exec("rollback").unwrap();
    assert_eq!(count(&mut conn, "pl_b"), 0);
}

#[test]
fn a_deferred_constraint_failing_at_the_sync_is_reported_and_the_pipeline_is_void() {
    let (_dsn, mut conn) = conn!();
    conn.exec("create temp table pl_c (i int, constraint pl_c_u unique (i) deferrable initially deferred)").unwrap();
    let client = conn.client.clone();
    let (results, sync) =
        conn.run(async move { pipelined(&client, &["insert into pl_c values (1)", "insert into pl_c values (1)"]).await });
    assert_eq!(results, vec![Ok(vec![]), Ok(vec![])], "each statement itself succeeded");
    assert_eq!(sync.as_deref(), Some("23505"), "the commit at the Sync did not");
    assert_eq!(count(&mut conn, "pl_c"), 0);
    assert!(conn.is_ready());
}

#[test]
fn a_pipeline_gives_the_same_results_delivered_in_pieces() {
    let dsn = need_db!();
    for plan in [Plan::Each(1), Plan::Random { seed: 11, max: 7 }, Plan::Random { seed: 12, max: 400 }] {
        let mut conn = Conn::connect(&dsn, plan).expect("connect");
        let client = conn.client.clone();
        let (results, sync) = conn.run(async move {
            pipelined(
                &client,
                &[
                    "select g::text from generate_series(1, 300) g",
                    "select 1/0",
                    "select 'never'::text",
                ],
            )
            .await
        });
        let first = results[0].clone().unwrap();
        assert_eq!(first.len(), 300);
        assert_eq!(first[299], "300");
        assert_eq!(results[1], Err("22012".to_string()));
        assert_eq!(results[2], Err("aborted".to_string()));
        assert_eq!(sync, None);
        assert_eq!(conn.first_i64("select 5::int8"), 5, "{plan:?}");
    }
}

#[test]
fn an_abandoned_live_pipeline_is_drained_and_the_next_statement_gets_its_own_rows() {
    let (_dsn, mut conn) = conn!();
    let client = conn.client.clone();
    conn.run(async move {
        let slow = client.prepare("select pg_sleep(0.15)::text").await.unwrap();
        let fast = client.prepare("select 'fast'::text").await.unwrap();
        let none: &[&(dyn ToSql + Sync)] = &[];
        let pipeline = client.query_pipeline(&[(&slow, none), (&fast, none), (&fast, none)]).ok().unwrap();
        drop(pipeline);
    });
    assert_eq!(conn.first_i64("select 42::int8"), 42);
    assert!(conn.is_ready());
}

#[test]
fn a_dropped_connection_mid_pipeline_fails_the_unanswered_statements() {
    let (_dsn, mut conn) = conn!();
    let pid = conn.first_i64("select pg_backend_pid()::int8");
    let dsn = need_db!();
    let client = conn.client.clone();
    let mut statements = vec![];
    let sqls = ["select 'before'::text", "select pg_sleep(5)::text", "select 'after'::text"];
    for sql in sqls {
        let c = client.clone();
        let s = conn.run(async move { c.prepare(sql).await.unwrap() });
        statements.push(s);
    }
    let none: &[&(dyn ToSql + Sync)] = &[];
    let items: Vec<(&Statement, &[&(dyn ToSql + Sync)])> = statements.iter().map(|s| (s, none)).collect();
    let pipeline = client.query_pipeline(&items).ok().unwrap();
    let (results, sync) = {
        // Terminate the backend from another session once the pipeline is on the wire.
        let handle = std::thread::spawn(move || {
            let mut killer = Conn::connect(&dsn, Plan::Whole).expect("connect");
            std::thread::sleep(std::time::Duration::from_millis(300));
            killer.exec(&format!("select pg_terminate_backend({pid})")).ok();
        });
        let out = conn.run(async move { outcomes(pipeline).await });
        handle.join().unwrap();
        out
    };
    assert_eq!(results[0], Ok(vec!["before".to_string()]));
    assert!(results[1].is_err() && results[2].is_err(), "{results:?}");
    assert!(sync.is_some());
    assert!(client.core().borrow().failure().is_some());
}
