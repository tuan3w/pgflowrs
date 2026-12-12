//! `sio::Core` against a scripted backend (no server needed): authentication
//! variants the live server cannot be made to use, malformed and hostile
//! messages, and the legal-order rules for each request kind.
mod common;

use common::backend as be;
use common::*;
use futures_util::StreamExt as _;
use sqlahydrate::sio::{Client, Core, Type};

fn core(user: &str, password: Option<&str>) -> (Client, Vec<u8>) {
    let mut core = Core::new(&scripted_config(user, password));
    let startup = core.take_out().to_vec();
    (Client::new(core), startup)
}

fn feed(client: &Client, data: &[u8]) {
    client.core().borrow_mut().feed(data);
}

fn out(client: &Client) -> Vec<u8> {
    client.core().borrow_mut().take_out().to_vec()
}

fn ready_client() -> Client {
    let (client, _) = core("u", None);
    feed(&client, &be::greeting());
    assert!(client.core().borrow().is_ready());
    out(&client);
    client
}

fn failure_detail(client: &Client) -> String {
    client.core().borrow().failure().expect("failed").detail()
}

// -- startup packet ---------------------------------------------------------------------------

#[test]
fn startup_packet_carries_the_configured_parameters() {
    let mut config = tokio_postgres::config::Config::new();
    config.host("h").port(1).user("alice").dbname("db1").application_name("app").options("-c x=1");
    let mut core = Core::new(&sqlahydrate::sio::ConnConfig::from_config(&config).unwrap());
    let bytes = core.take_out();
    let len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    assert_eq!(len, bytes.len());
    assert_eq!(&bytes[4..8], &[0, 3, 0, 0]);
    let body = &bytes[8..bytes.len() - 2];
    let parts: Vec<&str> = std::str::from_utf8(body).unwrap().split('\0').collect();
    assert_eq!(
        parts,
        ["client_encoding", "UTF8", "user", "alice", "database", "db1", "options", "-c x=1", "application_name", "app"]
    );
    assert_eq!(&bytes[bytes.len() - 2..], &[0, 0]);
    assert!(!core.has_out());
    assert!(!core.is_ready());
}

#[test]
fn config_without_user_or_host_is_refused() {
    let config = tokio_postgres::config::Config::new();
    assert_eq!(sqlahydrate::sio::ConnConfig::from_config(&config).err().as_deref(), Some("connect: user missing"));
    let mut config = tokio_postgres::config::Config::new();
    config.user("u");
    assert_eq!(sqlahydrate::sio::ConnConfig::from_config(&config).err().as_deref(), Some("connect: host missing"));
}

// -- authentication ------------------------------------------------------------------------------

#[test]
fn trust_startup_reaches_ready() {
    let (client, _) = core("u", None);
    assert!(!client.core().borrow().is_ready());
    let g = be::greeting();
    // Byte by byte: still ends ready, and nothing is sent.
    for b in &g {
        assert!(!client.core().borrow().is_ready());
        feed(&client, std::slice::from_ref(b));
    }
    assert!(client.core().borrow().is_ready());
    assert!(out(&client).is_empty());
}

#[test]
fn cleartext_password_is_sent_as_a_password_message() {
    let (client, _) = core("alice", Some("s3cret"));
    feed(&client, &be::auth_cleartext());
    assert_eq!(out(&client), be::msg(b'p', b"s3cret\0").to_vec());
    feed(&client, &be::greeting());
    assert!(client.core().borrow().is_ready());
}

#[test]
fn md5_password_is_hashed_with_user_and_salt() {
    let (client, _) = core("alice", Some("s3cret"));
    feed(&client, &be::auth_md5([1, 2, 3, 4]));
    // md5(md5(password + user) hex + salt), "md5" prefixed; independent vector from hashlib.
    assert_eq!(out(&client), be::msg(b'p', b"md5b79948bbeb35dee03ab8fe15a839030b\0"));
    feed(&client, &be::greeting());
    assert!(client.core().borrow().is_ready());
}

#[test]
fn password_requests_without_a_password_fail_cleanly() {
    for request in [be::auth_cleartext(), be::auth_md5([9, 9, 9, 9]), be::auth_sasl(&["SCRAM-SHA-256"])] {
        let (client, _) = core("u", None);
        feed(&client, &request);
        assert_eq!(failure_detail(&client), "authentication error: password missing");
        assert!(out(&client).is_empty(), "nothing may be sent after a failed auth");
        assert!(!client.core().borrow().is_ready());
    }
}

#[test]
fn sasl_without_scram_sha_256_is_unsupported() {
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::auth_sasl(&["SCRAM-SHA-256-PLUS"]));
    assert_eq!(failure_detail(&client), "authentication error: unsupported SASL mechanism");
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::auth_sasl(&[]));
    assert_eq!(failure_detail(&client), "authentication error: unsupported SASL mechanism");
}

#[test]
fn sasl_initial_response_names_the_mechanism_and_carries_a_client_first_message() {
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::auth_sasl(&["SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"]));
    let sent = split_frontend(&out(&client));
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, b'p');
    let body = &sent[0].1;
    assert!(body.starts_with(b"SCRAM-SHA-256\0"));
    let len = i32::from_be_bytes(body[14..18].try_into().unwrap()) as usize;
    let first = std::str::from_utf8(&body[18..]).unwrap();
    assert_eq!(first.len(), len);
    assert!(first.starts_with("n,,n=,r="), "{first}");
}

#[test]
fn sasl_messages_out_of_order_are_unexpected() {
    for message in [be::auth_sasl_continue(b"r=x,s=eA==,i=4096"), be::auth_sasl_final(b"v=abc")] {
        let (client, _) = core("u", Some("p"));
        feed(&client, &message);
        assert_eq!(failure_detail(&client), "unexpected message from server");
    }
}

#[test]
fn bad_scram_challenges_fail_authentication_without_panicking() {
    for challenge in [&b""[..], b"garbage", b"r=,s=,i=", b"r=wrongnonce,s=eA==,i=4096", b"r=x,s=!!!,i=4096", b"i=1"] {
        let (client, _) = core("u", Some("p"));
        feed(&client, &be::auth_sasl(&["SCRAM-SHA-256"]));
        out(&client);
        feed(&client, &be::auth_sasl_continue(challenge));
        let d = failure_detail(&client);
        assert!(d.starts_with("authentication error: "), "{challenge:?}: {d}");
    }
    // A bad server signature after a (here impossible to complete) exchange: final without continue.
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::auth_sasl(&["SCRAM-SHA-256"]));
    feed(&client, &be::auth_sasl_final(b"v=AAAA"));
    assert!(failure_detail(&client).starts_with("authentication error: "));
    // Two continues in a row.
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::auth_sasl(&["SCRAM-SHA-256"]));
    feed(&client, &be::auth_sasl_continue(b"garbage"));
    feed(&client, &be::auth_sasl_continue(b"garbage"));
    assert!(failure_detail(&client).starts_with("authentication error: "));
}

#[test]
fn error_response_during_startup_fails_the_connection() {
    let (client, _) = core("u", Some("p"));
    feed(&client, &be::error("FATAL", "28P01", "password authentication failed for user \"u\"", None, None));
    assert_eq!(failure_detail(&client), "db error: FATAL: password authentication failed for user \"u\"");
    let e = client.core().borrow().failure().cloned().unwrap();
    assert_eq!(e.code().unwrap().code(), "28P01");
    assert!(!e.is_closed());
}

#[test]
fn unexpected_messages_during_startup_fail_the_connection() {
    for m in [
        be::data_row(&[Some(b"x")]),
        be::command_complete("SELECT 1"),
        be::parse_complete(),
        be::row_desc(&[("a", 25)]),
        be::notification(1, "c", "p"),
    ] {
        let (client, _) = core("u", None);
        feed(&client, &be::auth_ok());
        feed(&client, &m);
        assert_eq!(failure_detail(&client), "unexpected message from server", "tag {}", m[0] as char);
    }
}

#[test]
fn a_failed_core_ignores_everything_after() {
    let (client, _) = core("u", None);
    feed(&client, &be::error("FATAL", "08006", "gone", None, None));
    let first = failure_detail(&client);
    feed(&client, &be::greeting());
    feed(&client, b"\xff\xff\xff\xff\xff\xff\xff\xff");
    assert_eq!(failure_detail(&client), first);
    assert!(!client.core().borrow().is_ready());
    client.core().borrow_mut().terminate();
    assert!(out(&client).is_empty());
    client.core().borrow_mut().on_eof();
    assert_eq!(failure_detail(&client), first, "the first failure is kept");
}

#[test]
fn unknown_tag_and_bad_length_are_protocol_errors() {
    for bytes in [vec![b'?', 0, 0, 0, 4], vec![b'Z', 0, 0, 0, 2, 0], vec![b'Z', 0, 0, 0, 6, b'I', b'I'], vec![b'D', 0, 0, 0, 3]] {
        let (client, _) = core("u", None);
        feed(&client, &bytes);
        let d = failure_detail(&client);
        assert!(d.starts_with("error parsing response from server: "), "{bytes:?}: {d}");
    }
}

#[test]
fn a_header_promising_more_than_arrives_waits_then_eof_fails() {
    let (client, _) = core("u", None);
    feed(&client, &[b'D', 0x3f, 0xff, 0xff, 0xff, 1, 2, 3]);
    assert!(client.core().borrow().failure().is_none());
    client.core().borrow_mut().on_eof();
    assert_eq!(failure_detail(&client), "connection closed");
}

#[test]
fn a_declared_length_beyond_the_protocol_limit_is_rejected_at_the_header() {
    for length in [0x4000_0000u32, 0x7fff_ffff, 0xff00_0000, u32::MAX] {
        let (client, _) = core("u", None);
        let mut header = vec![b'D'];
        header.extend_from_slice(&length.to_be_bytes());
        feed(&client, &header);
        assert_eq!(
            failure_detail(&client),
            format!("error parsing response from server: message length {length} exceeds the protocol limit")
        );
    }
}

#[test]
fn the_largest_legal_length_is_still_accepted_as_a_header() {
    let (client, _) = core("u", None);
    feed(&client, &[b'D', 0x3f, 0xff, 0xff, 0xff]);
    assert!(client.core().borrow().failure().is_none());
}

// -- require_auth ------------------------------------------------------------------------------------------

use sqlahydrate::sio::{AuthMethod, AuthPolicy};

fn core_requiring(user: &str, password: Option<&str>, require_auth: &str) -> Client {
    let mut config = scripted_config(user, password);
    config.require_auth = AuthPolicy::parse(require_auth).unwrap();
    let mut core = Core::new(&config);
    core.take_out();
    Client::new(core)
}

/// What a server sends to start each method (`none` is AuthenticationOk, answered by the
/// rest of the greeting).
fn request_for(method: AuthMethod) -> Vec<u8> {
    match method {
        AuthMethod::None => be::auth_ok(),
        AuthMethod::Password => be::auth_cleartext(),
        AuthMethod::Md5 => be::auth_md5([1, 2, 3, 4]),
        AuthMethod::ScramSha256 => be::auth_sasl(&["SCRAM-SHA-256"]),
    }
}

const METHODS: [AuthMethod; 4] = [AuthMethod::None, AuthMethod::Password, AuthMethod::Md5, AuthMethod::ScramSha256];

fn name_of(method: AuthMethod) -> &'static str {
    match method {
        AuthMethod::None => "none",
        AuthMethod::Password => "password",
        AuthMethod::Md5 => "md5",
        AuthMethod::ScramSha256 => "scram-sha-256",
    }
}

#[test]
fn require_auth_values_parse_as_libpq_reads_them() {
    let accepts = |value: &str| -> Vec<&'static str> {
        let policy = AuthPolicy::parse(value).unwrap_or_else(|e| panic!("{value:?}: {e}"));
        METHODS.into_iter().filter(|m| policy.allows(*m)).map(name_of).collect()
    };
    assert_eq!(accepts(""), ["none", "password", "md5", "scram-sha-256"]);
    assert_eq!(accepts("  "), ["none", "password", "md5", "scram-sha-256"]);
    assert_eq!(accepts("scram-sha-256"), ["scram-sha-256"]);
    assert_eq!(accepts("password"), ["password"]);
    assert_eq!(accepts("md5,scram-sha-256"), ["md5", "scram-sha-256"]);
    assert_eq!(accepts(" none , password "), ["none", "password"]);
    assert_eq!(accepts("none"), ["none"]);
    // A negated list is everything else, `none` included.
    assert_eq!(accepts("!password"), ["none", "md5", "scram-sha-256"]);
    assert_eq!(accepts("!none"), ["password", "md5", "scram-sha-256"]);
    assert_eq!(accepts("!password,!md5"), ["none", "scram-sha-256"]);
    // libpq's other names are valid; the engine implements none of them.
    assert_eq!(accepts("gss,scram-sha-256"), ["scram-sha-256"]);
    assert_eq!(accepts("gss"), Vec::<&str>::new());
    assert_eq!(accepts("!gss,!sspi,!oauth"), ["none", "password", "md5", "scram-sha-256"]);
    for (bad, why) in [
        ("kerberos", "invalid require_auth method"),
        ("scram", "invalid require_auth method"),
        ("SCRAM-SHA-256", "invalid require_auth method"),
        ("password,", "invalid require_auth method"),
        (",password", "invalid require_auth method"),
        ("password,password", "specified more than once"),
        ("password,!password", "specified more than once"),
        ("password,!md5", "cannot mix"),
        ("!password,md5", "cannot mix"),
        ("!", "invalid require_auth method"),
    ] {
        let e = AuthPolicy::parse(bad).err().unwrap_or_else(|| panic!("{bad:?} parsed"));
        assert!(e.starts_with("connect: ") && e.contains(why), "{bad:?}: {e}");
    }
}

#[test]
fn require_auth_lets_the_listed_method_through_and_sends_the_usual_reply() {
    for method in METHODS {
        for policy in [
            name_of(method).to_string(),
            format!("{},gss", name_of(method)),
            METHODS.map(name_of).join(","),
            // everything but the other three is the method alone
            METHODS.iter().filter(|m| **m != method).map(|m| format!("!{}", name_of(*m))).collect::<Vec<_>>().join(","),
        ] {
            let client = core_requiring("alice", Some("s3cret"), &policy);
            feed(&client, &request_for(method));
            assert!(client.core().borrow().failure().is_none(), "{policy}: {method:?}");
            let sent = out(&client);
            match method {
                AuthMethod::None => assert!(sent.is_empty()),
                AuthMethod::Password => assert_eq!(sent, be::msg(b'p', b"s3cret\0")),
                AuthMethod::Md5 => assert_eq!(sent, be::msg(b'p', b"md5b79948bbeb35dee03ab8fe15a839030b\0")),
                AuthMethod::ScramSha256 => assert!(sent.starts_with(&[b'p']) && sent.windows(13).any(|w| w == b"SCRAM-SHA-256"), "{sent:?}"),
            }
            if method != AuthMethod::ScramSha256 {
                feed(&client, &be::greeting());
                assert!(client.core().borrow().is_ready(), "{policy}: {method:?}");
            }
        }
    }
}

#[test]
fn require_auth_refuses_a_method_it_does_not_list_before_sending_anything() {
    for offered in METHODS {
        for allowed in METHODS.into_iter().filter(|m| *m != offered) {
            for policy in [name_of(allowed).to_string(), format!("!{}", name_of(offered))] {
                // fed whole, then one byte at a time
                for bytewise in [false, true] {
                    let client = core_requiring("alice", Some("s3cret"), &policy);
                    let request = request_for(offered);
                    if bytewise {
                        for b in &request {
                            feed(&client, std::slice::from_ref(b));
                        }
                    } else {
                        feed(&client, &request);
                    }
                    let failure = client.core().borrow().failure().cloned().unwrap_or_else(|| panic!("{policy}: {offered:?} got through"));
                    assert!(failure.code().is_none(), "not a server error: no SQLSTATE");
                    assert!(failure.as_db_error().is_none());
                    let detail = failure.detail();
                    assert!(detail.starts_with("authentication error: "), "{detail}");
                    assert!(detail.contains(name_of(offered)), "names what the server offered: {detail}");
                    assert!(detail.contains(&format!("require_auth={policy}")), "names what was required: {detail}");
                    assert!(detail.contains("nothing was sent"), "{detail}");
                    let sent = out(&client);
                    assert!(sent.is_empty(), "{policy}: {offered:?} sent {sent:?}");
                    // The rest of the server's script changes nothing, and neither does terminate.
                    feed(&client, &be::greeting());
                    client.core().borrow_mut().terminate();
                    assert!(out(&client).is_empty());
                    assert!(!client.core().borrow().is_ready());
                    assert_eq!(client.core().borrow().failure().unwrap().detail(), detail);
                }
            }
        }
    }
}

#[test]
fn require_auth_scram_stops_a_server_that_asks_for_a_weaker_method_or_none() {
    for request in [be::auth_cleartext(), be::auth_md5([9, 9, 9, 9]), be::auth_ok()] {
        let client = core_requiring("alice", Some("hunter2-the-password"), "scram-sha-256");
        feed(&client, &request);
        feed(&client, &be::greeting());
        assert!(!client.core().borrow().is_ready());
        let detail = failure_detail(&client);
        assert!(detail.contains("accepts only: scram-sha-256"), "{detail}");
        let wire = out(&client);
        assert!(!wire.windows(8).any(|w| w == b"hunter2-"), "the password reached the wire");
        assert!(wire.is_empty());
    }
}

#[test]
fn require_auth_none_accepts_a_server_without_authentication_and_refuses_one_that_asks() {
    let client = core_requiring("u", None, "none");
    feed(&client, &be::greeting());
    assert!(client.core().borrow().is_ready());
    for request in [be::auth_cleartext(), be::auth_md5([1, 1, 1, 1]), be::auth_sasl(&["SCRAM-SHA-256"])] {
        let client = core_requiring("u", Some("p"), "none");
        feed(&client, &request);
        assert!(client.core().borrow().failure().unwrap().detail().contains("accepts only: none"));
        assert!(out(&client).is_empty());
    }
}

#[test]
fn require_auth_without_a_password_still_reports_the_policy_first() {
    // No password configured: the refusal is about the method, not "password missing".
    let client = core_requiring("u", None, "scram-sha-256");
    feed(&client, &be::auth_cleartext());
    assert!(failure_detail(&client).contains("require_auth=scram-sha-256"));
}

#[test]
fn a_scram_exchange_the_server_does_not_finish_is_never_authenticated() {
    // AuthenticationOk straight after the client's first message: the server never sent its
    // signature. Refused whatever require_auth says.
    for policy in ["", "scram-sha-256", "scram-sha-256,none", "!password"] {
        let client = core_requiring("u", Some("p"), policy);
        feed(&client, &be::auth_sasl(&["SCRAM-SHA-256"]));
        out(&client);
        feed(&client, &be::greeting());
        assert!(!client.core().borrow().is_ready(), "{policy:?}");
        assert!(failure_detail(&client).contains("before finishing the scram-sha-256 exchange"), "{policy:?}");
    }
}

#[test]
fn require_auth_does_not_change_what_a_refused_server_error_looks_like() {
    // The server's own ErrorResponse still carries its SQLSTATE under a policy.
    let client = core_requiring("u", Some("p"), "scram-sha-256");
    feed(&client, &be::error("FATAL", "28000", "no pg_hba.conf entry for host", None, None));
    assert_eq!(client.core().borrow().failure().unwrap().code().unwrap().code(), "28000");
}

// -- request kinds -------------------------------------------------------------------------------------

fn pending<T>(poll: std::task::Poll<T>) -> bool {
    poll.is_pending()
}

#[test]
fn prepare_request_and_reply() {
    let client = ready_client();
    let mut fut = Box::pin(client.prepare("select $1, 1"));
    assert!(pending(poll_once(&mut fut)));
    let sent = split_frontend(&out(&client));
    assert_eq!(tags(&sent), "PDS");
    assert!(sent[0].1.starts_with(b"s0\0select $1, 1\0"));
    assert!(sent[1].1.starts_with(b"Ss0\0"));
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(&[25]));
    reply.extend(be::row_desc(&[("?column?", 23)]));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let st = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.unwrap(),
        _ => panic!("must be ready"),
    };
    assert_eq!(st.params(), &[Type::TEXT]);
    assert_eq!(st.columns()[0].name(), "?column?");
    assert_eq!(st.columns()[0].type_(), &Type::INT4);
}

#[test]
fn nodata_gives_a_statement_without_columns() {
    let client = ready_client();
    let mut fut = Box::pin(client.prepare("set x = 1"));
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(&[]));
    reply.extend(be::no_data());
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let st = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.unwrap(),
        _ => panic!(),
    };
    assert!(st.columns().is_empty() && st.params().is_empty());
}

#[test]
fn error_before_parse_complete_fails_the_prepare_and_leaves_core_ready() {
    let client = ready_client();
    let mut fut = Box::pin(client.prepare("selec"));
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    feed(&client, &be::error("ERROR", "42601", "syntax error", Some("d"), Some("h")));
    assert!(pending(poll_once(&mut fut)), "the request is not over until ReadyForQuery");
    feed(&client, &be::ready(b'I'));
    let e = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.err().unwrap(),
        _ => panic!(),
    };
    assert_eq!(e.detail(), "db error: ERROR: syntax error\nDETAIL: d\nHINT: h");
    assert!(client.core().borrow().is_ready());
}

#[test]
fn only_the_first_error_of_a_request_is_kept() {
    let client = ready_client();
    let mut fut = Box::pin(client.batch_execute("x"));
    assert!(pending(poll_once(&mut fut)));
    feed(&client, &be::error("ERROR", "11111", "first", None, None));
    feed(&client, &be::error("ERROR", "22222", "second", None, None));
    feed(&client, &be::ready(b'I'));
    let e = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.err().unwrap(),
        _ => panic!(),
    };
    assert_eq!(e.code().unwrap().code(), "11111");
}

fn prepared(client: &Client, ncols: usize) -> sqlahydrate::sio::Statement {
    let mut fut = Box::pin(client.prepare("select"));
    assert!(pending(poll_once(&mut fut)));
    out(client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(&[]));
    let names: Vec<String> = (0..ncols).map(|i| format!("c{i}")).collect();
    let fields: Vec<(&str, u32)> = names.iter().map(|n| (n.as_str(), 25u32)).collect();
    reply.extend(be::row_desc(&fields));
    reply.extend(be::ready(b'I'));
    feed(client, &reply);
    match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.unwrap(),
        _ => panic!(),
    }
}

async fn collect(client: &Client, st: &sqlahydrate::sio::Statement) -> Result<(Vec<Vec<Option<Vec<u8>>>>, Option<u64>), String> {
    let stream = client.query_raw(st, std::iter::empty()).await.map_err(|e| e.detail())?;
    let mut stream = Box::pin(stream);
    let mut rows = vec![];
    while let Some(r) = stream.next().await {
        match r {
            Ok(row) => rows.push(raw_row(&row)),
            Err(e) => return Err(e.detail()),
        }
    }
    Ok((rows, stream.rows_affected()))
}

fn run_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = Box::pin(fut);
    match poll_once(&mut fut) {
        std::task::Poll::Ready(v) => v,
        std::task::Poll::Pending => panic!("future still pending"),
    }
}

use std::future::Future;

#[test]
fn execute_request_and_rows() {
    let client = ready_client();
    let st = prepared(&client, 2);
    let c = client.clone();
    let mut fut = Box::pin(async move { collect(&c, &st).await });
    assert!(pending(poll_once(&mut fut)));
    assert_eq!(tags(&split_frontend(&out(&client))), "BES");
    let mut reply = be::bind_complete();
    reply.extend(be::data_row(&[Some(b"a"), None]));
    reply.extend(be::data_row(&[Some(b""), Some(b"zz")]));
    reply.extend(be::command_complete("SELECT 2"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (rows, affected) = run_ready_from(&mut fut).unwrap();
    assert_eq!(rows, vec![vec![Some(b"a".to_vec()), None], vec![Some(vec![]), Some(b"zz".to_vec())]]);
    assert_eq!(affected, Some(2));
}

fn run_ready_from<F: Future + Unpin>(fut: &mut F) -> F::Output {
    match poll_once(fut) {
        std::task::Poll::Ready(v) => v,
        _ => panic!("still pending"),
    }
}

#[test]
fn command_tag_without_a_count_is_zero_and_garbage_tag_is_zero() {
    for (tag, expected) in [("CREATE TABLE", 0), ("INSERT 0 7", 7), ("UPDATE 3", 3), ("SELECT", 0), ("", 0), ("COPY 12", 12), ("X -1", 0)] {
        let client = ready_client();
        let st = prepared(&client, 0);
        let c = client.clone();
        let mut fut = Box::pin(async move { collect(&c, &st).await });
        assert!(pending(poll_once(&mut fut)));
        out(&client);
        let mut reply = be::bind_complete();
        reply.extend(be::command_complete(tag));
        reply.extend(be::ready(b'I'));
        feed(&client, &reply);
        let (_, affected) = run_ready_from(&mut fut).unwrap();
        assert_eq!(affected, Some(expected), "tag {tag:?}");
    }
}

#[test]
fn a_data_row_with_the_wrong_cell_count_fails_the_statement_not_the_process() {
    // Regression: a DataRow with fewer cells than the statement's columns made
    // `Row::get_raw` index out of bounds (a panic: an abort across the C ABI).
    for cells in [0usize, 1, 3] {
        let client = ready_client();
        let st = prepared(&client, 2);
        let c = client.clone();
        let mut fut = Box::pin(async move { collect(&c, &st).await });
        assert!(pending(poll_once(&mut fut)));
        out(&client);
        let mut reply = be::bind_complete();
        let row: Vec<Option<&[u8]>> = (0..cells).map(|_| Some(&b"x"[..])).collect();
        reply.extend(be::data_row(&row));
        reply.extend(be::command_complete("SELECT 1"));
        reply.extend(be::ready(b'I'));
        feed(&client, &reply);
        let e = run_ready_from(&mut fut).unwrap_err();
        assert!(e.starts_with("error parsing response from server: "), "{cells}: {e}");
        assert!(client.core().borrow().is_ready(), "the connection stays in sync");
    }
}

#[test]
fn a_truncated_data_row_body_fails_the_statement() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let c = client.clone();
    let mut fut = Box::pin(async move { collect(&c, &st).await });
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::bind_complete();
    // one cell, length says 100, 2 bytes follow
    let mut body = 1i16.to_be_bytes().to_vec();
    body.extend_from_slice(&100i32.to_be_bytes());
    body.extend_from_slice(b"ab");
    reply.extend(be::msg(b'D', &body));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let e = run_ready_from(&mut fut).unwrap_err();
    assert!(e.starts_with("error parsing response from server: "), "{e}");
}

#[test]
fn error_in_the_middle_of_rows_delivers_the_rows_then_the_error() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let c = client.clone();
    let rows_seen = std::rc::Rc::new(std::cell::Cell::new(0));
    let seen = rows_seen.clone();
    let mut fut = Box::pin(async move {
        let stream = c.query_raw(&st, std::iter::empty()).await.unwrap();
        let mut stream = Box::pin(stream);
        let mut last = None;
        while let Some(r) = stream.next().await {
            match r {
                Ok(_) => seen.set(seen.get() + 1),
                Err(e) => last = Some(e.detail()),
            }
        }
        last
    });
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(be::data_row(&[Some(b"1")]));
    reply.extend(be::data_row(&[Some(b"2")]));
    reply.extend(be::error("ERROR", "22012", "division by zero", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert_eq!(run_ready_from(&mut fut).as_deref(), Some("db error: ERROR: division by zero"));
    assert_eq!(rows_seen.get(), 2);
}

#[test]
fn stray_messages_with_nothing_in_flight_are_ignored_and_a_fatal_one_fails_the_core() {
    let client = ready_client();
    feed(&client, &be::ready(b'I'));
    feed(&client, &be::data_row(&[Some(b"x")]));
    feed(&client, &be::command_complete("SELECT 1"));
    feed(&client, &be::notice("hi"));
    feed(&client, &be::parameter_status("TimeZone", "UTC"));
    feed(&client, &be::notification(1, "c", "p"));
    assert!(client.core().borrow().is_ready());
    feed(&client, &be::error("FATAL", "57P01", "terminating connection due to administrator command", None, None));
    assert_eq!(failure_detail(&client), "db error: FATAL: terminating connection due to administrator command");
    assert!(!client.core().borrow().is_ready());
}

#[test]
fn closers_are_batched_into_one_sync_and_their_ready_for_query_is_discarded() {
    let client = ready_client();
    let a = prepared(&client, 1);
    let b = prepared(&client, 1);
    drop(a);
    drop(b);
    let mut fut = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut fut)));
    let sent = split_frontend(&out(&client));
    assert_eq!(tags(&sent), "CCSQ");
    assert_eq!(sent[0].1, b"Ss0\0");
    assert_eq!(sent[1].1, b"Ss1\0");
    // The closers' reply (CloseComplete x2, ReadyForQuery) must not complete the query.
    let mut reply = be::close_complete();
    reply.extend(be::close_complete());
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(run_ready(async {}) == ());
    assert!(matches!(poll_once(&mut fut), std::task::Poll::Ready(Ok(()))));
}

#[test]
fn an_error_closing_a_statement_is_swallowed() {
    let client = ready_client();
    let a = prepared(&client, 1);
    drop(a);
    let mut fut = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::error("ERROR", "26000", "prepared statement does not exist", None, None);
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut fut), std::task::Poll::Ready(Ok(()))));
}

#[test]
fn eof_fails_every_queued_request_once_and_later_requests_too() {
    let client = ready_client();
    let c1 = client.clone();
    let c2 = client.clone();
    let mut fut = Box::pin(futures_util::future::join(c1.batch_execute("a"), c2.prepare("b")));
    assert!(pending(poll_once(&mut fut)));
    client.core().borrow_mut().on_eof();
    match poll_once(&mut fut) {
        std::task::Poll::Ready((a, b)) => {
            assert!(a.unwrap_err().is_closed());
            assert!(b.err().unwrap().is_closed());
        }
        _ => panic!("EOF must resolve every request"),
    }
    let mut later = Box::pin(client.batch_execute("c"));
    assert!(matches!(poll_once(&mut later), std::task::Poll::Ready(Err(e)) if e.is_closed()));
}

#[test]
fn text_type_lookup_sequences_for_enum_and_domain_and_missing() {
    // Unknown param oid 70001: pg_type says enum, then pg_enum lists the labels.
    let client = ready_client();
    let mut fut = Box::pin(client.prepare("select $1"));
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(&[70001]));
    reply.extend(be::no_data());
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    let q = split_frontend(&out(&client));
    assert_eq!(tags(&q), "Q");
    assert!(String::from_utf8_lossy(&q[0].1).contains("WHERE t.oid OPERATOR(pg_catalog.=) 70001"));
    let mut reply = be::row_desc(&[("typname", 25), ("typtype", 18), ("typelem", 26), ("rngsubtype", 26), ("typbasetype", 26), ("nspname", 19), ("typrelid", 26)]);
    reply.extend(be::data_row(&[Some(b"mood"), Some(b"e"), Some(b"0"), None, Some(b"0"), Some(b"public"), Some(b"0")]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    let q = split_frontend(&out(&client));
    assert_eq!(tags(&q), "Q");
    assert!(String::from_utf8_lossy(&q[0].1).contains("pg_enum"));
    let mut reply = be::row_desc(&[("enumlabel", 19)]);
    reply.extend(be::data_row(&[Some(b"a")]));
    reply.extend(be::data_row(&[Some(b"b")]));
    reply.extend(be::command_complete("SELECT 2"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let st = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.unwrap(),
        _ => panic!(),
    };
    assert_eq!(st.params()[0].name(), "mood");
    assert_eq!(st.params()[0].schema(), "public");
    assert!(matches!(st.params()[0].kind(), sqlahydrate::sio::Kind::Enum(l) if l == &["a", "b"]));

    // Unknown oid 70003 has no pg_type row: unexpected message from server.
    let mut fut = Box::pin(client.prepare("select $1"));
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(&[70003]));
    reply.extend(be::no_data());
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    out(&client);
    let mut reply = be::row_desc(&[("typname", 25)]);
    reply.extend(be::command_complete("SELECT 0"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let e = match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.err().unwrap(),
        _ => panic!(),
    };
    assert_eq!(e.detail(), "unexpected message from server");
    assert!(client.core().borrow().is_ready());
}

#[test]
fn simple_query_with_results_empty_query_and_noise() {
    let client = ready_client();
    let mut fut = Box::pin(client.batch_execute("select 1; ; select 2"));
    assert!(pending(poll_once(&mut fut)));
    assert_eq!(tags(&split_frontend(&out(&client))), "Q");
    let mut reply = be::notice("n1");
    reply.extend(be::row_desc(&[("a", 25)]));
    reply.extend(be::data_row(&[Some(b"x")]));
    reply.extend(be::parameter_status("TimeZone", "UTC"));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::empty_query());
    reply.extend(be::command_complete("SELECT 0"));
    reply.extend(be::notification(2, "ch", ""));
    reply.extend(be::ready(b'T'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut fut), std::task::Poll::Ready(Ok(()))));
    assert!(client.core().borrow().is_ready());
}

// -- pipelines: several statements, one Sync ------------------------------------------------------

use sqlahydrate::sio::{Pipeline, ToSql};

fn prepared_params(client: &Client, params: &[u32], ncols: usize) -> sqlahydrate::sio::Statement {
    let mut fut = Box::pin(client.prepare("select"));
    assert!(pending(poll_once(&mut fut)));
    out(client);
    let mut reply = be::parse_complete();
    reply.extend(be::param_desc(params));
    let names: Vec<String> = (0..ncols).map(|i| format!("c{i}")).collect();
    let fields: Vec<(&str, u32)> = names.iter().map(|n| (n.as_str(), 25u32)).collect();
    reply.extend(be::row_desc(&fields));
    reply.extend(be::ready(b'I'));
    feed(client, &reply);
    match poll_once(&mut fut) {
        std::task::Poll::Ready(r) => r.unwrap(),
        _ => panic!(),
    }
}

/// What a pipeline's statement ended with: its rows and affected count, or its
/// error text (and whether it was a skipped statement).
#[derive(Debug, PartialEq)]
enum Outcome {
    Done(Vec<Vec<Option<Vec<u8>>>>, Option<u64>),
    Failed(String),
    Skipped,
}

async fn drain(mut pipeline: Pipeline) -> (Vec<Outcome>, Result<(), String>) {
    let mut outcomes = Vec::new();
    for stream in pipeline.statements() {
        let mut rows = vec![];
        let mut failure = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(row) => rows.push(raw_row(&row)),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
        outcomes.push(match failure {
            Some(e) if e.is_aborted() => Outcome::Skipped,
            Some(e) => Outcome::Failed(e.detail()),
            None => Outcome::Done(rows, stream.rows_affected()),
        });
    }
    let sync = pipeline.finished().await.map_err(|e| e.detail());
    (outcomes, sync)
}

fn start(client: &Client, items: &[(&sqlahydrate::sio::Statement, &[&(dyn ToSql + Sync)])]) -> Pipeline {
    match client.query_pipeline(items) {
        Ok(pipeline) => pipeline,
        Err((i, e)) => panic!("statement {i} did not encode: {}", e.detail()),
    }
}

fn row(cells: &[&[u8]]) -> Vec<u8> {
    let cells: Vec<Option<&[u8]>> = cells.iter().map(|c| Some(*c)).collect();
    be::data_row(&cells)
}

#[test]
fn a_pipeline_sends_every_bind_and_execute_then_one_sync() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none), (&st, none)]);
    let sent = split_frontend(&out(&client));
    assert_eq!(tags(&sent), "BEBEBES");
    assert!(sent[0].1.starts_with(b"\0s0\0"), "unnamed portal, the prepared statement's name");
    drop(pipeline);
}

#[test]
fn replies_are_matched_to_statements_in_order_and_the_sync_closes_the_pipeline() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    assert!(pending(poll_once(&mut fut)));
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(row(&[b"b"]));
    reply.extend(be::command_complete("SELECT 2"));
    reply.extend(be::bind_complete());
    reply.extend(be::command_complete("UPDATE 7"));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)), "the last statement has not answered");
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"z"]));
    reply.extend(be::command_complete("SELECT 1"));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)), "every statement is done but the Sync is unanswered");
    feed(&client, &be::ready(b'I'));
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(
        outcomes,
        vec![
            Outcome::Done(vec![vec![Some(b"a".to_vec())], vec![Some(b"b".to_vec())]], Some(2)),
            Outcome::Done(vec![], Some(7)),
            Outcome::Done(vec![vec![Some(b"z".to_vec())]], Some(1)),
        ]
    );
    assert_eq!(sync, Ok(()));
    assert!(client.core().borrow().is_ready());
}

#[test]
fn byte_at_a_time_gives_the_same_outcomes() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::bind_complete());
    reply.extend(be::error("ERROR", "23505", "duplicate", None, None));
    reply.extend(be::ready(b'E'));
    for b in &reply {
        assert!(pending(poll_once(&mut fut)) || client.core().borrow().is_ready());
        feed(&client, std::slice::from_ref(b));
    }
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes[0], Outcome::Done(vec![vec![Some(b"a".to_vec())]], Some(1)));
    assert!(matches!(&outcomes[1], Outcome::Failed(m) if m.contains("duplicate")), "{outcomes:?}");
    assert_eq!(sync, Ok(()));
}

#[test]
fn the_first_error_skips_the_rest_until_the_sync() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none), (&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    // The server answers statement 0, fails statement 1 and says nothing for 2 and 3.
    let mut reply = be::bind_complete();
    reply.extend(be::command_complete("SELECT 0"));
    reply.extend(be::error("ERROR", "22012", "division by zero", None, None));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)), "the Sync is still unanswered");
    feed(&client, &be::ready(b'I'));
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes[0], Outcome::Done(vec![], Some(0)));
    assert_eq!(outcomes[1], Outcome::Failed("db error: ERROR: division by zero".into()));
    assert_eq!(outcomes[2], Outcome::Skipped);
    assert_eq!(outcomes[3], Outcome::Skipped);
    assert_eq!(sync, Ok(()));
    // In sync: the next request is answered by its own reply.
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut next), std::task::Poll::Ready(Ok(()))));
}

#[test]
fn an_error_after_rows_replaces_that_statements_result() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(be::error("ERROR", "22012", "boom", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (outcomes, _) = run_ready_from(&mut fut);
    assert!(matches!(&outcomes[0], Outcome::Failed(m) if m.contains("boom")), "{outcomes:?}");
    assert_eq!(outcomes[1], Outcome::Skipped);
}

#[test]
fn a_failing_commit_at_the_sync_is_the_pipelines_error_not_a_statements() {
    // Every statement answered; the implicit transaction's commit then fails (a
    // deferred constraint): the ErrorResponse arrives between the last
    // CommandComplete and ReadyForQuery.
    let client = ready_client();
    let st = prepared(&client, 0);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(be::command_complete("INSERT 0 1"));
    reply.extend(be::bind_complete());
    reply.extend(be::command_complete("INSERT 0 1"));
    reply.extend(be::error("ERROR", "23505", "deferred", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes, vec![Outcome::Done(vec![], Some(1)), Outcome::Done(vec![], Some(1))]);
    assert!(sync.unwrap_err().contains("deferred"));
    assert!(client.core().borrow().is_ready());
}

#[test]
fn an_empty_query_ends_its_statement() {
    let client = ready_client();
    let st = prepared(&client, 0);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(be::empty_query());
    reply.extend(be::bind_complete());
    reply.extend(be::command_complete("SELECT 0"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes, vec![Outcome::Done(vec![], Some(0)), Outcome::Done(vec![], Some(0))]);
    assert_eq!(sync, Ok(()));
}

#[test]
fn eof_keeps_the_answered_statements_and_fails_the_rest() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none), (&st, none)]);
    let mut fut = Box::pin(drain(pipeline));
    out(&client);
    let mut reply = be::bind_complete();
    reply.extend(row(&[b"a"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::bind_complete());
    reply.extend(row(&[b"half"]));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut fut)));
    client.core().borrow_mut().on_eof();
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes[0], Outcome::Done(vec![vec![Some(b"a".to_vec())]], Some(1)));
    assert_eq!(outcomes[1], Outcome::Failed("connection closed".into()));
    assert_eq!(outcomes[2], Outcome::Failed("connection closed".into()));
    assert_eq!(sync, Err("connection closed".into()));
    assert!(client.core().borrow().failure().is_some());
    // A pipeline on a failed connection is refused, nothing is queued.
    let st2 = st.clone();
    match client.query_pipeline(&[(&st2, none)]) {
        Err((0, e)) => assert!(e.is_closed()),
        _ => panic!("a failed connection must refuse a pipeline"),
    }
    assert!(!client.core().borrow().has_out());
}

#[test]
fn a_statement_that_cannot_be_bound_fails_the_call_before_anything_is_sent() {
    let client = ready_client();
    let ok = prepared_params(&client, &[23], 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let one: &[&(dyn ToSql + Sync)] = &[&1i32];
    let wrong_type: &[&(dyn ToSql + Sync)] = &[&"text for an int4"];
    match client.query_pipeline(&[(&ok, one), (&ok, wrong_type), (&ok, one)]) {
        Err((1, e)) => assert!(e.detail().starts_with("error serializing parameter 0"), "{}", e.detail()),
        _ => panic!("statement 1 cannot be bound"),
    }
    assert!(!client.core().borrow().has_out(), "no byte of the pipeline may stay queued");
    match client.query_pipeline(&[(&ok, one), (&ok, none)]) {
        Err((1, e)) => assert_eq!(e.detail(), "expected 1 parameters but got 0"),
        _ => panic!("statement 1 has the wrong parameter count"),
    }
    assert!(!client.core().borrow().has_out());
    // The connection is untouched: a pipeline of the good ones goes out.
    let pipeline = start(&client, &[(&ok, one), (&ok, one)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "BEBES");
    drop(pipeline);
}

#[test]
fn an_abandoned_pipeline_is_drained_and_the_next_request_gets_its_own_reply() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none), (&st, none)]);
    out(&client);
    drop(pipeline);
    let mut next = Box::pin(client.batch_execute("select 1"));
    assert!(pending(poll_once(&mut next)));
    out(&client);
    // The abandoned pipeline's replies (failing at statement 0), then the next request's.
    let mut reply = be::bind_complete();
    reply.extend(be::error("ERROR", "22012", "boom", None, None));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(pending(poll_once(&mut next)), "the abandoned pipeline's Sync is not the next request's reply");
    let mut reply = be::command_complete("SELECT 1");
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    assert!(matches!(poll_once(&mut next), std::task::Poll::Ready(Ok(()))));
    assert!(client.core().borrow().is_ready());
}

#[test]
fn a_failure_does_not_skip_the_next_pipeline() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let first = start(&client, &[(&st, none), (&st, none)]);
    let second = start(&client, &[(&st, none), (&st, none)]);
    let mut first = Box::pin(drain(first));
    let mut second = Box::pin(drain(second));
    assert_eq!(tags(&split_frontend(&out(&client))), "BEBESBEBES");
    let mut reply = be::error("ERROR", "22012", "boom", None, None);
    reply.extend(be::ready(b'I'));
    reply.extend(be::bind_complete());
    reply.extend(row(&[b"a"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::bind_complete());
    reply.extend(row(&[b"b"]));
    reply.extend(be::command_complete("SELECT 1"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (a, _) = run_ready_from(&mut first);
    let (b, sync) = run_ready_from(&mut second);
    assert!(matches!(&a[0], Outcome::Failed(_)));
    assert_eq!(a[1], Outcome::Skipped);
    assert_eq!(b[0], Outcome::Done(vec![vec![Some(b"a".to_vec())]], Some(1)));
    assert_eq!(b[1], Outcome::Done(vec![vec![Some(b"b".to_vec())]], Some(1)));
    assert_eq!(sync, Ok(()));
}

#[test]
fn dropped_statements_are_closed_before_the_pipeline_and_before_its_first_bind() {
    let client = ready_client();
    let st = prepared(&client, 1);
    let dropped = prepared(&client, 1);
    drop(dropped);
    let none: &[&(dyn ToSql + Sync)] = &[];
    let pipeline = start(&client, &[(&st, none)]);
    assert_eq!(tags(&split_frontend(&out(&client))), "CSBES", "Close and its Sync go out first");
    let mut fut = Box::pin(drain(pipeline));
    let mut reply = be::close_complete();
    reply.extend(be::ready(b'I'));
    reply.extend(be::bind_complete());
    reply.extend(be::command_complete("SELECT 0"));
    reply.extend(be::ready(b'I'));
    feed(&client, &reply);
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert_eq!(outcomes, vec![Outcome::Done(vec![], Some(0))]);
    assert_eq!(sync, Ok(()));
}

#[test]
fn an_empty_pipeline_is_just_a_sync() {
    let client = ready_client();
    let pipeline = start(&client, &[]);
    assert_eq!(tags(&split_frontend(&out(&client))), "S");
    let mut fut = Box::pin(drain(pipeline));
    assert!(pending(poll_once(&mut fut)));
    feed(&client, &be::ready(b'I'));
    let (outcomes, sync) = run_ready_from(&mut fut);
    assert!(outcomes.is_empty());
    assert_eq!(sync, Ok(()));
}

// -- the transaction status ----------------------------------------------------------------------

#[test]
fn the_status_of_the_last_readyforquery_is_kept() {
    let client = ready_client();
    assert_eq!(client.txn_status(), b'I');
    assert!(!client.in_block());
    for status in [b'T', b'E', b'I'] {
        let mut query = Box::pin(client.batch_execute("select 1"));
        assert!(pending(poll_once(&mut query)));
        out(&client);
        feed(&client, &be::command_complete("SELECT 1"));
        feed(&client, &be::ready(status));
        assert!(matches!(poll_once(&mut query), std::task::Poll::Ready(Ok(()))));
        assert_eq!(client.txn_status(), status);
        assert_eq!(client.in_block(), status != b'I');
    }
}

#[test]
fn begin_is_in_force_from_the_moment_it_is_sent_until_the_server_answers() {
    let client = ready_client();
    let mut begin = Box::pin(client.begin());
    assert!(pending(poll_once(&mut begin)));
    assert_eq!(client.txn_status(), b'I', "no ReadyForQuery has said otherwise yet");
    assert!(client.in_block(), "a statement prepared in the same flight is inside the block");
    let sent = out(&client);
    assert_eq!(tags(&split_tagged(&sent)), "Q");
    feed(&client, &be::command_complete("BEGIN"));
    feed(&client, &be::ready(b'T'));
    assert!(matches!(poll_once(&mut begin), std::task::Poll::Ready(Ok(()))));
    assert!(client.in_block());
    assert_eq!(client.txn_status(), b'T');
}

#[test]
fn a_begin_the_server_refuses_does_not_leave_the_block_marked_open() {
    let client = ready_client();
    let mut begin = Box::pin(client.begin());
    assert!(pending(poll_once(&mut begin)));
    out(&client);
    feed(&client, &be::error("ERROR", "25006", "cannot execute BEGIN in a read-only transaction", None, None));
    feed(&client, &be::ready(b'I'));
    assert!(matches!(poll_once(&mut begin), std::task::Poll::Ready(Err(_))));
    assert!(!client.in_block());
}
