//! Connect failures and `require_auth` through the C interface, against a scripted
//! backend (no database needed): the server's ErrorResponse fields reach the caller of
//! `ffi_conn_failure` and of `ffi_conn_connect` / `ffi_conn_open` as an error envelope, and
//! a `require_auth` that does not accept what the server asks for ends the connection with
//! nothing sent (checked on a real socket: the server reads EOF, never a password).
mod common;

use std::ffi::{CStr, CString};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread::JoinHandle;
use std::time::Duration;

use common::backend as be;
use serde_json::{json, Value};
use sqlahydrate::*;

const ST_READY: i32 = 2;
const ST_OUT: i32 = 4;
const ST_FAILED: i32 = 8;

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

fn take_string(p: *mut u8) -> Option<String> {
    if p.is_null() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(p as *const std::os::raw::c_char) }.to_str().unwrap().to_string();
    unsafe { ffi_free_string(p) };
    Some(s)
}

fn json_of(s: &str) -> Value {
    serde_json::from_str(s).unwrap_or_else(|e| panic!("not JSON ({e}): {s}"))
}

/// `ffi_conn_open` on a DSN no socket is ever opened for, with the connection options.
fn open(params: Option<&str>) -> *mut FfiConn {
    let dsn = c("postgresql://alice:hunter2-the-password@scripted/db");
    let params = params.map(c);
    let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, p, &mut err) };
    assert!(!h.is_null(), "{:?}", take_string(err));
    // the startup message
    let mut len = 0usize;
    assert!(!unsafe { ffi_conn_out(h, &mut len) }.is_null());
    h
}

fn feed(h: *mut FfiConn, bytes: &[u8]) -> i32 {
    unsafe { ffi_conn_feed(h, bytes.as_ptr(), bytes.len()) }
}

fn failure(h: *mut FfiConn) -> Value {
    json_of(&take_string(unsafe { ffi_conn_failure(h) }).expect("the connection failed"))["error"].clone()
}

fn waiting_bytes(h: *mut FfiConn) -> usize {
    let mut len = 0usize;
    unsafe { ffi_conn_out(h, &mut len) };
    len
}

// -- the failure carries the server's fields ---------------------------------------------------

#[test]
fn a_server_error_during_startup_reaches_the_failure_with_all_its_fields() {
    let h = open(None);
    let status = feed(
        h,
        &be::error("FATAL", "28P01", "password authentication failed for user \"alice\"", Some("Role \"alice\" has no password."), Some("Set one.")),
    );
    assert_ne!(status & ST_FAILED, 0);
    assert_eq!(
        failure(h),
        json!({
            "message": "db error: FATAL: password authentication failed for user \"alice\"\nDETAIL: Role \"alice\" has no password.\nHINT: Set one.",
            "sqlstate": "28P01",
            "severity": "FATAL",
            "message_primary": "password authentication failed for user \"alice\"",
            "detail": "Role \"alice\" has no password.",
            "hint": "Set one."
        })
    );
    unsafe { ffi_conn_free(h) };
}

#[test]
fn fields_the_server_did_not_send_are_absent_and_a_closed_socket_has_no_sqlstate() {
    let h = open(None);
    feed(h, &be::error("FATAL", "3D000", "database \"nope\" does not exist", None, None));
    let f = failure(h);
    assert_eq!(f["sqlstate"], "3D000");
    assert_eq!(f["severity"], "FATAL");
    assert!(f.get("detail").is_none() && f.get("hint").is_none(), "{f}");
    unsafe { ffi_conn_free(h) };

    let h = open(None);
    unsafe { ffi_conn_eof(h) };
    assert_eq!(failure(h), json!({"message": "connection closed", "sqlstate": ""}));
    unsafe { ffi_conn_free(h) };
}

// -- require_auth through the connection options -----------------------------------------------

#[test]
fn require_auth_option_refuses_a_cleartext_request_and_sends_nothing() {
    let h = open(Some(r#"[["require_auth","scram-sha-256"]]"#));
    let status = feed(h, &be::auth_cleartext());
    assert_ne!(status & ST_FAILED, 0);
    assert_eq!(status & ST_OUT, 0);
    assert_eq!(waiting_bytes(h), 0);
    let f = failure(h);
    assert_eq!(f["sqlstate"], "");
    assert!(f.get("severity").is_none());
    let message = f["message"].as_str().unwrap();
    assert!(message.contains("password (cleartext)") && message.contains("require_auth=scram-sha-256"), "{message}");
    unsafe { ffi_conn_free(h) };
}

#[test]
fn require_auth_option_allows_what_it_lists() {
    let h = open(Some(r#"[["require_auth","password"],["application_name","x"]]"#));
    let status = feed(h, &be::auth_cleartext());
    assert_ne!(status & ST_OUT, 0);
    let mut len = 0usize;
    let sent = unsafe { std::slice::from_raw_parts(ffi_conn_out(h, &mut len), len) }.to_vec();
    assert_eq!(sent, be::msg(b'p', b"hunter2-the-password\0"));
    assert_ne!(feed(h, &be::greeting()) & ST_READY, 0);
    unsafe { ffi_conn_free(h) };
}

#[test]
fn require_auth_option_none_refuses_a_server_that_does_not_authenticate() {
    let h = open(Some(r#"[["require_auth","md5"]]"#));
    let status = feed(h, &be::greeting());
    assert_ne!(status & ST_FAILED, 0);
    assert_eq!(status & ST_READY, 0);
    assert!(failure(h)["message"].as_str().unwrap().contains("did not ask for authentication (none)"));
    unsafe { ffi_conn_free(h) };
}

#[test]
fn an_invalid_require_auth_is_refused_when_the_connection_is_opened() {
    for (value, why) in [("kerberos", "invalid require_auth method"), ("password,!md5", "cannot mix")] {
        let dsn = c("postgresql://alice@scripted/db");
        let params = c(&json!([["require_auth", value]]).to_string());
        let mut err: *mut u8 = std::ptr::null_mut();
        let h = unsafe { ffi_conn_open(dsn.as_ptr() as *const u8, params.as_ptr() as *const u8, &mut err) };
        assert!(h.is_null());
        let envelope = json_of(&take_string(err).unwrap());
        let message = envelope["error"]["message"].as_str().unwrap();
        assert!(message.starts_with("connect: ") && message.contains(why), "{value}: {message}");
        assert_eq!(envelope["error"]["sqlstate"], "");
    }
}

// -- the blocking connect, on a real socket ----------------------------------------------------

/// A one-connection backend on a local port: it reads the startup packet, sends `script`,
/// then returns every byte the client wrote afterwards until it closes.
fn backend(script: Vec<u8>) -> (u16, JoinHandle<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let thread = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        let mut head = [0u8; 4];
        stream.read_exact(&mut head).unwrap();
        let mut rest = vec![0u8; u32::from_be_bytes(head) as usize - 4];
        stream.read_exact(&mut rest).unwrap();
        stream.write_all(&script).unwrap();
        if script.is_empty() {
            return Vec::new();
        }
        let mut after = Vec::new();
        let _ = stream.read_to_end(&mut after);
        after
    });
    (port, thread)
}

fn connect(port: u16, params: Option<&str>) -> Result<*mut FfiConn, Value> {
    let dsn = c(&format!("postgresql://alice:hunter2-the-password@127.0.0.1:{port}/db"));
    let params = params.map(c);
    let p = params.as_ref().map_or(std::ptr::null(), |p| p.as_ptr() as *const u8);
    let mut err: *mut u8 = std::ptr::null_mut();
    let h = unsafe { ffi_conn_connect(dsn.as_ptr() as *const u8, p, &mut err) };
    if h.is_null() {
        Err(json_of(&take_string(err).expect("an error envelope")))
    } else {
        Ok(h)
    }
}

#[test]
fn blocking_connect_reports_the_servers_error_with_its_sqlstate() {
    for (code, message, detail, hint) in [
        ("28P01", "password authentication failed for user \"alice\"", None, None),
        ("3D000", "database \"db\" does not exist", None, None),
        ("28000", "no pg_hba.conf entry for host \"127.0.0.1\"", Some("because"), Some("edit pg_hba.conf")),
        ("53300", "sorry, too many clients already", None, None),
    ] {
        let (port, server) = backend(be::error("FATAL", code, message, detail, hint));
        let envelope = connect(port, None).err().expect("the connect fails");
        server.join().unwrap();
        let error = &envelope["error"];
        assert_eq!(error["sqlstate"], code);
        assert_eq!(error["severity"], "FATAL");
        assert_eq!(error["message_primary"], message);
        assert_eq!(error["detail"], json!(detail));
        assert_eq!(error["hint"], json!(hint));
        let text = error["message"].as_str().unwrap();
        assert!(text.starts_with(&format!("connect: db error: FATAL: {message}")), "{text}");
    }
}

#[test]
fn blocking_connect_failures_that_are_not_the_servers_have_no_sqlstate() {
    // refused
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let envelope = connect(port, None).err().unwrap();
    assert_eq!(envelope["error"]["sqlstate"], "");
    assert!(envelope["error"]["message"].as_str().unwrap().starts_with("connect: "));
    assert!(envelope["error"].get("severity").is_none());
    // the server hangs up before answering
    let (port, server) = backend(Vec::new());
    let envelope = connect(port, None).err().unwrap();
    server.join().unwrap();
    assert_eq!(envelope["error"]["sqlstate"], "");
    assert!(envelope["error"]["message"].as_str().unwrap().contains("connection closed"), "{envelope}");
    // an invalid option never reaches the network
    let envelope = connect(1, Some(r#"[["require_auth","bogus"]]"#)).err().unwrap();
    assert_eq!(envelope["error"]["sqlstate"], "");
    assert!(envelope["error"]["message"].as_str().unwrap().contains("invalid require_auth method"));
}

#[test]
fn blocking_connect_refuses_a_downgrade_without_sending_the_password() {
    for (request, offered) in [
        (be::auth_cleartext(), "password (cleartext)"),
        (be::auth_md5([4, 3, 2, 1]), "md5"),
        (be::greeting(), "did not ask for authentication (none)"),
    ] {
        let (port, server) = backend(request);
        let envelope = connect(port, Some(r#"[["require_auth","scram-sha-256"]]"#)).err().expect("refused");
        // the client's socket is closed when connect returns: the backend then reads EOF
        let wire = server.join().unwrap();
        assert!(wire.is_empty(), "the client sent {wire:?} after the refused request");
        let message = envelope["error"]["message"].as_str().unwrap();
        assert!(message.starts_with("connect: authentication error: "), "{message}");
        assert!(message.contains(offered) && message.contains("require_auth=scram-sha-256"), "{message}");
        assert_eq!(envelope["error"]["sqlstate"], "");
    }
}

#[test]
fn blocking_connect_without_require_auth_still_answers_the_downgrade() {
    // The default accepts every method: this is what require_auth exists to prevent.
    let mut script = be::auth_cleartext();
    script.extend(be::greeting());
    let (port, server) = backend(script);
    let h = connect(port, None).expect("the default accepts a cleartext request");
    unsafe { ffi_conn_free(h) };
    let wire = server.join().unwrap();
    assert!(wire.windows(20).any(|w| w == b"hunter2-the-password"), "{wire:?}");
}
