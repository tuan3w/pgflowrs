//! Replays the fuzz harnesses over the checked-in regression inputs (crashers the
//! fuzzers found, minimised and fixed) and over a deterministic pseudo-random
//! stream of inputs, so `cargo test` guards what `cargo fuzz` found without
//! needing nightly.
#[path = "../fuzz/src/harness.rs"]
#[allow(dead_code)]
mod harness;

use std::path::Path;

fn files(dir: &str) -> Vec<std::path::PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(dir);
    let mut out: Vec<_> = match std::fs::read_dir(&root) {
        Ok(rd) => rd.filter_map(Result::ok).map(|e| e.path()).filter(|p| p.is_file()).collect(),
        Err(_) => vec![],
    };
    out.sort();
    out
}

#[test]
fn core_feed_regressions() {
    for f in files("fuzz/regressions/core_feed") {
        harness::run_core(&std::fs::read(&f).unwrap());
    }
}

#[test]
fn ffi_feed_regressions() {
    for f in files("fuzz/regressions/ffi_feed") {
        harness::run_ffi(&std::fs::read(&f).unwrap());
    }
}

#[test]
fn pipeline_feed_regressions() {
    for f in files("fuzz/regressions/pipeline_feed") {
        harness::run_pipeline(&std::fs::read(&f).unwrap());
    }
}

#[test]
fn seed_corpus_replays_cleanly() {
    for f in files("fuzz/corpus/core_feed") {
        harness::run_core(&std::fs::read(&f).unwrap());
    }
    for f in files("fuzz/corpus/ffi_feed") {
        harness::run_ffi(&std::fs::read(&f).unwrap());
    }
    for f in files("fuzz/corpus/pipeline_feed") {
        harness::run_pipeline(&std::fs::read(&f).unwrap());
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

/// Random bytes behind every scenario byte: the harnesses' own invariants must hold.
#[test]
fn random_inputs_hold_the_harness_invariants() {
    let mut rng = Rng(0xDEAD_BEEF_1234_5678);
    for i in 0..6000 {
        let len = (rng.next() % 200) as usize;
        let mut data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        if data.len() >= 2 {
            data[0] = i as u8;
            data[1] = (rng.next() % 40) as u8;
        }
        harness::run_core(&data);
        harness::run_ffi(&data);
        harness::run_pipeline(&data);
    }
}

// -- jsonout_feed -----------------------------------------------------------------------------------
//
// A panic inside an `extern "C"` function aborts the process, which would take the other replays down
// with it: these run in a child process (this test binary, re-run on the one test).

/// Re-run this test binary on the one test `name` with `PGF_REPLAY_CHILD` (and `file`) set; the error is
/// what the child died of.
fn run_child(name: &str, file: Option<&Path>) -> Result<(), String> {
    use std::os::unix::process::ExitStatusExt as _;
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args([name, "--exact", "--test-threads=1", "--nocapture"]).env("PGF_REPLAY_CHILD", "1");
    if let Some(file) = file {
        command.env("PGF_REPLAY_FILE", file);
    }
    let output = command.output().expect("the replay process starts");
    if output.status.success() {
        return Ok(());
    }
    Err(format!(
        "{name} {}: ended with {:?} (signal {:?})\n{}",
        file.map(|f| f.display().to_string()).unwrap_or_default(),
        output.status.code(),
        output.status.signal(),
        String::from_utf8_lossy(&output.stderr).lines().filter(|l| !l.starts_with("note:")).take(8).collect::<Vec<_>>().join("\n")
    ))
}

fn isolated(name: &str, body: impl FnOnce()) {
    if std::env::var_os("PGF_REPLAY_CHILD").is_some() {
        body();
    } else if let Err(e) = run_child(name, None) {
        panic!("{e}");
    }
}

/// The child of `jsonout_feed_regressions`: replays the file `PGF_REPLAY_FILE` names (nothing without it).
#[test]
fn jsonout_feed_regression_child() {
    if let Some(file) = std::env::var_os("PGF_REPLAY_FILE") {
        harness::run_jsonout(&std::fs::read(file).unwrap());
    }
}

/// Every regression in a process of its own, so that one that aborts does not hide the others.
#[test]
fn jsonout_feed_regressions() {
    let failures: Vec<String> = files("fuzz/regressions/jsonout_feed")
        .iter()
        .filter_map(|f| run_child("jsonout_feed_regression_child", Some(f)).err())
        .collect();
    assert!(failures.is_empty(), "{} regression(s) fail:\n{}", failures.len(), failures.join("\n"));
}

#[test]
fn jsonout_feed_corpus_replays_cleanly() {
    isolated("jsonout_feed_corpus_replays_cleanly", || {
        for f in files("fuzz/corpus/jsonout_feed") {
            eprintln!("replaying {}", f.display());
            harness::run_jsonout(&std::fs::read(&f).unwrap());
        }
    });
}

/// Random input for `jsonout_feed`: a spec shape, a column type set, then random bytes the harness frames
/// into rows. With `crafted` the spec is also changed in one place (bit 6 of byte 0).
fn jsonout_random(seed: u64, count: u32, crafted: bool) -> (usize, usize, usize, usize) {
    let mut rng = Rng(seed);
    let (mut arrays, mut non_empty, mut markers, mut errors) = (0, 0, 0, 0);
    for i in 0..count {
        let len = 3 + (rng.next() % 700) as usize;
        let mut data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        data[0] = (i as u8 ^ (rng.next() as u8 & 0x38) | 0x20 * (rng.next() as u8 & 1)) & 0x3f | if crafted { 0x40 } else { 0 };
        data[1] = (rng.next() % 40) as u8;
        data[2] = (i / 7) as u8;
        let answer = harness::jsonout_answer(&data).expect("an answer");
        if answer.starts_with(b"[") {
            arrays += 1;
            non_empty += usize::from(answer.len() > 2);
        } else if answer == b"{\"json_unsupported\":true}" {
            markers += 1;
        } else {
            errors += 1;
        }
    }
    (arrays, non_empty, markers, errors)
}

#[test]
fn random_inputs_hold_the_jsonout_invariants() {
    isolated("random_inputs_hold_the_jsonout_invariants", || {
        let (arrays, non_empty, markers, errors) = jsonout_random(0x0DD5_EED5_1234_5678, 4000, false);
        // the generator must reach the renderer, not only its refusals
        assert!(arrays > 200 && non_empty > 100 && markers > 100 && errors > 100, "arrays {arrays} (non-empty {non_empty}) markers {markers} errors {errors}");
    });
}

#[test]
fn random_inputs_with_crafted_specs_hold_the_jsonout_invariants() {
    isolated("random_inputs_with_crafted_specs_hold_the_jsonout_invariants", || {
        let (arrays, _, markers, errors) = jsonout_random(0xC4AF_7ED5_0000_0001, 4000, true);
        assert!(arrays + markers + errors == 4000);
    });
}

// -- unnest_encode ----------------------------------------------------------------------------------
//
// The typed columnar encoder of an `executemany` INSERT against the per-cell conversion (see
// `sqlahydrate::fuzz_unnest`). The regressions are the inputs of the defects the review found
// (a timestamp past year 9999 in UTC, numeric text that is no number, exponents of a billion, a u64
// past int8 in a NUMERIC, a real out of range, impossible zone offsets, nesting 5000 deep, 70 000 rows,
// ...). A panic fails the test directly here (the encoder is plain Rust, not an `extern "C"` function).

#[test]
fn unnest_encode_regressions() {
    let found = files("fuzz/regressions/unnest_encode");
    assert!(found.len() > 20, "the regression inputs are checked in");
    for f in found {
        harness::run_unnest(&std::fs::read(&f).unwrap());
    }
}

#[test]
fn unnest_encode_corpus_replays_cleanly() {
    let found = files("fuzz/corpus/unnest_encode");
    assert!(found.len() > 40, "the seed corpus is checked in");
    for f in found {
        harness::run_unnest(&std::fs::read(&f).unwrap());
    }
}

/// Random bytes behind a random width and column types, and mutations of the seed corpus: the
/// encoder's contract holds for all of them, and memory stays bounded (the contract's size check).
#[test]
fn random_inputs_hold_the_unnest_invariants() {
    let mut rng = Rng(0x5EED_0F_0000_0001);
    for _ in 0..20_000 {
        let len = (rng.next() % 120) as usize;
        let data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        harness::run_unnest(&data);
    }
    let seeds: Vec<Vec<u8>> = files("fuzz/corpus/unnest_encode")
        .iter()
        .chain(files("fuzz/regressions/unnest_encode").iter())
        .filter_map(|f| std::fs::read(f).ok())
        .filter(|d| d.len() < 4096)
        .collect();
    for i in 0..30_000usize {
        let mut data = seeds[i % seeds.len()].clone();
        for _ in 0..1 + rng.next() % 4 {
            if data.is_empty() {
                break;
            }
            let at = (rng.next() as usize) % data.len();
            match rng.next() % 4 {
                0 => data[at] = rng.next() as u8,
                1 => data.insert(at, rng.next() as u8),
                2 => {
                    data.remove(at);
                }
                _ => data.truncate(at),
            }
        }
        harness::run_unnest(&data);
    }
}
