//! sqlahydrate CLI: the batch and single-scenario entry points over the library.
//!
//!   sqlahydrate <dsn> <scenario.json>          one scenario, one process
//!   sqlahydrate --batch <dsn> <dir-or-file>…   many scenarios, ONE connection
//!
//! The heavy lifting (connection, private schema, shared tables, folded seed,
//! per-scenario transaction) lives in the `sqlahydrate` lib, which the CPython
//! extension also links; this file only parses args and prints results.

use serde_json::{json, Value};
use sqlahydrate::{collect_files, load_scenario, Batch};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 {
        eprintln!("usage: sqlahydrate <dsn> <scenario.json>");
        eprintln!("       sqlahydrate --batch <dsn> <path>...");
        std::process::exit(2);
    }

    if args[1] == "--batch" {
        batch_mode(&args).await;
        return;
    }

    let dsn = &args[1];
    let scenario_path = &args[2];
    let scenario = match load_scenario(scenario_path) {
        Ok(s) => s,
        Err(e) => fail(e),
    };

    // Single-scenario path: one connection, one private schema, one transaction.
    let mut batch = match Batch::connect(dsn).await {
        Ok(b) => b,
        Err(e) => fail(e),
    };
    let outcome = batch.run_scenario(&scenario).await;
    batch.finish().await;
    match outcome.outputs {
        Some(outputs) => {
            let arr: Vec<Value> = outputs.into_iter().map(Value::String).collect();
            println!("{}", serde_json::to_string(&arr).unwrap());
        }
        None => fail(outcome.error.unwrap_or_else(|| "port error".into())),
    }
}

async fn batch_mode(args: &[String]) {
    if args.len() < 4 {
        eprintln!("usage: sqlahydrate --batch <dsn> <path>...");
        std::process::exit(2);
    }
    let dsn = &args[2];
    let files = match collect_files(&args[3..]) {
        Ok(f) => f,
        Err(e) => fail(e),
    };
    if files.is_empty() {
        fail("no scenario files found".into());
    }
    let mut batch = match Batch::connect(dsn).await {
        Ok(b) => b,
        Err(e) => fail(e),
    };
    let mut scenarios = Vec::with_capacity(files.len());
    for f in &files {
        match load_scenario(f) {
            Ok(s) => scenarios.push((f.clone(), s)),
            Err(e) => fail(e),
        }
    }
    for (path, scenario) in &scenarios {
        let outcome = batch.run_scenario(scenario).await;
        let id = &outcome.scenario_id;
        match &outcome.outputs {
            Some(outputs) => {
                let arr: Vec<Value> = outputs.iter().cloned().map(Value::String).collect();
                println!("{}", json!({"id": id, "outputs": arr}));
            }
            None => {
                println!(
                    "{}",
                    json!({"id": id, "error": outcome.error, "path": path})
                );
            }
        }
    }
    batch.finish().await;
}

fn fail(msg: String) -> ! {
    eprintln!("{msg}");
    std::process::exit(1);
}
