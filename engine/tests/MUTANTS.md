# Mutation testing: results and triage

Tool: cargo-mutants 27.1.0, `tests/run_mutants.sh` (3 shards, one job each, own target dirs, 60 s timeout per
mutant), mutant list from `.cargo/mutants.toml` (`src/sio.rs`, `src/wire.rs`, `src/lib.rs` minus the scenario
`Batch` engine, `ffi_batch_*` and the column hydrators), `PGFLOWRS_TEST_DSN` set, full `cargo test` as the oracle.
Score = (caught + timeout) / (mutants − unviable).

| | mutants | caught | timeout | missed | unviable | score |
|---|---|---|---|---|---|---|
| baseline (existing tests) | 631 | 523 | 20 | 36 | 52 | 93.8 % (543 / 579) |
| after this round | 631 | 554 | 20 | 5 | 52 | 99.1 % (574 / 579) |

Per file, baseline → after: `sio.rs` 114/114 → 114/114 (100 %), `lib.rs` 233/250 → 250/250 (100 %), `wire.rs` 196/215 → 210/215 (97.7 %).

"After" is the baseline outcomes with the 36 survivors re-run against the final suite (`-F` over every function that
had one, 175 mutants: 168 caught, 2 timeouts, 5 missed). Tests were only added, so a mutant caught at baseline
stays caught. (Do not use `--jobs N` with one shared `CARGO_TARGET_DIR`: the jobs overwrite each other's test
binaries and the numbers are noise. That is what `run_mutants.sh` avoids.)

## Survivors killed by new tests (31)

| survivors | what was missing | test |
|---|---|---|
| `StmtCache::get -> None` | nothing noticed a statement being prepared twice | `a_cached_statement_survives_until_a_ddl_clears_it`, `executemany_binds_every_supported_type…` (second call is `BES` only) |
| `prepare_fitting` ×16 (`||`→`&&` on the 42P18/null test, the value-type table, the date-shape sniffing, `needs_reprepare`, the text-placeholder rewrite) | the retry ladder was only checked through its final result | `a_parameter_the_server_cannot_type_is_retried_as_text_after_a_rollback`, `only_inference_failures_or_nulls_trigger_the_retries`, `values_declare_their_own_types_when_neither_inference_nor_text_works`, `a_number_or_bool_meeting_a_text_placeholder_is_prepared_again_with_its_own_type` (a recording proxy asserts the exact Parse texts, declared OIDs and `Q`ROLLBACK frames) |
| `Envelope::rows -> 1` | an empty statement's `rows_affected` | `an_empty_statement_affects_no_rows` |
| `write_cell` OID arm ×2 | unsigned OID cells | `json_and_temporal_cells_are_rendered_byte_for_byte` |
| `write_cell` `year_in_range … false` ×2 (timestamp, timestamptz) and the tz-offset arithmetic ×7 | BC and extreme dates, tz inputs | same test (`0000-01-01…`, `+05:30`, `-03:30`); they were missed at baseline and caught in the final re-run, I did not isolate which cell kills the offset ones |
| `push_str` `!=`→`==` ×2 | strings made only of `"` or `\` were never rendered | same test (`'"'`, `'\'`, …) |
| `push_numeric` / `push_jsonb` `"` arm and `+`→`*` | fractions, long digit groups, blanks inside jsonb strings | `numeric_cells_match_the_servers_own_text_form` (differential against `::text`), the jsonb cells of the byte-for-byte test |

(The invalid first attempt, a shared target dir with 4 jobs, also showed survivors in `unnest_sql`, `expand_rows`,
`unnest_array_type` and `unnest_fits`; with correct sharding those were already caught by the existing executemany
tests, and the new proxy tests pin them exactly: unnest text and parameter OIDs for all 18 supported types,
7/8 rows, 64/65 columns, every disqualifying construct.)

## Accepted survivors (5), all equivalent

| mutant | why it cannot be observed |
|---|---|
| `wire.rs:56 push_str: s.len() + 2 → s.len() * 2` | argument of `Vec::reserve`: capacity hint only |
| `wire.rs:245 push_jsonb: guard prev.is_ascii_digit() → false` | the arm refuses a number with an exponent, but PostgreSQL never prints a jsonb number with an exponent (`1e100` is 101 digits, `1E-5` is `0.00001`), and `e` elsewhere only occurs in strings (skipped) or `true`/`false` |
| `wire.rs:305 Envelope::rows -> 0` | the only observable use is `unwrap_or(rows)` when no CommandComplete arrived, which means no rows (`→ 1` is caught) |
| `wire.rs:413 write_cell: Array guard → true` | every type reaching the final arm that has a decoder renders identically through `fallback`; types without one (inet, point, money, tsvector; a known issue, see the differential suite) are not pinned on purpose |
| `wire.rs:375 DATE: year_in_range → true` | `time::Date` without the `large-dates` feature cannot hold a year above 9999, so such values fail to decode and take the fallback anyway |

Detected by timeout (20, counted as caught): `+= → *=`/`-=` and `<`→`<=` in the scanning loops of `expand_rows`,
`unnest_sql`, `push_numeric` (infinite loops); `Socket::write_all → Ok(())`, `drive_blocking` loop conditions,
`Core::on_eof/fail/dispatch → ()`, `Op::on_message → true/false`, `Core::failure → None`, `Row::get_raw` (the
connection never finishes). Unviable (52): replacing a return value with `Default::default()`/`Pin::new` for types
without those, e.g. every `Error::*` constructor, `Client::prepare`, `Row::try_get`.

## Unreachable code the mutants cannot reach (no mutant reported, recorded for the record)

* `prepare_fitting`: the `parse_timestamp(s).is_some() → TIMESTAMP` branch: `parse_timestamptz` accepts a superset
  of what `parse_timestamp` accepts, so a string reaching it never gets there.
