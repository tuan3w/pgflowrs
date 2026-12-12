#![no_main]
libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    sqlahydrate_fuzz::harness::run_jsonout(data);
});
