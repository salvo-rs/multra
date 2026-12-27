# Fuzzing

Install nightly Rust and `cargo-fuzz`:

```sh
rustup toolchain install nightly
cargo install cargo-fuzz --locked
```

Run any available target where `$target` is the name of the target and `$n` is
the number of CPUs to use for fuzzing:

```sh
cargo +nightly fuzz list # get list of targets
cargo +nightly fuzz run $target -j $n
```

Replay the JSON reader seeds and size limits with stable Rust, including on Windows.

```sh
cargo test --manifest-path fuzz/Cargo.toml --bin fuzz_json_reader
```

For a bounded smoke run against the checked-in corpus:

```sh
cargo +nightly fuzz run fuzz_multipart_bytes fuzz/corpus/fuzz_multipart_bytes -- -max_total_time=45 -timeout=5 -max_len=16384
cargo +nightly fuzz run fuzz_chunk_invariance fuzz/corpus/fuzz_multipart_bytes -- -max_total_time=45 -timeout=5 -max_len=16384
cargo +nightly fuzz run fuzz_json_reader fuzz/corpus/fuzz_json_reader -- -max_total_time=45 -timeout=5 -max_len=16384
```

`fuzz_chunk_invariance` additionally exercises `multra::parse_boundary` and verifies that parsing a whole body produces the exact same field sequence, headers, decoded metadata, and bytes/text as parsing arbitrary non-uniform chunk splits interspersed with empty chunks.

The `fuzz_json_reader` corpus contains raw JSON candidates. The target wraps
each candidate in a multipart field and feeds short reads alternating with
`Pending` into `Multipart::with_reader_and_constraints`. It compares
`Field::json` with `serde_json::from_slice` for valid and invalid input, checks
the 4 KiB field limit and verifies the final boundary.

CI builds the targets separately, then runs them with a five-minute step
deadline. `-timeout=5` detects a single input stuck inside a parser poll; the
target's poll budget detects repeated polls that make no progress. Neither relies
on an async timeout interrupting a synchronous loop.

The fuzz release profile disables LTO because it can break sanitizer-coverage
linking with undefined `__sancov_gen_` symbols. AddressSanitizer, coverage
instrumentation, debug assertions, and overflow checks remain enabled in CI.

`fuzz_multipart_bytes` covers complete bodies, bytewise and other chunk widths, and rotates
between reading `Field::chunk()`, collecting `Field::bytes()`, and dropping unread
fields. Total body, field, preamble, and header sizes are bounded. It uses manual
polling over a finite, always-ready source, without creating a runtime per input.
Real pending I/O and cancellation/resumption are covered by `tests/streaming.rs`.

Existing corpus files remain raw multipart bodies with boundary `X-BOUNDARY`.
Inputs starting with the bytes `00 4d` use an optional envelope:

```text
00 4d | boundary length (u8) | boundary bytes | control (u8) | multipart body
```

The control byte selects chunk widths with its low two bits (whole body, 1, 2,
or 17 bytes) and the initial field-reading mode with its remaining bits.
Boundary bytes are validated through `Multipart::with_constraints`, so
invalid boundaries also exercise constructor rejection. The additional envelope
seed exercises a different valid boundary and all three field-reading modes.
