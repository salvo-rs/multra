# Changelog

## 3.2.0 - 2026-12-31

- Add configurable header limits, a dedicated limit error, raw header counts and raw filenames. (#60, #62)
- Speed up boundary scanning and reduce allocations when joining shared buffers. (#60, #61)

## 3.1.0 - 2026-12-27

- Add `Constraints::require_field_names()` to reject missing or blank field
  names. Anonymous fields remain allowed by default. Constraints can now be
  cloned. (#59)
- Parse headerless parts and reject repeated `name`, `filename` or `filename*`
  parameters in a single Content-Disposition header. (#57)
- Apply field limits consistently across chunk boundaries and avoid extra
  copies when decoding valid UTF-8. (#57)

## 3.0.0 - 2026-12-12

### Breaking changes and migration

- Removed `Field::bytes_with_limit`, `text_with_limit`,
  `text_with_charset_and_limit`, and `json_with_limit`. Use
  `field.with_collection_limit(limit)` followed by `bytes()`, `text()`,
  `text_with_charset(charset)`, or `json::<T>()` instead. Repeated limits only
  tighten the bound. The limit counts raw collected bytes and does not alter
  streaming or parser-wide limits. (#56)
- Reject repeated `Content-Disposition` and `Content-Type` part headers with
  `Error::DuplicatePartHeader`, replacing the previous last-value metadata
  behavior. Other repeated headers retain their order. (#55)
- Reject size overrides for fields excluded by `Constraints::allowed_fields()`
  with `Error::DisallowedFieldLimit` during parser construction, independent of
  builder order. (#55)
- After a stream, parsing, or parser constraint failure, return
  `Error::ParserFailed` on subsequent `next_field()` calls without polling the
  source. A failed field stream yields its original error once, then ends. (#54)

### Features and correctness

- Add `Field::strict_text()` to reject unknown charsets and malformed input with
  `Error::InvalidText`. Existing `text()` and `text_with_charset()` retain their
  replacement-decoding behavior. (#56)
- Share byte accounting between consumed and skipped fields, keeping parser
  field-size enforcement consistent. Local collection-limit errors leave the
  parent parser usable so the remaining field data can be skipped. (#54, #56)
- Validate part metadata and field admission before committing the field index
  and parser stage. (#55)
- Add regressions for terminal failures, collection limits and recovery, strict
  text decoding, duplicate headers, and conflicting constraints. The minimum
  supported Rust version remains 1.95.

Full changes: https://github.com/salvo-rs/multra/compare/v2.0.0...v3.0.0

## 2.0.0 - 2026-12-06

### Breaking changes

- Replaced `Arc<Mutex<MultipartState<'r>>>` and boxed `dyn Stream + Send` with
  a zero-lock generic `Multipart<S>` and exclusively borrowed `Field<'a, S>`.
  Single-active-field exclusivity is now enforced at compile time, removing
  `Error::LockFailure` and enabling `!Send` streams on single-threaded
  executors such as `tokio::task::LocalSet`. (#53)
- Adopted secure finite defaults in `Constraints::default()` and
  `SizeLimit::default()`: 16 MiB whole stream, 8 MiB per field, 32 KiB preamble
  and epilogue, 64 KiB field headers, 8 KiB boundary transport padding, and
  1024 fields. Added `SizeLimit::unbounded()`, `Constraints::unbounded()`, and
  `Constraints::unlimited_fields()` for explicit opt-out. (#53)
- `Multipart::new`, `Multipart::with_constraints`, `Multipart::with_reader`,
  and `Multipart::with_reader_and_constraints` now validate the boundary and
  return `Result<Self>`; removed the duplicate `try_*` constructors. (#53)
- Omitted spurious trailing 0-byte `Bytes` chunks when a field delimiter
  resolves at the start of a subsequent chunk. (#53)
- Split invalid boundary delimiter suffixes (`--boundary-junk`,
  `--boundary--junk`) into `Error::MalformedDelimiter`, reserving
  `Error::IncompleteStream` for genuine EOF truncation. (#53)

### Security and correctness

- Added `Error::is_limit_exceeded()` for consistent HTTP `413` classification,
  fixed `Error::InvalidContentType` mapping in the Hyper example, and removed
  redundant `package.homepage` from `Cargo.toml`. (#43)
- Rejected duplicate `boundary` parameters in `parse_boundary()` to prevent
  proxy/backend boundary smuggling, and mapped non-UTF-8 raw boundary octets to
  `Error::InvalidBoundary`. (#44)
- Required the `form-data` disposition type (RFC 7578 Section 4.2), rejected
  unclosed or trailing-junk quoted parameters in `Content-Disposition`, and
  preserved raw `obs-text` (`0x80..=0xFF`) octets via ISO-8859-1 mapping so
  filenames are not silently dropped. (#45)
- Added `SizeLimit::epilogue()` and `Error::EpilogueSizeExceeded`. (#48)
- Added call-site bounded aggregation methods on `Field`: `bytes_with_limit`,
  `text_with_limit`, `text_with_charset_and_limit`, and `json_with_limit`. (#49)

### Performance and diagnostics

- Precompiled SIMD `memchr::memmem::Finder` instances, sliced `HeaderValue`
  zero-copy via `HeaderValue::from_maybe_shared`, and coalesced polling
  overhead. (#46)
- Eliminated per-poll `Arc::clone` in `Field::poll_next` and skipped trailing
  cooperative yields after the final chunk in `Field::bytes`. (#47)
- Reduced partial-boundary overlap coalescing copies from 16 KiB to
  `boundary_len + 64`, cached verified transport padding length for `O(1)`
  advancement, and fast-pathed standard `Content-Type` to `mime::Mime` parsing.
  (#50)
- Batched up to 32 ready chunks per poll when discarding dropped unread fields
  or draining epilogues. (#53)
- Added optional `tracing` feature alongside `log`. (#51)
- Added `fuzz_chunk_invariance` differential fuzz target and expanded CI
  feature checks. (#52)

Full changes: https://github.com/salvo-rs/multra/compare/v1.3.1...v2.0.0

## 1.3.1 - 2026-12-02

- A multipart field reports a terminal stream, parsing, or size-limit error
  once. Polling the field again returns `None` without reading more input.
  [#42](https://github.com/salvo-rs/multra/pull/42)

## 1.3.0 - 2026-11-17

### Compatibility and upgrade notes

- Quoted `Content-Disposition` names and filenames now decode all MIME
  quoted-pairs before filename percent decoding. A backslash escapes the next
  character: transmit literal backslashes as `\\` inside quoted parameters.
  Correctly escaped Windows paths remain supported; legacy quoted values with
  raw single backslashes change interpretation. Unquoted backslashes are unchanged.
- Finite `SizeLimit::whole_stream()` limits now include the epilogue after the
  closing boundary. Completing iteration waits for source EOF and propagates
  epilogue source errors. The default unbounded limit (`u64::MAX`) still stops
  at the closing boundary.
- Repeated part headers are preserved through `Field::headers().get_all()`.
  Field metadata still uses the last `Content-Disposition` and `Content-Type`
  values, including an invalid last value. Direct `HeaderMap::get()` or indexing
  now observes the first preserved value instead of the overwritten last value.
- `Field::content_type()` returns `None` when the complete parameter set cannot
  be represented faithfully by `mime::Mime`. Raw headers remain available, and
  text decoding independently honors the parsed charset.
- Malformed Content-Type syntax can return the new `Error::InvalidContentType`
  variant. The minimum supported Rust version remains 1.95.

### Parsing and correctness

- Decode quoted field names before applying field-name constraints, and avoid
  unescaping bytes introduced by filename percent decoding. (#34)
- Require exactly two hexadecimal digits in percent escapes. Preserve the
  unquoted original filename when escapes are malformed or produce invalid
  UTF-8. (#29)
- Decode extended filenames without BOM-driven charset switching, and interpret
  declared `ISO-8859-1` using its exact byte mapping. Invalid extended values
  retain the ordinary filename fallback. (#36)
- Parse Content-Type parameters with HTTP whitespace, empty parameter segments,
  and quoted-pair rules. Preserve opaque quoted parameter bytes without losing
  an independently valid charset. (#41)
- Reject other media types such as `multipart/form-data+json`. (#30)
- Reject inconsistent header termination instead of silently discarding a
  field-body prefix. (#31)
- Preserve repeated headers while keeping the existing last-value metadata
  selection policy. (#35)
- Enforce finite whole-stream limits consistently across epilogues, independently
  of source chunk boundaries. (#37)

### Memory and scheduling

- Avoid copying entire upstream `Bytes` chunks before stage limits are checked.
  Coalesce bounded prefixes for fragmented headers and delimiters. (#40)
- Yield during field aggregation after every 32 field chunks, improving executor
  cooperation for `bytes()`, `text()`, and `json()`. (#38)
- Avoid unnecessary self-wakes when reads return Ready, while retaining wakeups
  needed for incomplete input and cooperative yielding. (#39)

### Examples and maintenance

- Return HTTP 400 for malformed uploads and HTTP 413 for configured resource-limit
  failures in the Hyper example. Internal failures remain HTTP 500. (#32)
- Remove an accidentally tracked local worktree reference and ignore local
  `.claude/worktrees/` directories. (#33)
- Add regressions for parameter decoding, repeated headers, epilogues, allocation
  behavior, scheduling, and fragmented input.

Full changes: https://github.com/salvo-rs/multra/compare/v1.2.0...v1.3.0

## 1.2.0 - 2026-10-29

### Compatibility

- The minimum supported Rust version is now 1.95.
- Boundary transport padding is limited to 8 KiB per delimiter by default.
  Applications requiring larger MIME padding can configure
  `SizeLimit::boundary_padding()`.
- Opening boundaries must start a line. Closing boundaries now reject invalid
  suffixes and require a complete line ending or end of stream.

### Security and correctness

- Parse complete quoted `Content-Disposition` parameters before extracting
  `name`, `filename`, and `filename*`, preventing values from changing field
  identity or constraint selection.
- Bound delimiter padding independently of field size and scan it incrementally.
- Limit empty chunks processed in a single poll so an always-ready source yields
  to the executor.
- Add optional `Constraints::max_fields()` and `Error::FieldCountExceeded` to
  reject requests containing too many fields, including empty or repeated fields.
- Require Tokio 1.53.3 or newer and audit library and fuzz dependencies in CI.

### Performance

- Consume buffered fields before reading more source chunks to preserve
  backpressure.
- Search fragmented headers and preambles incrementally.
- Return single-chunk field bodies without an aggregation copy. Returned bytes
  can share an allocation with other buffered data.
- Add repeatable throughput and source-poll benchmarks.

### Testing and documentation

- Expand fuzz coverage across boundaries, chunk sizes, size limits, and field
  consumption modes; run a bounded ASan fuzz smoke test in CI.
- Cover actual pending I/O, cancellation and resumption, and chunk-split
  invariance in integration tests.
- Clarify filename trust boundaries, parser recovery expectations, and constrained
  reader examples.

Full changes: https://github.com/salvo-rs/multra/compare/v1.1.0...v1.2.0
