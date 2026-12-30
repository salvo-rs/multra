#![cfg_attr(not(test), no_main)]

use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use futures_util::stream;
use multra::bytes::Bytes;
use multra::{Constraints, Multipart, SizeLimit, parse_boundary};

#[derive(Debug, Clone, Copy)]
enum PayloadMode {
    Bytes,
    Text,
    StrictText,
    ChunksAndSkip,
}

#[derive(Debug, Clone, Copy)]
struct ParseOptions {
    payload_mode: PayloadMode,
    require_field_names: bool,
    max_headers: Option<usize>,
}

impl ParseOptions {
    fn from_control(control: u8) -> Self {
        let payload_mode = match control & 0b11 {
            0 => PayloadMode::Bytes,
            1 => PayloadMode::Text,
            2 => PayloadMode::StrictText,
            _ => PayloadMode::ChunksAndSkip,
        };
        let require_field_names = (control & 0b0100) != 0;
        let max_headers = match (control >> 3) & 0b11 {
            0 => Some(32),
            1 => Some(0),
            2 => Some(2),
            _ => None,
        };
        Self {
            payload_mode,
            require_field_names,
            max_headers,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FieldSnapshot {
    index: usize,
    raw_header_count: usize,
    name: Option<String>,
    file_name: Option<String>,
    file_name_raw: Option<String>,
    has_extended_file_name: bool,
    content_type: Option<String>,
    headers: Vec<(String, Vec<u8>)>,
    payload: Option<Vec<u8>>,
}

fn drive<F: Future>(future: F, budget: &mut usize) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        assert!(*budget > 0, "parser exceeded poll budget");
        *budget -= 1;
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
    }
}

fn collect_snapshot(
    boundary: &str,
    chunks: Vec<Bytes>,
    options: ParseOptions,
    poll_budget: usize,
) -> multra::Result<Vec<FieldSnapshot>> {
    let mut constraints = Constraints::new().max_fields(32).size_limit(
        SizeLimit::unbounded()
            .per_field(4 * 1024)
            .preamble(1024)
            .epilogue(512)
            .headers(2 * 1024)
            .boundary_padding(256),
    );
    constraints = match options.max_headers {
        Some(limit) => constraints.max_headers(limit),
        None => constraints.unlimited_headers(),
    };
    if options.require_field_names {
        constraints = constraints.require_field_names();
    }

    let source = stream::iter(chunks.into_iter().map(Ok::<_, Infallible>));
    let mut multipart = Multipart::with_constraints(source, boundary, constraints)?;
    let mut budget = poll_budget;
    let mut fields = Vec::new();

    while let Some(mut field) = drive(multipart.next_field(), &mut budget)? {
        let index = field.index();
        let raw_header_count = field.raw_header_count();
        let name = field.name().map(str::to_owned);
        let file_name = field.file_name().map(str::to_owned);
        let file_name_raw = field.file_name_raw().map(str::to_owned);
        let has_extended_file_name = field.has_extended_file_name();
        let content_type = field.content_type().map(|m| m.to_string());
        let headers = field
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_owned(), v.as_bytes().to_vec()))
            .collect();
        let payload = match options.payload_mode {
            PayloadMode::Bytes => Some(drive(field.bytes(), &mut budget)?.to_vec()),
            PayloadMode::Text => Some(drive(field.text(), &mut budget)?.into_bytes()),
            PayloadMode::StrictText => Some(drive(field.strict_text(), &mut budget)?.into_bytes()),
            PayloadMode::ChunksAndSkip => {
                if index % 2 == 1 {
                    drop(field);
                    None
                } else {
                    let mut collected = Vec::new();
                    while let Some(chunk) = drive(field.chunk(), &mut budget)? {
                        collected.extend_from_slice(&chunk);
                    }
                    Some(collected)
                }
            }
        };
        fields.push(FieldSnapshot {
            index,
            raw_header_count,
            name,
            file_name,
            file_name_raw,
            has_extended_file_name,
            content_type,
            headers,
            payload,
        });
    }

    Ok(fields)
}

fn split_variable_chunks(body: &[u8], split_control: u8) -> Vec<Bytes> {
    const WIDTHS: [usize; 5] = [1, 2, 5, 17, 63];
    let bytewise = split_control == 7;
    let mut out = Vec::new();
    let mut offset = 0;
    let mut step = usize::from(split_control)
        .wrapping_mul(11)
        .wrapping_add(body.len());
    while offset < body.len() {
        if step.is_multiple_of(7) {
            out.push(Bytes::new());
        }
        let width = if bytewise {
            1
        } else {
            WIDTHS[step % WIDTHS.len()]
        };
        let end = (offset + width).min(body.len());
        out.push(Bytes::copy_from_slice(&body[offset..end]));
        offset = end;
        step = step.wrapping_add(1);
    }
    if out.is_empty() {
        out.push(Bytes::new());
    }
    out
}

fn assert_outcome_matches(
    whole: &multra::Result<Vec<FieldSnapshot>>,
    fragmented: &multra::Result<Vec<FieldSnapshot>>,
    options: ParseOptions,
) {
    if let (Err(whole_err), Err(fragmented_err)) = (whole, fragmented) {
        assert_eq!(
            whole_err.is_limit_exceeded(),
            fragmented_err.is_limit_exceeded(),
            "chunking changed limit-exceeded (HTTP 413 vs 400) classification for {options:?}: whole={whole_err:?}, fragmented={fragmented_err:?}"
        );
    }
    assert_eq!(
        whole, fragmented,
        "chunking changed parse outcome for {options:?}: whole={whole:?}, fragmented={fragmented:?}"
    );
}

#[cfg(not(test))]
libfuzzer_sys::fuzz_target!(|data: &[u8]| check_chunk_invariance(data));

fn check_chunk_invariance(data: &[u8]) {
    if let Ok(header) = std::str::from_utf8(data) {
        let _ = parse_boundary(header);
    }

    let (boundary, control, body) = if data.starts_with(b"\0M") && data.len() >= 4 {
        let len = usize::from(data[2]).min(data.len() - 4);
        (
            String::from_utf8_lossy(&data[3..3 + len]),
            data[3 + len],
            &data[4 + len..],
        )
    } else {
        (
            "X-BOUNDARY".into(),
            data.first().copied().unwrap_or(0),
            data,
        )
    };

    let options = ParseOptions::from_control(control);
    let poll_budget = body.len().saturating_mul(6).saturating_add(256);

    let whole = collect_snapshot(
        &boundary,
        vec![Bytes::copy_from_slice(body)],
        options,
        poll_budget,
    );
    let fragmented = collect_snapshot(
        &boundary,
        split_variable_chunks(body, control >> 5),
        options,
        poll_budget,
    );

    assert_outcome_matches(&whole, &fragmented, options);
}

#[cfg(test)]
mod tests {
    use super::*;
    use multra::Error;

    fn envelope(boundary: &str, control: u8, body: &[u8]) -> Vec<u8> {
        let b = boundary.as_bytes();
        assert!(b.len() <= usize::from(u8::MAX));
        let mut out = Vec::with_capacity(4 + b.len() + body.len());
        out.extend_from_slice(b"\0M");
        out.push(b.len() as u8);
        out.extend_from_slice(b);
        out.push(control);
        out.extend_from_slice(body);
        out
    }

    fn assert_all_options_and_splits(boundary: &str, body: &[u8], exhaustive_two_way: bool) {
        let poll_budget = body.len().saturating_mul(6).saturating_add(256);
        // All 32 distinct `(PayloadMode x require_field_names x max_headers)` combinations.
        for low_bits in 0u8..32 {
            let options = ParseOptions::from_control(low_bits);
            let whole = collect_snapshot(
                boundary,
                vec![Bytes::copy_from_slice(body)],
                options,
                poll_budget,
            );

            for split_mode in [0u8, 3, 7] {
                let fragmented = collect_snapshot(
                    boundary,
                    split_variable_chunks(body, split_mode),
                    options,
                    poll_budget,
                );
                assert_outcome_matches(&whole, &fragmented, options);
            }

            if exhaustive_two_way {
                for split_at in 0..=body.len() {
                    let two_chunks = vec![
                        Bytes::copy_from_slice(&body[..split_at]),
                        Bytes::copy_from_slice(&body[split_at..]),
                    ];
                    let fragmented = collect_snapshot(boundary, two_chunks, options, poll_budget);
                    assert_outcome_matches(&whole, &fragmented, options);
                }
            }
        }
    }

    #[test]
    fn replay_chunk_invariance_cases() {
        // 1. Replay all multipart seed corpus files across every option combination.
        for seed in [
            include_bytes!("../corpus/fuzz_multipart_bytes/multi.seed").as_slice(),
            include_bytes!("../corpus/fuzz_multipart_bytes/multi2.seed"),
            include_bytes!("../corpus/fuzz_multipart_bytes/simple.seed"),
            include_bytes!("../corpus/fuzz_multipart_bytes/simple2.seed"),
            include_bytes!("../corpus/fuzz_multipart_bytes/simple3.seed"),
            include_bytes!("../corpus/fuzz_multipart_bytes/single.seed"),
            include_bytes!("../corpus/fuzz_multipart_bytes/variable-boundary.seed"),
        ] {
            for low_bits in 0u8..32 {
                for high_bits in [0u8, 2, 5, 7] {
                    let control = low_bits | (high_bits << 5);
                    if seed.starts_with(b"\0M") && seed.len() >= 4 {
                        let len = usize::from(seed[2]).min(seed.len() - 4);
                        let mut owned = seed.to_vec();
                        owned[3 + len] = control;
                        check_chunk_invariance(&owned);
                    } else {
                        check_chunk_invariance(&envelope("X-BOUNDARY", control, seed));
                    }
                }
            }
        }

        // 2. Exhaustive 2-way + bytewise + variable-chunk checks on compact edge cases.
        let compact_cases: &[&[u8]] = &[
            b"",
            b"--X-BOUNDARY--",
            b"--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY--   \t ",
            b"--X-BOUNDARY--   \r\n",
            b"--X-BOUNDARY--\rX",
            b"--X-BOUNDARY\rX",
            b"--X-BOUNDARY-X\r\n",
            b"--X-BOUNDARY\r\n\r\nheaderless\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data\r\n\r\nno-name\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"   \"\r\n\r\nblank-name\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: attachment; name=\"a\"\r\n\r\nwrong-disp\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"; filename=\"a%20b.txt\"\r\n\r\n\xe4\xbd\xa0\xe5\xa5\xbd\xf0\x9f\xa6\x80\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"; filename*=UTF-8''%E4%BD%A0%E5%A5%BD.txt\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n\xef\xbb\xbfhello\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"bad_utf8\"\r\n\r\nvalid-\xff-invalid\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"bad_charset\"\r\nContent-Type: text/plain; charset=not-a-real-charset\r\n\r\nhello\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"h1\"\r\nX-1: a\r\nX-2: b\r\n\r\n3-headers\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"h1\"\r\nX-1: a\r\nBad Header: b\r\n\r\nmalformed-3rd-header\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nBad Header: a\r\nX-1: b\r\nX-2: c\r\n\r\nmalformed-1st-header\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"bare_lf\"\r\n\nbody\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"dup\"\r\nContent-Type: text/plain\r\nContent-Type: text/html\r\n\r\nx\r\n--X-BOUNDARY--\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\ntruncated-payload",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\ntruncated-with-partial\r\n--X-BOU",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nmalformed-delim\r\n--X-BOUNDARY_BAD\r\n",
            b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nfirst\r\n--X-BOUNDARY\r\n\r\nsecond-unnamed\r\n--X-BOUNDARY--\r\n",
        ];
        for body in compact_cases {
            assert_all_options_and_splits("X-BOUNDARY", body, true);
        }

        // 3. Limit-precedence & boundary-threshold cases (413 vs 400 invariance).
        // 3a. Invalid UTF-8 (`strict_text` -> 400 InvalidText) vs per-field size limit (413 FieldSizeExceeded).
        for payload_len in [4096usize, 4097] {
            let mut body =
                b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"f\"\r\n\r\n".to_vec();
            body.push(0xff);
            body.resize(body.len() + payload_len - 1, b'a');
            body.extend_from_slice(b"\r\n--X-BOUNDARY--\r\n");
            assert_all_options_and_splits("X-BOUNDARY", &body, false);

            let strict_opts = ParseOptions {
                payload_mode: PayloadMode::StrictText,
                require_field_names: true,
                max_headers: Some(32),
            };
            let res = collect_snapshot(
                "X-BOUNDARY",
                split_variable_chunks(&body, 7),
                strict_opts,
                body.len() * 6 + 256,
            );
            if payload_len == 4096 {
                assert_eq!(res, Err(Error::InvalidText));
            } else {
                assert_eq!(
                    res,
                    Err(Error::FieldSizeExceeded {
                        limit: 4096,
                        field_name: Some("f".to_owned()),
                    })
                );
            }
        }

        // 3b. Field size limit (413) vs malformed delimiter / truncated EOF / trailing partial boundary,
        // including unread skipped fields (`PayloadMode::ChunksAndSkip` drops index 1).
        for suffix in [&b"\r\n--X-BOUNDARY_BAD\r\n"[..], b"", b"\r\n--X-BOU"] {
            for payload_len in [4096usize, 4097] {
                let mut body = b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"first\"\r\n\r\nok\r\n--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"second\"\r\n\r\n".to_vec();
                body.extend(std::iter::repeat_n(b'x', payload_len));
                body.extend_from_slice(suffix);
                assert_all_options_and_splits("X-BOUNDARY", &body, false);
            }
        }

        // 3c. `max_headers` (stack <=32 and heap >32) vs malformed header & `HeadersSizeExceeded` (2048 bytes).
        for header_count in [33usize, 40, 65] {
            let mut body =
                b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"many\"\r\n".to_vec();
            for i in 1..header_count {
                body.extend_from_slice(format!("X-H{i}: v\r\n").as_bytes());
            }
            body.extend_from_slice(b"\r\nok\r\n--X-BOUNDARY--\r\n");
            assert_all_options_and_splits("X-BOUNDARY", &body, false);
        }

        // Oversized header block (> 2048 bytes) that ALSO has malformed header syntax,
        // missing required field name, and > max_headers lines: 413 `HeadersSizeExceeded` must win.
        for total_headers_len in [2048usize, 2049] {
            let mut body = b"--X-BOUNDARY\r\nBad Header: x\r\nX-1: y\r\nX-2: ".to_vec();
            let prefix_after_boundary = body.len() - b"--X-BOUNDARY\r\n".len();
            let fill = total_headers_len - prefix_after_boundary - 4;
            body.extend(std::iter::repeat_n(b'z', fill));
            body.extend_from_slice(b"\r\n\r\npayload\r\n--X-BOUNDARY--\r\n");
            assert_all_options_and_splits("X-BOUNDARY", &body, false);
        }

        // 3d. Preamble limit (1024) vs malformed boundary / truncated partial boundary at EOF.
        for preamble_len in [1024usize, 1025] {
            for tail in [
                &b"\r\n--X-BOUNDARY--\r\n"[..],
                b"\r\n--X-BOUNDARY_BAD\r\n",
                b"--X-BOU",
                b"",
            ] {
                let mut body = vec![b'p'; preamble_len];
                body.extend_from_slice(tail);
                assert_all_options_and_splits("X-BOUNDARY", &body, false);
            }
        }

        // 3e. Boundary transport padding limit (256) on opening, intermediate, and closing boundaries.
        for pad_len in [256usize, 257] {
            for (prefix, suffix) in [
                (&b"--X-BOUNDARY"[..], &b"\r\n\r\nx\r\n--X-BOUNDARY--\r\n"[..]),
                (b"--X-BOUNDARY", b"X\r\n"),
                (b"--X-BOUNDARY", b""),
                (
                    b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nx\r\n--X-BOUNDARY--",
                    b"\r\n",
                ),
                (
                    b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nx\r\n--X-BOUNDARY--",
                    b"",
                ),
            ] {
                let mut body = prefix.to_vec();
                body.extend(std::iter::repeat_n(b' ', pad_len));
                body.extend_from_slice(suffix);
                assert_all_options_and_splits("X-BOUNDARY", &body, false);
            }
        }

        // 3f. Epilogue limit (512) exact vs exceeded.
        for epilogue_len in [512usize, 513] {
            let mut body =
                b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nok\r\n--X-BOUNDARY--\r\n"
                    .to_vec();
            body.extend(std::iter::repeat_n(b'e', epilogue_len));
            assert_all_options_and_splits("X-BOUNDARY", &body, false);
        }

        // 3g. Field count limit (32) vs 33rd field with malformed/unnamed headers.
        for count in [32usize, 33] {
            let mut body = Vec::new();
            for idx in 0..count {
                if idx == 32 {
                    body.extend_from_slice(b"--X-BOUNDARY\r\nBad Header: boom\r\n\r\nx\r\n");
                } else {
                    body.extend_from_slice(
                        format!(
                            "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"f{idx}\"\r\n\r\nv\r\n"
                        )
                        .as_bytes(),
                    );
                }
            }
            body.extend_from_slice(b"--X-BOUNDARY--\r\n");
            assert_all_options_and_splits("X-BOUNDARY", &body, false);
        }

        // 4. Deterministic grammar-guided adversarial mutation sweep across
        // tricky boundaries, limit thresholds, malformed syntax, and random chunkings.
        assert_structured_adversarial_mutations();
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[(self.next() as usize) % items.len()]
        }
    }

    fn split_random_chunks(body: &[u8], rng: &mut Rng) -> Vec<Bytes> {
        let mut out = Vec::new();
        let mut offset = 0;
        while offset < body.len() {
            if rng.next().is_multiple_of(5) {
                out.push(Bytes::new());
            }
            let max_step = match rng.next() % 6 {
                0 => 1,
                1 => 2,
                2 => 5,
                3 => 19,
                4 => 83,
                _ => 1029,
            };
            let len = 1 + (rng.next() as usize % max_step);
            let end = (offset + len).min(body.len());
            out.push(Bytes::copy_from_slice(&body[offset..end]));
            offset = end;
        }
        if out.is_empty() {
            out.push(Bytes::new());
        }
        out
    }

    fn assert_structured_adversarial_mutations() {
        let long_boundary = "B".repeat(70);
        let boundaries = ["B", "-B", "--B", "B-B", "a b", "X-BOUNDARY", &long_boundary];
        let headers_pool: &[&[u8]] = &[
            b"\r\n",
            b"Content-Disposition: form-data; name=\"f\"\r\n\r\n",
            b"Content-Disposition: form-data; name=\" \"\r\n\r\n",
            b"Content-Disposition: form-data\r\n\r\n",
            b"Content-Disposition: form-data; name=\"f\"; filename=\"a%20b.txt\"\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n",
            b"Content-Disposition: form-data; name=\"f\"\r\nContent-Type: text/plain; charset=unknown-999\r\n\r\n",
            b"Content-Disposition: form-data; name=\"f\"\r\nX-1: 1\r\nX-2: 2\r\n\r\n",
            b"Content-Disposition: form-data; name=\"f\"\r\nX-1: 1\r\nBad Header: 2\r\n\r\n",
            b"Content-Disposition: form-data; name=\"f\"\r\n\n",
            b"X-Null: \0\r\n\r\n",
        ];
        let pad_lengths = [0usize, 1, 2, 256, 257];
        let payload_lengths = [0usize, 1, 3, 79, 4096, 4097];
        let preamble_lengths = [0usize, 1, 1024, 1025];
        let epilogue_lengths = [0usize, 1, 512, 513];

        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..600 {
            let boundary = *rng.pick(&boundaries);
            let mut body = Vec::new();

            let pre_len = *rng.pick(&preamble_lengths);
            body.extend(std::iter::repeat_n(b'p', pre_len));
            if pre_len > 0 && !rng.next().is_multiple_of(3) {
                body.extend_from_slice(b"\r\n");
            }

            let parts = (rng.next() % 4) as usize;
            for part_idx in 0..parts {
                if part_idx > 0 {
                    body.extend_from_slice(b"\r\n");
                }
                body.extend_from_slice(b"--");
                body.extend_from_slice(boundary.as_bytes());
                let pad = *rng.pick(&pad_lengths);
                let pad_byte = if rng.next().is_multiple_of(2) {
                    b' '
                } else {
                    b'\t'
                };
                body.extend(std::iter::repeat_n(pad_byte, pad));
                match rng.next() % 6 {
                    0 => body.extend_from_slice(b"\rX"),
                    1 => body.extend_from_slice(b"-X\r\n"),
                    _ => body.extend_from_slice(b"\r\n"),
                }

                body.extend_from_slice(rng.pick(headers_pool));
                let p_len = *rng.pick(&payload_lengths);
                let fill = match rng.next() % 4 {
                    0 => b'a',
                    1 => 0xff,
                    2 => b'-',
                    _ => b'\r',
                };
                body.extend(std::iter::repeat_n(fill, p_len));
                if rng.next().is_multiple_of(5) {
                    // Embed a partial boundary prefix inside or at the end of field data.
                    let marker = format!("\r\n--{boundary}");
                    let cut = 1 + (rng.next() as usize % marker.len());
                    body.extend_from_slice(&marker.as_bytes()[..cut]);
                }
            }

            match rng.next() % 5 {
                0 => {} // Truncated at EOF without closing boundary.
                1 => {
                    if parts > 0 {
                        body.extend_from_slice(b"\r\n");
                    }
                    body.extend_from_slice(b"--");
                    body.extend_from_slice(boundary.as_bytes());
                    body.extend_from_slice(b"--");
                }
                2 => {
                    if parts > 0 {
                        body.extend_from_slice(b"\r\n");
                    }
                    body.extend_from_slice(b"--");
                    body.extend_from_slice(boundary.as_bytes());
                    body.extend_from_slice(b"_BAD\r\n");
                }
                _ => {
                    if parts > 0 {
                        body.extend_from_slice(b"\r\n");
                    }
                    body.extend_from_slice(b"--");
                    body.extend_from_slice(boundary.as_bytes());
                    body.extend_from_slice(b"--");
                    let pad = *rng.pick(&pad_lengths);
                    body.extend(std::iter::repeat_n(b' ', pad));
                    body.extend_from_slice(b"\r\n");
                    let epi = *rng.pick(&epilogue_lengths);
                    body.extend(std::iter::repeat_n(b'e', epi));
                }
            }

            let options = ParseOptions::from_control(rng.next() as u8);
            let poll_budget = body.len().saturating_mul(6).saturating_add(256);
            let whole = collect_snapshot(
                boundary,
                vec![Bytes::copy_from_slice(&body)],
                options,
                poll_budget,
            );
            let fragmented = collect_snapshot(
                boundary,
                split_random_chunks(&body, &mut rng),
                options,
                poll_budget,
            );
            assert_outcome_matches(&whole, &fragmented, options);
            let bytewise = collect_snapshot(
                boundary,
                split_variable_chunks(&body, 7),
                options,
                poll_budget,
            );
            assert_outcome_matches(&whole, &bytewise, options);
        }
    }
}
