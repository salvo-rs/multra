use std::convert::Infallible;

use bytes::Bytes;
use futures_util::stream;
use multra::{Error, Multipart};

#[tokio::test]
async fn test_multiple_field_headers_at_every_input_split() {
    let data = b"--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"first\"\r\nX-Long: several bytes\r\n\r\none\r\n--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"second\"\r\n\r\ntwo\r\n--X-BOUNDARY--\r\n";
    for split in 0..=data.len() {
        let stream = stream::iter([
            Ok::<Bytes, Infallible>(Bytes::copy_from_slice(&data[..split])),
            Ok(Bytes::copy_from_slice(&data[split..])),
        ]);
        let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
        for (name, value) in [("first", "one"), ("second", "two")] {
            let field = multipart.next_field().await.unwrap().unwrap();
            assert_eq!(field.name(), Some(name));
            assert_eq!(field.text().await.unwrap(), value);
        }
        assert!(multipart.next_field().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn rejects_early_header_terminators_at_every_input_split() {
    for data in [
        &b"--B\r\nContent-Disposition: form-data; name=f\n\nLOST\r\n\r\nKEPT\r\n--B--\r\n"[..],
        &b"--B\r\nContent-Disposition: form-data; name=f\r\n\nLOST\r\n\r\nKEPT\r\n--B--\r\n"[..],
    ] {
        for split in 0..=data.len() {
            let source = stream::iter([
                Ok::<_, Infallible>(Bytes::copy_from_slice(&data[..split])),
                Ok(Bytes::copy_from_slice(&data[split..])),
            ]);
            let mut multipart = Multipart::new(source, "B").unwrap();
            assert!(
                matches!(
                    multipart.next_field().await,
                    Err(Error::ReadHeaderFailed(httparse::Error::NewLine))
                ),
                "accepted an early header terminator at split {split}"
            );
        }
    }
}

#[tokio::test]
async fn preserves_blank_lines_in_field_data_at_every_input_split() {
    let data =
        b"--B\r\nContent-Disposition: form-data; name=f\r\n\r\nLOST\r\n\r\nKEPT\r\n--B--\r\n";
    for split in 0..=data.len() {
        let source = stream::iter([
            Ok::<_, Infallible>(Bytes::copy_from_slice(&data[..split])),
            Ok(Bytes::copy_from_slice(&data[split..])),
        ]);
        let mut multipart = Multipart::new(source, "B").unwrap();
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(field.name(), Some("f"));
        assert_eq!(field.bytes().await.unwrap(), "LOST\r\n\r\nKEPT");
        assert!(multipart.next_field().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn header_values_share_source_bytes_without_copying() {
    let raw = Bytes::from_static(
        b"--B\r\nContent-Disposition: form-data; name=\"f\"\r\nX-Shared: zero-copy-header-value\r\n\r\nbody\r\n--B--\r\n",
    );
    let base = raw.as_ptr().addr();
    let end = base + raw.len();
    let mut multipart = Multipart::new(stream::iter([Ok::<_, Infallible>(raw)]), "B").unwrap();
    let field = multipart.next_field().await.unwrap().unwrap();
    let header_ptr = field.headers()["x-shared"].as_bytes().as_ptr().addr();
    assert!(
        (base..end).contains(&header_ptr),
        "expected X-Shared HeaderValue to slice source Bytes directly"
    );
}

#[tokio::test]
async fn headerless_fields_and_limits_are_split_independent() {
    let constraints = multra::Constraints::new().size_limit(multra::SizeLimit::new().per_field(6));
    for end in ["--", "-junk", "-"] {
        let body = format!("--B\r\n\r\na\r\n\r\nb\r\n--B\r\n\r\n1234567\r\n--B{end}");
        for split in 0..=body.len() {
            let input = stream::iter([
                Ok::<_, Infallible>(Bytes::copy_from_slice(&body.as_bytes()[..split])),
                Ok(Bytes::copy_from_slice(&body.as_bytes()[split..])),
            ]);
            let mut parts = Multipart::with_constraints(input, "B", constraints.clone()).unwrap();
            let field = parts.next_field().await.unwrap().unwrap();
            assert!(field.headers().is_empty());
            assert_eq!(field.bytes().await.unwrap(), "a\r\n\r\nb");
            assert!(matches!(
                parts.next_field().await.unwrap().unwrap().bytes().await,
                Err(Error::FieldSizeExceeded { .. })
            ));
        }
    }
}

#[tokio::test]
async fn invalid_suffix_does_not_wait_for_more_input() {
    use futures_util::{FutureExt, StreamExt};
    for prefix in ["--Bx", "--B\n", "--B--x", "--B x"] {
        let input = stream::iter([Ok::<_, Infallible>(Bytes::from_static(prefix.as_bytes()))])
            .chain(stream::pending());
        let mut parts = Multipart::new(input, "B").unwrap();
        assert!(matches!(
            parts.next_field().now_or_never(),
            Some(Err(Error::MalformedDelimiter))
        ));
    }
}

#[tokio::test]
async fn reject_repeated_disposition_parameters_before_admission() {
    for key in ["NAME", "Filename", "filename*"] {
        let body = format!(
            "--B\r\nContent-Disposition: form-data; name=a; filename=b; filename*=UTF-8''c; {key}=d\r\n\r\nx\r\n--B--"
        );
        let mut parts =
            Multipart::new(stream::iter([Ok::<_, Infallible>(Bytes::from(body))]), "B").unwrap();
        assert!(matches!(
            parts.next_field().await,
            Err(Error::ReadHeaderFailed(httparse::Error::HeaderValue))
        ));
    }
}

fn part_with_extra_headers(extra_count: usize) -> String {
    use std::fmt::Write as _;

    let mut body = String::from("--B\r\nContent-Disposition: form-data; name=\"f\"\r\n");
    for idx in 0..extra_count {
        writeln!(body, "X-Extra-{idx}: value-{idx}\r").unwrap();
    }
    body.push_str("\r\npayload\r\n--B--\r\n");
    body
}

#[tokio::test]
async fn configurable_max_headers_enforces_default_and_smaller_caps() {
    use std::error::Error as _;

    use multra::{Constraints, SizeLimit};

    let err_meta = Error::HeaderCountExceeded { limit: 32 };
    assert!(err_meta.is_limit_exceeded());
    assert_eq!(
        err_meta.to_string(),
        "field header count exceeded limit: 32"
    );
    assert!(err_meta.source().is_none());

    // Default limit is 32 headers total (Content-Disposition + 31 extra headers).
    let exact_default = part_with_extra_headers(31);
    let mut parser = Multipart::new(
        stream::iter([Ok::<_, Infallible>(Bytes::from(exact_default))]),
        "B",
    )
    .unwrap();
    let field = parser.next_field().await.unwrap().unwrap();
    assert_eq!(field.headers().len(), 32);
    assert_eq!(field.raw_header_count(), 32);
    assert_eq!(field.bytes().await.unwrap(), "payload");
    assert!(parser.next_field().await.unwrap().is_none());

    let over_default = part_with_extra_headers(32);
    for constraints in [Constraints::new(), Constraints::unbounded()] {
        let mut parser = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(over_default.clone()))]),
            "B",
            constraints,
        )
        .unwrap();
        let err = parser.next_field().await.unwrap_err();
        assert_eq!(err, Error::HeaderCountExceeded { limit: 32 });
        assert!(err.is_limit_exceeded());
        assert_eq!(parser.next_field().await.unwrap_err(), Error::ParserFailed);
    }

    // Tighter limit (< 32) enforced on stack fast path, independent of builder order.
    let two_headers = part_with_extra_headers(1);
    let three_headers = part_with_extra_headers(2);
    for constraints in [
        Constraints::new()
            .max_headers(2)
            .allowed_fields(vec!["f"])
            .size_limit(SizeLimit::new().per_field(64)),
        Constraints::new()
            .allowed_fields(vec!["f"])
            .size_limit(SizeLimit::new().per_field(64))
            .max_headers(2),
    ] {
        let mut ok_parser = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(two_headers.clone()))]),
            "B",
            constraints.clone(),
        )
        .unwrap();
        let field = ok_parser.next_field().await.unwrap().unwrap();
        assert_eq!(field.headers().len(), 2);
        assert_eq!(field.raw_header_count(), 2);

        let mut err_parser = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(three_headers.clone()))]),
            "B",
            constraints,
        )
        .unwrap();
        let err = err_parser.next_field().await.unwrap_err();
        assert_eq!(err, Error::HeaderCountExceeded { limit: 2 });
        assert!(err.is_limit_exceeded());
    }

    // Zero limit accepts headerless parts only.
    let mut headerless = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from_static(
            b"--B\r\n\r\nbody\r\n--B--\r\n",
        ))]),
        "B",
        Constraints::new().max_headers(0),
    )
    .unwrap();
    let field = headerless.next_field().await.unwrap().unwrap();
    assert!(field.headers().is_empty());
    assert_eq!(field.raw_header_count(), 0);
    assert_eq!(field.bytes().await.unwrap(), "body");
    assert!(headerless.next_field().await.unwrap().is_none());

    let mut one_header_zero_limit = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(part_with_extra_headers(0)))]),
        "B",
        Constraints::new().max_headers(0),
    )
    .unwrap();
    let err = one_header_zero_limit.next_field().await.unwrap_err();
    assert_eq!(err, Error::HeaderCountExceeded { limit: 0 });
    assert!(err.is_limit_exceeded());
}

#[tokio::test]
async fn configurable_max_headers_supports_larger_and_unbounded_caps() {
    use multra::Constraints;

    let forty_eight_headers = part_with_extra_headers(47);
    for chunk_width in [7, forty_eight_headers.len()] {
        for constraints in [
            Constraints::new().max_headers(48),
            Constraints::new().max_headers(64),
            Constraints::new().max_headers(usize::MAX),
            Constraints::new().unlimited_headers(),
        ] {
            let chunks = forty_eight_headers
                .as_bytes()
                .chunks(chunk_width)
                .map(|chunk| Ok::<_, Infallible>(Bytes::copy_from_slice(chunk)));
            let mut parser =
                Multipart::with_constraints(stream::iter(chunks), "B", constraints).unwrap();
            let field = parser.next_field().await.unwrap().unwrap();
            assert_eq!(field.headers().len(), 48);
            assert_eq!(field.raw_header_count(), 48);
            assert_eq!(field.headers()["x-extra-46"], "value-46");
            assert_eq!(field.bytes().await.unwrap(), "payload");
            assert!(parser.next_field().await.unwrap().is_none());
        }
    }

    // Boundary between stack fast path (33 slots) and heap fallback (34+ slots).
    let thirty_three_headers = part_with_extra_headers(32);
    let thirty_four_headers = part_with_extra_headers(33);
    let mut exact_33 = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(thirty_three_headers))]),
        "B",
        Constraints::new().max_headers(33),
    )
    .unwrap();
    let field = exact_33.next_field().await.unwrap().unwrap();
    assert_eq!(field.raw_header_count(), 33);
    assert_eq!(field.bytes().await.unwrap(), "payload");

    let mut over_33 = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(thirty_four_headers))]),
        "B",
        Constraints::new().max_headers(33),
    )
    .unwrap();
    assert_eq!(
        over_33.next_field().await.unwrap_err(),
        Error::HeaderCountExceeded { limit: 33 }
    );

    let forty_nine_headers = part_with_extra_headers(48);
    let mut over_custom = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(forty_nine_headers))]),
        "B",
        Constraints::new().max_headers(48),
    )
    .unwrap();
    let err = over_custom.next_field().await.unwrap_err();
    assert_eq!(err, Error::HeaderCountExceeded { limit: 48 });
    assert!(err.is_limit_exceeded());
}

#[tokio::test]
async fn repeated_headers_and_anonymous_parts_count_toward_raw_header_limit() {
    use multra::Constraints;

    // Repeated headers with the same name count individually toward both
    // `max_headers` and `Field::raw_header_count`, even on anonymous parts.
    let anonymous_two = "--B\r\nX-Tag: first\r\nX-Tag: second\r\n\r\nanon\r\n--B--\r\n";
    let mut ok_anon = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from_static(
            anonymous_two.as_bytes(),
        ))]),
        "B",
        Constraints::new().max_headers(2),
    )
    .unwrap();
    let field = ok_anon.next_field().await.unwrap().unwrap();
    assert_eq!(field.name(), None);
    assert_eq!(field.raw_header_count(), 2);
    assert_eq!(field.headers().keys_len(), 1);
    assert_eq!(field.bytes().await.unwrap(), "anon");
    assert!(ok_anon.next_field().await.unwrap().is_none());

    let anonymous_three =
        "--B\r\nX-Tag: first\r\nX-Tag: second\r\nX-Tag: third\r\n\r\nanon\r\n--B--\r\n";
    let mut over_anon = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from_static(
            anonymous_three.as_bytes(),
        ))]),
        "B",
        Constraints::new().max_headers(2),
    )
    .unwrap();
    let err = over_anon.next_field().await.unwrap_err();
    assert_eq!(err, Error::HeaderCountExceeded { limit: 2 });
    assert!(err.is_limit_exceeded());

    // 50 headers with repeated names under `unlimited_headers()` report exact raw count.
    let mut fifty_repeated = String::from("--B\r\nContent-Disposition: form-data; name=\"f\"\r\n");
    for idx in 0..49 {
        use std::fmt::Write as _;
        writeln!(fifty_repeated, "X-Repeat: v-{idx}\r").unwrap();
    }
    fifty_repeated.push_str("\r\npayload\r\n--B--\r\n");
    let mut unlimited = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(fifty_repeated))]),
        "B",
        Constraints::new().unlimited_headers(),
    )
    .unwrap();
    let field = unlimited.next_field().await.unwrap().unwrap();
    assert_eq!(field.raw_header_count(), 50);
    assert_eq!(field.headers().keys_len(), 2);
    assert_eq!(field.bytes().await.unwrap(), "payload");
    assert!(unlimited.next_field().await.unwrap().is_none());
}

#[tokio::test]
async fn malformed_header_syntax_is_never_misclassified_as_header_count_exceeded() {
    use multra::Constraints;

    // 1. At `max_headers(0)`: invalid header name, missing colon, and bare-LF
    // early terminator must fail with `ReadHeaderFailed` (400, not 413).
    for malformed in [
        &b"--B\r\nBad Header: value\r\n\r\nbody\r\n--B--\r\n"[..],
        &b"--B\r\nmissing-colon\r\n\r\nbody\r\n--B--\r\n"[..],
        &b"--B\r\n\nLOST\r\n\r\nbody\r\n--B--\r\n"[..],
        &b"--B\r\nX-Null: \0\r\n\r\nbody\r\n--B--\r\n"[..],
    ] {
        let mut parser = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from_static(malformed))]),
            "B",
            Constraints::new().max_headers(0),
        )
        .unwrap();
        let err = parser.next_field().await.unwrap_err();
        assert!(
            matches!(err, Error::ReadHeaderFailed(_)),
            "expected ReadHeaderFailed for {malformed:?}, got {err:?}"
        );
        assert!(!err.is_limit_exceeded());
    }

    // 2. When `limit` valid headers are followed by a malformed `(limit + 1)`-th
    // header line (tested across stack `2`, default `32`, boundary `33`, and heap `48`),
    // syntax failure (`is_limit_exceeded() == false`) must still be reported.
    for limit in [2usize, 32, 33, 48] {
        for bad_line in [
            "Bad Header: boom\r\n",
            "no-colon-line\r\n",
            "X-Bad-Val: \0\r\n",
            "\nLOST\r\n",
        ] {
            let mut body = String::from("--B\r\n");
            for idx in 0..limit {
                use std::fmt::Write as _;
                writeln!(body, "X-H-{idx}: ok\r").unwrap();
            }
            body.push_str(bad_line);
            body.push_str("\r\nbody\r\n--B--\r\n");

            let mut parser = Multipart::with_constraints(
                stream::iter([Ok::<_, Infallible>(Bytes::from(body))]),
                "B",
                Constraints::new().max_headers(limit),
            )
            .unwrap();
            let err = parser.next_field().await.unwrap_err();
            assert!(
                matches!(err, Error::ReadHeaderFailed(_)),
                "limit={limit}, bad_line={bad_line:?}: expected ReadHeaderFailed, got {err:?}"
            );
            assert!(!err.is_limit_exceeded());
        }
    }
}

#[tokio::test]
async fn rejects_header_counts_beyond_headermap_capacity_without_panicking() {
    use std::fmt::Write as _;

    use multra::{Constraints, SizeLimit};

    for base in [
        Constraints::new().max_headers(usize::MAX),
        Constraints::new().unlimited_headers(),
    ] {
        let permissive = base.size_limit(
            SizeLimit::new()
                .whole_stream(1024 * 1024)
                .headers(512 * 1024),
        );

        // 40,000 short headers exceed `http::HeaderMap`'s 32,768-entry capacity and
        // must fail cleanly with `TooManyHeaders` (`is_limit_exceeded() == false`)
        // instead of panicking.
        let mut forty_thousand = String::with_capacity(220_000);
        forty_thousand.push_str("--B\r\nContent-Disposition: form-data; name=\"f\"\r\n");
        for _ in 0..40_000 {
            forty_thousand.push_str("x:1\r\n");
        }
        forty_thousand.push_str("\r\npayload\r\n--B--\r\n");

        let mut over_total_cap = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(forty_thousand))]),
            "B",
            permissive.clone(),
        )
        .unwrap();
        let err = over_total_cap.next_field().await.unwrap_err();
        assert_eq!(
            err,
            Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
        );
        assert!(!err.is_limit_exceeded());

        // 25,000 distinct header names exceed `http::HeaderMap`'s 24,576-key table
        // limit even though total headers <= 32,768; `try_append` must reject cleanly.
        let mut distinct_overflow = String::with_capacity(260_000);
        distinct_overflow.push_str("--B\r\nContent-Disposition: form-data; name=\"f\"\r\n");
        for idx in 0..25_000 {
            writeln!(distinct_overflow, "h{idx}:1\r").unwrap();
        }
        distinct_overflow.push_str("\r\npayload\r\n--B--\r\n");

        let mut over_key_cap = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(distinct_overflow))]),
            "B",
            permissive.clone(),
        )
        .unwrap();
        let err = over_key_cap.next_field().await.unwrap_err();
        assert_eq!(
            err,
            Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
        );
        assert!(!err.is_limit_exceeded());

        // 30,000 repeated headers (> 24,576 prealloc cap, <= 32,768 total cap) still
        // succeed without `HeaderMap::with_capacity` panicking.
        let mut thirty_thousand_repeated = String::with_capacity(160_000);
        thirty_thousand_repeated.push_str("--B\r\nContent-Disposition: form-data; name=\"f\"\r\n");
        for _ in 0..30_000 {
            thirty_thousand_repeated.push_str("x:1\r\n");
        }
        thirty_thousand_repeated.push_str("\r\npayload\r\n--B--\r\n");

        let mut within_total_cap = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(thirty_thousand_repeated))]),
            "B",
            permissive,
        )
        .unwrap();
        let field = within_total_cap.next_field().await.unwrap().unwrap();
        assert_eq!(field.headers().len(), 30_001);
        assert_eq!(field.raw_header_count(), 30_001);
        assert_eq!(field.bytes().await.unwrap(), "payload");
        assert!(within_total_cap.next_field().await.unwrap().is_none());
    }
}
