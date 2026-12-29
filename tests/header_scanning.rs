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
    use multra::{Constraints, SizeLimit};

    // Default limit is 32 headers total (Content-Disposition + 31 extra headers).
    let exact_default = part_with_extra_headers(31);
    let mut parser = Multipart::new(
        stream::iter([Ok::<_, Infallible>(Bytes::from(exact_default))]),
        "B",
    )
    .unwrap();
    let field = parser.next_field().await.unwrap().unwrap();
    assert_eq!(field.headers().len(), 32);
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
        assert_eq!(
            parser.next_field().await.unwrap_err(),
            Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
        );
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
        assert_eq!(
            ok_parser
                .next_field()
                .await
                .unwrap()
                .unwrap()
                .headers()
                .len(),
            2
        );

        let mut err_parser = Multipart::with_constraints(
            stream::iter([Ok::<_, Infallible>(Bytes::from(three_headers.clone()))]),
            "B",
            constraints,
        )
        .unwrap();
        assert_eq!(
            err_parser.next_field().await.unwrap_err(),
            Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
        );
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
    assert_eq!(field.bytes().await.unwrap(), "body");
    assert!(headerless.next_field().await.unwrap().is_none());

    let mut one_header_zero_limit = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(part_with_extra_headers(0)))]),
        "B",
        Constraints::new().max_headers(0),
    )
    .unwrap();
    assert_eq!(
        one_header_zero_limit.next_field().await.unwrap_err(),
        Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
    );
}

#[tokio::test]
async fn configurable_max_headers_supports_larger_and_unbounded_caps() {
    use multra::Constraints;

    let forty_eight_headers = part_with_extra_headers(47);
    for chunk_width in [7, forty_eight_headers.len()] {
        for max_headers in [48, 64, usize::MAX] {
            let chunks = forty_eight_headers
                .as_bytes()
                .chunks(chunk_width)
                .map(|chunk| Ok::<_, Infallible>(Bytes::copy_from_slice(chunk)));
            let mut parser = Multipart::with_constraints(
                stream::iter(chunks),
                "B",
                Constraints::new().max_headers(max_headers),
            )
            .unwrap();
            let field = parser.next_field().await.unwrap().unwrap();
            assert_eq!(field.headers().len(), 48);
            assert_eq!(field.headers()["x-extra-46"], "value-46");
            assert_eq!(field.bytes().await.unwrap(), "payload");
            assert!(parser.next_field().await.unwrap().is_none());
        }
    }

    let forty_nine_headers = part_with_extra_headers(48);
    let mut over_custom = Multipart::with_constraints(
        stream::iter([Ok::<_, Infallible>(Bytes::from(forty_nine_headers))]),
        "B",
        Constraints::new().max_headers(48),
    )
    .unwrap();
    assert_eq!(
        over_custom.next_field().await.unwrap_err(),
        Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
    );
}

#[tokio::test]
async fn rejects_header_counts_beyond_headermap_capacity_without_panicking() {
    use std::fmt::Write as _;

    use multra::{Constraints, SizeLimit};

    let permissive = Constraints::new().max_headers(usize::MAX).size_limit(
        SizeLimit::new()
            .whole_stream(1024 * 1024)
            .headers(512 * 1024),
    );

    // 40,000 short headers exceed `http::HeaderMap`'s 32,768-entry capacity and
    // must fail cleanly with `TooManyHeaders` instead of panicking.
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
    assert_eq!(
        over_total_cap.next_field().await.unwrap_err(),
        Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
    );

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
    assert_eq!(
        over_key_cap.next_field().await.unwrap_err(),
        Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)
    );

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
    assert_eq!(field.bytes().await.unwrap(), "payload");
    assert!(within_total_cap.next_field().await.unwrap().is_none());
}
