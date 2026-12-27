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
