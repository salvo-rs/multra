use std::convert::Infallible;

use bytes::Bytes;
use futures_util::stream;
use multra::{Constraints, Error, Multipart, SizeLimit};

#[tokio::test]
async fn repeated_metadata_is_rejected_in_either_order() {
    for (name, first, second) in [
        (
            "Content-Disposition",
            "form-data; name=a",
            "form-data; name=b",
        ),
        ("Content-Type", "text/plain", "text/html"),
        ("Content-Type", "text/plain", "invalid"),
    ] {
        for (a, b) in [(first, second), (second, first), (first, first)] {
            let lower = name.to_ascii_lowercase();
            let body = format!("--B\r\n{name}: {a}\r\n{lower}: {b}\r\n\r\nx\r\n--B--\r\n");
            for width in [1, 2, body.len()] {
                let chunks = body
                    .as_bytes()
                    .chunks(width)
                    .map(|chunk| Ok::<_, Infallible>(Bytes::copy_from_slice(chunk)));
                let mut parser = Multipart::new(stream::iter(chunks), "B").unwrap();
                assert_eq!(
                    parser.next_field().await.unwrap_err(),
                    Error::DuplicatePartHeader {
                        name: lower.parse().unwrap()
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn other_headers_preserve_order_and_structured_headers_agree() {
    let body = Bytes::from_static(
        b"--B\r\nContent-Disposition: form-data; name=a; filename=a.txt\r\nContent-Type: text/plain; charset=windows-1252\r\nX-Repeated: first\r\nX-Repeated: last\r\n\r\n\xe9\r\n--B--\r\n",
    );
    let mut parser = Multipart::new(stream::iter([Ok::<_, Infallible>(body)]), "B").unwrap();
    let field = parser.next_field().await.unwrap().unwrap();
    assert_eq!(field.name(), Some("a"));
    assert_eq!(field.file_name(), Some("a.txt"));
    assert_eq!(
        field.headers()["content-type"],
        field.content_type().unwrap().as_ref()
    );
    let values: Vec<_> = field
        .headers()
        .get_all("x-repeated")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(values, ["first", "last"]);
    assert_eq!(field.text().await.unwrap(), "\u{e9}");
}

#[test]
fn unreachable_field_limits_are_rejected_in_either_builder_order() {
    let limits = || SizeLimit::new().for_field("b", 1);
    for rules in [
        Constraints::new()
            .allowed_fields(vec!["a"])
            .size_limit(limits()),
        Constraints::new()
            .size_limit(limits())
            .allowed_fields(vec!["a"]),
    ] {
        let source = stream::empty::<Result<Bytes, Infallible>>();
        assert_eq!(
            Multipart::with_constraints(source, "B", rules).unwrap_err(),
            Error::DisallowedFieldLimit {
                field_name: "b".into()
            }
        );
    }
}
