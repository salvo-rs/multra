use std::convert::Infallible;

use bytes::Bytes;
use futures_util::stream;
use multra::{Constraints, Error, Multipart, SizeLimit};

#[tokio::test]
async fn collects_empty_and_already_consumed_fields() {
    let input = Bytes::from_static(
        b"--X\r\nContent-Disposition: form-data; name=\"empty\"\r\n\r\n\r\n--X\r\nContent-Disposition: form-data; name=\"data\"\r\n\r\nvalue\r\n--X--\r\n",
    );
    let mut multipart = Multipart::new(stream::iter([Ok::<_, Infallible>(input)]), "X").unwrap();
    assert!(
        multipart
            .next_field()
            .await
            .unwrap()
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .is_empty()
    );
    let mut field = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(field.chunk().await.unwrap().unwrap(), "value");
    assert!(field.bytes().await.unwrap().is_empty());
    assert!(multipart.next_field().await.unwrap().is_none());
}

#[tokio::test]
async fn collects_payload_at_every_input_split() {
    let input = b"--X\r\nContent-Disposition: form-data; name=\"data\"\r\n\r\nvalue\r\n--X--\r\n";
    for split in 0..=input.len() {
        let source = stream::iter([
            Ok::<_, Infallible>(Bytes::copy_from_slice(&input[..split])),
            Ok(Bytes::copy_from_slice(&input[split..])),
        ]);
        let mut multipart = Multipart::new(source, "X").unwrap();
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(field.bytes().await.unwrap(), "value");
        assert!(multipart.next_field().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn collects_many_payload_chunks() {
    let mut chunks = vec![Ok::<_, Infallible>(Bytes::from_static(
        b"--X\r\nContent-Disposition: form-data; name=\"data\"\r\n\r\n",
    ))];
    for _ in 0..128 {
        chunks.push(Ok(Bytes::from_static(b"abc")));
        chunks.push(Ok(Bytes::new()));
    }
    chunks.push(Ok(Bytes::from_static(b"\r\n--X--\r\n")));
    let mut multipart = Multipart::new(stream::iter(chunks), "X").unwrap();
    let field = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(field.bytes().await.unwrap(), "abc".repeat(128));
}

#[tokio::test]
async fn propagates_source_and_size_errors_after_partial_data() {
    let opening =
        Bytes::from_static(b"--X\r\nContent-Disposition: form-data; name=\"data\"\r\n\r\nfirst");
    let source = stream::iter([
        Ok(opening.clone()),
        Err(std::io::Error::other("source failed")),
    ]);
    let mut multipart = Multipart::new(source, "X").unwrap();
    let field = multipart.next_field().await.unwrap().unwrap();
    assert!(matches!(
        field.bytes().await,
        Err(Error::StreamReadFailed(_))
    ));

    let source = stream::iter([
        Ok::<_, Infallible>(opening),
        Ok(Bytes::from_static(b"second\r\n--X--\r\n")),
    ]);
    let constraints = Constraints::new().size_limit(SizeLimit::new().per_field(5));
    let mut multipart = Multipart::with_constraints(source, "X", constraints).unwrap();
    let field = multipart.next_field().await.unwrap().unwrap();
    assert!(matches!(
        field.bytes().await,
        Err(Error::FieldSizeExceeded { limit: 5, .. })
    ));
}

#[tokio::test]
async fn collected_chunk_survives_reading_later_fields() {
    let first = Bytes::from_static(
        b"--X\r\nContent-Disposition: form-data; name=\"first\"\r\n\r\nkeep this\r\n--X\r\nContent-Disposition: form-data; name=\"second\"\r\n\r\n",
    );
    let mut second = vec![b'x'; 128 * 1024];
    second.extend_from_slice(b"\r\n--X--\r\n");
    let source = stream::iter([Ok::<_, Infallible>(first), Ok(Bytes::from(second))]);
    let mut multipart = Multipart::new(source, "X").unwrap();
    let retained = multipart
        .next_field()
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let next = multipart
        .next_field()
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(next.len(), 128 * 1024);
    assert!(multipart.next_field().await.unwrap().is_none());
    drop(multipart);
    assert_eq!(retained, "keep this");
}

#[tokio::test]
async fn large_chunks_after_partial_headers_preserve_all_fields() {
    let mut opening = b"--X\r\nContent-Disposition: form-data; name=\"first\"\r\nX-Long: ".to_vec();
    // A valid header larger than the coalescing prefix needs several rounds
    // before the remaining source can be exposed as field data.
    opening.resize(opening.len() + 48 * 1024, b'h');
    opening.extend_from_slice(b"\r\n\r\n");
    let mut data = opening.clone();
    let payload = vec![b'x'; 128 * 1024];
    data.extend_from_slice(&payload);
    data.extend_from_slice(
        b"\r\n--X\r\nContent-Disposition: form-data; name=\"second\"\r\n\r\nlast\r\n--X--\r\n",
    );
    let data = Bytes::from(data);
    for split in [1, 4, opening.len() - 1, opening.len() + 1] {
        for skip_first in [false, true] {
            let source = stream::iter([
                Ok::<_, Infallible>(data.slice(..split)),
                Ok(data.slice(split..)),
            ]);
            let limits = SizeLimit::new()
                .whole_stream(data.len() as u64)
                .per_field(payload.len() as u64);
            let mut multipart =
                Multipart::with_constraints(source, "X", Constraints::new().size_limit(limits))
                    .unwrap();
            let first = multipart.next_field().await.unwrap().unwrap();
            assert_eq!(first.name(), Some("first"));
            if skip_first {
                drop(first);
            } else {
                assert_eq!(first.bytes().await.unwrap().as_ref(), payload);
            }
            let second = multipart.next_field().await.unwrap().unwrap();
            assert_eq!(second.name(), Some("second"));
            assert_eq!(second.index(), 1);
            assert_eq!(second.bytes().await.unwrap(), "last");
            assert!(multipart.next_field().await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn bounded_field_aggregation_enforces_call_site_limits() {
    let body = Bytes::from_static(
        b"--X\r\nContent-Disposition: form-data; name=\"small\"\r\nContent-Type: text/plain; charset=windows-1252\r\n\r\n\xe9!\r\n--X\r\nContent-Disposition: form-data; name=\"too_big\"\r\n\r\n0123456789\r\n--X--\r\n",
    );
    let mut multipart =
        Multipart::new(stream::iter([Ok::<_, Infallible>(body.clone())]), "X").unwrap();
    let first = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(
        first
            .with_collection_limit(2)
            .text_with_charset("utf-8")
            .await
            .unwrap(),
        "\u{e9}!"
    );
    let second = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(
        second.with_collection_limit(5).text().await,
        Err(Error::FieldSizeExceeded {
            limit: 5,
            field_name: Some("too_big".to_owned()),
        })
    );

    let mut multipart = Multipart::new(stream::iter([Ok::<_, Infallible>(body)]), "X").unwrap();
    assert_eq!(
        multipart
            .next_field()
            .await
            .unwrap()
            .unwrap()
            .with_collection_limit(2)
            .bytes()
            .await
            .unwrap(),
        &b"\xe9!"[..]
    );
    assert_eq!(
        multipart
            .next_field()
            .await
            .unwrap()
            .unwrap()
            .with_collection_limit(9)
            .bytes()
            .await,
        Err(Error::FieldSizeExceeded {
            limit: 9,
            field_name: Some("too_big".to_owned()),
        })
    );
}

#[cfg(feature = "json")]
#[tokio::test]
async fn json_with_limit_rejects_oversized_payload_before_deserializing() {
    #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
    struct Item {
        id: u32,
    }

    let body = Bytes::from_static(
        b"--X\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{\"id\":7}\r\n--X--\r\n",
    );
    let mut ok_parser =
        Multipart::new(stream::iter([Ok::<_, Infallible>(body.clone())]), "X").unwrap();
    assert_eq!(
        ok_parser
            .next_field()
            .await
            .unwrap()
            .unwrap()
            .with_collection_limit(8)
            .json::<Item>()
            .await
            .unwrap(),
        Item { id: 7 }
    );

    let mut err_parser = Multipart::new(stream::iter([Ok::<_, Infallible>(body)]), "X").unwrap();
    assert_eq!(
        err_parser
            .next_field()
            .await
            .unwrap()
            .unwrap()
            .with_collection_limit(7)
            .json::<Item>()
            .await,
        Err(Error::FieldSizeExceeded {
            limit: 7,
            field_name: Some("meta".to_owned()),
        })
    );
}

#[tokio::test]
async fn strict_text_rejects_malformed_data_and_unknown_charsets() {
    for (label, data, expected) in [("utf-8", 255u8, "\u{fffd}"), ("unknown", b'a', "a")] {
        let mut body =
            format!("--X\r\nContent-Type: text/plain; charset={label}\r\n\r\n").into_bytes();
        body.push(data);
        body.extend_from_slice(b"\r\n--X--\r\n");
        let source = || stream::iter([Ok::<_, Infallible>(Bytes::copy_from_slice(&body))]);
        let mut strict = Multipart::new(source(), "X").unwrap();
        let mut lossy = Multipart::new(source(), "X").unwrap();
        assert_eq!(
            strict
                .next_field()
                .await
                .unwrap()
                .unwrap()
                .strict_text()
                .await,
            Err(Error::InvalidText)
        );
        assert_eq!(
            lossy
                .next_field()
                .await
                .unwrap()
                .unwrap()
                .text()
                .await
                .unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn a_collection_limit_cannot_be_relaxed_and_does_not_change_streaming() {
    let body = Bytes::from_static(b"--X\r\nContent-Type: text/plain\r\n\r\nabc\r\n--X--\r\n");
    let source = || stream::iter([Ok::<_, Infallible>(body.clone())]);
    let mut parser = Multipart::new(source(), "X").unwrap();
    let field = parser
        .next_field()
        .await
        .unwrap()
        .unwrap()
        .with_collection_limit(2)
        .with_collection_limit(3);
    assert!(matches!(
        field.strict_text().await,
        Err(Error::FieldSizeExceeded { limit: 2, .. })
    ));
    let mut parser = Multipart::new(source(), "X").unwrap();
    let mut field = parser
        .next_field()
        .await
        .unwrap()
        .unwrap()
        .with_collection_limit(0);
    assert_eq!(field.chunk().await.unwrap().unwrap(), "abc");
}
