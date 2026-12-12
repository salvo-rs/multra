use std::convert::Infallible;

use bytes::Bytes;
use futures_util::{StreamExt, stream};
use multra::{Constraints, Error, Multipart, SizeLimit};

const DATA: &[u8] = b"--B\r\nContent-Disposition: form-data; name=a\r\n\r\nabcdef\r\n--B\r\nContent-Disposition: form-data; name=b\r\n\r\nx\r\n--B--\r\n";

#[tokio::test]
async fn consumed_and_skipped_chunks_share_one_limit_and_terminal_state() {
    for width in [1, 3, DATA.len()] {
        for reads in [0, 1, usize::MAX] {
            let chunks = DATA
                .chunks(width)
                .map(|chunk| Ok::<_, Infallible>(Bytes::from_static(chunk)));
            let constraints = Constraints::new().size_limit(SizeLimit::new().per_field(4));
            let mut parser =
                Multipart::with_constraints(stream::iter(chunks), "B", constraints).unwrap();
            let mut field = parser.next_field().await.unwrap().unwrap();
            let mut failure = None;
            for _ in 0..reads {
                match field.chunk().await {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(err) => {
                        failure = Some(err);
                        break;
                    }
                }
            }
            drop(field);
            let error = match failure {
                Some(error) => error,
                None => parser.next_field().await.unwrap_err(),
            };
            assert_eq!(
                error,
                Error::FieldSizeExceeded {
                    limit: 4,
                    field_name: Some("a".into())
                }
            );
            assert_eq!(parser.next_field().await.unwrap_err(), Error::ParserFailed);
        }
    }
}

#[tokio::test]
async fn failed_admission_never_polls_the_source_again() {
    let head = Bytes::from_static(b"--B\r\nContent-Disposition: form-data; name=a\r\n\r\n");
    let source = stream::iter([Ok::<_, Infallible>(head)])
        .chain(stream::poll_fn(|_| panic!("polled after fatal error")));
    let constraints = Constraints::new().allowed_fields(vec!["b"]);
    let mut parser = Multipart::with_constraints(source, "B", constraints).unwrap();
    assert!(matches!(
        parser.next_field().await,
        Err(Error::UnknownField { .. })
    ));
    assert_eq!(parser.next_field().await.unwrap_err(), Error::ParserFailed);
}

#[tokio::test]
async fn a_local_collection_limit_allows_advancing_to_the_next_field() {
    let source = stream::iter([Ok::<_, Infallible>(Bytes::from_static(DATA))]);
    let mut parser = Multipart::new(source, "B").unwrap();
    let field = parser.next_field().await.unwrap().unwrap();
    assert!(matches!(
        field.with_collection_limit(3).bytes().await,
        Err(Error::FieldSizeExceeded { .. })
    ));
    let field = parser.next_field().await.unwrap().unwrap();
    assert_eq!(field.index(), 1);
    assert_eq!(field.name(), Some("b"));
    assert_eq!(field.bytes().await.unwrap(), "x");
}
