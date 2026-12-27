use std::convert::Infallible;

use bytes::Bytes;
use futures_util::stream;
use multra::{Constraints, Error, Multipart};

#[tokio::test]
async fn rejects_non_form_data_disposition_and_malformed_quotes_at_every_split() {
    for disposition in [
        r#"attachment; name="allowed"; filename="a.txt""#,
        r#"inline; name="allowed""#,
        r#"form-data; name="allowed"#,
        r#"form-data; name="allowed\"#,
        r#"form-data; name="allowed"junk"#,
        r#"form-data; name=allow"ed"#,
    ] {
        let body = format!("--B\r\nContent-Disposition: {disposition}\r\n\r\nx\r\n--B--\r\n");
        for split in 0..=body.len() {
            let source = stream::iter([
                Ok::<_, Infallible>(Bytes::copy_from_slice(&body.as_bytes()[..split])),
                Ok(Bytes::copy_from_slice(&body.as_bytes()[split..])),
            ]);
            let mut multipart = Multipart::with_constraints(
                source,
                "B",
                Constraints::new().allowed_fields(vec!["allowed"]),
            )
            .unwrap();
            assert_eq!(
                multipart.next_field().await.unwrap_err(),
                Error::UnknownField { field_name: None },
                "disposition={disposition:?}, split={split}"
            );
        }
    }
}

#[tokio::test]
async fn preserves_raw_obs_text_octets_in_filename_at_every_split() {
    let mut body =
        b"--B\r\nContent-Disposition: form-data; name=\"upload\"; filename=\"report-\xe9.bin\"\r\n\r\n"
            .to_vec();
    body.extend_from_slice(b"payload\r\n--B--\r\n");

    for split in 0..=body.len() {
        let source = stream::iter([
            Ok::<_, Infallible>(Bytes::copy_from_slice(&body[..split])),
            Ok(Bytes::copy_from_slice(&body[split..])),
        ]);
        let mut multipart = Multipart::new(source, "B").unwrap();
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(field.name(), Some("upload"));
        assert_eq!(field.file_name(), Some("report-\u{e9}.bin"));
        assert_eq!(field.bytes().await.unwrap(), "payload");
        assert!(multipart.next_field().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn requiring_names_is_opt_in_at_every_split() {
    for (headers, name) in [
        ("", None),
        ("Content-Type: text/plain\r\n", None),
        ("Content-Disposition: attachment; name=x\r\n", None),
        ("Content-Disposition: form-data; filename=a.txt\r\n", None),
        ("Content-Disposition: form-data; name=\"bad\r\n", None),
        ("Content-Disposition: form-data; name=\"\"\r\n", Some("")),
        (
            "Content-Disposition: form-data; name=\"  \"\r\n",
            Some("  "),
        ),
    ] {
        let body = Bytes::from(format!("--B\r\n{headers}\r\ndata\r\n--B--\r\n"));
        for split in 0..=body.len() {
            let source = || {
                stream::iter([
                    Ok::<_, Infallible>(body.slice(..split)),
                    Ok(body.slice(split..)),
                ])
            };
            let mut permissive = Multipart::new(source(), "B").unwrap();
            assert_eq!(permissive.next_field().await.unwrap().unwrap().name(), name);

            let mut strict = Multipart::with_constraints(
                source(),
                "B",
                Constraints::new().require_field_names(),
            )
            .unwrap();
            assert_eq!(
                strict.next_field().await.unwrap_err(),
                Error::UnknownField {
                    field_name: name.map(str::to_owned)
                },
                "headers={headers:?}, split={split}",
            );
            assert_eq!(strict.next_field().await.unwrap_err(), Error::ParserFailed);
        }
    }
}

#[tokio::test]
async fn required_names_preserve_exact_matches_and_apply_to_later_parts() {
    let body = Bytes::from_static(
        b"--B\r\nContent-Disposition: form-data; name=\" a;b \"\r\n\r\nok\r\n--B\r\nContent-Disposition: form-data; name=other\r\n\r\nno\r\n--B--\r\n",
    );
    let constraints = Constraints::unbounded()
        .allowed_fields(vec![" a;b "])
        .require_field_names();
    let source = stream::iter([Ok::<_, Infallible>(body)]);
    let mut multipart = Multipart::with_constraints(source, "B", constraints).unwrap();
    let field = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(field.name(), Some(" a;b "));
    assert_eq!(field.bytes().await.unwrap(), "ok");
    assert_eq!(
        multipart.next_field().await.unwrap_err(),
        Error::UnknownField {
            field_name: Some("other".into())
        },
    );
}

#[tokio::test]
async fn any_named_part_is_accepted_without_an_allowlist() {
    let body = Bytes::from_static(
        b"--B\r\nContent-Disposition: form-data; name=x\r\n\r\nok\r\n--B\r\n\r\n",
    );
    let source = stream::iter([Ok::<_, Infallible>(body)]);
    let mut multipart =
        Multipart::with_constraints(source, "B", Constraints::new().require_field_names()).unwrap();
    assert_eq!(
        multipart.next_field().await.unwrap().unwrap().name(),
        Some("x")
    );
    // A missing name is rejected even if the previous field was skipped and
    // the source has not provided the new field's payload.
    assert_eq!(
        multipart.next_field().await.unwrap_err(),
        Error::UnknownField { field_name: None }
    );
}
