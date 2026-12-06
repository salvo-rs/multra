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
