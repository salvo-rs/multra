use std::convert::Infallible;

use bytes::Bytes;
use futures_util::stream;
use multra::Multipart;

#[tokio::test]
async fn test_extended_filename_respects_the_declared_charset() {
    for (extended, expected_decoded, expected_raw, is_extended) in [
        (
            "UTF-8''%EF%BB%BFfile.txt",
            "\u{feff}file.txt",
            "\u{feff}file.txt",
            true,
        ),
        (
            "UTF-8''%FF%FEa%00",
            "fallback name.txt",
            "fallback%20name.txt",
            false,
        ),
        (
            "ISO-8859-1''%EF%BB%BFfile.txt",
            "ï»¿file.txt",
            "ï»¿file.txt",
            true,
        ),
        ("ISO-8859-1''%80.txt", "\u{80}.txt", "\u{80}.txt", true),
        ("iso-8859-1'en'%A3.txt", "£.txt", "£.txt", true),
        (
            "UTF-8''%E4%BD%A0%E5%A5%BD.txt",
            "你好.txt",
            "你好.txt",
            true,
        ),
        (
            "UTF-8''report%2520final.pdf",
            "report%20final.pdf",
            "report%20final.pdf",
            true,
        ),
        ("windows-1252''%80.txt", "€.txt", "€.txt", true),
        (
            "unknown''invalid",
            "fallback name.txt",
            "fallback%20name.txt",
            false,
        ),
        (
            "UTF-8''%E4%BD",
            "fallback name.txt",
            "fallback%20name.txt",
            false,
        ),
    ] {
        let data = format!(
            "--B\r\nContent-Disposition: form-data; name=upload; filename=fallback%20name.txt; filename*={extended}\r\n\r\nx\r\n--B--\r\n"
        );
        let source = stream::once(async move { Ok::<_, Infallible>(Bytes::from(data)) });
        let mut multipart = Multipart::new(source, "B").unwrap();
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(
            field.file_name(),
            Some(expected_decoded),
            "filename*: {extended}"
        );
        assert_eq!(
            field.file_name_raw(),
            Some(expected_raw),
            "filename*: {extended}"
        );
        assert_eq!(
            field.has_extended_file_name(),
            is_extended,
            "filename*: {extended}"
        );
        assert_eq!(field.text().await.unwrap(), "x");
        assert!(multipart.next_field().await.unwrap().is_none());
    }
}
