use std::borrow::Cow;

use encoding_rs::Encoding;
use http::header::{self, HeaderMap};

#[derive(Debug)]
pub struct ContentDisposition {
    pub(crate) field_name: Option<String>,
    pub(crate) file_name: Option<String>,
}

impl ContentDisposition {
    pub fn parse(headers: &HeaderMap) -> Self {
        headers
            .get_all(header::CONTENT_DISPOSITION)
            .iter()
            .next_back()
            .map_or_else(
                || Self {
                    field_name: None,
                    file_name: None,
                },
                |val| Self::parse_bytes(val.as_bytes()),
            )
    }

    pub(crate) fn parse_bytes(header: &[u8]) -> Self {
        let mut name_raw = None;
        let mut filename_raw = None;
        let mut filename_star_raw = None;

        for (key, rest) in content_disposition_parameters(header) {
            if name_raw.is_none() && key.eq_ignore_ascii_case(b"name") {
                name_raw = Some(rest);
            } else if filename_raw.is_none() && key.eq_ignore_ascii_case(b"filename") {
                filename_raw = Some(rest);
            } else if filename_star_raw.is_none() && key.eq_ignore_ascii_case(b"filename*") {
                filename_star_raw = Some(rest);
            }

            if name_raw.is_some() && filename_raw.is_some() && filename_star_raw.is_some() {
                break;
            }
        }

        let field_name = name_raw
            .and_then(|raw| extract_parameter_value(raw, false))
            .map(Cow::into_owned);

        let file_name = filename_star_raw
            .and_then(extract_extended_parameter_value)
            .or_else(|| {
                filename_raw
                    .and_then(|raw| extract_parameter_value(raw, true))
                    .map(Cow::into_owned)
            });

        Self {
            field_name,
            file_name,
        }
    }
}

fn trim_ascii_ws_start(bytes: &[u8]) -> &[u8] {
    bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .map_or_else(|| &bytes[bytes.len()..], |i| &bytes[i..])
}

fn trim_ascii_ws_then(bytes: &[u8], char: u8) -> Option<&[u8]> {
    match trim_ascii_ws_start(bytes) {
        [first, rest @ ..] if *first == char => Some(rest),
        _ => None,
    }
}

fn trim_ascii_ws_end(bytes: &[u8]) -> &[u8] {
    bytes
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(&bytes[..0], |i| &bytes[..=i])
}

fn trim_ascii_ws(bytes: &[u8]) -> &[u8] {
    trim_ascii_ws_end(trim_ascii_ws_start(bytes))
}

fn content_disposition_parameters(header: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    // RFC 7578 Section 4.2 requires disposition-type "form-data".
    // Consume the disposition type first, then parse each complete parameter so
    // semicolons inside quoted strings remain value bytes.
    let mut remaining = match memchr::memchr(b';', header) {
        Some(idx) if trim_ascii_ws(&header[..idx]).eq_ignore_ascii_case(b"form-data") => {
            &header[idx + 1..]
        }
        _ => &header[..0],
    };

    std::iter::from_fn(move || {
        while !remaining.is_empty() {
            let mut quoted = false;
            let mut escaped = false;
            let end = remaining
                .iter()
                .position(|&byte| {
                    if escaped {
                        escaped = false;
                    } else if quoted && byte == b'\\' {
                        escaped = true;
                    } else if byte == b'"' {
                        quoted = !quoted;
                    } else if !quoted && byte == b';' {
                        return true;
                    }
                    false
                })
                .unwrap_or(remaining.len());
            let parameter = trim_ascii_ws_start(&remaining[..end]);
            remaining = remaining.get(end + 1..).unwrap_or_default();

            let key_end = parameter
                .iter()
                .position(|byte| byte.is_ascii_whitespace() || *byte == b'=')
                .unwrap_or(parameter.len());
            let key = &parameter[..key_end];
            if !key.is_empty()
                && let Some(value) = trim_ascii_ws_then(&parameter[key_end..], b'=')
            {
                return Some((key, value));
            }
        }
        None
    })
}

fn parse_quoted_value(header: &[u8]) -> Option<(&[u8], bool)> {
    let rest = header.strip_prefix(b"\"")?;
    let (mut index, mut escaped) = (0, false);

    while index < rest.len() {
        match rest[index] {
            b'\\' => {
                escaped = true;
                if index + 1 >= rest.len() {
                    return None;
                }
                index += 2;
            }
            b'"' => {
                if !trim_ascii_ws_start(&rest[index + 1..]).is_empty() {
                    return None;
                }
                return Some((&rest[..index], escaped));
            }
            _ => index += 1,
        }
    }

    None
}

fn parse_unquoted_value(header: &[u8]) -> Option<&[u8]> {
    let value = trim_ascii_ws_end(header);
    // Unquoted values must not contain raw quotes.
    (!value.contains(&b'"')).then_some(value)
}

fn extract_parameter_value(raw: &[u8], decode_percent_encoding: bool) -> Option<Cow<'_, str>> {
    let trimmed = trim_ascii_ws_start(raw);
    let (bytes, is_escaped) = if trimmed.starts_with(b"\"") {
        parse_quoted_value(trimmed)?
    } else {
        (parse_unquoted_value(trimmed)?, false)
    };
    decode_value(bytes, is_escaped, decode_percent_encoding)
}

fn extract_extended_parameter_value(raw: &[u8]) -> Option<String> {
    let trimmed = trim_ascii_ws_start(raw);
    if trimmed.starts_with(b"\"") {
        return None;
    }
    let value = parse_unquoted_value(trimmed)?;
    decode_extended_value(value)
}

fn decode_percent_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    if !bytes.contains(&b'%') {
        return Some(bytes.to_vec());
    }

    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hi = bytes.get(index + 1)?;
            let lo = bytes.get(index + 2)?;
            if !hi.is_ascii_hexdigit() || !lo.is_ascii_hexdigit() {
                return None;
            }
            let hex = [*hi, *lo];
            decoded.push(u8::from_str_radix(std::str::from_utf8(&hex).ok()?, 16).ok()?);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }

    Some(decoded)
}

fn decode_obs_text_latin1(bytes: &[u8], is_escaped: bool) -> Option<String> {
    let mut out = String::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = if is_escaped && bytes[index] == b'\\' {
            index += 1;
            *bytes.get(index)?
        } else {
            bytes[index]
        };
        out.push(char::from(byte));
        index += 1;
    }
    Some(out)
}

fn decode_value(
    bytes: &[u8],
    is_escaped: bool,
    decode_percent_encoding: bool,
) -> Option<Cow<'_, str>> {
    let value = if let Ok(utf8) = std::str::from_utf8(bytes) {
        if is_escaped {
            let mut unquoted = String::with_capacity(utf8.len());
            let mut chars = utf8.chars();
            while let Some(ch) = chars.next() {
                unquoted.push(if ch == '\\' { chars.next()? } else { ch });
            }
            Cow::Owned(unquoted)
        } else {
            Cow::Borrowed(utf8)
        }
    } else {
        // Preserve raw obs-text octets (0x80..=0xFF) using their 1:1 ISO-8859-1
        // mapping rather than dropping `filename` to `None`.
        Cow::Owned(decode_obs_text_latin1(bytes, is_escaped)?)
    };

    // Quoted-pairs belong to the header syntax. Bytes introduced by percent
    // decoding are filename data and must not be unescaped a second time.
    if decode_percent_encoding
        && value.contains('%')
        && let Some(decoded) = decode_percent_bytes(value.as_bytes())
        && let Ok(decoded_value) = String::from_utf8(decoded)
    {
        return Some(Cow::Owned(decoded_value));
    }

    Some(value)
}

fn decode_extended_value(bytes: &[u8]) -> Option<String> {
    let value = std::str::from_utf8(bytes).ok()?;
    let mut parts = value.splitn(3, '\'');
    let charset = parts.next()?;
    let _language = parts.next()?;
    let encoded = parts.next()?;

    let decoded = decode_percent_bytes(encoded.as_bytes())?;
    if charset.eq_ignore_ascii_case("iso-8859-1") {
        // Header parameters use the declared charset, not the Web-compatible
        // Windows-1252 alias used by encoding_rs for ISO-8859-1 labels.
        return Some(decoded.into_iter().map(char::from).collect());
    }

    let encoding = Encoding::for_label(charset.as_bytes())?;
    encoding
        .decode_without_bom_handling_and_without_replacement(&decoded)
        .map(Cow::into_owned)
}

#[cfg(test)]
mod tests {
    use super::ContentDisposition;

    fn extract(header: &[u8]) -> (Option<String>, Option<String>) {
        let parsed = ContentDisposition::parse_bytes(header);
        (parsed.field_name, parsed.file_name)
    }

    #[test]
    fn test_content_disposition_name_only() {
        let (name, filename) = extract(br#"form-data; name="my_field""#);
        assert_eq!(name.as_deref(), Some("my_field"));
        assert!(filename.is_none());

        let (name, filename) = extract(br"form-data; name=my_field  ");
        assert_eq!(name.as_deref(), Some("my_field"));
        assert!(filename.is_none());

        let (name, filename) = extract(br"form-data; name  =  my_field  ");
        assert_eq!(name.as_deref(), Some("my_field"));
        assert!(filename.is_none());

        let (name, filename) = extract(br"form-data; name  =  ");
        assert_eq!(name.as_deref(), Some(""));
        assert!(filename.is_none());
    }

    #[test]
    fn test_content_disposition_extraction() {
        let (name, filename) = extract(br#"form-data; name="my_field"; filename="file abc.txt""#);
        assert_eq!(name.as_deref(), Some("my_field"));
        assert_eq!(filename.as_deref(), Some("file abc.txt"));

        let (name, filename) =
            extract("form-data; name=\"你好\"; filename=\"file abc.txt\"".as_bytes());
        assert_eq!(name.as_deref(), Some("你好"));
        assert_eq!(filename.as_deref(), Some("file abc.txt"));

        let (name, filename) = extract("form-data; name=\"কখগ\"; filename=\"你好.txt\"".as_bytes());
        assert_eq!(name.as_deref(), Some("কখগ"));
        assert_eq!(filename.as_deref(), Some("你好.txt"));
    }

    #[test]
    fn test_content_disposition_file_name_only() {
        let (name, filename) = extract(br#"form-data; filename="file-name.txt""#);
        assert_eq!(filename.as_deref(), Some("file-name.txt"));
        assert!(name.is_none());

        let (name, filename) = extract("form-data; filename=\"কখগ-你好.txt\"".as_bytes());
        assert_eq!(filename.as_deref(), Some("কখগ-你好.txt"));
        assert!(name.is_none());
    }

    #[test]
    fn test_content_distribution_misordered_fields() {
        let (name, filename) = extract(br"form-data; filename=file-name.txt; name=file");
        assert_eq!(filename.as_deref(), Some("file-name.txt"));
        assert_eq!(name.as_deref(), Some("file"));

        let (name, filename) = extract(br#"form-data; filename="file-name.txt"; name="file""#);
        assert_eq!(filename.as_deref(), Some("file-name.txt"));
        assert_eq!(name.as_deref(), Some("file"));

        let (name, filename) = extract("form-data; filename=\"你好.txt\"; name=\"কখগ\"".as_bytes());
        assert_eq!(name.as_deref(), Some("কখগ"));
        assert_eq!(filename.as_deref(), Some("你好.txt"));
    }

    #[test]
    fn test_content_disposition_name_unquoted() {
        let (name, filename) = extract(br"form-data; name=my_field");
        assert_eq!(name.as_deref(), Some("my_field"));
        assert!(filename.is_none());

        let (name, filename) = extract(br"form-data; name=my_field; filename=file-name.txt");
        assert_eq!(name.as_deref(), Some("my_field"));
        assert_eq!(filename.as_deref(), Some("file-name.txt"));
    }

    #[test]
    fn test_content_disposition_name_quoted() {
        let (name, filename) = extract(br#"form-data; name="my;f;ield""#);
        assert_eq!(name.as_deref(), Some("my;f;ield"));
        assert!(filename.is_none());

        let (name, filename) = extract(br#"form-data; name=my_field; filename = "file;name.txt""#);
        assert_eq!(name.as_deref(), Some("my_field"));
        assert_eq!(filename.as_deref(), Some("file;name.txt"));

        let (name, filename) = extract(br"form-data; name=; filename=filename.txt");
        assert_eq!(name.as_deref(), Some(""));
        assert_eq!(filename.as_deref(), Some("filename.txt"));

        let (name, filename) = extract(br#"form-data; name=";"; filename=";""#);
        assert_eq!(name.as_deref(), Some(";"));
        assert_eq!(filename.as_deref(), Some(";"));
    }

    #[test]
    fn test_content_disposition_name_escaped_quote() {
        let (name, _) = extract(br#"form-data; name="my\"field\"name""#);
        assert_eq!(name.as_deref(), Some(r#"my"field"name"#));

        let (name, _) = extract(br#"form-data; name="myfield\"name""#);
        assert_eq!(name.as_deref(), Some(r#"myfield"name"#));
    }

    #[test]
    fn test_content_disposition_case_insensitive_parameters() {
        let (name, filename) =
            extract(br#"  FORM-DATA ; NAME="my_field"; FILENAME="file-name.txt""#);
        assert_eq!(name.as_deref(), Some("my_field"));
        assert_eq!(filename.as_deref(), Some("file-name.txt"));
    }

    #[test]
    fn test_content_disposition_percent_decoded_values() {
        let (name, filename) = extract(br"form-data; name=my%20field; filename=file%20name.txt");
        assert_eq!(name.as_deref(), Some("my%20field"));
        assert_eq!(filename.as_deref(), Some("file name.txt"));

        let (name, filename) = extract(br#"form-data; name="discount%rate"; filename="100%.txt""#);
        assert_eq!(name.as_deref(), Some("discount%rate"));
        assert_eq!(filename.as_deref(), Some("100%.txt"));
    }

    #[test]
    fn test_content_disposition_filename_star_preferred() {
        let (name, filename) = extract(
            br#"form-data; name="upload"; filename="fallback.txt"; filename*=UTF-8''%E4%BD%A0%E5%A5%BD.txt"#,
        );
        assert_eq!(name.as_deref(), Some("upload"));
        assert_eq!(filename.as_deref(), Some("你好.txt"));
    }

    #[test]
    fn test_content_disposition_parameters_ignore_quoted_semicolons() {
        let headers: &[&[u8]] = &[
            br#"form-data; filename="a; name=admin;z"; name="upload""#,
            br#"form-data; filename="a\"; name=admin;z"; name="upload""#,
            br#"form-data; filename="a\\"; name="upload""#,
            br#"form-data; ignored="; name=admin;"; name=upload"#,
        ];
        for header in headers {
            assert_eq!(extract(header).0.as_deref(), Some("upload"));
        }

        let header = br#"form-data; filename="a; name=admin;"#;
        assert!(extract(header).0.is_none());
    }

    #[test]
    fn test_content_disposition_filename_parameters_ignore_quoted_semicolons() {
        for header in [
            &br#"form-data; ignored="; filename=injected.txt;"; filename="real.txt""#[..],
            &br#"form-data; name="; filename*=UTF-8''injected.txt;"; filename="real.txt""#[..],
            &br#"form-data; filename="real.txt"; ignored="; filename*=UTF-8''injected.txt;"#[..],
            &br#"form-data; ignored="; filename*=UTF-8''injected.txt;"; filename*=UTF-8''real.txt"#
                [..],
            &br#"form-data; filename*=unknown''invalid; filename="real.txt""#[..],
            &br#"form-data; filename*="UTF-8''quoted.txt"; filename="real.txt""#[..],
        ] {
            assert_eq!(extract(header).1.as_deref(), Some("real.txt"));
        }
    }

    #[test]
    fn test_content_disposition_rejects_non_form_data_and_malformed_quotes() {
        for header in [
            &br#"attachment; name="my_field"; filename="a.txt""#[..],
            &br#"inline; name="my_field""#[..],
            &br#"; name="my_field""#[..],
            &br#"form-data; name="unclosed"#[..],
            &br#"form-data; name="trailing\"#[..],
            &br#"form-data; name="closed"junk"#[..],
            &br#"form-data; name=unquoted"quote"#[..],
        ] {
            let (name, filename) = extract(header);
            assert!(
                name.is_none(),
                "header: {:?}",
                String::from_utf8_lossy(header)
            );
            assert!(
                filename.is_none(),
                "header: {:?}",
                String::from_utf8_lossy(header)
            );
        }
    }

    #[test]
    fn test_content_disposition_preserves_raw_obs_text_octets_in_filenames() {
        let (name, filename) =
            extract(b"form-data; name=\"upload\"; filename=\"report-\xe9%20final.bin\"");
        assert_eq!(name.as_deref(), Some("upload"));
        assert_eq!(filename.as_deref(), Some("report-\u{e9} final.bin"));

        let (_, escaped_filename) = extract(b"form-data; name=upload; filename=\"a\\\xff.bin\"");
        assert_eq!(escaped_filename.as_deref(), Some("a\u{ff}.bin"));
    }
}
