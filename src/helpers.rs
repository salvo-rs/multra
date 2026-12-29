use std::convert::TryFrom;

use bytes::Bytes;
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use httparse::Header;

pub fn convert_raw_headers_to_header_map(
    header_bytes: &Bytes,
    raw_headers: &[Header<'_>],
) -> crate::Result<HeaderMap> {
    if raw_headers.len() > crate::constants::MAX_SUPPORTED_HEADERS {
        return Err(crate::Error::ReadHeaderFailed(
            httparse::Error::TooManyHeaders,
        ));
    }
    let mut headers = HeaderMap::try_with_capacity(
        raw_headers
            .len()
            .min(crate::constants::MAX_HEADER_MAP_PREALLOC),
    )
    .map_err(|_| crate::Error::ReadHeaderFailed(httparse::Error::TooManyHeaders))?;
    let base = header_bytes.as_ptr().addr();

    for raw_header in raw_headers {
        let name = HeaderName::try_from(raw_header.name).map_err(|err| {
            crate::Error::DecodeHeaderName {
                name: raw_header.name.to_owned(),
                cause: err.into(),
            }
        })?;

        let offset = raw_header.value.as_ptr().addr().wrapping_sub(base);
        let value = if offset <= header_bytes.len()
            && raw_header.value.len() <= header_bytes.len() - offset
        {
            HeaderValue::from_maybe_shared(
                header_bytes.slice(offset..offset + raw_header.value.len()),
            )
        } else {
            HeaderValue::try_from(raw_header.value)
        }
        .map_err(|err| crate::Error::DecodeHeaderValue {
            value: raw_header.value.to_owned(),
            cause: err.into(),
        })?;

        // Raw access and structured metadata must agree on the same part.
        if (name == header::CONTENT_TYPE || name == header::CONTENT_DISPOSITION)
            && headers.contains_key(&name)
        {
            return Err(crate::Error::DuplicatePartHeader { name });
        }
        headers
            .try_append(name, value)
            .map_err(|_| crate::Error::ReadHeaderFailed(httparse::Error::TooManyHeaders))?;
    }

    Ok(headers)
}

pub fn parse_content_type(headers: &HeaderMap) -> Option<crate::content_type::ContentType<'_>> {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|val| crate::content_type::ContentType::parse_bytes(val.as_bytes()).ok())
}
