use std::fmt::{self, Display, Formatter};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A set of errors that can occur during parsing multipart stream and in other
/// operations.
#[non_exhaustive]
#[derive(Debug)]
pub enum Error {
    /// A field failed [`allowed_fields`](crate::Constraints::allowed_fields)
    /// or [`require_field_names`](crate::Constraints::require_field_names).
    /// The name is `None` if it could not be extracted.
    UnknownField { field_name: Option<String> },

    /// Strict text decoding encountered malformed data or an unknown charset.
    InvalidText,

    /// The field data is found incomplete.
    IncompleteFieldData { field_name: Option<String> },

    /// Couldn't read the field headers completely.
    IncompleteHeaders,

    /// A part supplied more than one Content-Type or Content-Disposition header.
    DuplicatePartHeader { name: http::HeaderName },

    /// A configured size override targets a field excluded by the allowlist.
    DisallowedFieldLimit { field_name: String },

    /// Failed to read headers.
    ReadHeaderFailed(httparse::Error),

    /// Failed to decode the field's raw header name to
    /// [`HeaderName`](http::header::HeaderName) type.
    DecodeHeaderName { name: String, cause: BoxError },

    /// Failed to decode the field's raw header value to
    /// [`HeaderValue`](http::header::HeaderValue) type.
    DecodeHeaderValue { value: Vec<u8>, cause: BoxError },

    /// Multipart stream is incomplete.
    IncompleteStream,

    /// A multipart boundary delimiter had an invalid suffix or line ending.
    MalformedDelimiter,

    /// Parsing already failed. The original error was returned by an earlier read.
    ParserFailed,

    /// The incoming field size exceeded the maximum limit.
    FieldSizeExceeded {
        limit: u64,
        field_name: Option<String>,
    },

    /// The incoming stream size exceeded the maximum limit.
    StreamSizeExceeded { limit: u64 },

    /// The data before the first multipart boundary exceeded the maximum
    /// limit.
    PreambleSizeExceeded { limit: u64 },

    /// The data after the closing multipart boundary exceeded the maximum
    /// limit.
    EpilogueSizeExceeded { limit: u64 },

    /// The incoming field headers exceeded the maximum limit.
    HeadersSizeExceeded { limit: u64 },

    /// A boundary's transport padding exceeded the maximum limit.
    BoundaryPaddingSizeExceeded { limit: u64 },

    /// The multipart body contains more fields than permitted.
    FieldCountExceeded { limit: usize },

    /// A multipart field contains more headers than permitted.
    HeaderCountExceeded { limit: usize },

    /// Stream read failed.
    StreamReadFailed(BoxError),

    /// The `Content-Type` header is not `multipart/form-data`.
    NoMultipart,

    /// Failed to convert the `Content-Type` to [`mime::Mime`] type.
    DecodeContentType(mime::FromStrError),

    /// The `Content-Type` header does not follow media-type parameter syntax.
    InvalidContentType { content_type: String },

    /// No boundary found in `Content-Type` header.
    NoBoundary,

    /// The boundary parameter is outside the allowed multipart boundary syntax.
    InvalidBoundary { boundary: String },

    /// Failed to decode the field data as `JSON` in
    /// [`field.json()`](crate::Field::json) method.
    #[cfg(feature = "json")]
    DecodeJson(serde_json::Error),
}

impl Error {
    /// Returns `true` when this error was caused by exceeding a configured
    /// size, field-count, or header-count limit.
    ///
    /// HTTP servers typically map these errors to `413 Content Too Large`
    /// (`StatusCode::PAYLOAD_TOO_LARGE`). Note that [`Self::StreamReadFailed`]
    /// returns `false` here; inspect [`std::error::Error::source`] if the
    /// upstream body stream enforces its own length limit.
    #[must_use]
    pub const fn is_limit_exceeded(&self) -> bool {
        matches!(
            self,
            Self::FieldSizeExceeded { .. }
                | Self::StreamSizeExceeded { .. }
                | Self::PreambleSizeExceeded { .. }
                | Self::EpilogueSizeExceeded { .. }
                | Self::HeadersSizeExceeded { .. }
                | Self::BoundaryPaddingSizeExceeded { .. }
                | Self::FieldCountExceeded { .. }
                | Self::HeaderCountExceeded { .. }
        )
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownField { field_name } => {
                let name = field_name.as_deref().unwrap_or("<unknown>");
                write!(f, "unknown field received: {name:?}")
            }
            Self::IncompleteFieldData { field_name } => {
                let name = field_name.as_deref().unwrap_or("<unknown>");
                write!(f, "field {name:?} received with incomplete data")
            }
            Self::DecodeHeaderName { name, .. } => {
                write!(f, "failed to decode field's raw header name: {name:?}")
            }
            Self::DecodeHeaderValue { .. } => {
                write!(f, "failed to decode field's raw header value")
            }
            Self::FieldSizeExceeded { limit, field_name } => {
                let name = field_name.as_deref().unwrap_or("<unknown>");
                write!(f, "field {name:?} exceeded the size limit: {limit} bytes")
            }
            Self::StreamSizeExceeded { limit } => {
                write!(f, "stream size exceeded limit: {limit} bytes")
            }
            Self::PreambleSizeExceeded { limit } => {
                write!(f, "multipart preamble exceeded limit: {limit} bytes")
            }
            Self::EpilogueSizeExceeded { limit } => {
                write!(f, "multipart epilogue exceeded limit: {limit} bytes")
            }
            Self::HeadersSizeExceeded { limit } => {
                write!(f, "field headers exceeded limit: {limit} bytes")
            }
            Self::BoundaryPaddingSizeExceeded { limit } => {
                write!(
                    f,
                    "boundary transport padding exceeded limit: {limit} bytes"
                )
            }
            Self::FieldCountExceeded { limit } => {
                write!(f, "multipart field count exceeded limit: {limit}")
            }
            Self::HeaderCountExceeded { limit } => {
                write!(f, "field header count exceeded limit: {limit}")
            }
            Self::DuplicatePartHeader { name } => write!(f, "duplicate part header: {name}"),
            Self::DisallowedFieldLimit { field_name } => {
                write!(f, "size limit for disallowed field {field_name:?}")
            }
            Self::ReadHeaderFailed(_) => write!(f, "failed to read headers"),
            Self::StreamReadFailed(_) => write!(f, "failed to read stream"),
            Self::DecodeContentType(_) => write!(f, "failed to decode Content-Type"),
            Self::InvalidContentType { content_type } => {
                write!(f, "invalid Content-Type syntax: {content_type:?}")
            }
            Self::InvalidText => write!(f, "invalid text encoding or malformed field data"),
            Self::IncompleteHeaders => write!(f, "failed to read field complete headers"),
            Self::IncompleteStream => write!(f, "incomplete multipart stream"),
            Self::ParserFailed => write!(f, "multipart parser already failed"),
            Self::MalformedDelimiter => write!(f, "malformed multipart boundary delimiter"),
            Self::NoMultipart => write!(f, "Content-Type is not multipart/form-data"),
            Self::NoBoundary => write!(f, "multipart boundary not found in Content-Type"),
            Self::InvalidBoundary { boundary } => {
                write!(f, "invalid multipart boundary: {boundary:?}")
            }
            #[cfg(feature = "json")]
            Self::DecodeJson(_) => write!(f, "failed to decode field data as JSON"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadHeaderFailed(e) => Some(e),
            Self::DecodeHeaderName { cause, .. } => Some(cause.as_ref()),
            Self::DecodeHeaderValue { cause, .. } => Some(cause.as_ref()),
            Self::StreamReadFailed(e) => Some(e.as_ref()),
            Self::DecodeContentType(e) => Some(e),
            #[cfg(feature = "json")]
            Self::DecodeJson(e) => Some(e),
            Self::UnknownField { .. }
            | Self::IncompleteFieldData { .. }
            | Self::DuplicatePartHeader { .. }
            | Self::DisallowedFieldLimit { .. }
            | Self::IncompleteHeaders
            | Self::IncompleteStream
            | Self::ParserFailed
            | Self::MalformedDelimiter
            | Self::FieldSizeExceeded { .. }
            | Self::StreamSizeExceeded { .. }
            | Self::PreambleSizeExceeded { .. }
            | Self::EpilogueSizeExceeded { .. }
            | Self::HeadersSizeExceeded { .. }
            | Self::BoundaryPaddingSizeExceeded { .. }
            | Self::FieldCountExceeded { .. }
            | Self::HeaderCountExceeded { .. }
            | Self::NoMultipart
            | Self::InvalidText
            | Self::NoBoundary
            | Self::InvalidContentType { .. }
            | Self::InvalidBoundary { .. } => None,
        }
    }
}

impl PartialEq for Error {
    #[allow(clippy::too_many_lines)]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::UnknownField { field_name: left }, Self::UnknownField { field_name: right })
            | (
                Self::IncompleteFieldData { field_name: left },
                Self::IncompleteFieldData { field_name: right },
            ) => left == right,
            (
                Self::DuplicatePartHeader { name: left },
                Self::DuplicatePartHeader { name: right },
            ) => left == right,
            (
                Self::DisallowedFieldLimit { field_name: left },
                Self::DisallowedFieldLimit { field_name: right },
            )
            | (
                Self::InvalidContentType { content_type: left },
                Self::InvalidContentType {
                    content_type: right,
                },
            )
            | (
                Self::InvalidBoundary { boundary: left },
                Self::InvalidBoundary { boundary: right },
            ) => left == right,
            (Self::ReadHeaderFailed(left), Self::ReadHeaderFailed(right)) => left == right,
            (
                Self::DecodeHeaderName {
                    name: left_name,
                    cause: left_cause,
                },
                Self::DecodeHeaderName {
                    name: right_name,
                    cause: right_cause,
                },
            ) => left_name == right_name && left_cause.to_string() == right_cause.to_string(),
            (
                Self::DecodeHeaderValue {
                    value: left_value,
                    cause: left_cause,
                },
                Self::DecodeHeaderValue {
                    value: right_value,
                    cause: right_cause,
                },
            ) => left_value == right_value && left_cause.to_string() == right_cause.to_string(),
            (
                Self::FieldSizeExceeded {
                    limit: left_limit,
                    field_name: left_name,
                },
                Self::FieldSizeExceeded {
                    limit: right_limit,
                    field_name: right_name,
                },
            ) => left_limit == right_limit && left_name == right_name,
            (
                Self::StreamSizeExceeded { limit: left },
                Self::StreamSizeExceeded { limit: right },
            )
            | (
                Self::PreambleSizeExceeded { limit: left },
                Self::PreambleSizeExceeded { limit: right },
            )
            | (
                Self::EpilogueSizeExceeded { limit: left },
                Self::EpilogueSizeExceeded { limit: right },
            )
            | (
                Self::HeadersSizeExceeded { limit: left },
                Self::HeadersSizeExceeded { limit: right },
            )
            | (
                Self::BoundaryPaddingSizeExceeded { limit: left },
                Self::BoundaryPaddingSizeExceeded { limit: right },
            ) => left == right,
            (
                Self::FieldCountExceeded { limit: left },
                Self::FieldCountExceeded { limit: right },
            )
            | (
                Self::HeaderCountExceeded { limit: left },
                Self::HeaderCountExceeded { limit: right },
            ) => left == right,
            (Self::StreamReadFailed(left), Self::StreamReadFailed(right)) => {
                left.to_string() == right.to_string()
            }
            (Self::DecodeContentType(left), Self::DecodeContentType(right)) => {
                left.to_string() == right.to_string()
            }
            #[cfg(feature = "json")]
            (Self::DecodeJson(left), Self::DecodeJson(right)) => {
                left.to_string() == right.to_string()
            }
            (Self::InvalidText, Self::InvalidText)
            | (Self::IncompleteHeaders, Self::IncompleteHeaders)
            | (Self::IncompleteStream, Self::IncompleteStream)
            | (Self::ParserFailed, Self::ParserFailed)
            | (Self::MalformedDelimiter, Self::MalformedDelimiter)
            | (Self::NoMultipart, Self::NoMultipart)
            | (Self::NoBoundary, Self::NoBoundary) => true,
            _ => false,
        }
    }
}

impl Eq for Error {}

#[cfg(test)]
mod tests {
    use super::Error;

    #[test]
    fn equality_uses_variant_data_instead_of_display_text() {
        assert_ne!(
            Error::UnknownField { field_name: None },
            Error::UnknownField {
                field_name: Some("<unknown>".to_owned())
            }
        );
        assert_ne!(
            Error::ReadHeaderFailed(httparse::Error::HeaderName),
            Error::ReadHeaderFailed(httparse::Error::HeaderValue)
        );
    }

    #[test]
    fn debug_output_preserves_variant_details() {
        let error = Error::ReadHeaderFailed(httparse::Error::HeaderName);
        assert_eq!(
            format!("{error:?}"),
            "ReadHeaderFailed(HeaderName)".to_owned()
        );
    }

    #[test]
    fn is_limit_exceeded_matches_only_resource_limit_variants() {
        for limit_error in [
            Error::FieldSizeExceeded {
                limit: 1,
                field_name: None,
            },
            Error::StreamSizeExceeded { limit: 1 },
            Error::PreambleSizeExceeded { limit: 1 },
            Error::EpilogueSizeExceeded { limit: 1 },
            Error::HeadersSizeExceeded { limit: 1 },
            Error::BoundaryPaddingSizeExceeded { limit: 1 },
            Error::FieldCountExceeded { limit: 1 },
            Error::HeaderCountExceeded { limit: 1 },
        ] {
            assert!(limit_error.is_limit_exceeded(), "{limit_error:?}");
        }

        for non_limit_error in [
            Error::UnknownField { field_name: None },
            Error::IncompleteFieldData { field_name: None },
            Error::IncompleteHeaders,
            Error::ReadHeaderFailed(httparse::Error::NewLine),
            Error::ReadHeaderFailed(httparse::Error::TooManyHeaders),
            Error::IncompleteStream,
            Error::ParserFailed,
            Error::MalformedDelimiter,
            Error::StreamReadFailed(std::io::Error::other("io").into()),
            Error::NoMultipart,
            Error::InvalidContentType {
                content_type: String::new(),
            },
            Error::NoBoundary,
            Error::InvalidBoundary {
                boundary: String::new(),
            },
        ] {
            assert!(!non_limit_error.is_limit_exceeded(), "{non_limit_error:?}");
        }
    }
}
