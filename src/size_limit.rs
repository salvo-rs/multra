use std::collections::HashMap;

use crate::constants;

/// Represents size limit of the stream to prevent `DoS` attacks.
///
/// Please refer [`Constraints`](crate::Constraints) for more info.
#[derive(Clone, Debug)]
#[must_use]
pub struct SizeLimit {
    pub(crate) whole_stream: u64,
    pub(crate) preamble: u64,
    pub(crate) epilogue: u64,
    pub(crate) per_field: u64,
    pub(crate) headers: u64,
    pub(crate) boundary_padding: u64,
    pub(crate) field_map: HashMap<String, u64>,
}

impl SizeLimit {
    /// Creates the default secure size limits.
    ///
    /// By default, the whole stream is limited to 16 MiB, each field to 8 MiB,
    /// the preamble to 32 KiB, the epilogue to 32 KiB, each field's header
    /// block to 64 KiB, and each boundary's transport padding to 8 KiB.
    ///
    /// Use [`Self::unbounded`] when streaming arbitrarily large bodies with
    /// explicit external bounds.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates size limits with unbounded whole-stream, per-field, and epilogue
    /// budgets while retaining finite preamble, header, and boundary-padding
    /// limits.
    pub fn unbounded() -> Self {
        Self {
            whole_stream: u64::MAX,
            per_field: u64::MAX,
            epilogue: u64::MAX,
            ..Self::default()
        }
    }

    /// Sets size limit for the whole stream.
    ///
    /// The default is 16 MiB. A finite limit includes the MIME epilogue after
    /// the closing boundary, so completing iteration waits for the source to
    /// reach EOF and propagates epilogue source errors. When both
    /// `whole_stream` and [`Self::epilogue`] are set to `u64::MAX` (for
    /// example via [`Self::unbounded`]), parsing stops at the closing boundary.
    pub const fn whole_stream(mut self, limit: u64) -> Self {
        self.whole_stream = limit;
        self
    }

    /// Sets the size limit for data before the first multipart boundary.
    ///
    /// The default is 32 KiB. Multipart form submissions normally have no
    /// preamble, but MIME permits one before the first boundary.
    pub const fn preamble(mut self, limit: u64) -> Self {
        self.preamble = limit;
        self
    }

    /// Sets the size limit for data after the closing multipart boundary.
    ///
    /// The default is 32 KiB. Setting `u64::MAX` disables the independent
    /// epilogue limit; when both `whole_stream` and `epilogue` are `u64::MAX`,
    /// parsing stops at the closing boundary without waiting for source EOF.
    pub const fn epilogue(mut self, limit: u64) -> Self {
        self.epilogue = limit;
        self
    }

    /// Sets size limit for each field.
    pub const fn per_field(mut self, limit: u64) -> Self {
        self.per_field = limit;
        self
    }

    /// Sets size limit for a field's full header block.
    pub const fn headers(mut self, limit: u64) -> Self {
        self.headers = limit;
        self
    }

    /// Sets the maximum number of spaces and tabs after each boundary.
    ///
    /// The default is 8 KiB. This applies independently of field and stream
    /// limits, to opening, intermediate, and closing boundaries. The boundary
    /// marker and terminating CRLF are not included in this limit.
    pub const fn boundary_padding(mut self, limit: u64) -> Self {
        self.boundary_padding = limit;
        self
    }

    /// Sets size limit for a specific field, it overrides the
    /// [`per_field`](Self::per_field) value for this field.
    ///
    /// It is useful when you want to set a size limit on a textual field which
    /// will be stored in memory to avoid potential `DoS` attacks from
    /// attackers running the server out of memory.
    pub fn for_field<N: Into<String>>(mut self, field_name: N, limit: u64) -> Self {
        self.field_map.insert(field_name.into(), limit);
        self
    }

    pub(crate) fn extract_size_limit_for(&self, field: Option<&str>) -> u64 {
        field
            .and_then(|field| self.field_map.get(field))
            .copied()
            .unwrap_or(self.per_field)
    }
}

impl Default for SizeLimit {
    fn default() -> Self {
        Self {
            whole_stream: constants::DEFAULT_WHOLE_STREAM_SIZE_LIMIT,
            preamble: constants::DEFAULT_PREAMBLE_SIZE_LIMIT,
            epilogue: constants::DEFAULT_EPILOGUE_SIZE_LIMIT,
            per_field: constants::DEFAULT_PER_FIELD_SIZE_LIMIT,
            headers: constants::DEFAULT_HEADERS_SIZE_LIMIT,
            boundary_padding: constants::DEFAULT_BOUNDARY_PADDING_SIZE_LIMIT,
            field_map: HashMap::default(),
        }
    }
}
