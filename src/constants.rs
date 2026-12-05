pub const DEFAULT_WHOLE_STREAM_SIZE_LIMIT: u64 = u64::MAX;
pub const DEFAULT_PER_FIELD_SIZE_LIMIT: u64 = u64::MAX;
pub const DEFAULT_HEADERS_SIZE_LIMIT: u64 = 64 * 1024;
pub const DEFAULT_BOUNDARY_PADDING_SIZE_LIMIT: u64 = 8 * 1024;

// Default limit for preamble bytes (data before the first boundary). Applied
// independently of the whole-stream limit and configurable through
// `SizeLimit::preamble`.
pub const DEFAULT_PREAMBLE_SIZE_LIMIT: u64 = 32 * 1024;
pub const DEFAULT_EPILOGUE_SIZE_LIMIT: u64 = u64::MAX;

pub const MAX_HEADERS: usize = 32;
pub const BOUNDARY_EXT: &str = "--";
pub const CRLF: &str = "\r\n";
pub const CRLF_CRLF: &str = "\r\n\r\n";
