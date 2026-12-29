pub const DEFAULT_WHOLE_STREAM_SIZE_LIMIT: u64 = 16 * 1024 * 1024;
pub const DEFAULT_PER_FIELD_SIZE_LIMIT: u64 = 8 * 1024 * 1024;
pub const DEFAULT_HEADERS_SIZE_LIMIT: u64 = 64 * 1024;
pub const DEFAULT_BOUNDARY_PADDING_SIZE_LIMIT: u64 = 8 * 1024;

// Default limits for MIME preamble (before the first boundary) and epilogue
// (after the closing boundary).
pub const DEFAULT_PREAMBLE_SIZE_LIMIT: u64 = 32 * 1024;
pub const DEFAULT_EPILOGUE_SIZE_LIMIT: u64 = 32 * 1024;
pub const DEFAULT_MAX_FIELDS: usize = 1024;
pub const DEFAULT_MAX_HEADERS: usize = 32;
// `http::HeaderMap` stores at most `1 << 15` (32,768) total header entries and
// accepts at most `24,576` (`(1 << 15) * 3 / 4`) capacity in
// `HeaderMap::try_with_capacity` / distinct header names.
pub const MAX_SUPPORTED_HEADERS: usize = 1 << 15;
pub const MAX_HEADER_MAP_PREALLOC: usize = (1 << 15) * 3 / 4;

pub const BOUNDARY_EXT: &str = "--";
pub const CRLF: &str = "\r\n";
pub const CRLF_CRLF: &str = "\r\n\r\n";
