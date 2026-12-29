use std::fmt;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use futures_util::stream::TryStream;
use memchr::memmem::Finder;

use crate::constants;

static HEADER_DELIMITER_FINDER: LazyLock<Finder<'static>> =
    LazyLock::new(|| Finder::new(constants::CRLF_CRLF.as_bytes()).into_owned());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundaryMatch {
    Valid,
    Partial,
    Truncated,
    Malformed,
}

fn partial_boundary_suffix_len(buf: &[u8], boundary: &[u8]) -> usize {
    let max_len = buf.len().min(boundary.len().saturating_sub(1));
    if max_len == 0 {
        return 0;
    }

    let first = boundary[0];
    let tail = &buf[buf.len() - max_len..];
    for pos in memchr::memchr_iter(first, tail) {
        let candidate_len = max_len - pos;
        if tail[pos + 1..] == boundary[1..candidate_len] {
            return candidate_len;
        }
    }
    0
}

fn match_padding_and_crlf(
    bytes: &[u8],
    eof: bool,
    allow_eof: bool,
    scanned: &mut usize,
    limit: u64,
) -> crate::Result<BoundaryMatch> {
    if *scanned as u64 > limit {
        return Err(crate::Error::BoundaryPaddingSizeExceeded { limit });
    }
    // A partial delimiter stays in the buffer, but its padding must only be
    // scanned once even when the source supplies one byte per poll.
    while matches!(bytes.get(*scanned), Some(b' ' | b'\t')) {
        *scanned += 1;
        if *scanned as u64 > limit {
            return Err(crate::Error::BoundaryPaddingSizeExceeded { limit });
        }
    }

    let bytes = &bytes[*scanned..];
    if bytes.is_empty() {
        return Ok(if eof && allow_eof {
            BoundaryMatch::Valid
        } else if eof {
            BoundaryMatch::Truncated
        } else {
            BoundaryMatch::Partial
        });
    }

    Ok(match bytes {
        [b'\r', b'\n', ..] => BoundaryMatch::Valid,
        [b'\r'] if !eof => BoundaryMatch::Partial,
        [b'\r'] => BoundaryMatch::Truncated,
        _ => BoundaryMatch::Malformed,
    })
}

fn match_boundary_suffix(
    buf: &[u8],
    suffix_start: usize,
    eof: bool,
    scanned: &mut usize,
    limit: u64,
) -> crate::Result<BoundaryMatch> {
    let suffix = &buf[suffix_start..];
    match suffix {
        [] | [b'-'] if !eof => Ok(BoundaryMatch::Partial),
        [] | [b'-'] => Ok(BoundaryMatch::Truncated),
        [b'-', b'-', rest @ ..] => match_padding_and_crlf(rest, eof, true, scanned, limit),
        [b'-', ..] => Ok(BoundaryMatch::Malformed),
        _ => match_padding_and_crlf(suffix, eof, false, scanned, limit),
    }
}

pub struct StreamBuffer<S> {
    pub(crate) eof: bool,
    pub(crate) buf: Bytes,
    pending: Bytes,
    pub(crate) stream: Pin<Box<S>>,
    pub(crate) whole_stream_size_limit: u64,
    pub(crate) stream_size_counter: u64,
    boundary_padding_limit: u64,
    boundary_padding_scanned: usize,
    verified_padding_len: Option<usize>,
    awaiting_field_delimiter: bool,
    transport_padding_counter: u64,
    first_boundary_finder: Finder<'static>,
    field_boundary_finder: Finder<'static>,
    first_boundary_search_start: usize,
    header_search_start: usize,
    #[cfg(test)]
    headers_scanned_bytes: usize,
}

impl<S> StreamBuffer<S> {
    pub fn new(
        stream: S,
        whole_stream_size_limit: u64,
        boundary_padding_limit: u64,
        boundary_bytes: &[u8],
        field_boundary_bytes: &[u8],
    ) -> Self {
        Self {
            eof: false,
            buf: Bytes::new(),
            pending: Bytes::new(),
            stream: Box::pin(stream),
            whole_stream_size_limit,
            stream_size_counter: 0,
            boundary_padding_limit,
            boundary_padding_scanned: 0,
            verified_padding_len: None,
            awaiting_field_delimiter: false,
            transport_padding_counter: 0,
            first_boundary_finder: Finder::new(boundary_bytes).into_owned(),
            field_boundary_finder: Finder::new(field_boundary_bytes).into_owned(),
            first_boundary_search_start: 0,
            header_search_start: 0,
            #[cfg(test)]
            headers_scanned_bytes: 0,
        }
    }

    /// Returns whether the caller must wake if parsing still needs more input.
    pub fn poll_stream(&mut self, cx: &mut Context<'_>) -> Result<bool, crate::Error>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        if self.eof {
            return Ok(false);
        }

        if !self.pending.is_empty() {
            let data = std::mem::take(&mut self.pending);
            self.push_chunk(data);
            return Ok(true);
        }

        // Empty chunks are valid, but an always-ready source must not keep
        // this task inside a single poll indefinitely.
        for _ in 0..32 {
            match self.stream.as_mut().try_poll_next(cx) {
                Poll::Ready(Some(Ok(data))) => {
                    let data = data.into();
                    // Saturating add prevents an attacker from overflowing
                    // the counter back to zero to bypass the size check.
                    self.stream_size_counter =
                        self.stream_size_counter.saturating_add(data.len() as u64);

                    if self.stream_size_counter > self.whole_stream_size_limit {
                        return Err(crate::Error::StreamSizeExceeded {
                            limit: self.whole_stream_size_limit,
                        });
                    }

                    if data.is_empty() {
                        continue;
                    }

                    self.push_chunk(data);
                    return Ok(true);
                }
                Poll::Ready(Some(Err(err))) => {
                    return Err(crate::Error::StreamReadFailed(err.into()));
                }
                Poll::Ready(None) => {
                    self.eof = true;
                    return Ok(false);
                }
                Poll::Pending => return Ok(false),
            }
        }

        Ok(true)
    }

    fn push_chunk(&mut self, mut data: Bytes) {
        if data.is_empty() {
            return;
        }
        debug_assert!(self.pending.is_empty());
        if self.buf.is_empty() {
            // Keep source chunks shared until parsing has checked the limits.
            self.buf = data;
            return;
        }

        // Join only a bounded prefix to an incomplete header or delimiter.
        // In field data, `self.buf` only holds an unresolved boundary prefix or
        // partial padding, so coalescing a small overlap resolves split markers
        // without copying 16 KiB out of large payload chunks.
        let coalesce_limit = if self.awaiting_field_delimiter && self.boundary_padding_scanned == 0
        {
            self.field_boundary_finder.needle().len().saturating_add(64)
        } else {
            16 * 1024
        };
        let append_len = data.len().min(coalesce_limit);
        let split = data.split_to(append_len);
        let buf = match std::mem::take(&mut self.buf).try_into_mut() {
            Ok(mut buf) => {
                buf.reserve(append_len);
                buf.extend_from_slice(&split);
                buf
            }
            Err(bytes) => {
                let mut buf = BytesMut::with_capacity(bytes.len() + append_len);
                buf.extend_from_slice(&bytes);
                buf.extend_from_slice(&split);
                buf
            }
        };
        self.buf = buf.freeze();
        self.pending = data;
    }

    pub fn read_exact(&mut self, size: usize) -> Option<Bytes> {
        if size <= self.buf.len() {
            self.header_search_start = 0;
            Some(self.buf.split_to(size))
        } else {
            None
        }
    }

    pub fn peek_exact(&self, size: usize) -> Option<&[u8]> {
        self.buf.get(..size)
    }

    pub fn read_headers(&mut self) -> Option<Bytes> {
        self.verified_padding_len = None;
        self.awaiting_field_delimiter = false;
        // The boundary line has already consumed its own CRLF.
        if self.buf.starts_with(b"\r\n") {
            return self.read_exact(2);
        }
        let pattern = constants::CRLF_CRLF.as_bytes();
        let haystack = &self.buf[self.header_search_start..];
        #[cfg(test)]
        {
            self.headers_scanned_bytes += haystack.len();
        }

        if let Some(idx) = HEADER_DELIMITER_FINDER.find(haystack) {
            let end = self.header_search_start + idx + pattern.len();
            self.header_search_start = 0;
            Some(self.buf.split_to(end))
        } else {
            // A delimiter can straddle input chunks. Already searched bytes
            // need not be scanned again, except for this three-byte overlap.
            self.header_search_start = self.buf.len().saturating_sub(pattern.len() - 1);
            None
        }
    }

    pub fn find_first_boundary(&mut self, pattern: &[u8]) -> Option<usize> {
        self.verified_padding_len = None;
        self.awaiting_field_delimiter = false;
        debug_assert_eq!(pattern, self.first_boundary_finder.needle());
        let mut start = self.first_boundary_search_start;
        while let Some(relative) = self.first_boundary_finder.find(&self.buf[start..]) {
            let index = start + relative;
            if index == 0 || (index >= 2 && &self.buf[index - 2..index] == b"\r\n") {
                return Some(index);
            }
            start = index + 1;
        }

        // Retain enough overlap for a marker split across source chunks. The
        // preamble remains buffered, so preceding CRLF bytes are still visible.
        self.first_boundary_search_start = self.buf.len().saturating_sub(pattern.len() - 1);
        None
    }

    pub fn partial_pattern_suffix_len(&self, pattern: &[u8]) -> usize {
        partial_boundary_suffix_len(&self.buf, pattern)
    }

    pub fn advance(&mut self, size: usize) {
        self.header_search_start = 0;
        self.buf.advance(size);
    }

    pub fn advance_past_transport_padding(&mut self) -> crate::Result<bool> {
        self.awaiting_field_delimiter = false;
        if let Some(padding_len) = self.verified_padding_len.take() {
            self.advance(padding_len);
            self.transport_padding_counter = 0;
            return Ok(!self.buf.is_empty());
        }

        let mut padding_len = 0;
        for byte in &self.buf {
            if *byte != b' ' && *byte != b'\t' {
                break;
            }
            padding_len += 1;
            self.transport_padding_counter = self.transport_padding_counter.saturating_add(1);
            if self.transport_padding_counter > self.boundary_padding_limit {
                return Err(crate::Error::BoundaryPaddingSizeExceeded {
                    limit: self.boundary_padding_limit,
                });
            }
        }
        self.advance(padding_len);
        let done = !self.buf.is_empty();
        if done {
            self.transport_padding_counter = 0;
        }
        Ok(done)
    }

    pub fn read_field_data(
        &mut self,
        boundary: &[u8],
        field_name: Option<&str>,
        remaining: u64,
    ) -> crate::Result<Option<(bool, Bytes)>> {
        self.awaiting_field_delimiter = false;
        trace!("finding next field: {:?}", field_name);
        if self.buf.is_empty() && self.eof {
            trace!("empty buffer && EOF");
            return Err(crate::Error::IncompleteFieldData {
                field_name: field_name.map(ToOwned::to_owned),
            });
        } else if self.buf.is_empty() {
            return Ok(None);
        }

        debug_assert_eq!(boundary, self.field_boundary_finder.needle());
        let b_len = boundary.len();

        if let Some(idx) = self.field_boundary_finder.find(&self.buf) {
            // Account for confirmed payload before interpreting a broken suffix,
            // just as if the payload arrived in a separate chunk.
            if idx as u64 > remaining {
                return Ok(Some((false, self.buf.split_to(idx))));
            }
            match match_boundary_suffix(
                &self.buf,
                idx + b_len,
                self.eof,
                &mut self.boundary_padding_scanned,
                self.boundary_padding_limit,
            )? {
                BoundaryMatch::Valid => {
                    self.verified_padding_len = Some(self.boundary_padding_scanned);
                    self.boundary_padding_scanned = 0;
                    trace!("new field found at {}", idx);
                    let bytes = self.buf.split_to(idx);

                    // discard \r\n.
                    self.buf.advance(constants::CRLF.len());

                    return Ok(Some((true, bytes)));
                }
                BoundaryMatch::Partial => {
                    self.awaiting_field_delimiter = true;
                    if idx == 0 {
                        return Ok(None);
                    }

                    return Ok(Some((false, self.buf.split_to(idx))));
                }
                BoundaryMatch::Truncated => {
                    return Err(crate::Error::IncompleteStream);
                }
                BoundaryMatch::Malformed => {
                    return Err(crate::Error::MalformedDelimiter);
                }
            }
        }

        if self.eof {
            trace!("no new field found: EOF. terminating");
            return Err(crate::Error::IncompleteFieldData {
                field_name: field_name.map(ToOwned::to_owned),
            });
        }

        let preserve_len = partial_boundary_suffix_len(&self.buf, boundary);
        let readable_len = self.buf.len().saturating_sub(preserve_len);
        self.awaiting_field_delimiter = preserve_len > 0;

        if readable_len == 0 {
            Ok(None)
        } else {
            Ok(Some((false, self.buf.split_to(readable_len))))
        }
    }
}

impl<S> fmt::Debug for StreamBuffer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamBuffer").finish()
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::StreamBuffer;

    fn buffer() -> StreamBuffer<futures_util::stream::Empty<Result<Bytes, crate::Error>>> {
        StreamBuffer::new(
            futures_util::stream::empty(),
            u64::MAX,
            crate::constants::DEFAULT_BOUNDARY_PADDING_SIZE_LIMIT,
            b"--B",
            b"\r\n--B",
        )
    }

    #[test]
    fn headers_are_found_at_every_input_split() {
        let headers = b"X-Test: value\r\n\r\n";
        for split in 0..=headers.len() {
            let mut buffer = buffer();
            buffer.push_chunk(Bytes::copy_from_slice(&headers[..split]));
            let first = buffer.read_headers();
            if split == headers.len() {
                assert_eq!(first.unwrap().as_ref(), headers);
            } else {
                assert!(first.is_none());
                buffer.push_chunk(Bytes::copy_from_slice(&headers[split..]));
                buffer.push_chunk(Bytes::from_static(b"body"));
                assert_eq!(buffer.read_headers().unwrap().as_ref(), headers);
                assert_eq!(buffer.buf.as_ref(), b"body");
            }
        }
    }

    #[test]
    fn byte_fragmented_header_scanning_is_linear() {
        let headers = format!("X-Long: {}\r\n\r\n", "a".repeat(16 * 1024));
        let mut buffer = buffer();
        for (index, byte) in headers.bytes().enumerate() {
            buffer.push_chunk(Bytes::copy_from_slice(&[byte]));
            let result = buffer.read_headers();
            if index + 1 == headers.len() {
                assert_eq!(result.unwrap().as_ref(), headers.as_bytes());
            } else {
                assert!(result.is_none());
            }
        }
        assert!(buffer.headers_scanned_bytes <= 4 * headers.len());
    }

    #[test]
    fn header_search_resets_after_each_header_block() {
        let mut buffer = buffer();
        for headers in [
            "X-Long: several bytes before the delimiter\r\n\r\n",
            "X: y\r\n\r\n",
        ] {
            for byte in headers.bytes() {
                buffer.push_chunk(Bytes::copy_from_slice(&[byte]));
                if buffer.buf.len() == headers.len() {
                    assert_eq!(buffer.read_headers().unwrap().as_ref(), headers.as_bytes());
                } else {
                    assert!(buffer.read_headers().is_none());
                }
            }
        }
    }

    #[test]
    fn header_search_resets_when_buffered_bytes_are_consumed() {
        for consumption in 0..3 {
            let mut buffer = buffer();
            buffer.push_chunk(Bytes::from_static(b"          "));
            assert!(buffer.read_headers().is_none());
            match consumption {
                0 => assert_eq!(buffer.read_exact(10).unwrap().len(), 10),
                1 => buffer.advance(10),
                _ => assert!(!buffer.advance_past_transport_padding().unwrap()),
            }
            buffer.push_chunk(Bytes::from_static(b"X: y\r\n\r\n"));
            assert_eq!(buffer.read_headers().unwrap().as_ref(), b"X: y\r\n\r\n");
        }
    }

    #[test]
    fn push_chunk_coalesces_shared_and_unique_buffers_with_pending_tail() {
        for retain_clone in [false, true] {
            let mut buffer = buffer();
            let first = Bytes::from(b"prefix\r\n--".to_vec());
            let retained = retain_clone.then(|| first.clone());
            buffer.push_chunk(first);

            // Split off `prefix` so `self.buf` holds the 4-byte partial boundary
            // `\r\n--` (either uniquely owned or still shared with `retained`).
            let head = buffer.read_exact(6).unwrap();
            assert_eq!(head.as_ref(), b"prefix");
            if !retain_clone {
                drop(head);
            }

            buffer.awaiting_field_delimiter = true;
            let large_tail = vec![b'x'; 256];
            buffer.push_chunk(Bytes::from(large_tail));

            // Coalesce window in `awaiting_field_delimiter` mode is `needle.len() + 64` (69 bytes).
            let expected_coalesced = 4 + (buffer.field_boundary_finder.needle().len() + 64);
            assert_eq!(buffer.buf.len(), expected_coalesced);
            assert_eq!(buffer.pending.len(), 256 - (expected_coalesced - 4));
            assert_eq!(&buffer.buf[..4], b"\r\n--");
            assert!(buffer.buf[4..].iter().all(|&b| b == b'x'));
            drop(retained);
        }
    }

    fn naive_partial_boundary_suffix_len(buf: &[u8], boundary: &[u8]) -> usize {
        let max_len = buf.len().min(boundary.len().saturating_sub(1));

        (1..=max_len)
            .rev()
            .find(|len| buf[buf.len() - len..] == boundary[..*len])
            .unwrap_or(0)
    }

    #[test]
    fn partial_boundary_suffix_len_matches_naive_reference_exhaustively() {
        let boundaries: &[&[u8]] = &[
            b"",
            b"-",
            b"--",
            b"--B",
            b"---B",
            b"----B",
            b"\r\n--B",
            b"\r\n----B",
            b"\r\n--\r\n--B",
            b"aaaaab",
            b"abababac",
            b"\r\n--------------------------98765432109876543210",
        ];

        for boundary in boundaries {
            assert_eq!(
                super::partial_boundary_suffix_len(b"", boundary),
                naive_partial_boundary_suffix_len(b"", boundary)
            );
            assert_eq!(
                super::partial_boundary_suffix_len(b"payload without marker", boundary),
                naive_partial_boundary_suffix_len(b"payload without marker", boundary)
            );

            for prefix in [
                &b""[..],
                b"x",
                b"-",
                b"--",
                b"\r",
                b"\r\n",
                b"\r\n--",
                b"aaaa",
            ] {
                for suffix_len in 0..=boundary.len() {
                    let mut buf = prefix.to_vec();
                    buf.extend_from_slice(&boundary[..suffix_len]);
                    assert_eq!(
                        super::partial_boundary_suffix_len(&buf, boundary),
                        naive_partial_boundary_suffix_len(&buf, boundary),
                        "boundary={boundary:?}, buf={buf:?}"
                    );
                }
            }
        }

        // Exhaustively check all 4-symbol buffers up to length 6 against all
        // non-empty 4-symbol boundaries up to length 5.
        let alphabet = *b"\r\n-B";
        for b_len in 0..=5 {
            let b_combos = 1usize << (2 * b_len);
            for b_mask in 0..b_combos {
                let mut boundary = [0u8; 5];
                for (i, slot) in boundary.iter_mut().take(b_len).enumerate() {
                    *slot = alphabet[(b_mask >> (2 * i)) & 3];
                }
                let boundary = &boundary[..b_len];

                for buf_len in 0..=6 {
                    let buf_combos = 1usize << (2 * buf_len);
                    for buf_mask in 0..buf_combos {
                        let mut buf = [0u8; 6];
                        for (i, slot) in buf.iter_mut().take(buf_len).enumerate() {
                            *slot = alphabet[(buf_mask >> (2 * i)) & 3];
                        }
                        let buf = &buf[..buf_len];
                        assert_eq!(
                            super::partial_boundary_suffix_len(buf, boundary),
                            naive_partial_boundary_suffix_len(buf, boundary),
                            "boundary={boundary:?}, buf={buf:?}"
                        );
                    }
                }
            }
        }
    }
}
