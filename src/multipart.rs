use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::stream::TryStream;
use http::HeaderMap;
#[cfg(feature = "tokio-io")]
use {tokio::io::AsyncRead, tokio_util::io::ReaderStream};

use crate::buffer::StreamBuffer;
use crate::constraints::Constraints;
use crate::content_disposition::ContentDisposition;
use crate::error::Error;
use crate::field::Field;
use crate::{Result, constants, helpers};

/// Repeated `Content-Disposition` and `Content-Type` headers in a part
/// are rejected as ambiguous. Other repeated headers retain their order.
///
/// Represents the implementation of `multipart/form-data` formatted data.
///
/// This will parse the source stream into [`Field`] instances via
/// [`next_field()`](Self::next_field).
///
/// # Errors and cancellation
///
/// Stop parsing and discard this instance after a stream, parsing, or
/// constraint error. Further calls to [`Self::next_field`] return
/// [`Error::ParserFailed`] without polling the source. A local collection
/// limit (e.g. [`Field::with_collection_limit`]) does not fail the parser.
///
/// Cancelling a pending [`Self::next_field`] or [`Field::chunk`] operation keeps
/// the parsing progress in this instance, so that operation can be retried.
///
/// # Field Exclusivity
///
/// A `Field` borrows its parent `Multipart` mutably, so the borrow checker
/// guarantees at compile time that at most one `Field` from a given `Multipart`
/// instance is live at once:
///
/// ```compile_fail
/// use std::convert::Infallible;
///
/// use bytes::Bytes;
/// use futures_util::stream::once;
/// use multra::Multipart;
///
/// async fn run() {
///     let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; \
///         name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
///
///     let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
///     let mut multipart = Multipart::new(stream, "X-BOUNDARY");
///
///     let field1 = multipart.next_field().await;
///     let field2 = multipart.next_field().await;
///     drop((field1, field2));
/// }
/// ```
///
/// # Examples
///
/// ```
/// use std::convert::Infallible;
///
/// use bytes::Bytes;
/// use futures_util::stream::once;
/// use multra::Multipart;
///
/// # async fn run() {
/// let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; \
///     name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
///
/// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
/// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
///
/// while let Some(field) = multipart.next_field().await.unwrap() {
///     println!("Field: {:?}", field.text().await)
/// }
/// # }
/// # tokio::runtime::Runtime::new().unwrap().block_on(run());
/// ```
pub struct Multipart<S> {
    state: MultipartState<S>,
}

impl<S> fmt::Debug for Multipart<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Multipart")
            .field("state", &self.state)
            .finish()
    }
}

pub struct MultipartState<S> {
    pub(crate) buffer: StreamBuffer<S>,
    pub(crate) boundary_bytes: Vec<u8>,
    pub(crate) field_boundary_bytes: Vec<u8>,
    pub(crate) stage: StreamingStage,
    pub(crate) next_field_idx: usize,
    pub(crate) curr_field_name: Option<String>,
    pub(crate) curr_field_size_limit: u64,
    pub(crate) curr_field_size_counter: u64,
    pub(crate) epilogue_size_counter: u64,
    pub(crate) constraints: Constraints,
}

impl<S> MultipartState<S> {
    /// A chunk counts toward the same field limit whether returned or skipped.
    pub(crate) fn read_field_chunk(&mut self) -> Result<Option<(bool, Bytes)>> {
        let Some((done, bytes)) = self.buffer.read_field_data(
            &self.field_boundary_bytes,
            self.curr_field_name.as_deref(),
            self.curr_field_size_limit
                .saturating_sub(self.curr_field_size_counter),
        )?
        else {
            return Ok(None);
        };
        self.curr_field_size_counter = self
            .curr_field_size_counter
            .saturating_add(bytes.len() as u64);
        if self.curr_field_size_counter > self.curr_field_size_limit {
            return Err(Error::FieldSizeExceeded {
                limit: self.curr_field_size_limit,
                field_name: self.curr_field_name.clone(),
            });
        }
        if done {
            self.stage = StreamingStage::ReadingBoundary;
        }
        Ok(Some((done, bytes)))
    }
}

impl<S> fmt::Debug for MultipartState<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultipartState")
            .field("buffer", &self.buffer)
            .field("boundary_bytes", &self.boundary_bytes)
            .field("field_boundary_bytes", &self.field_boundary_bytes)
            .field("stage", &self.stage)
            .field("next_field_idx", &self.next_field_idx)
            .field("curr_field_name", &self.curr_field_name)
            .field("curr_field_size_limit", &self.curr_field_size_limit)
            .field("curr_field_size_counter", &self.curr_field_size_counter)
            .field("epilogue_size_counter", &self.epilogue_size_counter)
            .field("constraints", &self.constraints)
            .finish()
    }
}

struct PreparedField {
    headers: HeaderMap,
    raw_header_count: usize,
    field_idx: usize,
    content_disposition: ContentDisposition,
}

const STACK_HEADER_SLOTS: usize = constants::DEFAULT_MAX_HEADERS + 1;

fn parse_part_headers(
    header_bytes: &Bytes,
    max_headers: Option<usize>,
) -> Result<(HeaderMap, usize)> {
    let configured_limit = max_headers.filter(|&limit| limit <= constants::MAX_SUPPORTED_HEADERS);
    let finish = |status: httparse::Status<(usize, &[httparse::Header<'_>])>| match status {
        httparse::Status::Complete((consumed, raw_headers)) => {
            // The buffer and header parser must agree on where the
            // header block ends. Otherwise a bare-LF empty line can
            // make bytes from the field body disappear as headers.
            if consumed != header_bytes.len() {
                return Err(Error::ReadHeaderFailed(httparse::Error::NewLine));
            }
            if let Some(limit) = configured_limit
                && raw_headers.len() > limit
            {
                return Err(Error::HeaderCountExceeded { limit });
            }
            let raw_header_count = raw_headers.len();
            let headers = helpers::convert_raw_headers_to_header_map(header_bytes, raw_headers)?;
            Ok((headers, raw_header_count))
        }
        httparse::Status::Partial => Err(Error::IncompleteHeaders),
    };

    let mut stack_headers = [httparse::EMPTY_HEADER; STACK_HEADER_SLOTS];
    if let Some(limit) = configured_limit
        && limit < stack_headers.len()
    {
        return match httparse::parse_headers(header_bytes, &mut stack_headers[..=limit]) {
            Ok(status) => finish(status),
            Err(httparse::Error::TooManyHeaders) => Err(Error::HeaderCountExceeded { limit }),
            Err(err) => Err(Error::ReadHeaderFailed(err)),
        };
    }

    match httparse::parse_headers(header_bytes, &mut stack_headers) {
        Ok(status) => finish(status),
        Err(httparse::Error::TooManyHeaders) => {
            // Each valid header line requires at least `a:\n` (3 bytes), so a
            // block of `len` bytes cannot contain more than `len / 3` valid
            // headers. One extra slot ensures any trailing line is still parsed
            // rather than misreported as a count overflow.
            let max_possible = (header_bytes.len() / 3).saturating_add(1);
            let max_slots =
                configured_limit.map_or(constants::MAX_SUPPORTED_HEADERS + 1, |limit| limit + 1);
            let cap = max_slots.min(max_possible);
            let mut heap_headers = vec![httparse::EMPTY_HEADER; cap];
            match httparse::parse_headers(header_bytes, &mut heap_headers) {
                Ok(status) => finish(status),
                Err(httparse::Error::TooManyHeaders) => configured_limit.map_or(
                    Err(Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)),
                    |limit| Err(Error::HeaderCountExceeded { limit }),
                ),
                Err(err) => Err(Error::ReadHeaderFailed(err)),
            }
        }
        Err(err) => Err(Error::ReadHeaderFailed(err)),
    }
}

struct NextField<'a, S> {
    multipart: Option<&'a mut Multipart<S>>,
}

impl<'a, S> Future for NextField<'a, S>
where
    S: TryStream,
    S::Ok: Into<Bytes>,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Output = Result<Option<Field<'a, S>>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let multipart = this
            .multipart
            .as_mut()
            .expect("NextField polled after completion");

        match multipart.poll_next_field_ready(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(None)) => {
                this.multipart = None;
                Poll::Ready(Ok(None))
            }
            Poll::Ready(Err(err)) => {
                this.multipart = None;
                Poll::Ready(Err(err))
            }
            Poll::Ready(Ok(Some(prepared))) => {
                let multipart = this.multipart.take().expect("multipart present");
                Poll::Ready(Ok(Some(Field::new(
                    &mut multipart.state,
                    prepared.headers,
                    prepared.raw_header_count,
                    prepared.field_idx,
                    prepared.content_disposition,
                ))))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamingStage {
    FindingFirstBoundary,
    ReadingBoundary,
    DeterminingBoundaryType,
    ReadingTransportPadding,
    ReadingClosingTransportPadding,
    ReadingFieldHeaders,
    ReadingFieldData,
    ReadingEpilogue,
    Eof,
    Failed,
}

impl<S> Multipart<S>
where
    S: TryStream,
    S::Ok: Into<Bytes>,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    /// Construct a new `Multipart` instance with the given [`Bytes`] stream,
    /// validated boundary, and secure default [`Constraints`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidBoundary`] if the boundary is empty, longer
    /// than 70 bytes, or contains characters that are not valid in a multipart
    /// boundary.
    pub fn new<B>(stream: S, boundary: B) -> Result<Self>
    where
        B: Into<String>,
    {
        Self::with_constraints(stream, boundary, Constraints::default())
    }

    /// Construct a constrained `Multipart` instance after validating the
    /// boundary.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidBoundary`] if the boundary is empty, longer
    /// than 70 bytes, or contains characters that are not valid in a multipart
    /// boundary. Returns [`Error::DisallowedFieldLimit`] if a size override
    /// targets a field excluded by the allowlist.
    pub fn with_constraints<B>(stream: S, boundary: B, constraints: Constraints) -> Result<Self>
    where
        B: Into<String>,
    {
        let boundary = boundary.into();
        crate::validate_boundary(&boundary)?;

        constraints.validate()?;
        let mut field_boundary_bytes = Vec::with_capacity(
            constants::CRLF.len() + constants::BOUNDARY_EXT.len() + boundary.len(),
        );
        field_boundary_bytes.extend_from_slice(constants::CRLF.as_bytes());
        field_boundary_bytes.extend_from_slice(constants::BOUNDARY_EXT.as_bytes());
        field_boundary_bytes.extend_from_slice(boundary.as_bytes());
        let boundary_bytes = field_boundary_bytes[constants::CRLF.len()..].to_vec();

        Ok(Self {
            state: MultipartState {
                buffer: StreamBuffer::new(
                    stream,
                    constraints.size_limit.whole_stream,
                    constraints.size_limit.boundary_padding,
                    &boundary_bytes,
                    &field_boundary_bytes,
                ),
                boundary_bytes,
                field_boundary_bytes,
                stage: StreamingStage::FindingFirstBoundary,
                next_field_idx: 0,
                curr_field_name: None,
                curr_field_size_limit: constraints.size_limit.per_field,
                curr_field_size_counter: 0,
                epilogue_size_counter: 0,
                constraints,
            },
        })
    }

    /// Yields the next [`Field`] if available.
    ///
    /// # Errors
    ///
    /// Returns an error if the input stream cannot be read, the multipart data
    /// is malformed, or a configured constraint is violated.
    pub async fn next_field(&mut self) -> Result<Option<Field<'_, S>>> {
        NextField {
            multipart: Some(self),
        }
        .await
    }

    /// Yields the next [`Field`] if available.
    ///
    /// # Errors
    ///
    /// Returns an error if the input stream cannot be read, the multipart data
    /// is malformed, or a configured constraint is violated.
    pub fn poll_next_field(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Field<'_, S>>>> {
        match self.poll_next_field_ready(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(None)),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Ready(Ok(Some(prepared))) => Poll::Ready(Ok(Some(Field::new(
                &mut self.state,
                prepared.headers,
                prepared.raw_header_count,
                prepared.field_idx,
                prepared.content_disposition,
            )))),
        }
    }

    fn poll_next_field_ready(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<PreparedField>>> {
        if self.state.stage == StreamingStage::Failed {
            return Poll::Ready(Err(Error::ParserFailed));
        }
        let result = self.poll_next_field_inner(cx);
        if matches!(result, Poll::Ready(Err(_))) {
            self.state.stage = StreamingStage::Failed;
        }
        result
    }

    fn poll_next_field_inner(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<PreparedField>>> {
        let result = Self::poll_next_field_from_buffer(&mut self.state);
        if result.is_ready() {
            return result;
        }

        // Batch up to 32 ready chunks when discarding unread field data or
        // draining an epilogue, while keeping header/boundary reads at one
        // chunk per poll.
        let max_reads = if matches!(
            self.state.stage,
            StreamingStage::ReadingFieldData | StreamingStage::ReadingEpilogue
        ) {
            32
        } else {
            1
        };

        let mut needs_wake = false;
        for _ in 0..max_reads {
            let buffered_len = self.state.buffer.buf.len();
            needs_wake = self.state.buffer.poll_stream(cx)?;
            let has_new_input =
                self.state.buffer.eof || self.state.buffer.buf.len() != buffered_len;

            if !has_new_input {
                break;
            }

            let result = Self::poll_next_field_from_buffer(&mut self.state);
            if result.is_ready() {
                return result;
            }

            if !matches!(
                self.state.stage,
                StreamingStage::ReadingFieldData | StreamingStage::ReadingEpilogue
            ) {
                break;
            }
        }

        if needs_wake {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }

    #[allow(clippy::too_many_lines)] // The stages form one explicit parser state machine.
    fn poll_next_field_from_buffer(
        state: &mut MultipartState<S>,
    ) -> Poll<Result<Option<PreparedField>>> {
        if state.stage == StreamingStage::Eof {
            return Poll::Ready(Ok(None));
        }

        if state.stage == StreamingStage::FindingFirstBoundary {
            let preamble_limit = state.constraints.size_limit.preamble;
            if let Some(preamble_len) = state.buffer.find_first_boundary(&state.boundary_bytes) {
                if preamble_len as u64 > preamble_limit {
                    return Poll::Ready(Err(Error::PreambleSizeExceeded {
                        limit: preamble_limit,
                    }));
                }
                state.buffer.advance(preamble_len);
                state.stage = StreamingStage::ReadingBoundary;
            } else {
                // The independent preamble limit prevents unbounded buffer
                // growth when the whole-stream limit is left unbounded. A
                // trailing partial boundary is not preamble until more input
                // proves that it is not the opening delimiter.
                let partial_boundary_len = state
                    .buffer
                    .partial_pattern_suffix_len(&state.boundary_bytes);
                let preamble_len = state.buffer.buf.len().saturating_sub(partial_boundary_len);
                if preamble_len as u64 > preamble_limit {
                    return Poll::Ready(Err(Error::PreambleSizeExceeded {
                        limit: preamble_limit,
                    }));
                }
                if state.buffer.eof {
                    return Poll::Ready(Err(Error::IncompleteStream));
                }
            }
        }

        // The previous field did not finish reading its data.
        if state.stage == StreamingStage::ReadingFieldData
            && !matches!(state.read_field_chunk()?, Some((true, _)))
        {
            return Poll::Pending;
        }

        if state.stage == StreamingStage::ReadingBoundary {
            let Some(boundary_bytes) = state.buffer.read_exact(state.boundary_bytes.len()) else {
                return if state.buffer.eof {
                    Poll::Ready(Err(Error::IncompleteStream))
                } else {
                    Poll::Pending
                };
            };

            if &boundary_bytes[..] == state.boundary_bytes.as_slice() {
                state.stage = StreamingStage::DeterminingBoundaryType;
            } else {
                return Poll::Ready(Err(Error::IncompleteStream));
            }
        }

        if state.stage == StreamingStage::DeterminingBoundaryType {
            let ext_len = constants::BOUNDARY_EXT.len();
            let Some(next_bytes) = state.buffer.peek_exact(ext_len) else {
                if let Some([byte]) = state.buffer.peek_exact(1)
                    && !matches!(byte, b'-' | b'\r' | b' ' | b'\t')
                {
                    return Poll::Ready(Err(Error::MalformedDelimiter));
                }
                return if state.buffer.eof {
                    Poll::Ready(Err(Error::IncompleteStream))
                } else {
                    Poll::Pending
                };
            };

            if next_bytes == constants::BOUNDARY_EXT.as_bytes() {
                state.buffer.advance(ext_len);
                state.stage = StreamingStage::ReadingClosingTransportPadding;
            } else {
                state.stage = StreamingStage::ReadingTransportPadding;
            }
        }

        if matches!(
            state.stage,
            StreamingStage::ReadingTransportPadding
                | StreamingStage::ReadingClosingTransportPadding
        ) {
            let closing = state.stage == StreamingStage::ReadingClosingTransportPadding;
            if !state.buffer.advance_past_transport_padding()? {
                if closing && state.buffer.eof {
                    state.stage = StreamingStage::Eof;
                    return Poll::Ready(Ok(None));
                }
                return if state.buffer.eof {
                    Poll::Ready(Err(Error::IncompleteStream))
                } else {
                    Poll::Pending
                };
            }

            let crlf_len = constants::CRLF.len();
            if state.buffer.peek_exact(1) != Some(b"\r") {
                return Poll::Ready(Err(Error::MalformedDelimiter));
            }
            let Some(crlf_bytes) = state.buffer.read_exact(crlf_len) else {
                return if state.buffer.eof {
                    Poll::Ready(Err(Error::IncompleteStream))
                } else {
                    Poll::Pending
                };
            };

            if &crlf_bytes[..] == constants::CRLF.as_bytes() {
                if closing {
                    state.stage = if state.constraints.size_limit.whole_stream == u64::MAX
                        && state.constraints.size_limit.epilogue == u64::MAX
                    {
                        StreamingStage::Eof
                    } else {
                        StreamingStage::ReadingEpilogue
                    };
                    if state.stage == StreamingStage::Eof {
                        return Poll::Ready(Ok(None));
                    }
                } else {
                    state.stage = StreamingStage::ReadingFieldHeaders;
                }
            } else {
                return Poll::Ready(Err(Error::MalformedDelimiter));
            }
        }

        if state.stage == StreamingStage::ReadingFieldHeaders {
            let field_count_limit = state.constraints.max_fields.unwrap_or(usize::MAX);
            if state.next_field_idx >= field_count_limit {
                return Poll::Ready(Err(Error::FieldCountExceeded {
                    limit: field_count_limit,
                }));
            }
            let headers_limit = state.constraints.size_limit.headers;
            let Some(header_bytes) = state.buffer.read_headers() else {
                if state.buffer.buf.len() as u64 > headers_limit {
                    return Poll::Ready(Err(Error::HeadersSizeExceeded {
                        limit: headers_limit,
                    }));
                }

                return if state.buffer.eof {
                    Poll::Ready(Err(Error::IncompleteStream))
                } else {
                    Poll::Pending
                };
            };

            if header_bytes.len() as u64 > headers_limit {
                return Poll::Ready(Err(Error::HeadersSizeExceeded {
                    limit: headers_limit,
                }));
            }

            let (headers, raw_header_count) =
                parse_part_headers(&header_bytes, state.constraints.max_headers)?;

            let content_disposition = ContentDisposition::parse(&headers)?;
            let field_size_limit = state
                .constraints
                .field_limit(content_disposition.field_name.as_deref())?;

            // Commit a field only after the header block and admission rules agree.
            let field_idx = state.next_field_idx;
            state.next_field_idx += 1;
            state
                .curr_field_name
                .clone_from(&content_disposition.field_name);
            state.curr_field_size_limit = field_size_limit;
            state.curr_field_size_counter = 0;
            state.stage = StreamingStage::ReadingFieldData;
            return Poll::Ready(Ok(Some(PreparedField {
                headers,
                raw_header_count,
                field_idx,
                content_disposition,
            })));
        }

        if state.stage == StreamingStage::ReadingEpilogue {
            let epilogue_limit = state.constraints.size_limit.epilogue;
            state.epilogue_size_counter = state
                .epilogue_size_counter
                .saturating_add(state.buffer.buf.len() as u64);
            // Discard buffered epilogue bytes before requesting another chunk so
            // memory stays bounded by one upstream chunk rather than total length.
            state.buffer.buf.clear();
            if state.epilogue_size_counter > epilogue_limit {
                return Poll::Ready(Err(Error::EpilogueSizeExceeded {
                    limit: epilogue_limit,
                }));
            }
            if state.buffer.eof {
                state.stage = StreamingStage::Eof;
                return Poll::Ready(Ok(None));
            }
        }

        Poll::Pending
    }

    /// Yields the next [`Field`] with its positioning index as
    /// <code>([usize], [Field])</code>.
    ///
    /// Any previous `Field` returned by this method must be dropped before
    /// calling this method or [`Multipart::next_field()`] again. See
    /// [field-exclusivity](#field-exclusivity) for details.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::convert::Infallible;
    ///
    /// use bytes::Bytes;
    /// use futures_util::stream::once;
    /// use multra::Multipart;
    ///
    /// # async fn run() {
    /// let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; \
    ///     name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    ///
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some((idx, field)) = multipart.next_field_with_idx().await.unwrap() {
    ///     println!("Index: {:?}, Content: {:?}", idx, field.text().await)
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::next_field`].
    pub async fn next_field_with_idx(&mut self) -> Result<Option<(usize, Field<'_, S>)>> {
        self.next_field()
            .await
            .map(|f| f.map(|field| (field.index(), field)))
    }
}

#[cfg(feature = "tokio-io")]
impl<R> Multipart<ReaderStream<R>>
where
    R: AsyncRead + Unpin,
{
    /// Construct a new `Multipart` instance with the given [`AsyncRead`] reader,
    /// validated boundary, and secure default [`Constraints`].
    ///
    /// # Optional
    ///
    /// This requires the optional `tokio-io` feature to be enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// use multra::Multipart;
    ///
    /// # async fn run() {
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let reader = data.as_bytes();
    /// let mut multipart = Multipart::with_reader(reader, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(mut field) = multipart.next_field().await.unwrap() {
    ///     while let Some(chunk) = field.chunk().await.unwrap() {
    ///         println!("Chunk: {:?}", chunk);
    ///     }
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidBoundary`] if the boundary is invalid.
    pub fn with_reader<B>(reader: R, boundary: B) -> Result<Self>
    where
        B: Into<String>,
    {
        Self::new(ReaderStream::new(reader), boundary)
    }

    /// Construct a constrained `Multipart` instance from an [`AsyncRead`]
    /// reader after validating the boundary.
    ///
    /// # Optional
    ///
    /// This requires the optional `tokio-io` feature to be enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// use multra::{Constraints, Multipart, SizeLimit};
    ///
    /// # async fn run() {
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let reader = data.as_bytes();
    /// let constraints = Constraints::new().size_limit(
    ///     SizeLimit::new().whole_stream(15 * 1024 * 1024).per_field(10 * 1024 * 1024),
    /// );
    /// let mut multipart =
    ///     Multipart::with_reader_and_constraints(reader, "X-BOUNDARY", constraints).unwrap();
    ///
    /// while let Some(mut field) = multipart.next_field().await.unwrap() {
    ///     while let Some(chunk) = field.chunk().await.unwrap() {
    ///         println!("Chunk: {:?}", chunk);
    ///     }
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidBoundary`] if the boundary is invalid.
    pub fn with_reader_and_constraints<B>(
        reader: R,
        boundary: B,
        constraints: Constraints,
    ) -> Result<Self>
    where
        B: Into<String>,
    {
        Self::with_constraints(ReaderStream::new(reader), boundary, constraints)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use bytes::Bytes;
    use futures_util::stream;

    use super::Multipart;
    use crate::{Constraints, Error};

    #[tokio::test]
    async fn field_indices_cannot_overflow() {
        for constraints in [
            Constraints::unbounded(),
            Constraints::new().max_fields(usize::MAX),
        ] {
            let source = stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from_static(
                b"--B\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nx\r\n--B--\r\n",
            ))]);
            let mut multipart = Multipart::with_constraints(source, "B", constraints).unwrap();
            multipart.state.next_field_idx = usize::MAX;
            assert!(matches!(
                multipart.next_field().await,
                Err(Error::FieldCountExceeded { limit: usize::MAX })
            ));
        }
    }

    #[tokio::test]
    async fn supports_non_send_streams_on_local_executors() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let chunks = Rc::new(RefCell::new(vec![Bytes::from_static(
                    b"--B\r\nContent-Disposition: form-data; name=\"local\"\r\n\r\nhello\r\n--B--\r\n",
                )]));
                let source = stream::poll_fn(move |_cx| {
                    std::task::Poll::Ready(
                        chunks.borrow_mut().pop().map(Ok::<_, std::convert::Infallible>),
                    )
                });
                let mut multipart = Multipart::new(source, "B").unwrap();
                let field = multipart.next_field().await.unwrap().unwrap();
                assert_eq!(field.name(), Some("local"));
                assert_eq!(field.text().await.unwrap(), "hello");
                assert!(multipart.next_field().await.unwrap().is_none());
            })
            .await;
    }

    #[tokio::test]
    async fn default_constraints_enforce_finite_epilogue_and_field_count_limits() {
        let mut big_epilogue = b"--B--\r\n".to_vec();
        big_epilogue.resize(big_epilogue.len() + 32 * 1024 + 1, b'e');
        let mut multipart = Multipart::new(
            stream::iter([Ok::<_, std::convert::Infallible>(Bytes::from(big_epilogue))]),
            "B",
        )
        .unwrap();
        assert_eq!(
            multipart.next_field().await.unwrap_err(),
            Error::EpilogueSizeExceeded { limit: 32 * 1024 }
        );
    }
}
