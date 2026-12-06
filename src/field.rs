use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use encoding_rs::{Encoding, UTF_8};
use futures_util::stream::{Stream, TryStream, TryStreamExt};
use http::header::HeaderMap;
#[cfg(feature = "json")]
use serde::de::DeserializeOwned;

use crate::content_disposition::ContentDisposition;
use crate::multipart::{MultipartState, StreamingStage};
use crate::{Error, helpers};

/// A single field in a multipart stream.
///
/// Its content can be accessed via the [`Stream`] API or the methods defined in
/// this type.
///
/// A stream, parsing, or size-limit error is the final item of this field.
/// Discard the multipart parser after receiving such an error.
///
/// # Lifetime
///
/// A `Field<'a, S>` exclusively borrows its parent [`Multipart<S>`](crate::Multipart)
/// for lifetime `'a`, ensuring at compile time that at most one field is live
/// at once.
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
///     let content = field.text().await.unwrap();
///     assert_eq!(content, "abcd");
/// }
/// # }
/// # tokio::runtime::Runtime::new().unwrap().block_on(run());
/// ```
///
/// [`Multipart`]: crate::Multipart
pub struct Field<'a, S> {
    state: &'a mut MultipartState<S>,
    done: bool,
    headers: HeaderMap,
    content_disposition: ContentDisposition,
    content_type: Option<mime::Mime>,
    content_type_charset: Option<String>,
    idx: usize,
}

impl<S> fmt::Debug for Field<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Field")
            .field("done", &self.done)
            .field("headers", &self.headers)
            .field("content_disposition", &self.content_disposition)
            .field("content_type", &self.content_type)
            .field("content_type_charset", &self.content_type_charset)
            .field("idx", &self.idx)
            .finish_non_exhaustive()
    }
}

impl<'a, S> Field<'a, S> {
    pub(crate) fn new(
        state: &'a mut MultipartState<S>,
        headers: HeaderMap,
        idx: usize,
        content_disposition: ContentDisposition,
    ) -> Self {
        let (content_type, content_type_charset) =
            helpers::parse_content_type(&headers).map_or((None, None), |parsed| {
                (
                    parsed.to_mime(),
                    parsed.get_param("charset").map(str::to_owned),
                )
            });
        Field {
            state,
            headers,
            content_disposition,
            content_type,
            content_type_charset,
            idx,
            done: false,
        }
    }

    /// The field name found in the [`Content-Disposition`](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition) header.
    ///
    /// Quoted values decode MIME quoted-pairs before matching field constraints.
    /// If the header is repeated, the last value is used.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.content_disposition.field_name.as_deref()
    }

    /// The file name found in the [`Content-Disposition`](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition) header.
    ///
    /// In quoted values, a backslash escapes the following character. Encode
    /// literal backslashes as `\\` in the quoted header parameter.
    ///
    /// If the header is repeated, the last value is used.
    ///
    /// This is untrusted client input. It may contain directory components,
    /// absolute paths, or control characters, including characters produced by
    /// percent decoding. Do not use it directly as a filesystem path. Generate
    /// a storage name or validate it against your application's filename policy.
    #[must_use]
    pub fn file_name(&self) -> Option<&str> {
        self.content_disposition.file_name.as_deref()
    }

    /// Get the content type of the field.
    ///
    /// If the header is repeated, the last value is used, even if it is invalid.
    ///
    /// Returns `None` if the header is invalid or its parameters cannot be
    /// represented faithfully by [`mime::Mime`], such as quoted values with
    /// literal quotes, backslashes, or non-UTF-8 bytes. The original header
    /// remains available through [`Self::headers`], and text decoding still
    /// honors its charset.
    #[must_use]
    pub const fn content_type(&self) -> Option<&mime::Mime> {
        self.content_type.as_ref()
    }

    /// Get a map of headers as [`HeaderMap`].
    ///
    /// Repeated values are preserved in their original order and can be read
    /// with [`HeaderMap::get_all`]. The field metadata accessors use the last
    /// `Content-Disposition` and `Content-Type` values for compatibility.
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Get the full data of the field as [`Bytes`].
    ///
    /// A single data chunk is returned without copying and may share its
    /// allocation with other buffered fields.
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
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(field) = multipart.next_field().await.unwrap() {
    ///     let bytes = field.bytes().await.unwrap();
    ///     assert_eq!(bytes.len(), 4);
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the input stream cannot be read, the multipart data
    /// is malformed, or a configured size limit is exceeded.
    pub async fn bytes(self) -> crate::Result<Bytes>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.bytes_with_limit(u64::MAX).await
    }

    /// Collect the field data as [`Bytes`] up to `limit` bytes.
    ///
    /// Useful when a multipart stream permits large streamed file parts while
    /// individual in-memory fields must stay bounded without enumerating every
    /// field name in [`SizeLimit::for_field`](crate::SizeLimit::for_field).
    /// Any stricter limit configured on the [`Multipart`](crate::Multipart)
    /// instance still applies.
    ///
    /// # Errors
    ///
    /// Returns [`Error::FieldSizeExceeded`] if the collected field data exceeds
    /// `limit` (before copying the excess chunk), or if reading the stream fails.
    pub async fn bytes_with_limit(self, limit: u64) -> crate::Result<Bytes>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let mut first_chunk: Option<Bytes> = None;
        let mut buf = BytesMut::new();
        let mut collected: u64 = 0;
        let mut chunks_since_yield = 0;

        let mut this = self;
        while let Some(bytes) = this.chunk().await? {
            if !bytes.is_empty() {
                collected = collected.saturating_add(bytes.len() as u64);
                if collected > limit {
                    return Err(Error::FieldSizeExceeded {
                        limit,
                        field_name: this.content_disposition.field_name,
                    });
                }

                if let Some(first) = first_chunk.take() {
                    buf.reserve(first.len().saturating_add(bytes.len()));
                    buf.extend_from_slice(&first);
                    buf.extend_from_slice(&bytes);
                } else if buf.is_empty() {
                    first_chunk = Some(bytes);
                } else {
                    buf.extend_from_slice(&bytes);
                }
            }

            chunks_since_yield += 1;
            if chunks_since_yield == 32 && !this.done {
                // A ready source need not provide executor cooperation itself.
                // Bound the work of this aggregation future independently of
                // the per-poll budget of the individual Field stream reads,
                // without yielding again once the final chunk has finished.
                let mut yielded = false;
                std::future::poll_fn(|cx| {
                    if yielded {
                        Poll::Ready(())
                    } else {
                        yielded = true;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                })
                .await;
                chunks_since_yield = 0;
            }
        }

        Ok(first_chunk.unwrap_or_else(|| buf.freeze()))
    }

    /// Stream a chunk of the field data.
    ///
    /// When the field data has been exhausted, this will return [`None`].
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
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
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
    /// Returns an error if the input stream cannot be read, the multipart data
    /// is malformed, or a configured size limit is exceeded.
    pub async fn chunk(&mut self) -> crate::Result<Option<Bytes>>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.try_next().await
    }

    /// Try to deserialize the field data as JSON.
    ///
    /// # Optional
    ///
    /// This requires the optional `json` feature to be enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// use multra::Multipart;
    /// use bytes::Bytes;
    /// use std::convert::Infallible;
    /// use futures_util::stream::once;
    /// use serde::Deserialize;
    ///
    /// // This `derive` requires the `serde` dependency.
    /// #[derive(Deserialize)]
    /// struct User {
    ///     name: String
    /// }
    ///
    /// # async fn run() {
    /// let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\n{ \"name\": \"Alice\" }\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(field) = multipart.next_field().await.unwrap() {
    ///     let user = field.json::<User>().await.unwrap();
    ///     println!("User Name: {}", user.name);
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// This method fails if the field data is not in JSON format
    /// or it cannot be properly deserialized to target type `T`. For more
    /// details please see [`serde_json::from_slice`].
    #[cfg(feature = "json")]
    pub async fn json<T: DeserializeOwned>(self) -> crate::Result<T>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.json_with_limit(u64::MAX).await
    }

    /// Try to deserialize the field data as JSON after collecting at most
    /// `limit` bytes.
    ///
    /// # Optional
    ///
    /// This requires the optional `json` feature to be enabled.
    ///
    /// # Errors
    ///
    /// Returns [`Error::FieldSizeExceeded`] if the field exceeds `limit`, or
    /// [`Error::DecodeJson`] if the collected bytes cannot be deserialized as `T`.
    #[cfg(feature = "json")]
    pub async fn json_with_limit<T: DeserializeOwned>(self, limit: u64) -> crate::Result<T>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        serde_json::from_slice(&self.bytes_with_limit(limit).await?).map_err(Error::DecodeJson)
    }

    /// Get the full field data as text.
    ///
    /// This method decodes the field data with `BOM sniffing` and with
    /// malformed sequences replaced with the `REPLACEMENT CHARACTER`.
    /// Encoding is determined from the `charset` parameter of `Content-Type`
    /// header, and defaults to `utf-8` if not presented.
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
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(field) = multipart.next_field().await.unwrap() {
    ///     let content = field.text().await.unwrap();
    ///     assert_eq!(content, "abcd");
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the field cannot be read completely.
    pub async fn text(self) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.text_with_charset("utf-8").await
    }

    /// Get the full field data as text up to `limit` raw bytes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::FieldSizeExceeded`] if the field exceeds `limit`, or an
    /// error if the stream cannot be read completely.
    pub async fn text_with_limit(self, limit: u64) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.text_with_charset_and_limit("utf-8", limit).await
    }

    /// Get the full field data as text given a specific encoding.
    ///
    /// This method decodes the field data with `BOM sniffing` and with
    /// malformed sequences replaced with the `REPLACEMENT CHARACTER`.
    /// You can provide a default encoding for decoding the raw message, while
    /// the `charset` parameter of `Content-Type` header is still prioritized.
    /// For more information about the possible encoding name, please go to
    /// [`encoding_rs`] docs.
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
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(field) = multipart.next_field().await.unwrap() {
    ///     let content = field.text_with_charset("utf-8").await.unwrap();
    ///     assert_eq!(content, "abcd");
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the field cannot be read completely.
    pub async fn text_with_charset(self, default_encoding: &str) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.text_with_charset_and_limit(default_encoding, u64::MAX)
            .await
    }

    /// Get the full field data as text given a fallback encoding, collecting at
    /// most `limit` raw bytes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::FieldSizeExceeded`] if the field exceeds `limit`, or an
    /// error if the stream cannot be read completely.
    pub async fn text_with_charset_and_limit(
        self,
        default_encoding: &str,
        limit: u64,
    ) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let encoding_name = self
            .content_type_charset
            .as_deref()
            .unwrap_or(default_encoding);

        let encoding = Encoding::for_label(encoding_name.as_bytes()).unwrap_or(UTF_8);
        let bytes = self.bytes_with_limit(limit).await?;
        Ok(encoding.decode(&bytes).0.into_owned())
    }

    /// Get the index of this field in order they appeared in the stream.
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
    /// let data =
    ///     "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// while let Some(field) = multipart.next_field().await.unwrap() {
    ///     let idx = field.index();
    ///     println!("Field index: {}", idx);
    /// }
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    #[must_use]
    pub const fn index(&self) -> usize {
        self.idx
    }
}

impl<S> Stream for Field<'_, S>
where
    S: TryStream,
    S::Ok: Into<Bytes>,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Item = Result<Bytes, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }

        let state = &mut *this.state;
        let mut read_stream = false;
        let mut needs_wake = false;

        let error = loop {
            match state.buffer.read_field_data(
                &state.field_boundary_bytes,
                state.curr_field_name.as_deref(),
            ) {
                Ok(Some((done, bytes))) => {
                    // Saturating add prevents an attacker from overflowing the
                    // counter back to zero to bypass the size check.
                    state.curr_field_size_counter = state
                        .curr_field_size_counter
                        .saturating_add(bytes.len() as u64);

                    if state.curr_field_size_counter > state.curr_field_size_limit {
                        break Error::FieldSizeExceeded {
                            limit: state.curr_field_size_limit,
                            field_name: state.curr_field_name.clone(),
                        };
                    }

                    if done {
                        state.stage = StreamingStage::ReadingBoundary;
                        this.done = true;
                        if bytes.is_empty() {
                            return Poll::Ready(None);
                        }
                    }

                    return Poll::Ready(Some(Ok(bytes)));
                }
                Ok(None) if !read_stream => {
                    read_stream = true;
                    match state.buffer.poll_stream(cx) {
                        Ok(wake) => needs_wake = wake,
                        Err(err) => break err,
                    }
                }
                Ok(None) => {
                    if needs_wake {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                }
                Err(err) => break err,
            }
        };
        this.done = true;
        Poll::Ready(Some(Err(error)))
    }
}
