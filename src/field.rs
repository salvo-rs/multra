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
/// The parent parser then returns [`Error::ParserFailed`]. Local limits on
/// collection helpers do not fail the field stream or the parent parser.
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
    collection_limit: u64,
    headers: HeaderMap,
    raw_header_count: usize,
    content_disposition: ContentDisposition,
    content_type: Option<mime::Mime>,
    content_type_charset: Option<String>,
    idx: usize,
}

impl<S> fmt::Debug for Field<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Field")
            .field("collection_limit", &self.collection_limit)
            .field("done", &self.done)
            .field("headers", &self.headers)
            .field("raw_header_count", &self.raw_header_count)
            .field("content_disposition", &self.content_disposition)
            .field("content_type", &self.content_type)
            .field("content_type_charset", &self.content_type_charset)
            .field("idx", &self.idx)
            .finish_non_exhaustive()
    }
}

impl<'a, S> Field<'a, S> {
    /// Bound the number of raw bytes collected by `bytes`, text and JSON methods.
    /// Repeated calls keep the smallest bound. Streaming via [`Self::chunk`]
    /// is unaffected. The parser's own limits always apply.
    #[must_use]
    pub fn with_collection_limit(mut self, limit: u64) -> Self {
        self.collection_limit = self.collection_limit.min(limit);
        self
    }

    pub(crate) fn new(
        state: &'a mut MultipartState<S>,
        headers: HeaderMap,
        raw_header_count: usize,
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
            raw_header_count,
            content_disposition,
            content_type,
            content_type_charset,
            idx,
            done: false,
            collection_limit: u64::MAX,
        }
    }

    /// The field name found in the [`Content-Disposition`](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition) header.
    ///
    /// Quoted values decode MIME quoted-pairs before matching field constraints.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.content_disposition.field_name.as_deref()
    }

    /// The file name found in the [`Content-Disposition`](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition) header.
    ///
    /// When an RFC 5987 / RFC 8187 `filename*` parameter is present and valid,
    /// its decoded value takes precedence over `filename`. In regular `filename`
    /// parameters, quoted-pairs (`\x`) are unescaped first, and valid UTF-8
    /// `%XX` byte sequences are then percent-decoded once (invalid sequences
    /// are preserved verbatim). Use [`Self::file_name_raw`] when you want
    /// regular `filename` values without `%XX` percent-decoding.
    ///
    /// In quoted values, a backslash escapes the following character. Encode
    /// literal backslashes as `\\` in the quoted header parameter.
    ///
    /// This is untrusted client input. It may contain directory components,
    /// absolute paths, or control characters, including characters produced by
    /// percent decoding. Do not use it directly as a filesystem path. Generate
    /// a storage name or validate it against your application's filename policy.
    #[must_use]
    pub fn file_name(&self) -> Option<&str> {
        self.content_disposition.file_name()
    }

    /// The file name found in the [`Content-Disposition`](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Disposition) header,
    /// without `%XX` percent-decoding on regular `filename` parameters.
    ///
    /// - When the filename came from a valid RFC 5987 / RFC 8187 `filename*`
    ///   parameter (see [`Self::has_extended_file_name`]), returns its decoded
    ///   value because `filename*` is explicitly percent-encoded on the wire.
    /// - When the filename came from a regular `filename` parameter, returns
    ///   the quote-unescaped value verbatim without decoding `%XX` sequences
    ///   (preserving literal names such as `report%20final.pdf` or
    ///   `100%2f200.txt`).
    ///
    /// Like [`Self::file_name`], this is untrusted client input and may still
    /// contain path separators, backslashes, or control characters. Never use
    /// it directly as a filesystem path.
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
    ///     name=\"upload\"; filename=\"report%20final.pdf\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// let field = multipart.next_field().await.unwrap().unwrap();
    /// assert_eq!(field.file_name(), Some("report final.pdf"));
    /// assert_eq!(field.file_name_raw(), Some("report%20final.pdf"));
    /// assert!(!field.has_extended_file_name());
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    #[must_use]
    pub fn file_name_raw(&self) -> Option<&str> {
        self.content_disposition.file_name_raw()
    }

    /// Returns `true` if [`Self::file_name`] and [`Self::file_name_raw`] were
    /// resolved from a valid RFC 5987 / RFC 8187 `filename*` parameter rather
    /// than a regular `filename` parameter.
    #[must_use]
    pub const fn has_extended_file_name(&self) -> bool {
        self.content_disposition.has_extended_file_name()
    }

    /// Get the content type of the field.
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
    /// Repeated `Content-Disposition` and `Content-Type` headers are rejected
    /// before this field is returned. Other repeated values are preserved in
    /// their original order and can be read with [`HeaderMap::get_all`].
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// Returns the number of raw header lines parsed on this field.
    ///
    /// Every header line in the part's header block counts once, including
    /// repeated headers that share the same header name and headers on
    /// anonymous parts. Headerless parts (`--boundary\r\n\r\n...`) report `0`.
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
    /// let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"f\"\r\n\
    ///     X-Tag: first\r\nX-Tag: second\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    /// let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
    /// let mut multipart = Multipart::new(stream, "X-BOUNDARY").unwrap();
    ///
    /// let field = multipart.next_field().await.unwrap().unwrap();
    /// assert_eq!(field.raw_header_count(), 3);
    /// assert_eq!(field.headers().keys_len(), 2);
    /// # }
    /// # tokio::runtime::Runtime::new().unwrap().block_on(run());
    /// ```
    #[must_use]
    pub const fn raw_header_count(&self) -> usize {
        self.raw_header_count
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
        let limit = self.collection_limit;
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
        serde_json::from_slice(&self.bytes().await?).map_err(Error::DecodeJson)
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

    /// Decode text using the declared charset or UTF-8. Reject an unknown
    /// charset or malformed input instead of substituting characters.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidText`] for decoding errors and propagates read
    /// and collection errors.
    pub async fn strict_text(self) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.decode_text("utf-8", true).await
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
        self.decode_text(default_encoding, false).await
    }

    async fn decode_text(self, default_encoding: &str, strict: bool) -> crate::Result<String>
    where
        S: TryStream,
        S::Ok: Into<Bytes>,
        S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let encoding_name = self
            .content_type_charset
            .as_deref()
            .unwrap_or(default_encoding);

        let encoding = match Encoding::for_label(encoding_name.as_bytes()) {
            Some(encoding) => encoding,
            None if strict => return Err(Error::InvalidText),
            None => UTF_8,
        };
        let bytes = self.bytes().await?;
        let (encoding, skip) = Encoding::for_bom(&bytes).unwrap_or((encoding, 0));
        let bytes = bytes.slice(skip..);
        if encoding == UTF_8 && (strict || std::str::from_utf8(&bytes).is_ok()) {
            return String::from_utf8(bytes.into()).map_err(|_| Error::InvalidText);
        }
        if strict {
            return encoding
                .decode_without_bom_handling_and_without_replacement(&bytes)
                .map(std::borrow::Cow::into_owned)
                .ok_or(Error::InvalidText);
        }
        Ok(encoding.decode_without_bom_handling(&bytes).0.into_owned())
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
            match state.read_field_chunk() {
                Ok(Some((done, bytes))) => {
                    if done {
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
        state.stage = StreamingStage::Failed;
        this.done = true;
        Poll::Ready(Some(Err(error)))
    }
}
