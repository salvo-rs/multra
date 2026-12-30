use std::collections::HashSet;

use crate::constants;
use crate::size_limit::SizeLimit;

/// Represents some rules to be applied on the stream and field's content size
/// to prevent `DoS` attacks.
///
/// It's recommended to add some rules on field (specially text field) size to
/// avoid potential `DoS` attacks from attackers running the server out of memory.
/// This type provides fine-grained controls to make `multipart/form-data`
/// parsing safe. By default, finite limits apply to the whole stream (16 MiB),
/// each field (8 MiB), preamble and epilogue (32 KiB each), field headers
/// (64 KiB and 32 headers), boundary transport padding (8 KiB), and field count
/// (1024). Use [`Constraints::unbounded`] when streaming arbitrarily large
/// payloads with external bounds.
///
/// # Examples
///
/// ```
/// use multra::{Multipart, Constraints, SizeLimit};
/// # use bytes::Bytes;
/// # use std::convert::Infallible;
/// # use futures_util::stream::once;
///
/// # async fn run() {
/// # let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
/// # let some_stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });
/// // Create some constraints to be applied to the fields to prevent DoS attack.
/// let constraints = Constraints::new()
///      // We only accept `my_text_field` and `my_file_field` fields,
///      // For any unknown field, we will throw an error.
///      .allowed_fields(vec!["my_text_field", "my_file_field"])
///      .size_limit(
///          SizeLimit::new()
///              // Set 15mb as size limit for the whole stream body.
///              .whole_stream(15 * 1024 * 1024)
///              // Set 10mb as size limit for all fields.
///              .per_field(10 * 1024 * 1024)
///              // Set 30kb as size limit for our text field only.
///              .for_field("my_text_field", 30 * 1024),
///      );
///
/// // Create a `Multipart` instance from a stream and the constraints.
/// let mut multipart = Multipart::with_constraints(some_stream, "X-BOUNDARY", constraints).unwrap();
///
/// while let Some(field) = multipart.next_field().await.unwrap() {
///     let content = field.text().await.unwrap();
///     assert_eq!(content, "abcd");
/// }
/// # }
/// # tokio::runtime::Runtime::new().unwrap().block_on(run());
/// ```
#[derive(Clone, Debug)]
#[must_use]
pub struct Constraints {
    pub(crate) size_limit: SizeLimit,
    pub(crate) allowed_fields: Option<HashSet<String>>,
    require_field_names: bool,
    pub(crate) max_fields: Option<usize>,
    pub(crate) max_headers: Option<usize>,
}

impl Default for Constraints {
    fn default() -> Self {
        Self {
            size_limit: SizeLimit::default(),
            allowed_fields: None,
            require_field_names: false,
            max_fields: Some(constants::DEFAULT_MAX_FIELDS),
            max_headers: Some(constants::DEFAULT_MAX_HEADERS),
        }
    }
}

impl Constraints {
    /// Creates a set of rules with secure finite defaults (16 MiB stream,
    /// 8 MiB per field, 32 KiB preamble/epilogue, 64 KiB and 32 headers per
    /// field, 8 KiB boundary padding, and at most 1024 fields).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates constraints with unbounded stream, field, epilogue, and field
    /// count limits while keeping finite preamble, header, and boundary-padding
    /// protections.
    pub fn unbounded() -> Self {
        Self {
            size_limit: SizeLimit::unbounded(),
            allowed_fields: None,
            require_field_names: false,
            max_fields: None,
            max_headers: Some(constants::DEFAULT_MAX_HEADERS),
        }
    }

    /// Applies rules on field's content length.
    pub fn size_limit(self, size_limit: SizeLimit) -> Self {
        Self { size_limit, ..self }
    }

    /// Sets the maximum number of fields in a multipart body.
    ///
    /// Defaults to 1024 fields. Every part whose headers are parsed counts
    /// once, including empty fields, repeated names, and fields dropped without
    /// reading their data. This is independent of [`Self::allowed_fields`] and
    /// [`Self::size_limit`].
    ///
    /// An additional part is rejected with [`crate::Error::FieldCountExceeded`]
    /// before its headers are parsed. A limit of zero accepts an empty
    /// multipart body only. Even with [`Self::unlimited_fields`], the parser
    /// rejects more than [`usize::MAX`] fields to keep field indices from
    /// overflowing.
    ///
    /// ```
    /// use multra::Constraints;
    ///
    /// let constraints = Constraints::new().max_fields(100);
    /// ```
    pub const fn max_fields(mut self, limit: usize) -> Self {
        self.max_fields = Some(limit);
        self
    }

    /// Removes the field-count limit.
    pub const fn unlimited_fields(mut self) -> Self {
        self.max_fields = None;
        self
    }

    /// Sets the maximum number of headers allowed on each multipart field.
    ///
    /// Defaults to 32 headers per field, which uses a stack-allocated fast
    /// path without heap allocation. Configuring a limit below 32 enforces the
    /// smaller bound on the stack; configuring a limit above 32 retains the
    /// stack fast path for typical parts and allocates only when a part has
    /// more than 33 headers, bounded by both `limit` and [`SizeLimit::headers`].
    ///
    /// Every raw header line on a part counts once, including repeated headers
    /// with the same name and headers on anonymous parts. Parts with more
    /// headers than `limit` fail with [`crate::Error::HeaderCountExceeded`]. A
    /// limit of zero accepts headerless parts (`--boundary\r\n\r\n...`) only.
    ///
    /// Even when `limit` is set above 32,768 or removed with
    /// [`Self::unlimited_headers`], [`http::HeaderMap`] supports at most 32,768
    /// total header entries and 24,576 distinct header names; exceeding that
    /// internal container capacity fails with
    /// `Error::ReadHeaderFailed(httparse::Error::TooManyHeaders)`.
    ///
    /// ```
    /// use multra::Constraints;
    ///
    /// let constraints = Constraints::new().max_headers(64);
    /// ```
    pub const fn max_headers(mut self, limit: usize) -> Self {
        self.max_headers = Some(limit);
        self
    }

    /// Removes the per-field header-count limit.
    ///
    /// Header blocks remain bounded by [`SizeLimit::headers`] (64 KiB by
    /// default) and [`http::HeaderMap`]'s internal capacity (32,768 header
    /// entries and 24,576 distinct header names).
    ///
    /// ```
    /// use multra::Constraints;
    ///
    /// let constraints = Constraints::new().unlimited_headers();
    /// ```
    pub const fn unlimited_headers(mut self) -> Self {
        self.max_headers = None;
        self
    }

    /// Require a non-blank field name on every part, without enumerating the
    /// permitted names. Anonymous fields are accepted by default.
    ///
    /// [`Multipart::next_field`](crate::Multipart::next_field) returns
    /// [`Error::UnknownField`](crate::Error::UnknownField) if no name can be
    /// extracted from a `form-data` disposition or the name is empty or all
    /// whitespace. Accepted names are preserved verbatim for matching against
    /// [`Self::allowed_fields`] and per-field size limits.
    ///
    /// ```
    /// use multra::Constraints;
    ///
    /// let constraints = Constraints::new().require_field_names();
    /// ```
    pub const fn require_field_names(mut self) -> Self {
        self.require_field_names = true;
        self
    }

    /// Specify which fields should be allowed, for any unknown field, the
    /// [`next_field`](crate::Multipart::next_field) will throw an error.
    /// A size override for a field outside this list is a configuration error
    /// reported when constructing the parser, independent of builder order.
    pub fn allowed_fields<N: Into<String>>(self, allowed_fields: Vec<N>) -> Self {
        let allowed_fields = allowed_fields.into_iter().map(Into::into).collect();

        Self {
            allowed_fields: Some(allowed_fields),
            ..self
        }
    }

    pub(crate) fn validate(&self) -> crate::Result<()> {
        if let Some(allowed) = &self.allowed_fields
            && let Some(name) = self
                .size_limit
                .field_map
                .keys()
                .filter(|key| !allowed.contains(*key))
                .min()
        {
            return Err(crate::Error::DisallowedFieldLimit {
                field_name: name.clone(),
            });
        }
        Ok(())
    }

    pub(crate) fn field_limit(&self, field: Option<&str>) -> crate::Result<u64> {
        let missing_name =
            self.require_field_names && field.is_none_or(|name| name.trim().is_empty());
        let disallowed = self
            .allowed_fields
            .as_ref()
            .is_some_and(|allowed| !field.is_some_and(|name| allowed.contains(name)));
        if missing_name || disallowed {
            return Err(crate::Error::UnknownField {
                field_name: field.map(str::to_owned),
            });
        }
        Ok(self.size_limit.extract_size_limit_for(field))
    }
}
