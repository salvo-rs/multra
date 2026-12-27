# multra

[![GitHub Actions Status](https://github.com/salvo-rs/multra/actions/workflows/test.yml/badge.svg)](https://github.com/salvo-rs/multra/actions)
[![crates.io](https://img.shields.io/crates/v/multra.svg)](https://crates.io/crates/multra)
[![Documentation](https://docs.rs/multra/badge.svg)](https://docs.rs/multra)
[![MIT](https://img.shields.io/crates/l/multra.svg)](./LICENSE)

An async parser for `multipart/form-data` content-type in Rust. Forked from [multer](https://github.com/rwf2/multer).

It accepts a [`Stream`](https://docs.rs/futures/0.3/futures/stream/trait.Stream.html) of [`Bytes`](https://docs.rs/bytes/1/bytes/struct.Bytes.html) as
a source, so that It can be plugged into any async Rust environment e.g. any async server.

[Docs](https://docs.rs/multra)

## Install

Add this to your `Cargo.toml`:

```toml
[dependencies]
multra = "3"
```

Optional features include `json`, `tokio-io`, `tracing`, and `log`.

## Upgrading from 2.x

Collection limits now use `Field::with_collection_limit(limit)` before decoding:

| 2.x | 3.x |
| --- | --- |
| `field.bytes_with_limit(n).await` | `field.with_collection_limit(n).bytes().await` |
| `field.text_with_limit(n).await` | `field.with_collection_limit(n).text().await` |
| `field.text_with_charset_and_limit(charset, n).await` | `field.with_collection_limit(n).text_with_charset(charset).await` |
| `field.json_with_limit::<T>(n).await` | `field.with_collection_limit(n).json::<T>().await` |

Repeated collection limits keep the smallest bound. They limit raw bytes collected
by the decoding helpers; streaming with `chunk()` still uses the parser's limits.
Use `strict_text()` to reject unknown charsets and malformed text with
`Error::InvalidText`; `text()` retains replacement decoding.

Parts with repeated `Content-Disposition` or `Content-Type` headers now return
`Error::DuplicatePartHeader`. Size overrides for fields excluded by
`Constraints::allowed_fields()` now fail parser construction with
`Error::DisallowedFieldLimit`, regardless of builder order.

After a stream, parsing, or parser constraint failure, further `next_field()` calls
return `Error::ParserFailed` without reading the source. A local collection-limit
error leaves the parser usable. See the [changelog](CHANGELOG.md) for details.

# Basic Example

```rust
use bytes::Bytes;
use futures::stream::Stream;
// Import multra types.
use multra::{Constraints, Multipart, SizeLimit};
use std::convert::Infallible;
use futures::stream::once;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Generate a byte stream and the boundary from somewhere e.g. server request body.
    let (stream, boundary) = get_byte_stream_from_somewhere().await;

    let constraints = Constraints::new().size_limit(
        SizeLimit::new()
            .whole_stream(15 * 1024 * 1024)
            .per_field(10 * 1024 * 1024)
            .for_field("my_text_field", 30 * 1024),
    );

    // Create a constrained `Multipart` instance for untrusted input.
    let mut multipart = Multipart::with_constraints(stream, boundary, constraints)?;

    // Iterate over the fields, use `next_field()` to get the next field.
    while let Some(mut field) = multipart.next_field().await? {
        // Get field name.
        let name = field.name();
        // Get the field's filename if provided in "Content-Disposition" header.
        let file_name = field.file_name();

        println!("Name: {:?}, File Name: {:?}", name, file_name);

        // Process the field data chunks e.g. store them in a file.
        while let Some(chunk) = field.chunk().await? {
            // Do something with field chunk.
            println!("Chunk: {:?}", chunk);
        }
    }

    Ok(())
}

// Generate a byte stream and the boundary from somewhere e.g. server request body.
async fn get_byte_stream_from_somewhere() -> (impl Stream<Item = Result<Bytes, Infallible>>, &'static str) {
    let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    let stream = once(async move { Result::<Bytes, Infallible>::Ok(Bytes::from(data)) });

    (stream, "X-BOUNDARY")
}
```

`Multipart::new()`, `Multipart::with_constraints()`, `Multipart::with_reader()`,
and `Multipart::with_reader_and_constraints()` validate the boundary and apply
secure finite defaults (16 MiB whole stream, 8 MiB per field, 32 KiB preamble
and epilogue, 64 KiB headers, 8 KiB boundary padding, and 1024 fields). Use
`Constraints::unbounded()` or `SizeLimit::unbounded()` when streaming
arbitrarily large payloads with external bounds.

To reject bodies containing too many parts, set a field count limit as well:

```rust
let constraints = multra::Constraints::new().max_fields(100);
```

The count includes empty fields, repeated names, and fields skipped without
reading. The next part beyond the limit returns `Error::FieldCountExceeded`
before its headers are parsed. Field count defaults to 1024; use
`Constraints::unlimited_fields()` or `Constraints::unbounded()` to remove it.

To accept arbitrary field names while rejecting anonymous parts, use
`Constraints::new().require_field_names()`. A missing, unparseable, empty,
or whitespace-only name returns `Error::UnknownField` before the field is
returned. This option preserves the original spelling of accepted names
and can be combined with `allowed_fields` and per-field limits.

## Prevent Denial of Service (DoS) Attacks

This crate provides APIs to prevent potential DoS attacks with fine grained control.
Default constructors apply finite limits out of the box, and you can tighten or
customize them per field:

An example:

```rust
use bytes::Bytes;
use futures::stream::once;
use multra::{Constraints, Multipart, SizeLimit};
use std::convert::Infallible;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let data = "--X-BOUNDARY\r\nContent-Disposition: form-data; name=\"my_text_field\"\r\n\r\nabcd\r\n--X-BOUNDARY--\r\n";
    let some_stream = once(async move {
        Result::<Bytes, Infallible>::Ok(Bytes::from(data))
    });

    // Create some constraints to be applied to the fields to prevent DoS attack.
    let constraints = Constraints::new()
         // We only accept `my_text_field` and `my_file_field` fields,
         // For any unknown field, we will throw an error.
         .allowed_fields(vec!["my_text_field", "my_file_field"])
         .size_limit(
             SizeLimit::new()
                 // Set 15mb as size limit for the whole stream body.
                 .whole_stream(15 * 1024 * 1024)
                 // Set 10mb as size limit for all fields.
                 .per_field(10 * 1024 * 1024)
                 // Set 30kb as size limit for our text field only.
                 .for_field("my_text_field", 30 * 1024),
         );

    // Create a `Multipart` instance from a stream and the constraints.
    let mut multipart = Multipart::with_constraints(some_stream, "X-BOUNDARY", constraints)?;

    while let Some(field) = multipart.next_field().await.unwrap() {
        let content = field.text().await.unwrap();
        assert_eq!(content, "abcd");
    }
    Ok(())
}
```

## Usage with [hyper.rs](https://hyper.rs/) server

An [example](https://github.com/salvo-rs/multra/blob/main/examples/hyper_server_example.rs) showing usage with [hyper.rs](https://hyper.rs/).

For more examples, please visit [examples](https://github.com/salvo-rs/multra/tree/main/examples).

## Contributing

Your PRs and suggestions are always welcome.
