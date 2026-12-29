#![no_main]

use std::convert::Infallible;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use futures_util::stream;
use libfuzzer_sys::fuzz_target;
use multra::bytes::Bytes;
use multra::{Constraints, Multipart, SizeLimit, parse_boundary};

#[derive(Debug, PartialEq, Eq)]
struct FieldSnapshot {
    index: usize,
    name: Option<String>,
    file_name: Option<String>,
    file_name_raw: Option<String>,
    has_extended_file_name: bool,
    content_type: Option<String>,
    headers: Vec<(String, Vec<u8>)>,
    payload: Vec<u8>,
}

fn drive<F: Future>(future: F, budget: &mut usize) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        assert!(*budget > 0, "parser exceeded poll budget");
        *budget -= 1;
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return result;
        }
    }
}

fn collect_snapshot(
    boundary: &str,
    chunks: Vec<Bytes>,
    use_text: bool,
    poll_budget: usize,
) -> multra::Result<Vec<FieldSnapshot>> {
    let constraints = Constraints::new().max_fields(32).size_limit(
        SizeLimit::unbounded()
            .per_field(4 * 1024)
            .preamble(1024)
            .epilogue(512)
            .headers(2 * 1024)
            .boundary_padding(256),
    );
    let source = stream::iter(chunks.into_iter().map(Ok::<_, Infallible>));
    let mut multipart = Multipart::with_constraints(source, boundary, constraints)?;
    let mut budget = poll_budget;
    let mut fields = Vec::new();

    while let Some(field) = drive(multipart.next_field(), &mut budget)? {
        let index = field.index();
        let name = field.name().map(str::to_owned);
        let file_name = field.file_name().map(str::to_owned);
        let file_name_raw = field.file_name_raw().map(str::to_owned);
        let has_extended_file_name = field.has_extended_file_name();
        let content_type = field.content_type().map(|m| m.to_string());
        let headers = field
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_owned(), v.as_bytes().to_vec()))
            .collect();
        let payload = if use_text {
            drive(field.text(), &mut budget)?.into_bytes()
        } else {
            drive(field.bytes(), &mut budget)?.to_vec()
        };
        fields.push(FieldSnapshot {
            index,
            name,
            file_name,
            file_name_raw,
            has_extended_file_name,
            content_type,
            headers,
            payload,
        });
    }

    Ok(fields)
}

fn split_variable_chunks(body: &[u8], seed: u8) -> Vec<Bytes> {
    const WIDTHS: [usize; 5] = [1, 2, 5, 17, 63];
    let mut out = Vec::new();
    let mut offset = 0;
    let mut step = usize::from(seed);
    while offset < body.len() {
        if step % 7 == 0 {
            out.push(Bytes::new());
        }
        let width = WIDTHS[step % WIDTHS.len()];
        let end = (offset + width).min(body.len());
        out.push(Bytes::copy_from_slice(&body[offset..end]));
        offset = end;
        step = step.wrapping_add(1);
    }
    if out.is_empty() {
        out.push(Bytes::new());
    }
    out
}

fuzz_target!(|data: &[u8]| {
    if let Ok(header) = std::str::from_utf8(data) {
        let _ = parse_boundary(header);
    }

    let (boundary, control, body) = if data.starts_with(b"\0M") && data.len() >= 4 {
        let len = usize::from(data[2]).min(data.len() - 4);
        (
            String::from_utf8_lossy(&data[3..3 + len]),
            data[3 + len],
            &data[4 + len..],
        )
    } else {
        (
            "X-BOUNDARY".into(),
            data.first().copied().unwrap_or(0),
            data,
        )
    };

    let use_text = (control & 1) != 0;
    let poll_budget = body.len().saturating_mul(6).saturating_add(256);

    let whole = collect_snapshot(
        &boundary,
        vec![Bytes::copy_from_slice(body)],
        use_text,
        poll_budget,
    );
    let fragmented = collect_snapshot(
        &boundary,
        split_variable_chunks(body, control >> 1),
        use_text,
        poll_budget,
    );

    assert_eq!(
        whole.is_ok(),
        fragmented.is_ok(),
        "chunking changed parse outcome: whole={whole:?}, fragmented={fragmented:?}"
    );
    if let (Ok(whole_fields), Ok(fragmented_fields)) = (whole, fragmented) {
        assert_eq!(whole_fields, fragmented_fields);
    }
});
