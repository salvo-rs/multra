use std::alloc::{GlobalAlloc, Layout, System};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use futures_util::stream;
use multra::{Constraints, Error, Multipart, SizeLimit};

struct AllocationProbe;

static TRACK: AtomicBool = AtomicBool::new(false);
static LARGEST_REQUEST: AtomicUsize = AtomicUsize::new(0);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static REALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static COALESCE_BUFFER_ALLOCS: AtomicUsize = AtomicUsize::new(0);
static COALESCE_MIN_BYTES: AtomicUsize = AtomicUsize::new(usize::MAX);

fn record_alloc(size: usize) {
    if TRACK.load(Ordering::Relaxed) {
        LARGEST_REQUEST.fetch_max(size, Ordering::Relaxed);
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        if size >= COALESCE_MIN_BYTES.load(Ordering::Relaxed) {
            COALESCE_BUFFER_ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn record_realloc(new_size: usize) {
    if TRACK.load(Ordering::Relaxed) {
        LARGEST_REQUEST.fetch_max(new_size, Ordering::Relaxed);
        REALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        if new_size >= COALESCE_MIN_BYTES.load(Ordering::Relaxed) {
            COALESCE_BUFFER_ALLOCS.fetch_add(1, Ordering::Relaxed);
        }
    }
}

unsafe impl GlobalAlloc for AllocationProbe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        // SAFETY: Forward the caller's allocator contract unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        // SAFETY: Forward the caller's allocator contract unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Forward the caller's allocator contract unchanged.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_realloc(new_size);
        // SAFETY: Forward the caller's allocator contract unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: AllocationProbe = AllocationProbe;

#[tokio::test]
async fn stage_limits_do_not_copy_oversized_source_chunks() {
    const HUGE: usize = 8 * 1024 * 1024;
    const OPENING: &[u8] = b"--B\r\nContent-Disposition: form-data; name=f\r\n\r\n";

    for scenario in ["preamble", "headers", "field", "whole-stream"] {
        for shared in [false, true] {
            for fragmented in [false, true] {
                // Construct the source before tracking parser allocations.
                let mut data = match scenario {
                    "headers" => b"--B\r\nX-Long: ".to_vec(),
                    "field" => OPENING.to_vec(),
                    _ => Vec::new(),
                };
                data.resize(HUGE, b'x');
                if scenario == "field" {
                    data.extend_from_slice(b"\r\n--B--\r\n");
                }
                let mut data = Bytes::from(data);
                let retained = shared.then(|| data.clone());
                let split = if fragmented {
                    if scenario == "field" {
                        OPENING.len() - 1
                    } else {
                        1
                    }
                } else {
                    0
                };
                let source = stream::iter([Ok::<_, Infallible>(data.split_to(split)), Ok(data)]);
                let limits = match scenario {
                    "preamble" => SizeLimit::new().preamble(64),
                    "headers" => SizeLimit::new().headers(64),
                    "field" => SizeLimit::new().per_field(64),
                    _ => SizeLimit::new().whole_stream(64),
                };
                let mut multipart =
                    Multipart::with_constraints(source, "B", Constraints::new().size_limit(limits))
                        .unwrap();

                LARGEST_REQUEST.store(0, Ordering::Relaxed);
                TRACK.store(true, Ordering::Relaxed);
                let result = match multipart.next_field().await {
                    Ok(Some(field)) => field.bytes().await.map(|_| ()),
                    Ok(None) => Ok(()),
                    Err(error) => Err(error),
                };
                TRACK.store(false, Ordering::Relaxed);
                let largest = LARGEST_REQUEST.load(Ordering::Relaxed);

                match scenario {
                    "preamble" => assert!(matches!(
                        result,
                        Err(Error::PreambleSizeExceeded { limit: 64 })
                    )),
                    "headers" => assert!(matches!(
                        result,
                        Err(Error::HeadersSizeExceeded { limit: 64 })
                    )),
                    "field" => assert!(matches!(
                        result,
                        Err(Error::FieldSizeExceeded { limit: 64, .. })
                    )),
                    _ => assert!(matches!(
                        result,
                        Err(Error::StreamSizeExceeded { limit: 64 })
                    )),
                }
                assert!(
                    largest < 128 * 1024,
                    "{scenario}, shared={shared}, fragmented={fragmented}: parser allocated {largest} bytes"
                );
                drop(retained);
            }
        }
    }

    // A complete large field should still share the source allocation, even
    // when the source Bytes has another owner.
    let mut data = OPENING.to_vec();
    data.resize(data.len() + HUGE, b'x');
    data.extend_from_slice(b"\r\n--B--\r\n");
    let retained = Bytes::from(data);
    let expected_ptr = retained.as_ptr().wrapping_add(OPENING.len());
    let source = stream::iter([Ok::<_, Infallible>(retained.clone())]);
    let mut multipart = Multipart::with_constraints(source, "B", Constraints::unbounded()).unwrap();
    let body = multipart
        .next_field()
        .await
        .unwrap()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.len(), HUGE);
    assert_eq!(body.as_ptr(), expected_ptr);
    assert!(multipart.next_field().await.unwrap().is_none());
    drop(multipart);
    assert!(body.iter().all(|byte| *byte == b'x'));

    assert_partial_boundary_overlap_stays_small(HUGE).await;
}

async fn assert_partial_boundary_overlap_stays_small(huge: usize) {
    // A trailing `\r` in one field chunk must resolve against a tiny prefix of
    // the next large chunk rather than copying 16 KiB of payload.
    let first_chunk =
        Bytes::from_static(b"--B\r\nContent-Disposition: form-data; name=f\r\n\r\nprefix\r");
    let mut second_data = vec![b'x'; huge];
    second_data.extend_from_slice(b"\r\n--B--\r\n");
    let second_chunk = Bytes::from(second_data);
    let retained_second = second_chunk.clone();
    let source = stream::iter([Ok::<_, Infallible>(first_chunk), Ok(second_chunk)]);
    let mut multipart = Multipart::with_constraints(source, "B", Constraints::unbounded()).unwrap();
    let mut field = multipart.next_field().await.unwrap().unwrap();
    assert_eq!(field.chunk().await.unwrap().unwrap(), "prefix");

    LARGEST_REQUEST.store(0, Ordering::Relaxed);
    TRACK.store(true, Ordering::Relaxed);
    let mut total_len = 6;
    while let Some(chunk) = field.chunk().await.unwrap() {
        total_len += chunk.len();
    }
    TRACK.store(false, Ordering::Relaxed);
    let largest = LARGEST_REQUEST.load(Ordering::Relaxed);

    assert_eq!(total_len, 7 + huge);
    assert!(
        largest < 1024,
        "partial boundary overlap allocated {largest} bytes while streaming"
    );
    drop(retained_second);

    // Large `max_headers` limits and `unlimited_headers()` must not preallocate
    // unbounded header arrays proportional to `max_headers` for small header blocks.
    let mut many_headers = b"--B\r\nContent-Disposition: form-data; name=f\r\n".to_vec();
    for idx in 0..40 {
        many_headers.extend_from_slice(format!("X-H{idx}: v\r\n").as_bytes());
    }
    many_headers.extend_from_slice(b"\r\nbody\r\n--B--\r\n");
    for constraints in [
        Constraints::new().max_headers(usize::MAX),
        Constraints::new().unlimited_headers(),
    ] {
        let source = stream::iter([Ok::<_, Infallible>(Bytes::from(many_headers.clone()))]);
        let mut multipart = Multipart::with_constraints(source, "B", constraints).unwrap();

        LARGEST_REQUEST.store(0, Ordering::Relaxed);
        TRACK.store(true, Ordering::Relaxed);
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(field.headers().len(), 41);
        assert_eq!(field.raw_header_count(), 41);
        assert_eq!(field.bytes().await.unwrap(), "body");
        TRACK.store(false, Ordering::Relaxed);
        let largest_headers_alloc = LARGEST_REQUEST.load(Ordering::Relaxed);
        assert!(
            largest_headers_alloc < 16 * 1024,
            "large/unlimited header cap allocated {largest_headers_alloc} bytes"
        );
    }

    assert_shared_buffer_coalesce_allocates_once().await;
}

async fn assert_shared_buffer_coalesce_allocates_once() {
    // Retaining a `Bytes` slice yielded by `field.chunk()` keeps the remaining
    // partial-boundary tail in `StreamBuffer` shared (`try_into_mut()` fails).
    // Coalescing the next chunk must allocate the combined buffer once rather
    // than allocating `bytes.len()` and immediately reallocating to append.
    let boundary = "B".repeat(64);
    let partial_suffix = format!("\r\n--{}", &boundary[..63]);
    let mut first_vec = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=f\r\n\r\nretained-payload{partial_suffix}"
    )
    .into_bytes();
    first_vec.shrink_to_fit();
    let first_chunk = Bytes::from(first_vec);

    let mut second_vec = format!("!tail-payload\r\n--{boundary}--\r\n").into_bytes();
    second_vec.shrink_to_fit();
    let second_chunk = Bytes::from(second_vec);

    let source = stream::iter([Ok::<_, Infallible>(first_chunk), Ok(second_chunk)]);
    let mut multipart =
        Multipart::with_constraints(source, boundary, Constraints::unbounded()).unwrap();
    let mut field = multipart.next_field().await.unwrap().unwrap();
    let retained_first = field.chunk().await.unwrap().unwrap();
    assert_eq!(retained_first, "retained-payload");

    COALESCE_MIN_BYTES.store(partial_suffix.len(), Ordering::Relaxed);
    COALESCE_BUFFER_ALLOCS.store(0, Ordering::Relaxed);
    ALLOC_COUNT.store(0, Ordering::Relaxed);
    REALLOC_COUNT.store(0, Ordering::Relaxed);
    LARGEST_REQUEST.store(0, Ordering::Relaxed);
    TRACK.store(true, Ordering::Relaxed);
    let coalesced_chunk = field.chunk().await.unwrap().unwrap();
    let eof_chunk = field.chunk().await.unwrap();
    TRACK.store(false, Ordering::Relaxed);
    COALESCE_MIN_BYTES.store(usize::MAX, Ordering::Relaxed);

    let buffer_allocs = COALESCE_BUFFER_ALLOCS.load(Ordering::Relaxed);
    let reallocs = REALLOC_COUNT.load(Ordering::Relaxed);
    let total_allocs = ALLOC_COUNT.load(Ordering::Relaxed);

    assert!(eof_chunk.is_none());
    assert_eq!(
        coalesced_chunk,
        format!("{partial_suffix}!tail-payload").as_bytes()
    );
    assert_eq!(retained_first, "retained-payload");
    assert_eq!(
        reallocs, 0,
        "coalescing shared partial boundary should not reallocate (got {reallocs} reallocs)"
    );
    assert_eq!(
        buffer_allocs, 1,
        "coalescing shared partial boundary should allocate buffer at most once (got {buffer_allocs} buffer allocs, {total_allocs} total allocs)"
    );
    assert!(multipart.next_field().await.unwrap().is_none());
}
