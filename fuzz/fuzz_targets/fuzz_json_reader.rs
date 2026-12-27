#![cfg_attr(not(test), no_main)]

use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use multra::{Constraints, Error, Multipart, SizeLimit};
use serde_json::Value;
use tokio::io::{AsyncRead, ReadBuf};

// Force the reader adapter to resume after short reads, including within
// headers, multi-byte JSON strings and the closing boundary.
struct ShortReads<'a> {
    bytes: &'a [u8],
    width: usize,
    pending: bool,
}

impl AsyncRead for ShortReads<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pending {
            self.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let n = self.bytes.len().min(self.width).min(buf.remaining());
        buf.put_slice(&self.bytes[..n]);
        self.bytes = &self.bytes[n..];
        self.pending = true;
        Poll::Ready(Ok(()))
    }
}

#[cfg(not(test))]
libfuzzer_sys::fuzz_target!(|data: &[u8]| check_json(data));

fn check_json(data: &[u8]) {
    const LIMIT: usize = 4096;
    const DELIMITER: &[u8] = b"\r\n--JSON-BOUNDARY";
    // Keep the test envelope unambiguous so the raw payload is our oracle.
    if data.len() > 16384 || data.windows(DELIMITER.len()).any(|w| w == DELIMITER) {
        return;
    }
    let mut body =
        b"--JSON-BOUNDARY\r\nContent-Disposition: form-data; name=\"json\"\r\n\r\n".to_vec();
    body.extend_from_slice(data);
    body.extend_from_slice(DELIMITER);
    body.extend_from_slice(b"--\r\n");

    let reader = ShortReads {
        bytes: &body,
        width: 1 + data.len() % 23,
        pending: false,
    };
    let constraints = Constraints::new().size_limit(SizeLimit::new().per_field(LIMIT as u64));
    let mut multipart =
        Multipart::with_reader_and_constraints(reader, "JSON-BOUNDARY", constraints).unwrap();
    let mut check = pin!(async {
        let field = multipart.next_field().await.unwrap().unwrap();
        assert_eq!(field.name(), Some("json"));
        let result = field.json::<Value>().await;
        if data.len() > LIMIT {
            assert!(matches!(result, Err(Error::FieldSizeExceeded { .. })));
        } else {
            assert_eq!(
                result,
                serde_json::from_slice(data).map_err(Error::DecodeJson)
            );
            assert!(multipart.next_field().await.unwrap().is_none());
        }
    });
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..body.len() * 4 + 128 {
        if check.as_mut().poll(&mut cx).is_ready() {
            return;
        }
    }
    panic!("reader exceeded poll budget");
}

#[test]
fn replay_json_reader_cases() {
    let mut padded = [b' '; 4097];
    padded[0] = b'0';
    for payload in [
        include_bytes!("../corpus/fuzz_json_reader/object.seed").as_slice(),
        include_bytes!("../corpus/fuzz_json_reader/truncated.seed"),
        include_bytes!("../corpus/fuzz_json_reader/bytewise.seed"),
        b"",
        b"\xff",
        &padded[..4096],
        &padded,
    ] {
        check_json(payload);
    }
}
