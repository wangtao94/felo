#![cfg(unix)]

use super::{CapturedStream, HeadTailBuffer, OutputBudget};

#[test]
fn capture_keeps_exact_head_and_latest_tail_across_chunks() {
    let budget = OutputBudget {
        head_bytes: 3,
        tail_bytes: 4,
    };
    for (chunks, expected_head, expected_tail, total_bytes, truncated) in [
        (
            vec![&b"ab"[..], b"cdefg"],
            &b"abc"[..],
            &b"defg"[..],
            7,
            false,
        ),
        (
            vec![&b"a"[..], b"bcdefg", b"h", b"ijklmnop", b"q"],
            &b"abc"[..],
            &b"nopq"[..],
            17,
            true,
        ),
    ] {
        let mut buffer = HeadTailBuffer::new(budget);
        for chunk in chunks {
            buffer.push(chunk);
        }
        assert_eq!(
            buffer.finish(),
            CapturedStream {
                head: expected_head.to_vec(),
                tail: expected_tail.to_vec(),
                total_bytes,
                truncated,
            }
        );
    }
}

#[test]
fn handles_empty_input_and_zero_budgets() {
    for (head_bytes, tail_bytes, head, tail) in [
        (0, 0, &b""[..], &b""[..]),
        (2, 0, &b"ab"[..], &b""[..]),
        (0, 2, &b""[..], &b"de"[..]),
    ] {
        let budget = OutputBudget {
            head_bytes,
            tail_bytes,
        };
        let empty = HeadTailBuffer::new(budget).finish();
        assert_eq!((empty.total_bytes, empty.truncated), (0, false));
        let mut buffer = HeadTailBuffer::new(budget);
        buffer.push(b"abcde");
        let capture = buffer.finish();
        assert_eq!(capture.head, head);
        assert_eq!(capture.tail, tail);
        assert_eq!(capture.total_bytes, 5);
        assert!(capture.truncated);
    }
}
