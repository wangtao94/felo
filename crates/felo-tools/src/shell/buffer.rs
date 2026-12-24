use std::fmt::Write;

use super::CapturedStream;

#[cfg(unix)]
use {super::OutputBudget, std::collections::VecDeque};

#[cfg(unix)]
pub(super) struct HeadTailBuffer {
    budget: OutputBudget,
    head: Vec<u8>,
    tail: VecDeque<u8>,
    total_bytes: u64,
}

#[cfg(unix)]
impl HeadTailBuffer {
    pub(super) fn new(budget: OutputBudget) -> Self {
        Self {
            budget,
            head: Vec::new(),
            tail: VecDeque::new(),
            total_bytes: 0,
        }
    }

    pub(super) fn push(&mut self, bytes: &[u8]) {
        self.total_bytes += bytes.len() as u64;
        let head_len = bytes.len().min(self.budget.head_bytes - self.head.len());
        let (head, rest) = bytes.split_at(head_len);
        self.head.extend_from_slice(head);

        // Free tail capacity first so even a large chunk copies only the newest bytes that fit.
        let tail_len = rest.len().min(self.budget.tail_bytes);
        let keep = self.budget.tail_bytes - tail_len;
        self.tail.drain(..self.tail.len().saturating_sub(keep));
        self.tail.extend(&rest[rest.len() - tail_len..]);
    }

    pub(super) fn finish(self) -> CapturedStream {
        let truncated = self.total_bytes > self.head.len() as u64 + self.tail.len() as u64;
        CapturedStream {
            head: self.head,
            tail: self.tail.into(),
            total_bytes: self.total_bytes,
            truncated,
        }
    }
}

pub(super) fn append_stream(content: &mut String, name: &str, stream: &CapturedStream) {
    write!(content, "\n{name}:\n").expect("writing to String");
    if !stream.truncated {
        // With no gap between head and tail, decode them together because a character can span the boundary.
        content.push_str(&String::from_utf8_lossy(
            &[stream.head.as_slice(), stream.tail.as_slice()].concat(),
        ));
        return;
    }

    let head = &stream.head;
    let candidate = head
        .iter()
        .rposition(|byte| !is_continuation(*byte))
        .filter(|&index| head.len() - index < 4);
    let head_end = candidate
        .filter(|&index| {
            std::str::from_utf8(&head[index..]).is_err_and(|error| error.error_len().is_none())
        })
        .unwrap_or(head.len());
    // A cut can leave at most three continuation bytes. Leave longer runs for lossy decoding.
    let tail_start =
        if stream.tail.len() < 4 && stream.tail.iter().all(|byte| is_continuation(*byte)) {
            stream.tail.len()
        } else {
            stream
                .tail
                .iter()
                .take(4)
                .position(|byte| !is_continuation(*byte))
                .unwrap_or(0)
        };
    let tail = &stream.tail[tail_start..];
    let omitted = stream
        .total_bytes
        .saturating_sub(head_end as u64)
        .saturating_sub(tail.len() as u64);
    content.push_str(&String::from_utf8_lossy(&head[..head_end]));
    write!(content, "\n[{name} truncated: {omitted} bytes omitted]\n").expect("writing to String");
    content.push_str(&String::from_utf8_lossy(tail));
}

fn is_continuation(byte: u8) -> bool {
    (0x80..=0xbf).contains(&byte)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_binary_continuation_bytes_at_the_start_of_a_truncated_tail() {
        let mut content = String::new();
        append_stream(
            &mut content,
            "stdout",
            &CapturedStream {
                head: vec![b'a'],
                tail: vec![0x80; 5],
                total_bytes: 10,
                truncated: true,
            },
        );
        assert_eq!(
            content,
            "\nstdout:\na\n[stdout truncated: 4 bytes omitted]\n�����"
        );
    }

    #[cfg(unix)]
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

    #[cfg(unix)]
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

    #[test]
    fn decodes_utf8_across_adjacent_slices_and_trims_fragments_at_a_gap() {
        let mut content = String::new();
        append_stream(
            &mut content,
            "stdout",
            &CapturedStream {
                head: vec![b'a', 0xe7],
                tail: vec![0x95, 0x8c, b'z'],
                total_bytes: 5,
                truncated: false,
            },
        );
        assert_eq!(content, "\nstdout:\na界z");

        content.clear();
        append_stream(
            &mut content,
            "stdout",
            &CapturedStream {
                head: vec![b'a', 0xe7, 0x95],
                tail: vec![0x95, 0x8c, b'z', 0xff],
                total_bytes: 9,
                truncated: true,
            },
        );
        assert_eq!(
            content,
            "\nstdout:\na\n[stdout truncated: 6 bytes omitted]\nz�"
        );
    }
}
