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
mod tests;
