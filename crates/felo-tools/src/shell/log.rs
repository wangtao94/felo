//! Retains the newest two segments and reads bounded excerpts.

use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};

#[cfg(unix)]
use felo_core::TaskOutputSummary;
#[cfg(unix)]
use tokio::io::AsyncWriteExt;

fn previous_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".prev");
    name.into()
}

#[cfg(unix)]
pub(super) struct RollingLog {
    path: PathBuf,
    file: tokio::fs::File,
    len: usize,
    segment_bytes: usize,
}

#[cfg(unix)]
impl RollingLog {
    pub(super) async fn create(path: PathBuf, segment_bytes: usize) -> io::Result<Self> {
        tokio::fs::create_dir_all(path.parent().expect("task log has a parent")).await?;
        let file = tokio::fs::File::create_new(&path).await?;
        Ok(Self {
            path,
            file,
            len: 0,
            segment_bytes,
        })
    }

    pub(super) async fn write(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let count = bytes.len().min(self.segment_bytes - self.len);
            self.file.write_all(&bytes[..count]).await?;
            self.len += count;
            bytes = &bytes[count..];
            if self.len == self.segment_bytes {
                self.file.flush().await?;
                tokio::fs::rename(&self.path, previous_path(&self.path)).await?;
                self.file = tokio::fs::File::create_new(&self.path).await?;
                self.len = 0;
            }
        }
        Ok(())
    }

    pub(super) async fn close(mut self) -> io::Result<()> {
        self.file.flush().await
    }
}

#[cfg(unix)]
pub(super) async fn remove_rolling_log(path: &Path) -> io::Result<()> {
    for segment in [path.to_owned(), previous_path(path)] {
        match tokio::fs::remove_file(segment).await {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub(crate) struct LogTail {
    pub(crate) content: String,
    pub(crate) truncated: bool,
    pub(crate) original_bytes: Option<u64>,
}

fn open_segment(path: &Path) -> io::Result<Option<File>> {
    match File::open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
fn same_segment(a: Option<&File>, b: Option<&File>) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    match (a, b) {
        (Some(a), Some(b)) => {
            let (a, b) = (a.metadata()?, b.metadata()?);
            Ok(a.dev() == b.dev() && a.ino() == b.ino())
        }
        (None, None) => Ok(true),
        _ => Ok(false),
    }
}

/// Opens both segments from the same generation, including the gap during a rotation.
fn open_segments(path: &Path) -> io::Result<(Option<File>, Option<File>)> {
    let previous = previous_path(path);
    #[cfg(unix)]
    for _ in 0..8 {
        let older = open_segment(&previous)?;
        let current = open_segment(path)?;
        if same_segment(older.as_ref(), open_segment(&previous)?.as_ref())? {
            return Ok((older, current));
        }
    }
    #[cfg(unix)]
    return Err(io::Error::new(
        ErrorKind::WouldBlock,
        "task log rotated while opening",
    ));
    #[cfg(not(unix))]
    Ok((open_segment(&previous)?, open_segment(path)?))
}

/// Reads an excerpt once the writer has closed both segments.
#[cfg(unix)]
pub(super) fn summarize_rolling_log(path: &Path) -> io::Result<Option<TaskOutputSummary>> {
    const HEAD_BYTES: usize = 1024;
    const TAIL_BYTES: usize = 3 * 1024;
    let Some(mut current) = open_segment(path)? else {
        return Ok(None);
    };
    let older = open_segment(&previous_path(path))?;
    let current_len = current.metadata()?.len();
    if older.is_none() && current_len <= (HEAD_BYTES + TAIL_BYTES) as u64 {
        let mut bytes = Vec::new();
        current.by_ref().take(current_len).read_to_end(&mut bytes)?;
        let content = String::from_utf8_lossy(&bytes);
        if content.len() <= HEAD_BYTES + TAIL_BYTES {
            return Ok(Some(TaskOutputSummary {
                content: content.into_owned(),
                truncated: false,
            }));
        }
        let head = &content[..content.floor_char_boundary(HEAD_BYTES)];
        let tail = &content[content.ceil_char_boundary(content.len() - TAIL_BYTES)..];
        return Ok(Some(truncated_summary(head, tail)));
    }

    let rotated = older.is_some();
    let mut head = Vec::new();
    // A few extra bytes let the decoder see a full character at the cut.
    let mut older = older;
    older
        .as_mut()
        .unwrap_or(&mut current)
        .take((HEAD_BYTES + 3) as u64)
        .read_to_end(&mut head)?;
    let head = String::from_utf8_lossy(&head);
    let head = &head[..head.floor_char_boundary(HEAD_BYTES)];

    let tail_start = current_len.saturating_sub(TAIL_BYTES as u64);
    current.seek(SeekFrom::Start(tail_start))?;
    let mut tail = Vec::new();
    current
        .take(current_len - tail_start)
        .read_to_end(&mut tail)?;
    let (tail, _) = decode_tail(&tail, TAIL_BYTES, rotated || tail_start > 0);
    Ok(Some(truncated_summary(head, &tail)))
}

#[cfg(unix)]
fn truncated_summary(head: &str, tail: &str) -> TaskOutputSummary {
    TaskOutputSummary {
        content: format!("{head}\n[… log truncated …]\n{tail}"),
        truncated: true,
    }
}

pub(crate) fn read_rolling_log(path: &Path, max_bytes: usize) -> io::Result<Option<LogTail>> {
    let (older, current) = open_segments(path)?;
    if older.is_none() && current.is_none() {
        return Ok(None);
    }
    let rotated = older.is_some();
    let len = |file: Option<&File>| -> io::Result<u64> {
        file.map_or(Ok(0), |file| Ok(file.metadata()?.len()))
    };
    let older_len = len(older.as_ref())?;
    let current_len = len(current.as_ref())?;
    let retained = older_len.saturating_add(current_len);
    let skip = retained.saturating_sub(max_bytes as u64);
    let mut bytes = Vec::new();
    for (segment, len, skip) in [
        (older, older_len, skip),
        (current, current_len, skip.saturating_sub(older_len)),
    ] {
        if let Some(mut segment) = segment
            && skip < len
        {
            segment.seek(SeekFrom::Start(skip))?;
            segment.take(len - skip).read_to_end(&mut bytes)?;
        }
    }
    // A previous segment means bytes may have been overwritten by an earlier rotation.
    let (content, truncated) = decode_tail(&bytes, max_bytes, rotated || skip > 0);
    Ok(Some(LogTail {
        content,
        truncated,
        original_bytes: (!rotated).then_some(retained),
    }))
}

fn decode_tail(bytes: &[u8], max_bytes: usize, truncated: bool) -> (String, bool) {
    let start = if truncated {
        bytes
            .iter()
            .take(3)
            .take_while(|&&byte| (0x80..=0xbf).contains(&byte))
            .count()
    } else {
        0
    };
    let text = String::from_utf8_lossy(&bytes[start..]);
    let start = text.ceil_char_boundary(text.len().saturating_sub(max_bytes));
    (text[start..].into(), truncated || start > 0)
}
