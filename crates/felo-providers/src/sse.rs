use felo_core::ProviderError;

const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct SseEvent {
    pub(super) event: Option<String>,
    pub(super) data: String,
}

#[derive(Default)]
pub(super) struct SseDecoder {
    line: Vec<u8>,
    event: Option<String>,
    data: Option<String>,
}

impl SseDecoder {
    pub(super) fn next(&mut self, input: &mut &[u8]) -> Result<Option<SseEvent>, ProviderError> {
        while !input.is_empty() {
            let newline = input.iter().position(|&byte| byte == b'\n');
            let (line, rest) = input.split_at(newline.unwrap_or(input.len()));
            if self.line.len() + line.len() > MAX_FRAME_BYTES {
                return Err(ProviderError::StreamBroken("SSE line too large".into()));
            }
            self.line.extend_from_slice(line);
            *input = rest;
            if newline.is_none() {
                break;
            }
            *input = &rest[1..];
            let event = self.read_line()?;
            self.line.clear();
            if event.is_some() {
                return Ok(event);
            }
        }
        Ok(None)
    }

    pub(super) fn finish(mut self) -> Result<Option<SseEvent>, ProviderError> {
        if !self.line.is_empty()
            && let Some(event) = self.read_line()?
        {
            return Ok(Some(event));
        }
        Ok(self.take_event())
    }

    fn read_line(&mut self) -> Result<Option<SseEvent>, ProviderError> {
        // Decode complete lines because HTTP chunks can split a UTF-8 character.
        let line = std::str::from_utf8(&self.line)
            .map_err(|_| ProviderError::StreamBroken("invalid UTF-8 in SSE line".into()))?;
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            return Ok(self.take_event());
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        if field == "event" {
            self.event = Some(value.into());
        } else if field == "data" {
            if let Some(data) = &mut self.data {
                if data.len() + 1 + value.len() > MAX_FRAME_BYTES {
                    return Err(ProviderError::StreamBroken("SSE event too large".into()));
                }
                data.push('\n');
                data.push_str(value);
            } else {
                self.data = Some(value.into());
            }
        }
        Ok(None)
    }

    fn take_event(&mut self) -> Option<SseEvent> {
        let event = self.event.take();
        self.data.take().map(|data| SseEvent { event, data })
    }
}

#[cfg(test)]
mod tests;
