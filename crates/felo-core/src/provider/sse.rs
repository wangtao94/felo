use crate::ProviderError;

const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct SseDecoder {
    line: Vec<u8>,
    data: Option<String>,
}

impl SseDecoder {
    pub(super) fn next(&mut self, input: &mut &[u8]) -> Result<Option<String>, ProviderError> {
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

    pub(super) fn finish(mut self) -> Result<Option<String>, ProviderError> {
        if !self.line.is_empty()
            && let Some(event) = self.read_line()?
        {
            return Ok(Some(event));
        }
        Ok(self.data.take())
    }

    fn read_line(&mut self) -> Result<Option<String>, ProviderError> {
        // Decode complete lines because HTTP chunks can split a UTF-8 character.
        let line = std::str::from_utf8(&self.line)
            .map_err(|_| ProviderError::StreamBroken("invalid UTF-8 in SSE line".into()))?;
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            return Ok(self.data.take());
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        if field == "data" {
            let value = value.strip_prefix(' ').unwrap_or(value);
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
}

#[cfg(test)]
mod tests;
