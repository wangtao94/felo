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
mod tests {
    use super::*;

    #[test]
    fn decodes_split_utf8_crlf_comments_and_multiline_data() {
        let mut decoder = SseDecoder::default();
        let mut events = Vec::new();
        let wire = ": 心跳\r\ndata:  甲\r\nid: ignored\ndata:乙\n\ndata: tail";
        for byte in wire.as_bytes().chunks(1) {
            let mut input = byte;
            while let Some(event) = decoder.next(&mut input).unwrap() {
                events.push(event);
            }
        }
        events.extend(decoder.finish().unwrap());
        assert_eq!(events, [" 甲\n乙", "tail"]);
    }

    #[test]
    fn keeps_empty_data_lines_and_flushes_unterminated_event() {
        let mut decoder = SseDecoder::default();
        assert_eq!(decoder.next(&mut &b"data\ndata: text\n"[..]).unwrap(), None);
        assert_eq!(decoder.finish().unwrap().as_deref(), Some("\ntext"));
    }

    #[test]
    fn rejects_invalid_utf8_in_trailing_bytes() {
        let mut decoder = SseDecoder::default();
        assert_eq!(decoder.next(&mut &b"data: valid\n:\xe7"[..]).unwrap(), None);
        assert!(matches!(
            decoder.finish(),
            Err(ProviderError::StreamBroken(_))
        ));
    }

    #[test]
    fn limits_line_and_event_size_independently() {
        let mut decoder = SseDecoder::default();
        let line = vec![b'x'; MAX_FRAME_BYTES];
        assert_eq!(decoder.next(&mut line.as_slice()).unwrap(), None);
        assert!(matches!(
            decoder.next(&mut &b"x"[..]),
            Err(ProviderError::StreamBroken(_))
        ));

        let mut decoder = SseDecoder::default();
        let mut line = b"data: ".to_vec();
        line.resize(MAX_FRAME_BYTES / 2 + 6, b'x');
        line.push(b'\n');
        assert_eq!(decoder.next(&mut line.as_slice()).unwrap(), None);
        assert!(matches!(
            decoder.next(&mut line.as_slice()),
            Err(ProviderError::StreamBroken(_))
        ));
    }
}
