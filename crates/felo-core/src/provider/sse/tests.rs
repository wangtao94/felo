use super::{MAX_FRAME_BYTES, ProviderError, SseDecoder};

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
