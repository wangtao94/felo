use std::time::Duration;

use felo_core::{ModelEvent, ModelStream, ProviderError};
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

pub(super) const DEADLINE: Duration = Duration::from_secs(5);
pub(super) const SSE: &str = "Text/Event-Stream; charset=utf-8";

pub(super) async fn accept_request(listener: &TcpListener) -> (TcpStream, String, Value) {
    timeout(DEADLINE, async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        let end = loop {
            let mut buffer = [0; 2048];
            let n = socket.read(&mut buffer).await.unwrap();
            assert_ne!(n, 0);
            bytes.extend_from_slice(&buffer[..n]);
            if let Some(pos) = bytes.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = std::str::from_utf8(&bytes[..end]).unwrap().to_owned();
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap();
        let mut body = bytes.split_off(end);
        let buffered = body.len();
        body.resize(length, 0);
        socket.read_exact(&mut body[buffered..]).await.unwrap();
        (socket, head, serde_json::from_slice(&body).unwrap())
    })
    .await
    .unwrap()
}

pub(super) async fn write_response(
    socket: &mut TcpStream,
    status: &str,
    mime: &str,
    extra: &str,
    body: &str,
) {
    socket.write_all(format!(
        "HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{body}",
        body.len()
    ).as_bytes()).await.unwrap();
}

pub(super) async fn start_chunked(socket: &mut TcpStream) {
    socket
        .write_all(
            format!("HTTP/1.1 200 OK\r\nContent-Type: {SSE}\r\nTransfer-Encoding: chunked\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
}

pub(super) async fn write_chunk(socket: &mut TcpStream, bytes: &[u8]) {
    socket
        .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
        .await
        .unwrap();
    socket.write_all(bytes).await.unwrap();
    socket.write_all(b"\r\n").await.unwrap();
}

pub(super) async fn next(stream: &mut ModelStream) -> Option<Result<ModelEvent, ProviderError>> {
    timeout(DEADLINE, stream.recv()).await.unwrap()
}

pub(super) async fn assert_disconnected(socket: &mut TcpStream) {
    match timeout(DEADLINE, socket.read_u8()).await.unwrap() {
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ) => {}
        other => panic!("预期客户端断开，实际读取结果为 {other:?}"),
    }
}
