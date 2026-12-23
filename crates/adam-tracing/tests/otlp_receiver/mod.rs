use std::io::{Read, Write};
use std::net::TcpListener;

pub struct Request {
    pub headers: String,
    pub body: Vec<u8>,
}

/// Accepts one OTLP request.
pub fn receive_one(listener: &TcpListener) -> Request {
    let (mut stream, _) = listener.accept().expect("accept");
    let mut request = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let read = stream.read(&mut chunk).expect("read");
        request.extend_from_slice(&chunk[..read]);
        let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") else {
            assert!(read > 0, "connection closed before the headers ended");
            continue;
        };
        let headers = String::from_utf8_lossy(&request[..end]).into_owned();
        let length: usize = headers
            .lines()
            .find_map(|line| {
                line.split_once(':')
                    .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            })
            .and_then(|(_, value)| value.trim().parse().ok())
            .expect("content-length");
        if request.len() >= end + 4 + length {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .expect("respond");
            return Request {
                headers,
                body: request[end + 4..].to_vec(),
            };
        }
        assert!(read > 0, "connection closed before the body ended");
    }
}
