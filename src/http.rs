use std::io::{self, Error, ErrorKind};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const MAX_HEADERS: usize = 8192;
const MAX_BODY: usize = 65536;

pub struct Message {
    pub start: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Message {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}

pub fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::InvalidData, message)
}

pub async fn read(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Message> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 1024];
    let header_end = loop {
        if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            if index + 4 > MAX_HEADERS {
                return Err(invalid("Headers too large"));
            }
            break index + 4;
        }
        if bytes.len() >= MAX_HEADERS {
            return Err(invalid("Headers too large"));
        }
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Err(invalid("Incomplete headers"));
        }
        bytes.extend_from_slice(&buffer[..count]);
    };
    let text =
        std::str::from_utf8(&bytes[..header_end - 4]).map_err(|_| invalid("Invalid headers"))?;
    let mut lines = text.split("\r\n");
    let start = lines.next().unwrap_or_default().to_owned();
    let mut headers = Vec::new();
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| invalid("Invalid header"))?;
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-') {
            return Err(invalid("Invalid header name"));
        }
        let name = name.to_ascii_lowercase();
        let value = value.trim().to_owned();
        if value.chars().any(|c| c.is_control()) || headers.iter().any(|(key, _)| key == &name) {
            return Err(invalid("Invalid or duplicate header"));
        }
        headers.push((name, value));
    }
    let mut message = Message {
        start,
        headers,
        body: String::new(),
    };
    if message.header("transfer-encoding").is_some() || message.header("expect").is_some() {
        return Err(invalid("Transfer-Encoding and Expect are unsupported"));
    }
    let length: usize = message
        .header("content-length")
        .unwrap_or("0")
        .parse()
        .map_err(|_| invalid("Invalid Content-Length"))?;
    if length > MAX_BODY {
        return Err(invalid("Body too large"));
    }
    let total = header_end + length;
    if bytes.len() > total {
        return Err(invalid("Unexpected trailing bytes"));
    }
    let received = bytes.len();
    bytes.resize(total, 0);
    stream.read_exact(&mut bytes[received..]).await?;
    message.body = String::from_utf8(bytes.split_off(header_end))
        .map_err(|_| invalid("Body must be UTF-8"))?;
    Ok(message)
}

pub async fn respond(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        409 => "Conflict",
        _ => "Internal Server Error",
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

pub async fn request(
    address: &str,
    key: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> io::Result<Message> {
    let mut stream = TcpStream::connect(address).await?;
    let mut header = format!(
        "POST {path} HTTP/1.1\r\nHost: {address}\r\nX-API-Key: {key}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(token) = token {
        header.push_str(&format!("X-Claim-Token: {token}\r\n"));
    }
    header.push_str("\r\n");
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    let response = read(&mut stream).await?;
    let status = response.start.split_whitespace().nth(1).unwrap_or("");
    if !matches!(status, "200" | "201" | "204") {
        return Err(invalid(&format!("HTTP {status}: {}", response.body)));
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn fragmented_utf8_message() {
        let (mut sender, mut receiver) = tokio::io::duplex(16);
        let task = tokio::spawn(async move {
            for byte in "POST /jobs/echo HTTP/1.1\r\nContent-Length: 3\r\n\r\nł!".as_bytes() {
                sender.write_all(&[*byte]).await.unwrap();
            }
        });
        assert_eq!(read(&mut receiver).await.unwrap().body, "ł!");
        task.await.unwrap();
    }
    #[tokio::test]
    async fn rejects_ambiguous_or_oversized_messages() {
        for raw in [
            "POST / HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n",
            "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: 65537\r\n\r\n",
            "POST / HTTP/1.1\r\nContent-Length: 3\r\n\r\na",
        ] {
            assert!(read(&mut raw.as_bytes()).await.is_err());
        }
    }
}
