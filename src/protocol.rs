use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// A generic RESP value. Using this enum makes it easy to build nested
/// replies (arrays of arrays), which the stream/transaction commands need.
#[derive(Debug, Clone)]
pub enum Resp {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(String),
    NullBulk,
    NullArray,
    Array(Vec<Resp>),
    /// Pre-encoded RESP bytes, embedded as-is. Used by EXEC to nest a
    /// queued command's already-encoded reply inside the result array
    /// without needing to re-parse it back into a Resp.
    Raw(Vec<u8>),
}

impl Resp {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Resp::Simple(s) => format!("+{s}\r\n").into_bytes(),
            Resp::Error(s) => format!("-{s}\r\n").into_bytes(),
            Resp::Integer(n) => format!(":{n}\r\n").into_bytes(),
            Resp::Bulk(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            Resp::NullBulk => b"$-1\r\n".to_vec(),
            Resp::NullArray => b"*-1\r\n".to_vec(),
            Resp::Raw(bytes) => bytes.clone(),
            Resp::Array(items) => {
                let mut out = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    out.extend(item.encode());
                }
                out
            }
        }
    }
}

// ---------- legacy raw-byte helpers (kept so existing call sites still work) ----------

pub fn simple(s: &str) -> Vec<u8> {
    Resp::Simple(s.to_string()).encode()
}

pub fn error(s: &str) -> Vec<u8> {
    Resp::Error(s.to_string()).encode()
}

pub fn integer(n: usize) -> Vec<u8> {
    Resp::Integer(n as i64).encode()
}

pub fn bulk_bytes(b: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", b.len()).into_bytes();
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
    out
}

pub fn integer_i64(n: i64) -> Vec<u8> {
    Resp::Integer(n).encode()
}

pub fn bulk(s: &str) -> Vec<u8> {
    Resp::Bulk(s.to_string()).encode()
}

pub fn null_bulk() -> Vec<u8> {
    Resp::NullBulk.encode()
}

pub fn null_array() -> Vec<u8> {
    Resp::NullArray.encode()
}

pub fn array_of_bulk(items: &[String]) -> Vec<u8> {
    Resp::Array(items.iter().map(|s| Resp::Bulk(s.clone())).collect()).encode()
}

// ---------- Decoding ----------

/// Parses one RESP array of bulk strings, e.g. *2\r\n$4\r\nECHO\r\n$4\r\nhey!\r\n
/// Returns Ok(None) if the client closed the connection.
pub async fn read_command<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<Vec<String>>> {
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        return Ok(None);
    }
    let count: usize = line
        .trim_end()
        .strip_prefix('*')
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| invalid("expected array"))?;

    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await?;
        let len: usize = line
            .trim_end()
            .strip_prefix('$')
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| invalid("expected bulk string"))?;

        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await?;
        buf.truncate(len);
        args.push(String::from_utf8(buf).map_err(|_| invalid("not utf-8"))?);
    }
    Ok(Some(args))
}

pub fn invalid(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string())
}
