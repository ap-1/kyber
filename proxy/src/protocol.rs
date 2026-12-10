use crate::diff::{ColumnDef, Edit, Row};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum allowed frame length (64 MiB) to bound memory per TCP client.
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

// Client -> Proxy opcodes
pub const MSG_SUBSCRIBE: u8 = 0x01;
pub const MSG_UNSUBSCRIBE: u8 = 0x02;
pub const MSG_SYNC: u8 = 0x03;
pub const MSG_STATS: u8 = 0x04;
pub const MSG_WATCH_SQL: u8 = 0x05;
/// The first frame of every connection: who the client is. Postgres checks the password; nothing else is answered before it.
pub const MSG_HELLO: u8 = 0x06;

// Proxy -> Client opcodes
pub const MSG_SUBSCRIBED: u8 = 0x81;
pub const MSG_DELTA: u8 = 0x82;
pub const MSG_SYNCED: u8 = 0x83;
pub const MSG_STATS_REPLY: u8 = 0x84;
pub const MSG_ERROR: u8 = 0x85;
pub const MSG_WELCOME: u8 = 0x86;

#[derive(Debug)]
pub enum ProtocolError {
    Io(std::io::Error),
    FrameTooLarge(usize),
    EmptyFrame,
    InvalidJson(serde_json::Error),
    InvalidUtf8(std::str::Utf8Error),
    UnknownOpcode(u8),
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::Io(e) => write!(f, "io error: {e}"),
            ProtocolError::FrameTooLarge(n) => write!(f, "frame length {n} exceeds max {MAX_FRAME_LEN}"),
            ProtocolError::EmptyFrame => write!(f, "frame length must be >= 1 (missing msg_type)"),
            ProtocolError::InvalidJson(e) => write!(f, "invalid JSON payload: {e}"),
            ProtocolError::InvalidUtf8(e) => write!(f, "invalid UTF-8 payload: {e}"),
            ProtocolError::UnknownOpcode(op) => write!(f, "unknown message opcode 0x{op:02x}"),
        }
    }
}

impl std::error::Error for ProtocolError {}

impl From<std::io::Error> for ProtocolError {
    fn from(e: std::io::Error) -> Self {
        ProtocolError::Io(e)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SubscribeReq {
    pub req_id: u64,
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Option<String>>,
    #[serde(default)]
    pub settings: Vec<String>,
    #[serde(default)]
    pub as_role: Option<String>,
}

/// A client's sign-in. Its password goes to Postgres, on a connection the proxy opens as the client, and is kept nowhere.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HelloReq {
    pub user: String,
    #[serde(default)]
    pub password: Option<String>,
}

impl std::fmt::Debug for HelloReq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HelloReq")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "…"))
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WelcomeReply {
    pub user: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnsubscribeReq {
    pub sub_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncReq {
    pub req_id: u64,
    #[serde(default)]
    pub target_csn: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientFrame {
    Hello(HelloReq),
    Subscribe(SubscribeReq),
    Unsubscribe(UnsubscribeReq),
    Sync(SyncReq),
    Stats,
    WatchSql(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StatsReply {
    pub mode: String,
    pub clients: u64,
    pub queries: u64,
    pub subscriptions: u64,
    pub reruns: u64,
    pub recycles: u64,
    pub latest_csn: u64,
    pub processed_csn: u64,
    pub ring_polls: u64,
    pub hits_processed: u64,
    pub ivm_syncs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncedReply {
    pub req_id: u64,
    pub csn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorReply {
    pub req_id: Option<u64>,
    pub sub_id: Option<u64>,
    pub message: String,
}

/// Shared body for a `DELTA` broadcast across all subscribers of a `LiveQuery`.
/// Pre-serialized once per query rerun so fanning out to 10,000+ subscribers
/// avoids repeating JSON serialization of rows/edits.
#[derive(Debug, Clone)]
pub struct SharedDelta {
    /// Pre-serialized JSON tail without the leading `{"sub_id":<id>,` prefix,
    /// e.g. `"csn":42,"txids":["100"],"edits":[...]}`.
    pub json_tail: Arc<String>,
}

impl SharedDelta {
    pub fn from_edits(csn: u64, txids: &[String], edits: &[Edit]) -> Self {
        #[derive(Serialize)]
        struct Tail<'a> {
            csn: u64,
            txids: &'a [String],
            edits: &'a [Edit],
        }
        let full = serde_json::to_string(&Tail { csn, txids, edits })
            .expect("serializing delta edits cannot fail");
        // Strip leading '{' so we can prepend `{"sub_id":<id>,`.
        let tail = full[1..].to_string();
        Self {
            json_tail: Arc::new(tail),
        }
    }

    pub fn from_schema_change(csn: u64, txids: &[String], cols: &[ColumnDef], rows: &[Row]) -> Self {
        #[derive(Serialize)]
        struct Tail<'a> {
            csn: u64,
            txids: &'a [String],
            cols: &'a [ColumnDef],
            rows: &'a [Row],
        }
        let full = serde_json::to_string(&Tail {
            csn,
            txids,
            cols,
            rows,
        })
        .expect("serializing full delta cannot fail");
        let tail = full[1..].to_string();
        Self {
            json_tail: Arc::new(tail),
        }
    }

    pub fn encode_for_sub(&self, sub_id: u64) -> Vec<u8> {
        let mut out = String::with_capacity(24 + self.json_tail.len());
        out.push_str("{\"sub_id\":");
        out.push_str(&sub_id.to_string());
        out.push(',');
        out.push_str(&self.json_tail);
        out.into_bytes()
    }
}

/// Outbound frame queued to a client TCP writer task.
#[derive(Debug, Clone)]
pub enum ServerFrame {
    Subscribed {
        req_id: u64,
        sub_id: u64,
        query_id: u64,
        csn: u64,
        locks: i32,
        cols: Arc<Vec<ColumnDef>>,
        rows: Arc<Vec<Row>>,
    },
    Delta {
        sub_id: u64,
        shared: SharedDelta,
    },
    Synced(SyncedReply),
    Stats(StatsReply),
    Error(ErrorReply),
    Welcome(WelcomeReply),
}

impl ServerFrame {
    /// Encode this frame into wire bytes: `[4-byte BE len][1-byte msg_type][payload]`
    /// where `len = 1 + payload.len()`.
    pub fn encode_into(&self, dst: &mut BytesMut) {
        match self {
            ServerFrame::Subscribed {
                req_id,
                sub_id,
                query_id,
                csn,
                locks,
                cols,
                rows,
            } => {
                #[derive(Serialize)]
                struct Body<'a> {
                    req_id: u64,
                    sub_id: u64,
                    query_id: u64,
                    csn: u64,
                    locks: i32,
                    cols: &'a [ColumnDef],
                    rows: &'a [Row],
                }
                let payload = serde_json::to_vec(&Body {
                    req_id: *req_id,
                    sub_id: *sub_id,
                    query_id: *query_id,
                    csn: *csn,
                    locks: *locks,
                    cols,
                    rows,
                })
                .expect("serializing SUBSCRIBED cannot fail");
                encode_raw_frame(MSG_SUBSCRIBED, &payload, dst);
            }
            ServerFrame::Delta { sub_id, shared } => {
                let payload = shared.encode_for_sub(*sub_id);
                encode_raw_frame(MSG_DELTA, &payload, dst);
            }
            ServerFrame::Synced(reply) => {
                let payload = serde_json::to_vec(reply).expect("serializing SYNCED cannot fail");
                encode_raw_frame(MSG_SYNCED, &payload, dst);
            }
            ServerFrame::Stats(reply) => {
                let payload = serde_json::to_vec(reply).expect("serializing STATS_REPLY cannot fail");
                encode_raw_frame(MSG_STATS_REPLY, &payload, dst);
            }
            ServerFrame::Error(reply) => {
                let payload = serde_json::to_vec(reply).expect("serializing ERROR cannot fail");
                encode_raw_frame(MSG_ERROR, &payload, dst);
            }
            ServerFrame::Welcome(reply) => {
                let payload = serde_json::to_vec(reply).expect("serializing WELCOME cannot fail");
                encode_raw_frame(MSG_WELCOME, &payload, dst);
            }
        }
    }
}

/// Encode a raw frame `[4-byte big-endian len][1-byte msg_type][payload]`
/// where `len = 1 + payload.len()`.
pub fn encode_raw_frame(msg_type: u8, payload: &[u8], dst: &mut BytesMut) {
    let total_len = 1 + payload.len();
    assert!(total_len <= u32::MAX as usize, "frame exceeds u32::MAX");
    dst.reserve(4 + total_len);
    dst.put_u32(total_len as u32);
    dst.put_u8(msg_type);
    dst.put_slice(payload);
}

/// Decode one complete raw frame from `src`, returning `Ok(None)` if incomplete.
pub fn decode_raw_frame(src: &mut BytesMut) -> Result<Option<(u8, Bytes)>, ProtocolError> {
    if src.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
    if len == 0 {
        return Err(ProtocolError::EmptyFrame);
    }
    if len > MAX_FRAME_LEN {
        return Err(ProtocolError::FrameTooLarge(len));
    }
    if src.len() < 4 + len {
        return Ok(None);
    }
    src.advance(4);
    let mut body = src.split_to(len).freeze();
    let msg_type = body[0];
    body.advance(1);
    Ok(Some((msg_type, body)))
}

/// Parse a decoded raw frame into a typed `ClientFrame`.
pub fn parse_client_frame(msg_type: u8, payload: &[u8]) -> Result<ClientFrame, ProtocolError> {
    match msg_type {
        MSG_HELLO => {
            let req: HelloReq =
                serde_json::from_slice(payload).map_err(ProtocolError::InvalidJson)?;
            Ok(ClientFrame::Hello(req))
        }
        MSG_SUBSCRIBE => {
            let req: SubscribeReq =
                serde_json::from_slice(payload).map_err(ProtocolError::InvalidJson)?;
            Ok(ClientFrame::Subscribe(req))
        }
        MSG_UNSUBSCRIBE => {
            let req: UnsubscribeReq =
                serde_json::from_slice(payload).map_err(ProtocolError::InvalidJson)?;
            Ok(ClientFrame::Unsubscribe(req))
        }
        MSG_SYNC => {
            let req: SyncReq =
                serde_json::from_slice(payload).map_err(ProtocolError::InvalidJson)?;
            Ok(ClientFrame::Sync(req))
        }
        MSG_STATS => Ok(ClientFrame::Stats),
        MSG_WATCH_SQL => {
            let raw = std::str::from_utf8(payload).map_err(ProtocolError::InvalidUtf8)?;
            Ok(ClientFrame::WatchSql(normalize_watch_sql(raw)))
        }
        other => Err(ProtocolError::UnknownOpcode(other)),
    }
}

/// Normalize convenience `WATCH SELECT ...` SQL by stripping an optional
/// leading `WATCH ` keyword (case-insensitive) and trailing semicolons.
pub fn normalize_watch_sql(raw: &str) -> String {
    let trimmed = raw.trim();
    let without_watch = if trimmed.len() >= 6
        && trimmed[..5].eq_ignore_ascii_case("WATCH")
        && trimmed.as_bytes()[5].is_ascii_whitespace()
    {
        trimmed[6..].trim()
    } else {
        trimmed
    };
    without_watch.trim_end_matches(';').trim().to_string()
}

/// Read one complete raw frame from an async stream. Returns `Ok(None)` on clean EOF.
pub async fn read_raw_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
) -> Result<Option<(u8, Bytes)>, ProtocolError> {
    loop {
        if let Some(frame) = decode_raw_frame(buf)? {
            return Ok(Some(frame));
        }
        if buf.capacity() - buf.len() < 4096 {
            buf.reserve(4096);
        }
        let n = reader.read_buf(buf).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(ProtocolError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed mid-frame",
            )));
        }
    }
}

/// Write a single raw frame to an async writer.
pub async fn write_raw_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg_type: u8,
    payload: &[u8],
) -> Result<(), ProtocolError> {
    let mut buf = BytesMut::with_capacity(5 + payload.len());
    encode_raw_frame(msg_type, payload, &mut buf);
    writer.write_all(&buf).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_client_frames() {
        let mut buf = BytesMut::new();

        // SUBSCRIBE
        let sub = SubscribeReq {
            req_id: 7,
            sql: "SELECT id FROM items".to_string(),
            params: vec![Some("1".to_string()), None],
            settings: vec!["TimeZone=UTC".to_string()],
            as_role: Some("app_user".to_string()),
        };
        encode_raw_frame(MSG_SUBSCRIBE, &serde_json::to_vec(&sub).unwrap(), &mut buf);

        // STATS (empty payload)
        encode_raw_frame(MSG_STATS, &[], &mut buf);

        // WATCH_SQL
        encode_raw_frame(MSG_WATCH_SQL, b"  watch SELECT 1; ", &mut buf);

        let (t1, p1) = decode_raw_frame(&mut buf).unwrap().unwrap();
        assert_eq!(parse_client_frame(t1, &p1).unwrap(), ClientFrame::Subscribe(sub));

        let (t2, p2) = decode_raw_frame(&mut buf).unwrap().unwrap();
        assert_eq!(parse_client_frame(t2, &p2).unwrap(), ClientFrame::Stats);

        let (t3, p3) = decode_raw_frame(&mut buf).unwrap().unwrap();
        assert_eq!(
            parse_client_frame(t3, &p3).unwrap(),
            ClientFrame::WatchSql("SELECT 1".to_string())
        );

        // HELLO, whose password no Debug output shows
        encode_raw_frame(MSG_HELLO, br#"{"user":"app","password":"s3cret"}"#, &mut buf);
        let (t4, p4) = decode_raw_frame(&mut buf).unwrap().unwrap();
        let hello = parse_client_frame(t4, &p4).unwrap();
        assert_eq!(
            hello,
            ClientFrame::Hello(HelloReq {
                user: "app".to_string(),
                password: Some("s3cret".to_string())
            })
        );
        assert!(!format!("{hello:?}").contains("s3cret"));

        assert!(decode_raw_frame(&mut buf).unwrap().is_none());
    }

    #[test]
    fn partial_frame_waits_for_more_bytes() {
        let mut full = BytesMut::new();
        encode_raw_frame(MSG_UNSUBSCRIBE, br#"{"sub_id":42}"#, &mut full);

        let mut partial = BytesMut::new();
        partial.extend_from_slice(&full[..3]);
        assert!(decode_raw_frame(&mut partial).unwrap().is_none());

        partial.extend_from_slice(&full[3..7]);
        assert!(decode_raw_frame(&mut partial).unwrap().is_none());

        partial.extend_from_slice(&full[7..]);
        let (op, payload) = decode_raw_frame(&mut partial).unwrap().unwrap();
        assert_eq!(op, MSG_UNSUBSCRIBE);
        assert_eq!(
            parse_client_frame(op, &payload).unwrap(),
            ClientFrame::Unsubscribe(UnsubscribeReq { sub_id: 42 })
        );
    }

    #[test]
    fn rejects_empty_and_oversized_frames() {
        let mut zero = BytesMut::from(&[0u8, 0, 0, 0][..]);
        assert!(matches!(decode_raw_frame(&mut zero), Err(ProtocolError::EmptyFrame)));

        let mut huge = BytesMut::new();
        huge.put_u32((MAX_FRAME_LEN + 1) as u32);
        assert!(matches!(
            decode_raw_frame(&mut huge),
            Err(ProtocolError::FrameTooLarge(_))
        ));
    }

    #[test]
    fn server_delta_shared_serialization() {
        let edits = vec![Edit::Remove(0), Edit::Add(0, vec![Some("v".to_string())])];
        let shared = SharedDelta::from_edits(99, &["501".to_string()], &edits);

        let mut buf = BytesMut::new();
        ServerFrame::Delta {
            sub_id: 123,
            shared: shared.clone(),
        }
        .encode_into(&mut buf);

        let (op, payload) = decode_raw_frame(&mut buf).unwrap().unwrap();
        assert_eq!(op, MSG_DELTA);
        let val: serde_json::Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(val["sub_id"], 123);
        assert_eq!(val["csn"], 99);
        assert_eq!(val["txids"], serde_json::json!(["501"]));
        assert_eq!(val["edits"], serde_json::json!([["r", 0], ["a", 0, ["v"]]]));

        // Schema change delta
        let schema_shared = SharedDelta::from_schema_change(
            100,
            &["502".to_string()],
            &[("id".to_string(), 23)],
            &[vec![Some("1".to_string())]],
        );
        let bytes = schema_shared.encode_for_sub(456);
        let val2: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val2["sub_id"], 456);
        assert_eq!(val2["cols"], serde_json::json!([["id", 23]]));
        assert_eq!(val2["rows"], serde_json::json!([["1"]]));
    }
}
