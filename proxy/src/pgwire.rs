use crate::diff::{ColumnDef, Row};
use crate::pool::ExecutorPool;
use crate::protocol::{normalize_watch_sql, ServerFrame};
use crate::server::subscribe_canonical;
use crate::state::{CoordinatorState, QueryKey};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// PostgreSQL v3 SSLRequest protocol code (`80877103`, `[0x04, 0xd2, 0x16, 0x2f]`).
pub const PG_SSL_REQUEST_BYTES: [u8; 4] = [0x04, 0xd2, 0x16, 0x2f];
/// PostgreSQL v3 StartupMessage protocol version (`196608`, `[0x00, 0x03, 0x00, 0x00]`).
pub const PG_PROTOCOL_V3_BYTES: [u8; 4] = [0x00, 0x03, 0x00, 0x00];
/// PostgreSQL CancelRequest protocol code (`80877102`, `[0x04, 0xd2, 0x16, 0x2e]`).
pub const PG_CANCEL_REQUEST_BYTES: [u8; 4] = [0x04, 0xd2, 0x16, 0x2e];

const MAX_PG_PACKET_LEN: usize = 64 * 1024 * 1024;
const MAX_STARTUP_LEN: usize = 65536;
const PG_SUB_CHANNEL_CAP: usize = 512;

/// Handle a PostgreSQL Wire Protocol v3 client connection:
/// - Completes PG v3 startup (`AuthenticationOk`, `ParameterStatus`, `BackendKeyData`, `ReadyForQuery`)
/// - Executes `WATCH SELECT ...` via Kyber's deduplicated coordinator and streams subsequent
///   deltas as PG `NoticeResponse` (`'N'`) messages (`KYBER_DELTA <json>`)
/// - Proxies all other SQL (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `SHOW`, DDL, etc.) to
///   Postgres via a lazy passthrough `tokio_postgres::Client`
pub async fn handle_pg_client(
    mut stream: TcpStream,
    startup_len: u32,
    pg_url: String,
    state: Arc<CoordinatorState>,
    pool: ExecutorPool,
) {
    let total_len = startup_len as usize;
    if !(8..=MAX_STARTUP_LEN).contains(&total_len) {
        return;
    }

    let mut startup_body = vec![0u8; total_len - 8];
    if stream.read_exact(&mut startup_body).await.is_err() {
        return;
    }

    let params = parse_startup_params(&startup_body);
    let startup_user = params.get("user").cloned();
    let default_user = extract_pg_url_user(&pg_url);

    // Send PG v3 startup completion banner.
    let mut banner = BytesMut::with_capacity(256);
    encode_auth_ok(&mut banner);
    encode_parameter_status(&mut banner, "server_version", "18.7");
    encode_parameter_status(&mut banner, "client_encoding", "UTF8");
    encode_parameter_status(&mut banner, "DateStyle", "ISO, MDY");
    encode_parameter_status(&mut banner, "integer_datetimes", "on");
    encode_parameter_status(&mut banner, "standard_conforming_strings", "on");
    encode_backend_key_data(&mut banner, std::process::id() as i32, 0x4b59_4252);
    encode_ready_for_query(&mut banner, b'I');

    if stream.write_all(&banner).await.is_err() || stream.flush().await.is_err() {
        return;
    }

    state.stats.clients.fetch_add(1, Ordering::Relaxed);

    let (mut reader, mut writer) = stream.into_split();
    let (sub_tx, mut sub_rx) = mpsc::channel::<ServerFrame>(PG_SUB_CHANNEL_CAP);
    let mut active_subs: HashSet<u64> = HashSet::new();
    let mut passthrough: Option<Client> = None;
    let mut read_buf = BytesMut::with_capacity(4096);
    let mut out_buf = BytesMut::with_capacity(4096);

    loop {
        tokio::select! {
            msg_res = read_pg_message(&mut reader, &mut read_buf) => {
                match msg_res {
                    Ok(Some((msg_type, body))) => {
                        match msg_type {
                            b'X' => {
                                // Terminate
                                break;
                            }
                            b'Q' => {
                                // Simple Query: null-terminated SQL string
                                let sql_bytes = match body.iter().position(|&b| b == 0) {
                                    Some(pos) => &body[..pos],
                                    None => &body[..],
                                };
                                let sql = match std::str::from_utf8(sql_bytes) {
                                    Ok(s) => s.trim(),
                                    Err(_) => {
                                        out_buf.clear();
                                        encode_error_response(&mut out_buf, "22021", "invalid UTF-8 in SQL query");
                                        encode_ready_for_query(&mut out_buf, b'I');
                                        if writer.write_all(&out_buf).await.is_err() {
                                            break;
                                        }
                                        continue;
                                    }
                                };

                                let stripped = sql.trim_end_matches(';').trim();
                                out_buf.clear();

                                if stripped.is_empty() {
                                    encode_empty_query_response(&mut out_buf);
                                    encode_ready_for_query(&mut out_buf, b'I');
                                } else if is_watch_query(stripped) {
                                    let watch_sql = normalize_watch_sql(stripped);
                                    let as_role = match (&startup_user, &default_user) {
                                        (Some(u), Some(def)) if !u.is_empty() && u != def => Some(u.clone()),
                                        (Some(u), None) if !u.is_empty() && u != "postgres" => Some(u.clone()),
                                        _ => None,
                                    };
                                    let key = QueryKey {
                                        sql: watch_sql,
                                        params: Vec::new(),
                                        settings: Vec::new(),
                                        as_role,
                                    };
                                    match subscribe_canonical(key, sub_tx.clone(), &state, &pool).await {
                                        Ok(snap) => {
                                            active_subs.insert(snap.sub_id);
                                            encode_row_description(&mut out_buf, &snap.cols);
                                            for row in snap.rows.iter() {
                                                encode_data_row(&mut out_buf, row);
                                            }
                                            encode_command_complete(
                                                &mut out_buf,
                                                &format!("WATCH {}", snap.rows.len()),
                                            );
                                            encode_ready_for_query(&mut out_buf, b'I');
                                        }
                                        Err(msg) => {
                                            encode_error_response(&mut out_buf, "XX000", &msg);
                                            encode_ready_for_query(&mut out_buf, b'I');
                                        }
                                    }
                                } else {
                                    // Passthrough standard SQL to Postgres.
                                    run_passthrough_simple_query(
                                        &pg_url,
                                        &mut passthrough,
                                        sql,
                                        &mut out_buf,
                                    )
                                    .await;
                                    encode_ready_for_query(&mut out_buf, b'I');
                                }

                                if writer.write_all(&out_buf).await.is_err()
                                    || writer.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                            b'P' | b'B' | b'E' | b'D' | b'C' => {
                                out_buf.clear();
                                encode_error_response(
                                    &mut out_buf,
                                    "0A000",
                                    "extended query protocol not supported on kyber-proxy; use simple query or binary push",
                                );
                                encode_ready_for_query(&mut out_buf, b'I');
                                if writer.write_all(&out_buf).await.is_err()
                                    || writer.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                            b'S' => {
                                // Extended Sync
                                out_buf.clear();
                                encode_ready_for_query(&mut out_buf, b'I');
                                if writer.write_all(&out_buf).await.is_err()
                                    || writer.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                            b'H' => {
                                // Flush
                                let _ = writer.flush().await;
                            }
                            other => {
                                out_buf.clear();
                                encode_error_response(
                                    &mut out_buf,
                                    "0A000",
                                    &format!("unsupported frontend message type '{}'", other as char),
                                );
                                encode_ready_for_query(&mut out_buf, b'I');
                                if writer.write_all(&out_buf).await.is_err()
                                    || writer.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            maybe_frame = sub_rx.recv() => {
                let Some(frame) = maybe_frame else {
                    break;
                };
                out_buf.clear();
                match frame {
                    ServerFrame::Delta { sub_id, shared } => {
                        let json_bytes = shared.encode_for_sub(sub_id);
                        let json_str = String::from_utf8_lossy(&json_bytes);
                        let msg = format!("KYBER_DELTA {json_str}");
                        encode_notice_response(&mut out_buf, &msg);
                    }
                    ServerFrame::Error(err) => {
                        let msg = format!("KYBER_ERROR {}", err.message);
                        encode_notice_response(&mut out_buf, &msg);
                    }
                    _ => {}
                }
                if !out_buf.is_empty()
                    && (writer.write_all(&out_buf).await.is_err() || writer.flush().await.is_err())
                {
                    break;
                }
            }
        }
    }

    // Clean up all active WATCH subscriptions owned by this PG client.
    for sub_id in active_subs {
        if let Some(qid) = state.unsubscribe(sub_id) {
            pool.unregister(qid);
        }
    }
    let _ = writer.shutdown().await;
    state.stats.clients.fetch_sub(1, Ordering::Relaxed);
}

fn is_watch_query(sql: &str) -> bool {
    sql.len() >= 6
        && sql[..5].eq_ignore_ascii_case("WATCH")
        && sql.as_bytes()[5].is_ascii_whitespace()
}

async fn connect_passthrough(pg_url: &str) -> Result<Client, String> {
    let (client, connection) = tokio_postgres::connect(pg_url, NoTls)
        .await
        .map_err(|e| format!("passthrough connect failed: {e}"))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("[kyber-proxy] pgwire passthrough connection closed: {e}");
        }
    });
    Ok(client)
}

async fn run_passthrough_simple_query(
    pg_url: &str,
    passthrough: &mut Option<Client>,
    sql: &str,
    out_buf: &mut BytesMut,
) {
    if passthrough.as_ref().map(|c| c.is_closed()).unwrap_or(true) {
        match connect_passthrough(pg_url).await {
            Ok(c) => *passthrough = Some(c),
            Err(msg) => {
                encode_error_response(out_buf, "08006", &msg);
                return;
            }
        }
    }

    let first_try = passthrough.as_ref().unwrap().simple_query(sql).await;
    let messages = match first_try {
        Ok(msgs) => Ok(msgs),
        Err(_) if passthrough.as_ref().map(|c| c.is_closed()).unwrap_or(true) => {
            *passthrough = None;
            match connect_passthrough(pg_url).await {
                Ok(c) => {
                    *passthrough = Some(c);
                    passthrough.as_ref().unwrap().simple_query(sql).await
                }
                Err(msg) => {
                    encode_error_response(out_buf, "08006", &msg);
                    return;
                }
            }
        }
        Err(e) => Err(e),
    };

    match messages {
        Ok(msgs) => {
            let mut saw_row_desc = false;
            let verb = leading_sql_verb(sql);
            for msg in msgs {
                match msg {
                    SimpleQueryMessage::RowDescription(cols) => {
                        let col_defs: Vec<ColumnDef> =
                            cols.iter().map(|c| (c.name().to_string(), 25u32)).collect();
                        encode_row_description(out_buf, &col_defs);
                        saw_row_desc = true;
                    }
                    SimpleQueryMessage::Row(row) => {
                        if !saw_row_desc {
                            let col_defs: Vec<ColumnDef> = row
                                .columns()
                                .iter()
                                .map(|c| (c.name().to_string(), 25u32))
                                .collect();
                            encode_row_description(out_buf, &col_defs);
                            saw_row_desc = true;
                        }
                        let mut vals: Row = Vec::with_capacity(row.len());
                        for i in 0..row.len() {
                            vals.push(row.get(i).map(|s| s.to_string()));
                        }
                        encode_data_row(out_buf, &vals);
                    }
                    SimpleQueryMessage::CommandComplete(n) => {
                        let tag = format_command_tag(&verb, n);
                        encode_command_complete(out_buf, &tag);
                        saw_row_desc = false;
                    }
                    _ => {}
                }
            }
        }
        Err(e) => {
            if let Some(db) = e.as_db_error() {
                encode_error_response(out_buf, db.code().code(), db.message());
            } else {
                encode_error_response(out_buf, "XX000", &e.to_string());
            }
        }
    }
}

fn leading_sql_verb(sql: &str) -> String {
    sql.split_whitespace()
        .next()
        .unwrap_or("OK")
        .to_ascii_uppercase()
}

fn format_command_tag(verb: &str, count: u64) -> String {
    match verb {
        "SELECT" | "FETCH" | "MOVE" | "COPY" | "UPDATE" | "DELETE" | "MERGE" => {
            format!("{verb} {count}")
        }
        "INSERT" => format!("INSERT 0 {count}"),
        other => other.to_string(),
    }
}

/// Parse null-terminated `key\0value\0...\0` startup parameters.
pub fn parse_startup_params(body: &[u8]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let mut parts = body.split(|&b| b == 0);
    while let Some(k) = parts.next() {
        if k.is_empty() {
            break;
        }
        let Some(v) = parts.next() else {
            break;
        };
        if let (Ok(ks), Ok(vs)) = (std::str::from_utf8(k), std::str::from_utf8(v)) {
            map.insert(ks.to_string(), vs.to_string());
        }
    }
    map
}

fn extract_pg_url_user(pg_url: &str) -> Option<String> {
    let rest = pg_url
        .strip_prefix("postgres://")
        .or_else(|| pg_url.strip_prefix("postgresql://"))?;
    let authority = rest.split('/').next()?;
    let userinfo = authority.split('@').next()?;
    if !authority.contains('@') {
        return None;
    }
    let user = userinfo.split(':').next()?;
    if user.is_empty() {
        None
    } else {
        Some(user.to_string())
    }
}

/// Cancellation-safe reader for one PG v3 frontend message `[u8 type][i32 BE len][body]`.
pub async fn read_pg_message<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut BytesMut,
) -> Result<Option<(u8, Bytes)>, std::io::Error> {
    loop {
        if buf.len() >= 5 {
            let msg_type = buf[0];
            let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            if len < 4 || len > MAX_PG_PACKET_LEN {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid pg message length {len}"),
                ));
            }
            if buf.len() >= 1 + len {
                buf.advance(5);
                let body = buf.split_to(len - 4).freeze();
                return Ok(Some((msg_type, body)));
            }
        }
        if buf.capacity() - buf.len() < 4096 {
            buf.reserve(4096);
        }
        let n = reader.read_buf(buf).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "pg client disconnected mid-message",
            ));
        }
    }
}

pub fn encode_auth_ok(dst: &mut BytesMut) {
    dst.put_u8(b'R');
    dst.put_i32(8);
    dst.put_i32(0);
}

pub fn encode_parameter_status(dst: &mut BytesMut, key: &str, val: &str) {
    let len = 4 + key.len() + 1 + val.len() + 1;
    dst.put_u8(b'S');
    dst.put_i32(len as i32);
    dst.put_slice(key.as_bytes());
    dst.put_u8(0);
    dst.put_slice(val.as_bytes());
    dst.put_u8(0);
}

pub fn encode_backend_key_data(dst: &mut BytesMut, pid: i32, secret: i32) {
    dst.put_u8(b'K');
    dst.put_i32(12);
    dst.put_i32(pid);
    dst.put_i32(secret);
}

pub fn encode_ready_for_query(dst: &mut BytesMut, status: u8) {
    dst.put_u8(b'Z');
    dst.put_i32(5);
    dst.put_u8(status);
}

pub fn encode_row_description(dst: &mut BytesMut, cols: &[ColumnDef]) {
    let mut body_len: usize = 4 + 2;
    for (name, _) in cols {
        body_len += name.len() + 1 + 4 + 2 + 4 + 2 + 4 + 2;
    }
    dst.put_u8(b'T');
    dst.put_i32(body_len as i32);
    dst.put_i16(cols.len() as i16);
    for (name, type_oid) in cols {
        dst.put_slice(name.as_bytes());
        dst.put_u8(0);
        dst.put_i32(0); // table OID
        dst.put_i16(0); // column attr number
        dst.put_i32(*type_oid as i32); // data type OID
        dst.put_i16(-1); // type size
        dst.put_i32(-1); // type modifier
        dst.put_i16(0); // text format code
    }
}

pub fn encode_data_row(dst: &mut BytesMut, row: &[Option<String>]) {
    let mut body_len: usize = 4 + 2;
    for cell in row {
        body_len += 4;
        if let Some(s) = cell {
            body_len += s.len();
        }
    }
    dst.put_u8(b'D');
    dst.put_i32(body_len as i32);
    dst.put_i16(row.len() as i16);
    for cell in row {
        match cell {
            None => dst.put_i32(-1),
            Some(s) => {
                dst.put_i32(s.len() as i32);
                dst.put_slice(s.as_bytes());
            }
        }
    }
}

pub fn encode_command_complete(dst: &mut BytesMut, tag: &str) {
    let len = 4 + tag.len() + 1;
    dst.put_u8(b'C');
    dst.put_i32(len as i32);
    dst.put_slice(tag.as_bytes());
    dst.put_u8(0);
}

pub fn encode_empty_query_response(dst: &mut BytesMut) {
    dst.put_u8(b'I');
    dst.put_i32(4);
}

pub fn encode_notice_response(dst: &mut BytesMut, message: &str) {
    encode_diag_response(dst, b'N', "NOTICE", "00000", message);
}

pub fn encode_error_response(dst: &mut BytesMut, sqlstate: &str, message: &str) {
    encode_diag_response(dst, b'E', "ERROR", sqlstate, message);
}

fn encode_diag_response(
    dst: &mut BytesMut,
    msg_type: u8,
    severity: &str,
    sqlstate: &str,
    message: &str,
) {
    let len = 4
        + (1 + severity.len() + 1)
        + (1 + severity.len() + 1)
        + (1 + sqlstate.len() + 1)
        + (1 + message.len() + 1)
        + 1;
    dst.put_u8(msg_type);
    dst.put_i32(len as i32);
    dst.put_u8(b'S');
    dst.put_slice(severity.as_bytes());
    dst.put_u8(0);
    dst.put_u8(b'V');
    dst.put_slice(severity.as_bytes());
    dst.put_u8(0);
    dst.put_u8(b'C');
    dst.put_slice(sqlstate.as_bytes());
    dst.put_u8(0);
    dst.put_u8(b'M');
    dst.put_slice(message.as_bytes());
    dst.put_u8(0);
    dst.put_u8(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_startup_params_and_url_user() {
        let raw = b"user\0alice\0database\0mydb\0application_name\0psql\0\0";
        let params = parse_startup_params(raw);
        assert_eq!(params.get("user").map(String::as_str), Some("alice"));
        assert_eq!(params.get("database").map(String::as_str), Some("mydb"));
        assert_eq!(
            params.get("application_name").map(String::as_str),
            Some("psql")
        );

        assert_eq!(
            extract_pg_url_user("postgres://colin:secret@127.0.0.1:5432/db"),
            Some("colin".to_string())
        );
        assert_eq!(
            extract_pg_url_user("postgresql://admin@localhost/test"),
            Some("admin".to_string())
        );
        assert_eq!(extract_pg_url_user("postgres://127.0.0.1:5432/db"), None);
    }

    #[test]
    fn encodes_pg_v3_row_and_notice_frames() {
        let mut buf = BytesMut::new();
        encode_row_description(&mut buf, &[("id".to_string(), 23), ("name".to_string(), 25)]);
        assert_eq!(buf[0], b'T');
        let t_len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        assert_eq!(1 + t_len, buf.len());

        buf.clear();
        encode_data_row(&mut buf, &[Some("42".to_string()), None]);
        assert_eq!(buf[0], b'D');
        let d_len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        assert_eq!(1 + d_len, buf.len());
        // Column count = 2
        assert_eq!(i16::from_be_bytes([buf[5], buf[6]]), 2);
        // Col 1 len = 2, "42"
        assert_eq!(i32::from_be_bytes([buf[7], buf[8], buf[9], buf[10]]), 2);
        assert_eq!(&buf[11..13], b"42");
        // Col 2 len = -1 (NULL)
        assert_eq!(i32::from_be_bytes([buf[13], buf[14], buf[15], buf[16]]), -1);

        buf.clear();
        encode_notice_response(&mut buf, "KYBER_DELTA {\"sub_id\":1}");
        assert_eq!(buf[0], b'N');
        let n_len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        assert_eq!(1 + n_len, buf.len());
        assert_eq!(*buf.last().unwrap(), 0);
    }
}
