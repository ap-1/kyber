use crate::auth::{Auth, PgSessionConn, SignInError};
use crate::diff::{ColumnDef, Row};
use crate::pool::ExecutorPool;
use crate::protocol::{normalize_watch_sql, ServerFrame};
use crate::server::subscribe_canonical;
use crate::state::{CoordinatorState, QueryKey};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_postgres::SimpleQueryMessage;

/// PostgreSQL v3 SSLRequest protocol code (`80877103`, `[0x04, 0xd2, 0x16, 0x2f]`).
pub const PG_SSL_REQUEST_BYTES: [u8; 4] = [0x04, 0xd2, 0x16, 0x2f];
/// PostgreSQL v3 StartupMessage protocol version (`196608`, `[0x00, 0x03, 0x00, 0x00]`).
pub const PG_PROTOCOL_V3_BYTES: [u8; 4] = [0x00, 0x03, 0x00, 0x00];
/// PostgreSQL CancelRequest protocol code (`80877102`, `[0x04, 0xd2, 0x16, 0x2e]`).
pub const PG_CANCEL_REQUEST_BYTES: [u8; 4] = [0x04, 0xd2, 0x16, 0x2e];

const MAX_PG_PACKET_LEN: usize = 64 * 1024 * 1024;
const MAX_STARTUP_LEN: usize = 65536;
const PG_SUB_CHANNEL_CAP: usize = 512;

/// A client signed in over the Postgres wire: its user, the password it gave (to sign in again if its
/// connection drops), its startup runtime parameters, and its passthrough connection (with live
/// `ReadyForQuery` transaction status tracking), which runs everything it sends but `WATCH`.
pub(crate) struct PgLogin {
    pub user: String,
    pub password: Option<String>,
    pub startup_params: HashMap<String, String>,
    pub custom_gucs: HashSet<String>,
    pub passthrough: Option<PgSessionConn>,
}

impl PgLogin {
    pub fn tx_status(&self) -> u8 {
        self.passthrough
            .as_ref()
            .map(|c| c.tx_status.load(Ordering::Acquire))
            .unwrap_or(b'I')
    }

    pub fn note_custom_gucs_from_sql(&mut self, sql: &str) {
        if self.custom_gucs.len() >= 64 {
            return;
        }
        for name in extract_custom_guc_names_from_sql(sql) {
            if self.custom_gucs.len() >= 64 {
                break;
            }
            self.custom_gucs.insert(name);
        }
    }
}

const SESSION_WATCH_CONTEXT_SQL: &str = "\
SELECT current_user::text, \
       coalesce(\
         (SELECT array_agg(v ORDER BY ord) \
          FROM (\
            SELECT name, setting, row_number() OVER (ORDER BY name) AS rn \
            FROM (\
              SELECT name, setting \
              FROM pg_settings \
              WHERE source IN ('session', 'client', 'user', 'database user') \
                AND context = 'user' \
                AND name NOT IN (\
                  'role', 'session_authorization', 'client_encoding', \
                  'transaction_timeout', 'exit_on_error', 'application_name', \
                  'transaction_isolation', 'transaction_read_only', 'transaction_deferrable'\
                ) \
                AND name NOT LIKE 'kyber.%' \
              UNION \
              SELECT n AS name, current_setting(n, true) AS setting \
              FROM unnest($1::text[]) AS u(n) \
              WHERE current_setting(n, true) IS NOT NULL\
            ) combined\
          ) s, \
          LATERAL (VALUES (s.rn * 2 - 1, s.name), (s.rn * 2, s.setting)) AS t(ord, v)), \
         ARRAY[]::text[]\
       )";

fn is_valid_custom_guc_name(name: &str) -> bool {
    let mut parts = name.split('.');
    let Some(prefix) = parts.next() else {
        return false;
    };
    let Some(rest) = parts.next() else {
        return false;
    };
    if parts.next().is_some() || prefix.is_empty() || rest.is_empty() {
        return false;
    }
    if prefix.eq_ignore_ascii_case("kyber") {
        return false;
    }
    let valid_part = |p: &str| {
        p.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    };
    valid_part(prefix) && valid_part(rest)
}

pub(crate) fn extract_custom_guc_names_from_startup(
    params: &HashMap<String, String>,
) -> HashSet<String> {
    let mut out = HashSet::new();
    for k in params.keys() {
        let lower = k.to_ascii_lowercase();
        if is_valid_custom_guc_name(&lower) {
            out.insert(lower);
        }
    }
    if let Some(opts) = params.get("options") {
        let mut iter = opts.split_whitespace();
        while let Some(tok) = iter.next() {
            let assignment = if tok == "-c" {
                iter.next()
            } else if let Some(rest) = tok.strip_prefix("-c") {
                Some(rest)
            } else if let Some(rest) = tok.strip_prefix("--") {
                Some(rest)
            } else {
                None
            };
            if let Some(kv) = assignment {
                if let Some((k, _)) = kv.split_once('=') {
                    let lower = k.trim().to_ascii_lowercase();
                    if is_valid_custom_guc_name(&lower) {
                        out.insert(lower);
                    }
                }
            }
        }
    }
    out
}

/// Extract candidate custom placeholder GUC names (`prefix.name`) referenced by
/// `SET [SESSION|LOCAL] prefix.name ...` or `set_config('prefix.name', ...)` in SQL.
/// Actual live values are always queried from Postgres via `current_setting(name, true)`.
pub(crate) fn extract_custom_guc_names_from_sql(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        // Skip single-quoted strings
        if bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Skip SQL line comments
        if bytes[i] == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Read identifier token
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if word.eq_ignore_ascii_case("SET") {
                let mut j = i;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                // Optional SESSION or LOCAL
                let w2_start = j;
                while j < bytes.len()
                    && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'.' || bytes[j] == b'-')
                {
                    j += 1;
                }
                let mut cand = &sql[w2_start..j];
                if cand.eq_ignore_ascii_case("SESSION") || cand.eq_ignore_ascii_case("LOCAL") {
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    let w3_start = j;
                    while j < bytes.len()
                        && (bytes[j].is_ascii_alphanumeric()
                            || bytes[j] == b'_'
                            || bytes[j] == b'.'
                            || bytes[j] == b'-')
                    {
                        j += 1;
                    }
                    cand = &sql[w3_start..j];
                }
                let lower = cand.to_ascii_lowercase();
                if is_valid_custom_guc_name(&lower) {
                    out.push(lower);
                }
            } else if word.eq_ignore_ascii_case("set_config") {
                let mut j = i;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'(' {
                    j += 1;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b'\'' {
                        j += 1;
                        let s_start = j;
                        while j < bytes.len() && bytes[j] != b'\'' {
                            j += 1;
                        }
                        if j < bytes.len() {
                            let lower = sql[s_start..j].trim().to_ascii_lowercase();
                            if is_valid_custom_guc_name(&lower) {
                                out.push(lower);
                            }
                        }
                    }
                }
            }
            continue;
        }
        i += 1;
    }
    out
}

/// Handle a PostgreSQL Wire Protocol v3 client connection:
/// - Signs the client in as its startup `user`, on a connection to the proxy's database that Postgres
///   authenticates: with no password where Postgres asks for none, and otherwise with the one the client
///   sends when asked (`AuthenticationCleartextPassword`)
/// - Executes `WATCH SELECT ...` as that user via Kyber's deduplicated coordinator and streams subsequent
///   deltas as PG `NoticeResponse` (`'N'`) messages (`KYBER_DELTA <json>`)
/// - Runs all other SQL (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `SHOW`, DDL, etc.) on the client's own
///   connection
pub async fn handle_pg_client(
    mut stream: TcpStream,
    startup_len: u32,
    auth: Arc<Auth>,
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
    let Some(user) = params.get("user").filter(|u| !u.is_empty()).cloned() else {
        refuse_pg(&mut stream, "28000", "no user in the startup message").await;
        return;
    };
    if let Some(db) = params.get("database").filter(|d| !d.is_empty()) {
        if *db != auth.database {
            let message = format!(
                "kyber-proxy serves the database \"{}\", not \"{db}\"",
                auth.database
            );
            refuse_pg(&mut stream, "3D000", &message).await;
            return;
        }
    }

    let custom_gucs = extract_custom_guc_names_from_startup(&params);
    let mut read_buf = BytesMut::with_capacity(4096);
    let login = match auth.sign_in_pg(&user, None, &params).await {
        Ok(conn) => PgLogin {
            user,
            password: None,
            startup_params: params,
            custom_gucs,
            passthrough: Some(conn),
        },
        Err(SignInError::NeedsPassword) => {
            let mut ask = BytesMut::with_capacity(16);
            encode_auth_cleartext_password(&mut ask);
            if stream.write_all(&ask).await.is_err() || stream.flush().await.is_err() {
                return;
            }
            let password = match read_pg_message(&mut stream, &mut read_buf).await {
                Ok(Some((b'p', body))) => {
                    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                    match std::str::from_utf8(&body[..end]) {
                        Ok(p) => p.to_string(),
                        Err(_) => {
                            refuse_pg(&mut stream, "28P01", "the password is not UTF-8").await;
                            return;
                        }
                    }
                }
                _ => return,
            };
            match auth.sign_in_pg(&user, Some(&password), &params).await {
                Ok(conn) => PgLogin {
                    user,
                    password: Some(password),
                    startup_params: params,
                    custom_gucs,
                    passthrough: Some(conn),
                },
                Err(SignInError::NeedsPassword) => {
                    refuse_pg(&mut stream, "28P01", "password authentication failed").await;
                    return;
                }
                Err(SignInError::Refused { code, message }) => {
                    refuse_pg(&mut stream, &code, &message).await;
                    return;
                }
            }
        }
        Err(SignInError::Refused { code, message }) => {
            refuse_pg(&mut stream, &code, &message).await;
            return;
        }
    };

    pg_session(stream, read_buf, login, auth, state, pool).await;
}

/// A startup the proxy refuses: one FATAL error, and the connection closes, as Postgres's own refusals do.
async fn refuse_pg<W: AsyncWrite + Unpin>(writer: &mut W, sqlstate: &str, message: &str) {
    let mut buf = BytesMut::with_capacity(64 + message.len());
    encode_diag_response(&mut buf, b'E', "FATAL", sqlstate, message);
    let _ = writer.write_all(&buf).await;
    let _ = writer.flush().await;
    let _ = writer.shutdown().await;
}

/// A signed-in client's session, from the end of its startup.
pub(crate) async fn pg_session(
    mut stream: TcpStream,
    mut read_buf: BytesMut,
    mut login: PgLogin,
    auth: Arc<Auth>,
    state: Arc<CoordinatorState>,
    pool: ExecutorPool,
) {
    // Send PG v3 startup completion banner, reflecting actual upstream server/session parameters.
    let (server_ver, date_style, time_zone) = match login.passthrough.as_ref() {
        Some(conn) => match conn
            .client
            .query_one(
                "SELECT current_setting('server_version'), current_setting('DateStyle'), current_setting('TimeZone')",
                &[],
            )
            .await
        {
            Ok(row) => (
                row.get::<_, String>(0),
                row.get::<_, String>(1),
                Some(row.get::<_, String>(2)),
            ),
            Err(_) => ("18.7".to_string(), "ISO, MDY".to_string(), None),
        },
        None => ("18.7".to_string(), "ISO, MDY".to_string(), None),
    };
    let mut banner = BytesMut::with_capacity(256);
    encode_auth_ok(&mut banner);
    encode_parameter_status(&mut banner, "server_version", &server_ver);
    encode_parameter_status(&mut banner, "client_encoding", "UTF8");
    encode_parameter_status(&mut banner, "DateStyle", &date_style);
    if let Some(ref tz) = time_zone {
        encode_parameter_status(&mut banner, "TimeZone", tz);
    }
    encode_parameter_status(&mut banner, "integer_datetimes", "on");
    encode_parameter_status(&mut banner, "standard_conforming_strings", "on");
    encode_backend_key_data(&mut banner, std::process::id() as i32, 0x4b59_4252);
    encode_ready_for_query(&mut banner, login.tx_status());

    if stream.write_all(&banner).await.is_err() || stream.flush().await.is_err() {
        return;
    }

    state.stats.clients.fetch_add(1, Ordering::Relaxed);

    let (mut reader, mut writer) = stream.into_split();
    let (sub_tx, mut sub_rx) = mpsc::channel::<ServerFrame>(PG_SUB_CHANNEL_CAP);
    let mut active_subs: HashSet<u64> = HashSet::new();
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
                                        encode_ready_for_query(&mut out_buf, login.tx_status());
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
                                    encode_ready_for_query(&mut out_buf, login.tx_status());
                                } else if is_watch_query(stripped) {
                                    let watch_sql = normalize_watch_sql(stripped);
                                    match read_session_watch_context(&auth, &mut login).await {
                                        Ok((as_role, settings)) => {
                                            let key = QueryKey {
                                                sql: watch_sql,
                                                params: Vec::new(),
                                                settings,
                                                as_role: Some(as_role),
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
                                                    encode_ready_for_query(&mut out_buf, login.tx_status());
                                                }
                                                Err(msg) => {
                                                    encode_error_response(&mut out_buf, "XX000", &msg);
                                                    encode_ready_for_query(&mut out_buf, login.tx_status());
                                                }
                                            }
                                        }
                                        Err((code, msg)) => {
                                            encode_error_response(&mut out_buf, &code, &msg);
                                            encode_ready_for_query(&mut out_buf, login.tx_status());
                                        }
                                    }
                                } else {
                                    // Passthrough standard SQL to Postgres.
                                    login.note_custom_gucs_from_sql(sql);
                                    run_passthrough_simple_query(
                                        &auth,
                                        &mut login,
                                        sql,
                                        &mut out_buf,
                                    )
                                    .await;
                                    encode_ready_for_query(&mut out_buf, login.tx_status());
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
                                encode_ready_for_query(&mut out_buf, login.tx_status());
                                if writer.write_all(&out_buf).await.is_err()
                                    || writer.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                            b'S' => {
                                // Extended Sync
                                out_buf.clear();
                                encode_ready_for_query(&mut out_buf, login.tx_status());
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
                                encode_ready_for_query(&mut out_buf, login.tx_status());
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

/// The client's own connection again, signed in as before with its startup parameters.
async fn connect_passthrough(auth: &Auth, login: &PgLogin) -> Result<PgSessionConn, String> {
    auth.sign_in_pg(&login.user, login.password.as_deref(), &login.startup_params)
        .await
        .map_err(|e| match e {
            SignInError::NeedsPassword => "passthrough connect failed: Postgres asks for a password".to_string(),
            SignInError::Refused { message, .. } => format!("passthrough connect failed: {message}"),
        })
}

/// Read the active role (`current_user`, honoring `SET ROLE`/`RESET ROLE`/`SET SESSION AUTHORIZATION`)
/// and non-default session/client/user GUCs (`search_path`, `app.*`, `TimeZone`, `DateStyle`, etc.)
/// from the client's passthrough Postgres session so `WATCH` runs with identical security and formatting.
async fn read_session_watch_context(
    auth: &Auth,
    login: &mut PgLogin,
) -> Result<(String, Vec<String>), (String, String)> {
    let Some(ref conn) = login.passthrough else {
        return Ok((login.user.clone(), Vec::new()));
    };
    if conn.client.is_closed() {
        login.passthrough = None;
        match connect_passthrough(auth, login).await {
            Ok(c) => login.passthrough = Some(c),
            Err(msg) => return Err(("08006".to_string(), msg)),
        }
    }
    let mut custom_names: Vec<String> = login.custom_gucs.iter().cloned().collect();
    custom_names.sort();
    let first = login
        .passthrough
        .as_ref()
        .unwrap()
        .client
        .query_one(SESSION_WATCH_CONTEXT_SQL, &[&custom_names])
        .await;
    let row = match first {
        Ok(r) => r,
        Err(_)
            if login
                .passthrough
                .as_ref()
                .map(|c| c.client.is_closed())
                .unwrap_or(true) =>
        {
            login.passthrough = None;
            match connect_passthrough(auth, login).await {
                Ok(c) => {
                    login.passthrough = Some(c);
                    login
                        .passthrough
                        .as_ref()
                        .unwrap()
                        .client
                        .query_one(SESSION_WATCH_CONTEXT_SQL, &[&custom_names])
                        .await
                        .map_err(|e| {
                            if let Some(db) = e.as_db_error() {
                                (db.code().code().to_string(), db.message().to_string())
                            } else {
                                ("XX000".to_string(), e.to_string())
                            }
                        })?
                }
                Err(msg) => return Err(("08006".to_string(), msg)),
            }
        }
        Err(e) => {
            if let Some(db) = e.as_db_error() {
                return Err((db.code().code().to_string(), db.message().to_string()));
            }
            return Err(("XX000".to_string(), e.to_string()));
        }
    };
    let current_user: String = row.get(0);
    let settings: Vec<String> = row.get(1);
    Ok((current_user, settings))
}

async fn run_passthrough_simple_query(
    auth: &Auth,
    login: &mut PgLogin,
    sql: &str,
    out_buf: &mut BytesMut,
) {
    if login
        .passthrough
        .as_ref()
        .map(|c| c.client.is_closed())
        .unwrap_or(true)
    {
        match connect_passthrough(auth, login).await {
            Ok(c) => login.passthrough = Some(c),
            Err(msg) => {
                encode_error_response(out_buf, "08006", &msg);
                return;
            }
        }
    }

    let seq_before = login
        .passthrough
        .as_ref()
        .unwrap()
        .ready_seq
        .load(Ordering::Acquire);
    let first_try = login
        .passthrough
        .as_ref()
        .unwrap()
        .client
        .simple_query(sql)
        .await;
    let messages = match first_try {
        Ok(msgs) => {
            login
                .passthrough
                .as_ref()
                .unwrap()
                .wait_ready_after(seq_before)
                .await;
            Ok(msgs)
        }
        Err(_)
            if login
                .passthrough
                .as_ref()
                .map(|c| c.client.is_closed())
                .unwrap_or(true) =>
        {
            login.passthrough = None;
            match connect_passthrough(auth, login).await {
                Ok(c) => {
                    login.passthrough = Some(c);
                    let seq2 = login
                        .passthrough
                        .as_ref()
                        .unwrap()
                        .ready_seq
                        .load(Ordering::Acquire);
                    let res = login
                        .passthrough
                        .as_ref()
                        .unwrap()
                        .client
                        .simple_query(sql)
                        .await;
                    login
                        .passthrough
                        .as_ref()
                        .unwrap()
                        .wait_ready_after(seq2)
                        .await;
                    res
                }
                Err(msg) => {
                    encode_error_response(out_buf, "08006", &msg);
                    return;
                }
            }
        }
        Err(e) => {
            login
                .passthrough
                .as_ref()
                .unwrap()
                .wait_ready_after(seq_before)
                .await;
            Err(e)
        }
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

pub fn encode_auth_cleartext_password(dst: &mut BytesMut) {
    dst.put_u8(b'R');
    dst.put_i32(8);
    dst.put_i32(3);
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
    fn parses_startup_params() {
        let raw = b"user\0alice\0database\0mydb\0application_name\0psql\0\0";
        let params = parse_startup_params(raw);
        assert_eq!(params.get("user").map(String::as_str), Some("alice"));
        assert_eq!(params.get("database").map(String::as_str), Some("mydb"));
        assert_eq!(
            params.get("application_name").map(String::as_str),
            Some("psql")
        );
    }

    #[test]
    fn extracts_custom_guc_names_from_startup_and_sql() {
        let mut params = HashMap::new();
        params.insert("app.tenant".to_string(), "a".to_string());
        params.insert(
            "options".to_string(),
            "-c TimeZone=UTC -c org.region=us -c kyber.core_mode=ring".to_string(),
        );
        let startup_gucs = extract_custom_guc_names_from_startup(&params);
        assert!(startup_gucs.contains("app.tenant"));
        assert!(startup_gucs.contains("org.region"));
        assert!(!startup_gucs.contains("kyber.core_mode"));

        let sql_gucs = extract_custom_guc_names_from_sql(
            "SET SESSION app.tenant = 'x'; SELECT set_config('auth.user_id', '42', false); SET LOCAL kyber.foo = '1'",
        );
        assert_eq!(sql_gucs, vec!["app.tenant".to_string(), "auth.user_id".to_string()]);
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
