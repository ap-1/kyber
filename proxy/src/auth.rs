//! Signing clients in. The proxy keeps no passwords: Postgres checks each client's own, on a connection the
//! proxy opens as that client to the proxy's database, and the client's watches run as the user it signed in as.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::sync::Notify;
use tokio_postgres::config::Host;
use tokio_postgres::{Client, Config, NoTls};

/// The proxy's database, and how to reach it as a client.
#[derive(Clone)]
pub struct Auth {
    base: Config,
    /// The database every client signs in to: the one the proxy's executors and change feed use.
    pub database: String,
    /// The user the proxy's own connections sign in as.
    pub own_user: String,
}

/// A signed-in PG wire v3 passthrough connection plus a live mirror of Postgres's
/// most recent `ReadyForQuery` transaction status byte (`b'I'`, `b'T'`, or `b'E'`).
pub struct PgSessionConn {
    pub client: Client,
    pub tx_status: Arc<AtomicU8>,
    pub ready_seq: Arc<AtomicU64>,
    pub ready_notify: Arc<Notify>,
}

impl PgSessionConn {
    /// Wait until the background connection task has observed the `ReadyForQuery`
    /// frame following a `simple_query` (important on `Err(db_err)`, where
    /// `tokio_postgres::Client::simple_query` returns on `ErrorResponse` before
    /// the trailing `ReadyForQuery` frame is consumed).
    pub async fn wait_ready_after(&self, seq_before: u64) {
        loop {
            let notified = self.ready_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.ready_seq.load(Ordering::Acquire) > seq_before || self.client.is_closed() {
                return;
            }
            if tokio::time::timeout(std::time::Duration::from_millis(500), notified)
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

#[derive(Debug)]
pub enum SignInError {
    /// Postgres asked for a password and none was given.
    NeedsPassword,
    /// Postgres refused the sign-in, or could not be reached: a SQLSTATE and a message for the client.
    Refused { code: String, message: String },
}

enum RawPgStream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl AsyncRead for RawPgStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RawPgStream::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            #[cfg(unix)]
            RawPgStream::Unix(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for RawPgStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            RawPgStream::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            #[cfg(unix)]
            RawPgStream::Unix(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RawPgStream::Tcp(s) => Pin::new(s).poll_flush(cx),
            #[cfg(unix)]
            RawPgStream::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            RawPgStream::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            #[cfg(unix)]
            RawPgStream::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Transparent PG wire v3 backend-stream wrapper that observes `ReadyForQuery` (`'Z'`)
/// frames directly from Postgres so the proxy forwards the exact transaction state
/// (`'I'` idle, `'T'` in transaction, `'E'` failed transaction) to clients.
struct StatusSpy<S> {
    inner: S,
    tx_status: Arc<AtomicU8>,
    ready_seq: Arc<AtomicU64>,
    ready_notify: Arc<Notify>,
    hdr: [u8; 5],
    hdr_len: usize,
    rem: usize,
    in_ready: bool,
}

impl<S> Drop for StatusSpy<S> {
    fn drop(&mut self) {
        self.ready_notify.notify_waiters();
    }
}

impl<S> StatusSpy<S> {
    fn new(
        inner: S,
        tx_status: Arc<AtomicU8>,
        ready_seq: Arc<AtomicU64>,
        ready_notify: Arc<Notify>,
    ) -> Self {
        Self {
            inner,
            tx_status,
            ready_seq,
            ready_notify,
            hdr: [0u8; 5],
            hdr_len: 0,
            rem: 0,
            in_ready: false,
        }
    }

    fn scan(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if self.rem > 0 {
                if self.in_ready {
                    self.tx_status.store(b, Ordering::Release);
                    self.ready_seq.fetch_add(1, Ordering::Release);
                    self.ready_notify.notify_waiters();
                    self.in_ready = false;
                }
                self.rem -= 1;
            } else {
                self.hdr[self.hdr_len] = b;
                self.hdr_len += 1;
                if self.hdr_len == 5 {
                    let msg_type = self.hdr[0];
                    let len = u32::from_be_bytes([
                        self.hdr[1],
                        self.hdr[2],
                        self.hdr[3],
                        self.hdr[4],
                    ]) as usize;
                    self.hdr_len = 0;
                    self.rem = len.saturating_sub(4);
                    self.in_ready = msg_type == b'Z' && self.rem == 1;
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for StatusSpy<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let res = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &res {
            let filled = buf.filled();
            if filled.len() > before {
                this.scan(&filled[before..]);
            }
        }
        res
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for StatusSpy<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Escape a runtime GUC value for PostgreSQL `options` (`pg_split_opts` splits on
/// ASCII whitespace and treats `\` as an escape for the following character).
pub(crate) fn escape_pg_option_val(val: &str) -> String {
    let mut out = String::with_capacity(val.len());
    for ch in val.chars() {
        if ch == '\\' || ch.is_ascii_whitespace() {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub(crate) fn build_startup_options(
    base_options: Option<&str>,
    startup_params: &HashMap<String, String>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(o) = base_options.map(str::trim).filter(|s| !s.is_empty()) {
        parts.push(o.to_string());
    }
    if let Some(o) = startup_params
        .get("options")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        parts.push(o.to_string());
    }
    let mut keys: Vec<&String> = startup_params.keys().collect();
    keys.sort();
    for k in keys {
        match k.as_str() {
            "user"
            | "database"
            | "options"
            | "application_name"
            | "fallback_application_name"
            | "client_encoding"
            | "replication" => continue,
            _ => {}
        }
        if k.is_empty()
            || !k
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
        {
            continue;
        }
        let val = &startup_params[k];
        parts.push(format!("-c {}={}", k, escape_pg_option_val(val)));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" "))
    }
}

fn map_pg_connect_err(e: tokio_postgres::Error, password_missing: bool) -> SignInError {
    // tokio-postgres says only "invalid configuration", with what was missing as its source.
    let mut message = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(cause) = source {
        message = format!("{message}: {cause}");
        source = cause.source();
    }
    if let Some(db) = e.as_db_error() {
        SignInError::Refused {
            code: db.code().code().to_string(),
            message: db.message().to_string(),
        }
    } else if password_missing && message.contains("password missing") {
        SignInError::NeedsPassword
    } else {
        SignInError::Refused {
            code: "08006".to_string(),
            message: format!("kyber-proxy could not sign in to Postgres: {message}"),
        }
    }
}

impl Auth {
    /// Reads the database and user the proxy's own URL signs in as.
    pub async fn new(pg_url: &str) -> Result<Auth, String> {
        let base: Config = pg_url
            .parse()
            .map_err(|e| format!("invalid --pg URL: {e}"))?;
        let (client, connection) = base
            .connect(NoTls)
            .await
            .map_err(|e| format!("postgres connect failed: {e}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one("SELECT current_user::text, current_database()::text", &[])
            .await
            .map_err(|e| format!("postgres connect failed: {e}"))?;
        Ok(Auth {
            base,
            own_user: row.get(0),
            database: row.get(1),
        })
    }

    /// An `Auth` whose Postgres nobody answers, for tests of what comes after a sign-in.
    #[cfg(test)]
    pub(crate) fn unreachable() -> Auth {
        Auth {
            base: "postgres://postgres@127.0.0.1:1/postgres".parse().unwrap(),
            database: "postgres".to_string(),
            own_user: "postgres".to_string(),
        }
    }

    /// The proxy's own connection settings, as `user` and with only the password given: never the proxy's.
    fn config_for(
        &self,
        user: &str,
        password: Option<&str>,
        startup_params: &HashMap<String, String>,
    ) -> Config {
        let mut c = Config::new();
        c.user(user);
        if let Some(p) = password {
            c.password(p);
        }
        c.dbname(&self.database);
        for host in self.base.get_hosts() {
            match host {
                Host::Tcp(h) => {
                    c.host(h);
                }
                #[cfg(unix)]
                Host::Unix(path) => {
                    c.host_path(path);
                }
            }
        }
        for addr in self.base.get_hostaddrs() {
            c.hostaddr(*addr);
        }
        for port in self.base.get_ports() {
            c.port(*port);
        }
        if let Some(options) = build_startup_options(self.base.get_options(), startup_params) {
            c.options(&options);
        }
        if let Some(timeout) = self.base.get_connect_timeout() {
            c.connect_timeout(*timeout);
        }
        if let Some(app) = startup_params
            .get("application_name")
            .filter(|s| !s.is_empty())
        {
            c.application_name(app);
        } else {
            c.application_name("kyber-proxy");
        }
        c
    }

    async fn open_raw_stream(&self) -> Result<RawPgStream, SignInError> {
        let hosts = self.base.get_hosts();
        let addrs = self.base.get_hostaddrs();
        let ports = self.base.get_ports();
        let timeout = self.base.get_connect_timeout().copied();
        let mut last_err: Option<String> = None;

        let n = hosts.len().max(addrs.len()).max(1);
        for i in 0..n {
            let port = ports.get(i).or_else(|| ports.first()).copied().unwrap_or(5432);
            let connect_fut = async {
                if let Some(addr) = addrs.get(i) {
                    let s = TcpStream::connect((*addr, port)).await?;
                    let _ = s.set_nodelay(true);
                    Ok::<RawPgStream, std::io::Error>(RawPgStream::Tcp(s))
                } else if let Some(host) = hosts.get(i) {
                    match host {
                        Host::Tcp(h) => {
                            let s = TcpStream::connect((h.as_str(), port)).await?;
                            let _ = s.set_nodelay(true);
                            Ok(RawPgStream::Tcp(s))
                        }
                        #[cfg(unix)]
                        Host::Unix(dir) => {
                            let s = UnixStream::connect(dir.join(format!(".s.PGSQL.{port}")))
                                .await?;
                            Ok(RawPgStream::Unix(s))
                        }
                    }
                } else {
                    let s = TcpStream::connect(("127.0.0.1", port)).await?;
                    let _ = s.set_nodelay(true);
                    Ok(RawPgStream::Tcp(s))
                }
            };
            let res = match timeout {
                Some(dur) => match tokio::time::timeout(dur, connect_fut).await {
                    Ok(r) => r,
                    Err(_) => Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "connection timed out",
                    )),
                },
                None => connect_fut.await,
            };
            match res {
                Ok(stream) => return Ok(stream),
                Err(e) => last_err = Some(e.to_string()),
            }
        }
        Err(SignInError::Refused {
            code: "08006".to_string(),
            message: format!(
                "kyber-proxy could not sign in to Postgres: {}",
                last_err.unwrap_or_else(|| "no reachable Postgres host".to_string())
            ),
        })
    }

    /// Signs `user` in to the proxy's database, giving `password` if Postgres asks for one. The connection is the
    /// client's own: Postgres runs what it sends as that user.
    pub async fn sign_in(&self, user: &str, password: Option<&str>) -> Result<Client, SignInError> {
        let empty = HashMap::new();
        match self.config_for(user, password, &empty).connect(NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                Ok(client)
            }
            Err(e) => Err(map_pg_connect_err(e, password.is_none())),
        }
    }

    /// Signs a PG wire v3 client in, forwarding its `StartupMessage` runtime parameters (`options`,
    /// `TimeZone`, `search_path`, `DateStyle`, `application_name`, custom `app.*` GUCs) and attaching
    /// a `ReadyForQuery` status spy to the underlying stream.
    pub async fn sign_in_pg(
        &self,
        user: &str,
        password: Option<&str>,
        startup_params: &HashMap<String, String>,
    ) -> Result<PgSessionConn, SignInError> {
        let stream = self.open_raw_stream().await?;
        let tx_status = Arc::new(AtomicU8::new(b'I'));
        let ready_seq = Arc::new(AtomicU64::new(0));
        let ready_notify = Arc::new(Notify::new());
        let spy = StatusSpy::new(
            stream,
            Arc::clone(&tx_status),
            Arc::clone(&ready_seq),
            Arc::clone(&ready_notify),
        );
        let cfg = self.config_for(user, password, startup_params);
        match cfg.connect_raw(spy, NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                Ok(PgSessionConn {
                    client,
                    tx_status,
                    ready_seq,
                    ready_notify,
                })
            }
            Err(e) => Err(map_pg_connect_err(e, password.is_none())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_spy_tracks_ready_for_query_across_fragmented_frames() {
        let tx_status = Arc::new(AtomicU8::new(b'I'));
        let ready_seq = Arc::new(AtomicU64::new(0));
        let ready_notify = Arc::new(Notify::new());
        let mut spy = StatusSpy::new(
            (),
            Arc::clone(&tx_status),
            Arc::clone(&ready_seq),
            Arc::clone(&ready_notify),
        );

        // AuthenticationOk + ReadyForQuery('T') + DataRow containing 'Z' + ReadyForQuery('E') + ReadyForQuery('I')
        let mut wire = Vec::new();
        // 'R' len=8 payload=0
        wire.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
        // 'Z' len=5 'T'
        wire.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'T']);
        // Feed byte-by-byte
        for b in &wire {
            spy.scan(&[*b]);
        }
        assert_eq!(tx_status.load(Ordering::Acquire), b'T');

        // DataRow containing fake ReadyForQuery sequence inside payload must NOT alter tx_status
        let mut fake = Vec::new();
        fake.extend_from_slice(&[b'D', 0, 0, 0, 10, b'Z', 0, 0, 0, 5, b'I']);
        spy.scan(&fake);
        assert_eq!(tx_status.load(Ordering::Acquire), b'T');

        // Real ReadyForQuery('E')
        spy.scan(&[b'Z', 0, 0, 0, 5, b'E']);
        assert_eq!(tx_status.load(Ordering::Acquire), b'E');

        // EmptyQueryResponse ('I', len=4) + ReadyForQuery('I')
        spy.scan(&[b'I', 0, 0, 0, 4, b'Z', 0, 0, 0, 5, b'I']);
        assert_eq!(tx_status.load(Ordering::Acquire), b'I');
    }

    #[test]
    fn build_startup_options_forwards_options_and_gucs() {
        let mut params = HashMap::new();
        params.insert("user".to_string(), "alice".to_string());
        params.insert("database".to_string(), "mydb".to_string());
        params.insert("options".to_string(), "-c TimeZone=Asia/Tokyo".to_string());
        params.insert("search_path".to_string(), "tenant_a, public".to_string());
        params.insert("app.tenant".to_string(), "acme corp".to_string());
        params.insert("application_name".to_string(), "myapp".to_string());

        let opts = build_startup_options(None, &params).unwrap();
        assert!(opts.contains("-c TimeZone=Asia/Tokyo"));
        assert!(opts.contains("-c app.tenant=acme\\ corp"));
        assert!(opts.contains("-c search_path=tenant_a,\\ public"));
        assert!(!opts.contains("application_name"));
        assert!(!opts.contains("user="));
    }
}
