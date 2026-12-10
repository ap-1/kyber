use crate::state::{CoordinatorState, CoreInfo};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_postgres::{Client, NoTls};

const RING_POLL_WAIT_MS: i32 = 1000;
const LOGICAL_POLL_WAIT_MS: i32 = 25;
const FLAG_DDL_INVAL: i32 = 4;
/// KYBER_TXN_FLAG_SETTLE: the commit of an xid below the ring's settle mark, which a run's watch locks may have missed.
const FLAG_SETTLE: i32 = 8;

/// CLI mode requested by `--mode <auto|ring|logical>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedModeArg {
    Auto,
    Ring,
    Logical,
}

impl FeedModeArg {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.to_ascii_lowercase().as_str() {
            "auto" => Ok(FeedModeArg::Auto),
            "ring" => Ok(FeedModeArg::Ring),
            "logical" => Ok(FeedModeArg::Logical),
            other => Err(format!(
                "invalid --mode value '{other}' (expected auto, ring, or logical)"
            )),
        }
    }
}

/// Active change-capture gear resolved at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedMode {
    /// Gear 2: Patched Postgres shared-memory Commit Ring + SSI WatchLocks.
    Ring,
    /// Gear 1: Vanilla Postgres 14-19 session-scoped temporary logical decoding slot.
    Logical,
}

impl FeedMode {
    pub fn as_str(self) -> &'static str {
        match self {
            FeedMode::Ring => "ring",
            FeedMode::Logical => "logical",
        }
    }
}

/// Startup handshake payload reported back to `main()` once the feed initializes.
#[derive(Debug, Clone)]
pub struct FeedStartInfo {
    pub mode: FeedMode,
    pub core_info: CoreInfo,
}

/// Control commands sent to the Gear 1 (`FeedMode::Logical`) feed loop so
/// readset registration, cleanup, and deterministic SYNC flush execute on the
/// dedicated logical-decoding Postgres session.
pub enum FeedCmd {
    SetReadset {
        query_id: i64,
        readset: String,
        reply: oneshot::Sender<Result<(), String>>,
    },
    DropReadset {
        query_id: i64,
    },
    FlushSync {
        reply: oneshot::Sender<Result<u64, String>>,
    },
}

/// Cheaply cloneable handle to the active ChangeFeed passed to `ExecutorPool` and `server`.
#[derive(Clone)]
pub struct ChangeFeedHandle {
    mode: FeedMode,
    cmd_tx: Option<mpsc::UnboundedSender<FeedCmd>>,
}

impl ChangeFeedHandle {
    pub fn new_ring() -> Self {
        Self {
            mode: FeedMode::Ring,
            cmd_tx: None,
        }
    }

    pub fn new_logical(cmd_tx: mpsc::UnboundedSender<FeedCmd>) -> Self {
        Self {
            mode: FeedMode::Logical,
            cmd_tx: Some(cmd_tx),
        }
    }

    pub fn mode(&self) -> FeedMode {
        self.mode
    }

    pub async fn set_readset(&self, query_id: i64, readset: String) -> Result<(), String> {
        let Some(tx) = &self.cmd_tx else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(FeedCmd::SetReadset {
            query_id,
            readset,
            reply: reply_tx,
        })
        .map_err(|_| "logical feed loop stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "logical feed dropped SetReadset reply".to_string())?
    }

    pub fn drop_readset(&self, query_id: i64) {
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.send(FeedCmd::DropReadset { query_id });
        }
    }

    pub async fn flush_sync(&self) -> Result<u64, String> {
        let Some(tx) = &self.cmd_tx else {
            return Err("flush_sync is only supported in logical mode".to_string());
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(FeedCmd::FlushSync { reply: reply_tx })
            .map_err(|_| "logical feed loop stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "logical feed dropped FlushSync reply".to_string())?
    }
}

/// Unified single-connection ChangeFeed supporting both Gear 2 (`FeedMode::Ring`)
/// and Gear 1 (`FeedMode::Logical`).
pub async fn run_change_feed(
    pg_url: String,
    requested_mode: FeedModeArg,
    state: Arc<CoordinatorState>,
    cmd_rx: mpsc::UnboundedReceiver<FeedCmd>,
    ready_tx: Option<oneshot::Sender<Result<FeedStartInfo, String>>>,
) {
    let mut ready_tx = ready_tx;

    let (client, info) = match connect_and_probe(&pg_url).await {
        Ok(pair) => pair,
        Err(e) => {
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Err(e));
            }
            return;
        }
    };

    let resolved_mode = match requested_mode {
        FeedModeArg::Auto => {
            if info.core_hooks {
                FeedMode::Ring
            } else {
                FeedMode::Logical
            }
        }
        FeedModeArg::Ring => {
            if !info.core_hooks {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(
                        "requested --mode ring, but Postgres reports core_hooks=false".to_string(),
                    ));
                }
                return;
            }
            FeedMode::Ring
        }
        FeedModeArg::Logical => FeedMode::Logical,
    };

    state.set_mode(resolved_mode);

    match resolved_mode {
        FeedMode::Ring => {
            run_ring_loop(pg_url, state, Some((client, info)), ready_tx).await;
        }
        FeedMode::Logical => {
            run_logical_loop(pg_url, state, Some((client, info)), cmd_rx, ready_tx).await;
        }
    }
}

async fn connect_and_probe(pg_url: &str) -> Result<(Client, CoreInfo), String> {
    let (client, connection) = tokio_postgres::connect(pg_url, NoTls)
        .await
        .map_err(|e| format!("feed connect failed: {e}"))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("[kyber-proxy] feed pg connection closed: {e}");
        }
    });

    let info_row = client
        .query_one(
            "SELECT kyber.core_info(), pg_postmaster_start_time()::text",
            &[],
        )
        .await
        .map_err(|e| format!("kyber.core_info() failed: {e}"))?;
    let info_json: String = info_row.get(0);
    let boot_time: Option<String> = info_row.get(1);
    let mut info: CoreInfo = serde_json::from_str(&info_json)
        .map_err(|e| format!("invalid kyber.core_info() JSON: {e}"))?;
    info.boot_time = boot_time;

    Ok((client, info))
}

async fn enable_ring_on_client(client: &Client) -> Result<(i64, CoreInfo), String> {
    let enable_row = client
        .query_one("SELECT kyber.core_enable(true)", &[])
        .await
        .map_err(|e| format!("kyber.core_enable(true) failed: {e}"))?;
    let cursor: i64 = enable_row.get(0);

    let info_row = client
        .query_one(
            "SELECT kyber.core_info(), pg_postmaster_start_time()::text",
            &[],
        )
        .await
        .map_err(|e| format!("kyber.core_info() failed: {e}"))?;
    let info_json: String = info_row.get(0);
    let boot_time: Option<String> = info_row.get(1);
    let mut info: CoreInfo = serde_json::from_str(&info_json)
        .map_err(|e| format!("invalid kyber.core_info() JSON: {e}"))?;
    info.boot_time = boot_time;

    Ok((cursor, info))
}

async fn run_ring_loop(
    pg_url: String,
    state: Arc<CoordinatorState>,
    mut initial: Option<(Client, CoreInfo)>,
    mut ready_tx: Option<oneshot::Sender<Result<FeedStartInfo, String>>>,
) {
    let mut is_reconnect = false;

    loop {
        let setup = if let Some((client, _)) = initial.take() {
            enable_ring_on_client(&client)
                .await
                .map(|(cursor, info)| (client, cursor, info))
        } else {
            match connect_and_probe(&pg_url).await {
                Ok((client, _)) => enable_ring_on_client(&client)
                    .await
                    .map(|(cursor, info)| (client, cursor, info)),
                Err(e) => Err(e),
            }
        };

        match setup {
            Ok((client, mut cursor, info)) => {
                let restarted = state.on_ring_connected(
                    info.latest_csn,
                    info.boot_time.as_deref(),
                    is_reconnect,
                );
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(FeedStartInfo {
                        mode: FeedMode::Ring,
                        core_info: info.clone(),
                    }));
                }
                if is_reconnect {
                    if restarted {
                        eprintln!(
                            "[kyber-proxy] ring feed reconnected after Postgres restart at write_pos={cursor}, csn={}, epoch={}",
                            info.latest_csn,
                            state.epoch()
                        );
                    } else {
                        eprintln!(
                            "[kyber-proxy] ring feed reconnected at write_pos={cursor}, csn={}",
                            info.latest_csn
                        );
                    }
                } else {
                    eprintln!(
                        "[kyber-proxy] ring feed started (Gear 2): core_hooks={}, write_pos={cursor}, latest_csn={}",
                        info.core_hooks, info.latest_csn
                    );
                }
                is_reconnect = true;

                let poll_stmt = match client
                    .prepare(
                        "SELECT next_pos::bigint, csn::bigint, xid::bigint, lsn::text, \
                         flags::int4, hit_ids::bigint[], changed_rels::oid[], overrun::bool \
                         FROM kyber.ring_poll($1::bigint, $2::int)",
                    )
                    .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("[kyber-proxy] prepare ring_poll failed: {e}");
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };

                loop {
                    let rows = match client.query(&poll_stmt, &[&cursor, &RING_POLL_WAIT_MS]).await {
                        Ok(rows) => rows,
                        Err(e) => {
                            eprintln!("[kyber-proxy] ring_poll error: {e}");
                            break;
                        }
                    };
                    state.stats.ring_polls.fetch_add(1, Ordering::Relaxed);

                    for row in rows {
                        let next_pos: i64 = row.get(0);
                        let csn: i64 = row.get(1);
                        let xid: i64 = row.get(2);
                        let _lsn: Option<String> = row.get(3);
                        let flags: i32 = row.get(4);
                        let hit_ids: Vec<i64> =
                            row.get::<_, Option<Vec<i64>>>(5).unwrap_or_default();
                        let changed_rels: Vec<u32> =
                            row.get::<_, Option<Vec<u32>>>(6).unwrap_or_default();
                        let overrun: bool = row.get(7);

                        cursor = next_pos;
                        let invalidate_all = overrun || (flags & FLAG_DDL_INVAL) != 0;
                        state.handle_ring_frame_with_rels(
                            csn.max(0) as u64,
                            xid,
                            invalidate_all,
                            &hit_ids,
                            &changed_rels,
                            (flags & FLAG_SETTLE) != 0,
                        );
                    }
                }
            }
            Err(e) => {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(e.clone()));
                    return;
                }
                eprintln!("[kyber-proxy] ring feed connect error: {e}");
            }
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn run_logical_loop(
    pg_url: String,
    state: Arc<CoordinatorState>,
    mut initial: Option<(Client, CoreInfo)>,
    mut cmd_rx: mpsc::UnboundedReceiver<FeedCmd>,
    mut ready_tx: Option<oneshot::Sender<Result<FeedStartInfo, String>>>,
) {
    let mut is_reconnect = false;
    let mut local_csn: u64 = state.latest_csn();

    loop {
        let conn_res = if let Some(pair) = initial.take() {
            Ok(pair)
        } else {
            connect_and_probe(&pg_url).await
        };

        let (client, info) = match conn_res {
            Ok(pair) => pair,
            Err(e) => {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(e));
                    return;
                }
                eprintln!("[kyber-proxy] logical feed connect error: {e}");
                drain_commands_disconnected(&mut cmd_rx, &e);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        let init_lsn = match client
            .query_one("SELECT kyber.logical_init()::text", &[])
            .await
        {
            Ok(row) => row.get::<_, Option<String>>(0).unwrap_or_default(),
            Err(e) => {
                let msg = format!("kyber.logical_init() failed: {}", format_pg_err(&e));
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err(msg));
                    return;
                }
                eprintln!("[kyber-proxy] {msg}");
                drain_commands_disconnected(&mut cmd_rx, &msg);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        if let Some(tx) = ready_tx.take() {
            let _ = tx.send(Ok(FeedStartInfo {
                mode: FeedMode::Logical,
                core_info: info.clone(),
            }));
        }

        if is_reconnect {
            eprintln!("[kyber-proxy] logical feed reconnected at lsn={init_lsn}");
            state.invalidate_all_queries();
        } else {
            eprintln!(
                "[kyber-proxy] logical feed started (Gear 1): lsn={init_lsn}, core_hooks={}",
                info.core_hooks
            );
        }
        is_reconnect = true;

        let set_stmt = match client
            .prepare("SELECT kyber.logical_set($1::bigint, $2::text)")
            .await
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[kyber-proxy] prepare logical_set failed: {e}");
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let drop_stmt = match client
            .prepare("SELECT kyber.logical_drop($1::bigint)")
            .await
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[kyber-proxy] prepare logical_drop failed: {e}");
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };
        let poll_stmt = match client
            .prepare(
                "SELECT csn::bigint, xid::bigint, lsn::text, flags::int4, \
                 hit_ids::bigint[], overrun::bool \
                 FROM kyber.logical_poll($1::int)",
            )
            .await
        {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[kyber-proxy] prepare logical_poll failed: {e}");
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        'session: loop {
            // Drain all pending control commands before polling WAL so SetReadset /
            // DropReadset / FlushSync execute with minimal latency.
            while let Ok(cmd) = cmd_rx.try_recv() {
                if !handle_logical_cmd(
                    cmd,
                    &client,
                    &set_stmt,
                    &drop_stmt,
                    &poll_stmt,
                    &state,
                    &mut local_csn,
                )
                .await
                {
                    break 'session;
                }
            }

            let rows = match client
                .query(&poll_stmt, &[&LOGICAL_POLL_WAIT_MS])
                .await
            {
                Ok(rows) => rows,
                Err(e) => {
                    eprintln!("[kyber-proxy] logical_poll error: {}", format_pg_err(&e));
                    break 'session;
                }
            };
            state.stats.ring_polls.fetch_add(1, Ordering::Relaxed);
            process_logical_rows(rows, &state, &mut local_csn);
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn handle_logical_cmd(
    cmd: FeedCmd,
    client: &Client,
    set_stmt: &tokio_postgres::Statement,
    drop_stmt: &tokio_postgres::Statement,
    poll_stmt: &tokio_postgres::Statement,
    state: &CoordinatorState,
    local_csn: &mut u64,
) -> bool {
    match cmd {
        FeedCmd::SetReadset {
            query_id,
            readset,
            reply,
        } => match client.query_one(set_stmt, &[&query_id, &readset]).await {
            Ok(row) => {
                let hit_ids: Vec<i64> =
                    row.get::<_, Option<Vec<i64>>>(0).unwrap_or_default();
                if !hit_ids.is_empty() {
                    *local_csn = (*local_csn).max(state.latest_csn()) + 1;
                    state.handle_ring_frame(*local_csn, 0, false, &hit_ids);
                }
                let _ = reply.send(Ok(()));
                true
            }
            Err(e) => {
                let msg = format!("kyber.logical_set({query_id}) failed: {}", format_pg_err(&e));
                let _ = reply.send(Err(msg));
                !client.is_closed()
            }
        },
        FeedCmd::DropReadset { query_id } => {
            if let Err(e) = client.execute(drop_stmt, &[&query_id]).await {
                eprintln!(
                    "[kyber-proxy] kyber.logical_drop({query_id}) failed: {}",
                    format_pg_err(&e)
                );
                return !client.is_closed();
            }
            true
        }
        FeedCmd::FlushSync { reply } => {
            match client.query(poll_stmt, &[&0i32]).await {
                Ok(rows) => {
                    state.stats.ring_polls.fetch_add(1, Ordering::Relaxed);
                    process_logical_rows(rows, state, local_csn);
                    let target = state.latest_csn();
                    let _ = reply.send(Ok(target));
                    true
                }
                Err(e) => {
                    let msg = format!("kyber.logical_poll(0) failed: {}", format_pg_err(&e));
                    let _ = reply.send(Err(msg));
                    !client.is_closed()
                }
            }
        }
    }
}

fn process_logical_rows(
    rows: Vec<tokio_postgres::Row>,
    state: &CoordinatorState,
    local_csn: &mut u64,
) {
    for row in rows {
        let pg_csn: i64 = row.get(0);
        let xid: i64 = row.get(1);
        let _lsn: Option<String> = row.get(2);
        let flags: i32 = row.get(3);
        let hit_ids: Vec<i64> = row.get::<_, Option<Vec<i64>>>(4).unwrap_or_default();
        let overrun: bool = row.get(5);

        let next = (pg_csn.max(0) as u64).max((*local_csn).max(state.latest_csn()) + 1);
        *local_csn = next;
        let invalidate_all = overrun || (flags & FLAG_DDL_INVAL) != 0;
        state.handle_ring_frame(next, xid, invalidate_all, &hit_ids);
    }
}

fn drain_commands_disconnected(cmd_rx: &mut mpsc::UnboundedReceiver<FeedCmd>, err: &str) {
    while let Ok(cmd) = cmd_rx.try_recv() {
        match cmd {
            FeedCmd::SetReadset { reply, .. } => {
                let _ = reply.send(Err(err.to_string()));
            }
            FeedCmd::DropReadset { .. } => {}
            FeedCmd::FlushSync { reply } => {
                let _ = reply.send(Err(err.to_string()));
            }
        }
    }
}

fn format_pg_err(e: &tokio_postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        format!("{}: {}", db.code().code(), db.message())
    } else {
        e.to_string()
    }
}
