use crate::feed::{ChangeFeedHandle, FeedMode};
use crate::state::{CoordinatorState, CoreInfo, QueryKey, WatchExecResult};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_postgres::{Client, NoTls};

enum PriorityJob {
    WatchExec {
        query_id: i64,
        key: QueryKey,
        reply: oneshot::Sender<Result<WatchExecResult, String>>,
    },
    Unregister {
        query_id: i64,
    },
    CoreInfo {
        reply: oneshot::Sender<Result<CoreInfo, String>>,
    },
    CanSetRole {
        user: String,
        role: String,
        reply: oneshot::Sender<Result<bool, String>>,
    },
}

enum Work {
    Priority(PriorityJob),
    Rerun(i64),
}

struct QueueInner {
    priority: VecDeque<PriorityJob>,
    reruns: VecDeque<i64>,
    closed: bool,
}

struct WorkQueue {
    inner: Mutex<QueueInner>,
    notify: Notify,
}

impl WorkQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(QueueInner {
                priority: VecDeque::new(),
                reruns: VecDeque::new(),
                closed: false,
            }),
            notify: Notify::new(),
        })
    }

    fn push_priority(&self, job: PriorityJob) {
        self.inner.lock().unwrap().priority.push_back(job);
        self.notify.notify_one();
    }

    fn push_rerun(&self, query_id: i64) {
        self.inner.lock().unwrap().reruns.push_back(query_id);
        self.notify.notify_one();
    }

    fn close(&self) {
        self.inner.lock().unwrap().closed = true;
        self.notify.notify_waiters();
    }

    async fn pop(&self) -> Option<Work> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut g = self.inner.lock().unwrap();
                if let Some(job) = g.priority.pop_front() {
                    return Some(Work::Priority(job));
                }
                if let Some(qid) = g.reruns.pop_front() {
                    return Some(Work::Rerun(qid));
                }
                if g.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

/// Ephemeral parallel executor pool of `N` ordinary Postgres connections.
/// Each worker executes `kyber.watch_exec`, `kyber.watch_unregister`, and `kyber.core_info`,
/// gracefully recycling its Postgres backend every `recycle_after` queries with zero client resyncs.
#[derive(Clone)]
pub struct ExecutorPool {
    queue: Arc<WorkQueue>,
    feed: ChangeFeedHandle,
}

impl ExecutorPool {
    pub fn start(
        pg_url: String,
        num_workers: usize,
        recycle_after: u64,
        state: Arc<CoordinatorState>,
        feed: ChangeFeedHandle,
        mut rerun_rx: mpsc::UnboundedReceiver<i64>,
    ) -> Self {
        let queue = WorkQueue::new();

        // Pump rerun_rx from CoordinatorState into the work-stealing queue.
        {
            let q = Arc::clone(&queue);
            tokio::spawn(async move {
                while let Some(qid) = rerun_rx.recv().await {
                    q.push_rerun(qid);
                }
                q.close();
            });
        }

        let workers = num_workers.max(1);
        for worker_id in 0..workers {
            let pg_url = pg_url.clone();
            let state = Arc::clone(&state);
            let q = Arc::clone(&queue);
            let feed = feed.clone();
            tokio::spawn(async move {
                worker_loop(worker_id, pg_url, recycle_after, state, feed, q).await;
            });
        }

        Self { queue, feed }
    }

    pub async fn watch_exec(
        &self,
        query_id: i64,
        key: QueryKey,
    ) -> Result<WatchExecResult, String> {
        let (tx, rx) = oneshot::channel();
        self.queue.push_priority(PriorityJob::WatchExec {
            query_id,
            key,
            reply: tx,
        });
        rx.await
            .map_err(|_| "executor worker dropped reply".to_string())?
    }

    pub fn unregister(&self, query_id: i64) {
        if self.feed.mode() == FeedMode::Logical {
            self.feed.drop_readset(query_id);
        }
        self.queue
            .push_priority(PriorityJob::Unregister { query_id });
    }

    pub async fn core_info(&self) -> Result<CoreInfo, String> {
        let (tx, rx) = oneshot::channel();
        self.queue.push_priority(PriorityJob::CoreInfo { reply: tx });
        rx.await
            .map_err(|_| "executor worker dropped reply".to_string())?
    }

    /// Whether `user` could `SET ROLE` to `role` in its own session: the roles a client may watch as.
    pub async fn can_set_role(&self, user: String, role: String) -> Result<bool, String> {
        let (tx, rx) = oneshot::channel();
        self.queue.push_priority(PriorityJob::CanSetRole {
            user,
            role,
            reply: tx,
        });
        rx.await
            .map_err(|_| "executor worker dropped reply".to_string())?
    }
}

async fn connect_pg(pg_url: &str) -> Result<Client, String> {
    let (client, connection) = tokio_postgres::connect(pg_url, NoTls)
        .await
        .map_err(|e| format!("postgres connect failed: {e}"))?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("[kyber-proxy] executor pg connection closed: {e}");
        }
    });
    Ok(client)
}

enum ExecError {
    Pg(tokio_postgres::Error),
    Json(String),
}

async fn run_watch_exec(
    client: &Client,
    query_id: i64,
    key: &QueryKey,
) -> Result<WatchExecResult, ExecError> {
    // $5 is a role's exact name: quoted, so that regrole's input neither folds "Bob" to the role bob nor
    // reads a name as something else, and an unknown one is an error rather than NULL, which would run the
    // query as the proxy's own user.
    let row = client
        .query_one(
            "SELECT kyber.watch_exec($1::bigint, $2::text, $3::text[], $4::text[], quote_ident($5::text)::regrole)",
            &[
                &query_id,
                &key.sql,
                &key.params,
                &key.settings,
                &key.as_role,
            ],
        )
        .await
        .map_err(ExecError::Pg)?;
    let json_text: String = row.get(0);
    serde_json::from_str(&json_text)
        .map_err(|e| ExecError::Json(format!("invalid JSON from kyber.watch_exec: {e}")))
}

async fn run_can_set_role(client: &Client, user: &str, role: &str) -> Result<bool, ExecError> {
    // SET ROLE takes a membership with the SET option from Postgres 16, and any membership before.
    let row = client
        .query_one(
            "SELECT pg_has_role($1::text::name, $2::text::name, \
             CASE WHEN current_setting('server_version_num')::int >= 160000 THEN 'SET' ELSE 'MEMBER' END)",
            &[&user, &role],
        )
        .await
        .map_err(ExecError::Pg)?;
    Ok(row.get(0))
}

async fn run_core_info(client: &Client) -> Result<CoreInfo, ExecError> {
    let row = client
        .query_one(
            "SELECT kyber.core_info(), pg_postmaster_start_time()::text",
            &[],
        )
        .await
        .map_err(ExecError::Pg)?;
    let json_text: String = row.get(0);
    let boot_time: Option<String> = row.get(1);
    let mut info: CoreInfo = serde_json::from_str(&json_text)
        .map_err(|e| ExecError::Json(format!("invalid JSON from kyber.core_info: {e}")))?;
    info.boot_time = boot_time;
    Ok(info)
}

async fn ensure_connected<'a>(
    worker_id: usize,
    pg_url: &str,
    mode: FeedMode,
    conn: &'a mut Option<Client>,
    runs_on_conn: &mut u64,
) -> &'a Client {
    if conn.as_ref().map(|c| c.is_closed()).unwrap_or(true) {
        *conn = None;
        *runs_on_conn = 0;
        loop {
            match connect_pg(pg_url).await {
                Ok(c) => {
                    if mode == FeedMode::Logical {
                        // If running --mode logical against a Gear 2 patched server,
                        // force watch_exec into logical mode (best-effort; ignored if non-SU).
                        let _ = c.simple_query("SET kyber.core_mode = 'logical'").await;
                    }
                    *conn = Some(c);
                    break;
                }
                Err(e) => {
                    eprintln!("[kyber-proxy] worker {worker_id} reconnect error: {e}");
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
    conn.as_ref().unwrap()
}

fn maybe_recycle(
    conn: &mut Option<Client>,
    runs_on_conn: &mut u64,
    recycle_after: u64,
    state: &CoordinatorState,
) {
    *runs_on_conn += 1;
    if recycle_after > 0 && *runs_on_conn >= recycle_after {
        // Drop this single Postgres backend connection; next job opens a fresh one.
        // Client connections and deduplicated query state are completely unaffected.
        *conn = None;
        *runs_on_conn = 0;
        state.stats.recycles.fetch_add(1, Ordering::Relaxed);
    }
}

fn format_exec_err(e: ExecError) -> String {
    match e {
        ExecError::Pg(pg) => format_pg_err(&pg),
        ExecError::Json(s) => s,
    }
}

async fn worker_loop(
    worker_id: usize,
    pg_url: String,
    recycle_after: u64,
    state: Arc<CoordinatorState>,
    feed: ChangeFeedHandle,
    queue: Arc<WorkQueue>,
) {
    let mut conn: Option<Client> = None;
    let mut runs_on_conn: u64 = 0;
    let mode = feed.mode();

    while let Some(work) = queue.pop().await {
        match work {
            Work::Priority(PriorityJob::WatchExec {
                query_id,
                key,
                reply,
            }) => {
                let mut res = {
                    let client = ensure_connected(
                        worker_id,
                        &pg_url,
                        mode,
                        &mut conn,
                        &mut runs_on_conn,
                    )
                    .await;
                    match run_watch_exec(client, query_id, &key).await {
                        Ok(r) => Ok(r),
                        Err(ExecError::Pg(_)) if client.is_closed() => {
                            conn = None;
                            runs_on_conn = 0;
                            let client = ensure_connected(
                                worker_id,
                                &pg_url,
                                mode,
                                &mut conn,
                                &mut runs_on_conn,
                            )
                            .await;
                            run_watch_exec(client, query_id, &key)
                                .await
                                .map_err(format_exec_err)
                        }
                        Err(e) => Err(format_exec_err(e)),
                    }
                };
                maybe_recycle(&mut conn, &mut runs_on_conn, recycle_after, &state);

                // Gear 1: register observer.c readset on the dedicated logical feed session
                // BEFORE returning the initial snapshot so zero commits are missed!
                if let Ok(ref exec_res) = res {
                    if let Some(ref rs) = exec_res.readset {
                        if let Err(e) = feed.set_readset(query_id, rs.clone()).await {
                            res = Err(e);
                        }
                    }
                }

                let _ = reply.send(res);
            }
            Work::Priority(PriorityJob::Unregister { query_id }) => {
                if mode == FeedMode::Logical {
                    // Logical cleanup already dispatched via feed.drop_readset(query_id).
                    continue;
                }
                let client =
                    ensure_connected(worker_id, &pg_url, mode, &mut conn, &mut runs_on_conn).await;
                if let Err(e) = client
                    .execute("SELECT kyber.watch_unregister($1::bigint)", &[&query_id])
                    .await
                {
                    eprintln!(
                        "[kyber-proxy] worker {worker_id} watch_unregister({query_id}) failed: {}",
                        format_pg_err(&e)
                    );
                    if client.is_closed() {
                        conn = None;
                        runs_on_conn = 0;
                    }
                }
            }
            Work::Priority(PriorityJob::CanSetRole { user, role, reply }) => {
                let res = {
                    let client = ensure_connected(
                        worker_id,
                        &pg_url,
                        mode,
                        &mut conn,
                        &mut runs_on_conn,
                    )
                    .await;
                    match run_can_set_role(client, &user, &role).await {
                        Ok(ok) => Ok(ok),
                        Err(ExecError::Pg(_)) if client.is_closed() => {
                            conn = None;
                            runs_on_conn = 0;
                            let client = ensure_connected(
                                worker_id,
                                &pg_url,
                                mode,
                                &mut conn,
                                &mut runs_on_conn,
                            )
                            .await;
                            run_can_set_role(client, &user, &role)
                                .await
                                .map_err(format_exec_err)
                        }
                        Err(e) => Err(format_exec_err(e)),
                    }
                };
                let _ = reply.send(res);
            }
            Work::Priority(PriorityJob::CoreInfo { reply }) => {
                let res = {
                    let client = ensure_connected(
                        worker_id,
                        &pg_url,
                        mode,
                        &mut conn,
                        &mut runs_on_conn,
                    )
                    .await;
                    match run_core_info(client).await {
                        Ok(info) => Ok(info),
                        Err(ExecError::Pg(_)) if client.is_closed() => {
                            conn = None;
                            runs_on_conn = 0;
                            let client = ensure_connected(
                                worker_id,
                                &pg_url,
                                mode,
                                &mut conn,
                                &mut runs_on_conn,
                            )
                            .await;
                            run_core_info(client).await.map_err(format_exec_err)
                        }
                        Err(e) => Err(format_exec_err(e)),
                    }
                };
                let _ = reply.send(res);
            }
            Work::Rerun(query_id) => {
                let run_epoch = state.epoch();

                let Some(key) = state.get_query_key(query_id) else {
                    continue;
                };
                let mut res = {
                    let client = ensure_connected(
                        worker_id,
                        &pg_url,
                        mode,
                        &mut conn,
                        &mut runs_on_conn,
                    )
                    .await;
                    match run_watch_exec(client, query_id, &key).await {
                        Ok(r) => Ok(r),
                        Err(ExecError::Pg(_)) if client.is_closed() => {
                            conn = None;
                            runs_on_conn = 0;
                            let client = ensure_connected(
                                worker_id,
                                &pg_url,
                                mode,
                                &mut conn,
                                &mut runs_on_conn,
                            )
                            .await;
                            run_watch_exec(client, query_id, &key)
                                .await
                                .map_err(format_exec_err)
                        }
                        Err(e) => Err(format_exec_err(e)),
                    }
                };
                maybe_recycle(&mut conn, &mut runs_on_conn, recycle_after, &state);

                // Gear 1: refresh readset on the dedicated logical feed session BEFORE completing rerun.
                if let Ok(ref exec_res) = res {
                    if let Some(ref rs) = exec_res.readset {
                        if let Err(e) = feed.set_readset(query_id, rs.clone()).await {
                            res = Err(e);
                        }
                    }
                }

                state.complete_rerun_for_epoch(query_id, run_epoch, res);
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
