use crate::diff::{compute_edits, hash_rows, ColumnDef, Row};
use crate::feed::FeedMode;
use crate::protocol::{ServerFrame, SharedDelta, StatsReply};
use serde::Deserialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};

/// Canonical deduplication key for a live query across all connected clients.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QueryKey {
    pub sql: String,
    pub params: Vec<Option<String>>,
    pub settings: Vec<String>,
    pub as_role: Option<String>,
}

/// JSON payload returned by `SELECT kyber.watch_exec(...)` (or synthesized by IVM).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct WatchExecResult {
    /// On the ring, the CSN read before the run's snapshot: every commit at or below it is one the rows show.
    pub csn: u64,
    #[serde(default)]
    pub locks: i32,
    pub cols: Vec<ColumnDef>,
    pub rows: Vec<Row>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub readset: Option<String>,
    /// A transaction the run did not show committed before its watch locks were in place: the rows are already stale.
    #[serde(default)]
    pub rerun: bool,
    /// Transactions the run did not show, still in progress when its watch locks were in place.
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

/// The transactions a run's snapshot did not show that may have written before its watch locks were in place,
/// as `kyber.watch_exec` reports them: those in progress when the snapshot was taken (`xip`) and those started
/// from its `xmax` until the locks were (`until`), all full xids. Their writes reached no lock, so a commit of
/// one reaches the query by its xid, in a ring frame flagged settle, as the worker's settle step takes it.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct SettleWindow {
    pub until: u64,
    pub xmax: u64,
    #[serde(default)]
    pub xip: Vec<u64>,
}

impl SettleWindow {
    /// Whether a commit of `xid`, a 32-bit xid as the ring reports it, is one the run did not show.
    pub fn covers(&self, xid: i64) -> bool {
        if xid <= 0 {
            return false;
        }
        let delta = (xid as u32).wrapping_sub(self.until as u32) as i32 as i64;
        let full = (self.until as i64 + delta) as u64;
        full < self.until && (full >= self.xmax || self.xip.contains(&full))
    }
}

/// A commit that dirtied a query, waiting to be named by the delivery of a run that shows it.
#[derive(Debug, Clone)]
struct PendingCommit {
    csn: u64,
    txid: Option<String>,
    /// It arrived while a run was in flight, which may not show it.
    during_run: bool,
}

/// Settle-flagged frames kept for the runs in flight: a commit a run's settle window covers can arrive before
/// the run returns its window. Past this many the oldest go, and a run that might have needed one runs again.
const SETTLE_LOG_CAP: usize = 65_536;

/// JSON payload returned by `SELECT kyber.core_info()`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct CoreInfo {
    #[serde(default)]
    pub core_hooks: bool,
    #[serde(default)]
    pub ring_enabled: bool,
    #[serde(default)]
    pub latest_csn: u64,
    #[serde(default)]
    pub write_pos: i64,
    /// `pg_postmaster_start_time()::text` from the same Postgres backend, used to detect server restarts.
    #[serde(default)]
    pub boot_time: Option<String>,
}

#[derive(Debug, Clone)]
pub enum InitStatus {
    Pending,
    Ready,
    Failed(String),
}

/// Snapshot handed back immediately to a subscriber upon attaching to a ready query.
#[derive(Debug, Clone)]
pub struct SubscribeSnapshot {
    pub sub_id: u64,
    pub query_id: i64,
    pub csn: u64,
    pub locks: i32,
    pub cols: Arc<Vec<ColumnDef>>,
    pub rows: Arc<Vec<Row>>,
}

/// Result of attempting to begin a subscription under fleet-wide deduplication.
pub enum SubscribePlan {
    /// Query was already initialized; subscriber is attached immediately with zero PG round-trips.
    Attached(SubscribeSnapshot),
    /// Another subscriber is already running the initial `watch_exec`; wait on the watch channel.
    WaitInit {
        query_id: i64,
        rx: watch::Receiver<InitStatus>,
    },
    /// This caller is the first subscriber for `key` and must run the initial `watch_exec`.
    RunInitial { query_id: i64 },
}

struct LiveQuery {
    query_id: i64,
    key: QueryKey,
    cols: Arc<Vec<ColumnDef>>,
    rows: Arc<Vec<Row>>,
    row_hashes: Vec<u64>,
    csn: u64,
    locks: i32,
    initialized: bool,
    init_tx: watch::Sender<InitStatus>,
    subscribers: HashMap<u64, mpsc::Sender<ServerFrame>>,
    /// If backed by Gear 2 Z-Set IVM, holds all watched leaf relation OIDs (1 for single table, N for partitions/joins).
    ivm_rel_oids: Vec<u32>,
    /// Whether this query should be re-registered on Z-Set IVM after an IVM session disconnect or Postgres restart.
    ivm_want: bool,
    /// Set when a commit invalidates this query.
    dirty: bool,
    /// Set while an executor worker is running `watch_exec` or `ivm_agg_sync` for this query.
    in_flight: bool,
    /// Earliest CSN that dirtied this query since it was last clean (0 when clean).
    dirty_since_csn: u64,
    /// The commits that dirtied it, each named by the first delivery whose run shows it.
    pending: Vec<PendingCommit>,
    /// Its last run's settle window, until the next run replaces it.
    settle: Option<SettleWindow>,
    /// Subscribers a delta could not be queued for: they take no more deltas until the whole state reaches them (`resync`).
    lagged: HashSet<u64>,
}

struct Inner {
    mode: FeedMode,
    by_key: HashMap<QueryKey, i64>,
    queries: HashMap<i64, LiveQuery>,
    sub_to_query: HashMap<u64, i64>,
    next_query_id: i64,
    next_sub_id: u64,
    latest_csn: u64,
    processed_csn: u64,
    /// Monotonic proxy-side epoch, bumped whenever Postgres restarts and resets its shared-memory CSN.
    epoch: u64,
    /// Last observed `pg_postmaster_start_time()::text` on the ring feed.
    boot_time: Option<String>,
    /// (csn, xid) of each settle-flagged frame, for runs still in flight (SETTLE_LOG_CAP).
    settle_log: VecDeque<(u64, i64)>,
    /// The highest CSN dropped from `settle_log`.
    settle_log_floor: u64,
    /// The queries holding a settle window.
    settling: HashSet<i64>,
}

/// What a finished run settles for its query: the pending commits it shows, and whether it must run again
/// (a pending commit it does not show, a commit it was told of by `rerun`, or one its settle window covers that
/// arrived while it ran), from which CSN on.
/// Whether a result's CSN is the position its rows show: a run on the ring, or a Z-Set view's sync.
fn exact_position(exec: &WatchExecResult) -> bool {
    matches!(exec.mode.as_deref(), Some("ring") | Some("ivm"))
}

fn settle_run(
    q: &mut LiveQuery,
    exec: &WatchExecResult,
    settle_log: &VecDeque<(u64, i64)>,
    settle_log_floor: u64,
) -> (Vec<PendingCommit>, Option<u64>) {
    // On the ring a run, or a Z-Set view, shows every commit at or below its CSN; elsewhere, every commit that arrived
    // before it was dispatched.
    let ring = exact_position(exec);
    let (shown, mut rest): (Vec<_>, Vec<_>) = std::mem::take(&mut q.pending)
        .into_iter()
        .partition(|p| if ring { p.csn <= exec.csn } else { !p.during_run });
    let missed = match exec.settle {
        Some(ref w) => {
            settle_log_floor > exec.csn
                || settle_log.iter().any(|&(csn, xid)| csn > exec.csn && w.covers(xid))
        }
        None => false,
    };
    q.settle = exec.settle.clone();
    let mut since = rest.iter().map(|p| p.csn).min();
    if exec.rerun || missed {
        // Such a commit was not shown, so it came after the run's CSN.
        since = Some(since.map_or(exec.csn + 1, |s| s.min(exec.csn + 1)));
    }
    // The next run starts after everything still pending.
    for p in &mut rest {
        p.during_run = false;
    }
    q.pending = rest;
    (shown, since)
}

pub struct StatsCounters {
    pub clients: AtomicU64,
    pub reruns: AtomicU64,
    pub recycles: AtomicU64,
    pub ring_polls: AtomicU64,
    pub hits_processed: AtomicU64,
    pub ivm_syncs: AtomicU64,
}

impl Default for StatsCounters {
    fn default() -> Self {
        Self {
            clients: AtomicU64::new(0),
            reruns: AtomicU64::new(0),
            recycles: AtomicU64::new(0),
            ring_polls: AtomicU64::new(0),
            hits_processed: AtomicU64::new(0),
            ivm_syncs: AtomicU64::new(0),
        }
    }
}

/// Out-of-postmaster coordinator state shared across TCP client tasks,
/// the change feed loop, and the parallel executor pool.
pub struct CoordinatorState {
    inner: Mutex<Inner>,
    pub stats: StatsCounters,
    /// `(epoch, processed_csn, all_clean)` for `SYNC` waiters.
    processed_tx: watch::Sender<(u64, u64, bool)>,
    rerun_tx: mpsc::UnboundedSender<i64>,
    me: Weak<CoordinatorState>,
}

impl CoordinatorState {
    pub fn new(rerun_tx: mpsc::UnboundedSender<i64>) -> Arc<Self> {
        let (processed_tx, _) = watch::channel((0u64, 0u64, true));
        Arc::new_cyclic(|me| Self {
            inner: Mutex::new(Inner {
                mode: FeedMode::Ring,
                by_key: HashMap::new(),
                queries: HashMap::new(),
                sub_to_query: HashMap::new(),
                next_query_id: 1,
                next_sub_id: 1,
                latest_csn: 0,
                processed_csn: 0,
                epoch: 0,
                boot_time: None,
                settle_log: VecDeque::new(),
                settle_log_floor: 0,
                settling: HashSet::new(),
            }),
            stats: StatsCounters::default(),
            processed_tx,
            rerun_tx,
            me: me.clone(),
        })
    }

    pub fn set_mode(&self, mode: FeedMode) {
        self.inner.lock().unwrap().mode = mode;
    }

    pub fn mode(&self) -> FeedMode {
        self.inner.lock().unwrap().mode
    }

    pub fn latest_csn(&self) -> u64 {
        self.inner.lock().unwrap().latest_csn
    }

    pub fn epoch(&self) -> u64 {
        self.inner.lock().unwrap().epoch
    }

    /// Initialize `latest_csn` and `processed_csn` after `kyber.core_enable(true)`.
    pub fn init_csn(&self, csn: u64) {
        let mut g = self.inner.lock().unwrap();
        if csn > g.latest_csn {
            g.latest_csn = csn;
        }
        if csn > g.processed_csn {
            g.processed_csn = csn;
        }
        self.recompute_processed_csn_locked(&mut g);
    }

    /// Handle ring feed initial connect or reconnect. Detects a Postgres restart / CSN epoch
    /// reset (via `pg_postmaster_start_time` change or `csn < latest_csn`), resets stale CSN,
    /// `pending`, and settle state so post-restart reruns converge cleanly without spin-looping,
    /// and dispatches reruns for every active query. Returns `true` if a restart/reset was detected.
    pub fn on_ring_connected(
        &self,
        csn: u64,
        boot_time: Option<&str>,
        is_reconnect: bool,
    ) -> bool {
        let mut to_dispatch = Vec::new();
        let restarted;
        {
            let mut g = self.inner.lock().unwrap();
            let boot_changed = boot_time.is_some()
                && g.boot_time.is_some()
                && boot_time != g.boot_time.as_deref();
            restarted = is_reconnect && (csn < g.latest_csn || boot_changed);
            if let Some(bt) = boot_time {
                g.boot_time = Some(bt.to_string());
            }

            if restarted {
                g.epoch += 1;
                g.latest_csn = csn;
                g.processed_csn = 0;
                g.settle_log.clear();
                g.settle_log_floor = 0;
                g.settling.clear();

                for q in g.queries.values_mut() {
                    q.csn = 0;
                    q.pending.clear();
                    q.settle = None;
                    q.dirty_since_csn = 0;
                    // Backend-local ivm_sql_views HTAB died with Postgres; keep ivm_want so rerun re-registers.
                    q.ivm_rel_oids.clear();
                    if q.initialized {
                        Self::mark_query_dirty(q, csn, None, &mut to_dispatch);
                    } else {
                        q.dirty = true;
                    }
                }
            } else {
                if csn > g.latest_csn {
                    g.latest_csn = csn;
                }
                if is_reconnect {
                    let cur_csn = g.latest_csn;
                    for q in g.queries.values_mut() {
                        if q.initialized {
                            Self::mark_query_dirty(q, cur_csn, None, &mut to_dispatch);
                        }
                    }
                } else if csn > g.processed_csn {
                    g.processed_csn = csn;
                }
            }
            self.recompute_processed_csn_locked(&mut g);
        }
        for qid in to_dispatch {
            let _ = self.rerun_tx.send(qid);
        }
        restarted
    }

    /// Resolve the `(target_epoch, target_csn)` a `SYNC` request must wait for given `core_info`.
    /// If Postgres has already restarted on a new boot time (or reset CSN) before the ring feed
    /// reconnected, require `epoch + 1` so `SYNC` never returns prematurely on pre-crash CSN.
    pub fn sync_target_for_core_info(&self, info: &CoreInfo) -> (u64, u64) {
        let g = self.inner.lock().unwrap();
        let boot_changed = info.boot_time.is_some()
            && g.boot_time.is_some()
            && info.boot_time != g.boot_time;
        if boot_changed || info.latest_csn < g.latest_csn {
            (g.epoch + 1, info.latest_csn)
        } else {
            (g.epoch, info.latest_csn)
        }
    }

    /// Subscribe to `(epoch, processed_csn, all_clean)` updates for `SYNC` waiters.
    pub fn processed_csn_receiver(&self) -> watch::Receiver<(u64, u64, bool)> {
        self.processed_tx.subscribe()
    }

    /// Look up the canonical `QueryKey` for a `query_id` (used by executor workers).
    pub fn get_query_key(&self, query_id: i64) -> Option<QueryKey> {
        let g = self.inner.lock().unwrap();
        g.queries.get(&query_id).map(|q| q.key.clone())
    }

    /// Mark a query as backed by Gear 2 Z-Set IVM watching `rel_oids`.
    /// Record the table OIDs watched by an IVM view. Returns `true` if the coordinator has
    /// already observed a commit past `reg_csn` (meaning a catch-up IVM sync is needed).
    pub fn mark_query_ivm(&self, query_id: i64, rel_oids: Vec<u32>, reg_csn: u64) -> bool {
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            q.ivm_rel_oids = rel_oids;
            q.ivm_want = true;
        }
        g.latest_csn > reg_csn
    }

    /// Clear the active IVM relation list on a query (e.g., on IVM session disconnect).
    /// Preserves `ivm_want` so a subsequent rerun after reconnect can re-register IVM.
    pub fn clear_query_ivm(&self, query_id: i64) -> bool {
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            let was = !q.ivm_rel_oids.is_empty();
            q.ivm_rel_oids.clear();
            was
        } else {
            false
        }
    }

    /// Permanently disable IVM re-registration for a query (e.g. `ivm_sql_register` reported unsupported).
    pub fn disable_query_ivm(&self, query_id: i64) {
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            q.ivm_rel_oids.clear();
            q.ivm_want = false;
        }
    }

    /// Return whether `query_id` should attempt IVM re-registration on its next rerun.
    pub fn wants_ivm(&self, query_id: i64) -> bool {
        let g = self.inner.lock().unwrap();
        g.queries
            .get(&query_id)
            .map(|q| q.ivm_want)
            .unwrap_or(false)
    }

    /// Return whether `query_id` is currently maintained via Z-Set IVM.
    pub fn is_query_ivm(&self, query_id: i64) -> bool {
        let g = self.inner.lock().unwrap();
        g.queries
            .get(&query_id)
            .map(|q| !q.ivm_rel_oids.is_empty())
            .unwrap_or(false)
    }

    /// Begin a subscription with fleet-wide deduplication.
    pub fn begin_subscribe(
        &self,
        key: QueryKey,
        client_tx: mpsc::Sender<ServerFrame>,
    ) -> SubscribePlan {
        let mut g = self.inner.lock().unwrap();

        if let Some(&qid) = g.by_key.get(&key) {
            let initialized = g.queries.get(&qid).map(|q| q.initialized).unwrap_or(false);
            if initialized {
                let sub_id = g.next_sub_id;
                g.next_sub_id += 1;
                let q = g.queries.get_mut(&qid).unwrap();
                q.subscribers.insert(sub_id, client_tx);
                let snap = SubscribeSnapshot {
                    sub_id,
                    query_id: qid,
                    csn: q.csn,
                    locks: q.locks,
                    cols: Arc::clone(&q.cols),
                    rows: Arc::clone(&q.rows),
                };
                g.sub_to_query.insert(sub_id, qid);
                return SubscribePlan::Attached(snap);
            } else if let Some(q) = g.queries.get(&qid) {
                return SubscribePlan::WaitInit {
                    query_id: qid,
                    rx: q.init_tx.subscribe(),
                };
            }
        }

        let qid = g.next_query_id;
        g.next_query_id += 1;
        let (init_tx, _) = watch::channel(InitStatus::Pending);

        g.by_key.insert(key.clone(), qid);
        g.queries.insert(
            qid,
            LiveQuery {
                query_id: qid,
                key,
                cols: Arc::new(Vec::new()),
                rows: Arc::new(Vec::new()),
                row_hashes: Vec::new(),
                csn: 0,
                locks: 0,
                initialized: false,
                init_tx,
                subscribers: HashMap::new(),
                ivm_rel_oids: Vec::new(),
                ivm_want: false,
                dirty: false,
                in_flight: false,
                dirty_since_csn: 0,
                pending: Vec::new(),
                settle: None,
                lagged: HashSet::new(),
            },
        );
        SubscribePlan::RunInitial { query_id: qid }
    }

    /// Complete the initial `watch_exec` for a newly created query and attach its first subscriber.
    pub fn finish_initial_subscribe(
        &self,
        query_id: i64,
        result: Result<WatchExecResult, String>,
        client_tx: mpsc::Sender<ServerFrame>,
    ) -> Result<SubscribeSnapshot, String> {
        let mut dispatch_rerun = false;
        let out = {
            let mut g = self.inner.lock().unwrap();
            match result {
                Ok(exec) => {
                    let sub_id = g.next_sub_id;
                    g.next_sub_id += 1;

                    let hashes = hash_rows(&exec.rows);
                    let inner = &mut *g;
                    let q = match inner.queries.get_mut(&query_id) {
                        Some(q) => q,
                        None => return Err("query removed during initialization".to_string()),
                    };
                    // The first state names no commit: what it shows is dropped, what it does not is run again for.
                    let (_shown, since) =
                        settle_run(q, &exec, &inner.settle_log, inner.settle_log_floor);
                    if q.settle.is_some() {
                        inner.settling.insert(query_id);
                    }
                    let cols = Arc::new(exec.cols);
                    let rows = Arc::new(exec.rows);
                    q.cols = Arc::clone(&cols);
                    q.rows = Arc::clone(&rows);
                    q.row_hashes = hashes;
                    q.csn = exec.csn;
                    q.locks = exec.locks;
                    q.initialized = true;
                    q.subscribers.insert(sub_id, client_tx);
                    q.init_tx.send_replace(InitStatus::Ready);

                    // A commit the run did not show (on Gear 1, one logical_set's report_recent
                    // found) dirtied it while it ran: run again at once.
                    q.dirty = false;
                    if let Some(since) = since {
                        q.in_flight = true;
                        q.dirty_since_csn = since;
                        dispatch_rerun = true;
                    } else {
                        q.dirty_since_csn = 0;
                    }

                    g.sub_to_query.insert(sub_id, query_id);
                    if exec.csn > g.latest_csn {
                        g.latest_csn = exec.csn;
                    }
                    self.recompute_processed_csn_locked(&mut g);

                    Ok(SubscribeSnapshot {
                        sub_id,
                        query_id,
                        csn: exec.csn,
                        locks: exec.locks,
                        cols,
                        rows,
                    })
                }
                Err(msg) => {
                    if let Some(q) = g.queries.remove(&query_id) {
                        g.by_key.remove(&q.key);
                        g.settling.remove(&query_id);
                        q.init_tx.send_replace(InitStatus::Failed(msg.clone()));
                    }
                    self.recompute_processed_csn_locked(&mut g);
                    Err(msg)
                }
            }
        };

        if dispatch_rerun {
            let _ = self.rerun_tx.send(query_id);
        }
        out
    }

    /// Attach a subscriber that waited on an in-flight initialization.
    pub fn attach_after_wait(
        &self,
        query_id: i64,
        client_tx: mpsc::Sender<ServerFrame>,
    ) -> Option<SubscribeSnapshot> {
        let mut g = self.inner.lock().unwrap();
        let sub_id = {
            let q = g.queries.get(&query_id)?;
            if !q.initialized {
                return None;
            }
            let id = g.next_sub_id;
            g.next_sub_id += 1;
            id
        };
        let q = g.queries.get_mut(&query_id)?;
        q.subscribers.insert(sub_id, client_tx);
        let snap = SubscribeSnapshot {
            sub_id,
            query_id,
            csn: q.csn,
            locks: q.locks,
            cols: Arc::clone(&q.cols),
            rows: Arc::clone(&q.rows),
        };
        g.sub_to_query.insert(sub_id, query_id);
        Some(snap)
    }

    /// Remove a subscription. If it was the last subscriber on its canonical
    /// `LiveQuery`, removes the query and returns `Some(query_id)` so the caller
    /// can issue `kyber.watch_unregister(query_id)` / `kyber.logical_drop(query_id)`.
    pub fn unsubscribe(&self, sub_id: u64) -> Option<i64> {
        let mut g = self.inner.lock().unwrap();
        let qid = g.sub_to_query.remove(&sub_id)?;
        let should_remove = if let Some(q) = g.queries.get_mut(&qid) {
            q.subscribers.remove(&sub_id);
            q.lagged.remove(&sub_id);
            q.subscribers.is_empty()
        } else {
            false
        };
        if should_remove {
            if let Some(q) = g.queries.remove(&qid) {
                g.by_key.remove(&q.key);
                g.settling.remove(&qid);
            }
            self.recompute_processed_csn_locked(&mut g);
            return Some(qid);
        }
        None
    }

    /// Process a committed frame from `kyber.ring_poll` or `kyber.logical_poll`.
    pub fn handle_ring_frame(
        &self,
        csn: u64,
        xid: i64,
        invalidate_all: bool,
        hit_ids: &[i64],
    ) {
        self.handle_ring_frame_with_rels(csn, xid, invalidate_all, hit_ids, &[], false);
    }

    /// Process a committed frame including `changed_rels` OIDs (for Gear 2 IVM queries). `settle` is the
    /// frame's settle flag: its xid may be one a run's snapshot did not show and its watch locks missed.
    pub fn handle_ring_frame_with_rels(
        &self,
        csn: u64,
        xid: i64,
        invalidate_all: bool,
        hit_ids: &[i64],
        changed_rels: &[u32],
        settle: bool,
    ) {
        let mut to_dispatch: Vec<i64> = Vec::new();
        let xid_str = if xid > 0 { Some(xid.to_string()) } else { None };
        let mut hit_count: u64 = 0;

        {
            let mut g = self.inner.lock().unwrap();
            if csn > g.latest_csn {
                g.latest_csn = csn;
            }

            if invalidate_all {
                for q in g.queries.values_mut() {
                    hit_count += 1;
                    Self::mark_query_dirty(q, csn, xid_str.as_deref(), &mut to_dispatch);
                }
            } else {
                let mut touched: HashSet<i64> = HashSet::new();
                for &qid in hit_ids {
                    if touched.insert(qid) {
                        if let Some(q) = g.queries.get_mut(&qid) {
                            hit_count += 1;
                            Self::mark_query_dirty(q, csn, xid_str.as_deref(), &mut to_dispatch);
                        }
                    }
                }
                if !changed_rels.is_empty() {
                    for q in g.queries.values_mut() {
                        if touched.contains(&q.query_id) {
                            continue;
                        }
                        if !q.ivm_rel_oids.is_empty()
                            && q.ivm_rel_oids
                                .iter()
                                .any(|&oid| oid == 0 || changed_rels.contains(&oid))
                        {
                            touched.insert(q.query_id);
                            hit_count += 1;
                            Self::mark_query_dirty(
                                q,
                                csn,
                                xid_str.as_deref(),
                                &mut to_dispatch,
                            );
                        }
                    }
                }
                if settle && xid > 0 {
                    let inner = &mut *g;
                    for qid in inner.settling.iter() {
                        if touched.contains(qid) {
                            continue;
                        }
                        if let Some(q) = inner.queries.get_mut(qid) {
                            if q.settle.as_ref().is_some_and(|w| w.covers(xid)) {
                                hit_count += 1;
                                Self::mark_query_dirty(q, csn, xid_str.as_deref(), &mut to_dispatch);
                            }
                        }
                    }
                }
            }
            if settle && xid > 0 {
                g.settle_log.push_back((csn, xid));
                if g.settle_log.len() > SETTLE_LOG_CAP {
                    if let Some((dropped, _)) = g.settle_log.pop_front() {
                        g.settle_log_floor = g.settle_log_floor.max(dropped);
                    }
                }
            }

            self.recompute_processed_csn_locked(&mut g);
        }

        if hit_count > 0 {
            self.stats
                .hits_processed
                .fetch_add(hit_count, Ordering::Relaxed);
        }
        for qid in to_dispatch {
            let _ = self.rerun_tx.send(qid);
        }
    }

    /// Mark every active query dirty (used after a change-feed reconnect).
    pub fn invalidate_all_queries(&self) {
        let mut to_dispatch = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            let csn = g.latest_csn;
            for q in g.queries.values_mut() {
                if q.initialized {
                    Self::mark_query_dirty(q, csn, None, &mut to_dispatch);
                }
            }
        }
        for qid in to_dispatch {
            let _ = self.rerun_tx.send(qid);
        }
    }

    fn mark_query_dirty(
        q: &mut LiveQuery,
        csn: u64,
        xid: Option<&str>,
        to_dispatch: &mut Vec<i64>,
    ) {
        if !q.dirty && !q.in_flight {
            q.dirty_since_csn = csn;
        } else if q.dirty_since_csn == 0 || (csn > 0 && csn < q.dirty_since_csn) {
            q.dirty_since_csn = csn;
        }
        let during_run = q.in_flight || !q.initialized;
        let same = q
            .pending
            .last()
            .is_some_and(|p| p.csn == csn && p.txid.as_deref() == xid);
        if !same {
            q.pending.push(PendingCommit {
                csn,
                txid: xid.map(str::to_string),
                during_run,
            });
        }
        if !q.initialized || q.in_flight {
            // If still initializing, finish_initial_subscribe will dispatch the catch-up rerun.
            q.dirty = true;
        } else {
            q.dirty = false;
            q.in_flight = true;
            to_dispatch.push(q.query_id);
        }
    }

    /// Apply a completed rerun from the executor pool or IVM runner:
    /// - Computes schema change or minimal Kyber edits against previous rows
    /// - Fans out `ServerFrame::Delta` (zero-copy `SharedDelta`) to all subscribers
    /// - Re-enqueues if a newer commit dirtied the query past `exec.csn`
    /// - Advances `processed_csn` and wakes `SYNC` waiters
    pub fn complete_rerun(&self, query_id: i64, result: Result<WatchExecResult, String>) {
        self.complete_rerun_for_epoch(query_id, self.epoch(), result);
    }

    /// Apply a completed rerun started in `run_epoch`. If Postgres restarted and bumped the
    /// epoch while the rerun was in flight, discard its stale CSN/rows and re-enqueue cleanly
    /// in the new epoch so pre-crash CSNs never contaminate post-restart state.
    pub fn complete_rerun_for_epoch(
        &self,
        query_id: i64,
        run_epoch: u64,
        result: Result<WatchExecResult, String>,
    ) {
        self.stats.reruns.fetch_add(1, Ordering::Relaxed);

        let mut re_enqueue = false;
        let mut lagging: Vec<(u64, mpsc::Sender<ServerFrame>)> = Vec::new();
        let mut errors: Vec<(mpsc::Sender<ServerFrame>, ServerFrame)> = Vec::new();

        {
            let mut g = self.inner.lock().unwrap();
            if run_epoch != g.epoch {
                if let Some(q) = g.queries.get_mut(&query_id) {
                    if q.dirty || !q.pending.is_empty() {
                        q.dirty = false;
                        q.in_flight = true;
                        re_enqueue = true;
                    } else {
                        q.in_flight = false;
                        q.dirty_since_csn = 0;
                    }
                }
                self.recompute_processed_csn_locked(&mut g);
                drop(g);
                if re_enqueue {
                    let _ = self.rerun_tx.send(query_id);
                }
                return;
            }
            let inner = &mut *g;
            let q = match inner.queries.get_mut(&query_id) {
                Some(q) => q,
                None => {
                    self.recompute_processed_csn_locked(&mut g);
                    return;
                }
            };

            match result {
                Ok(exec) => {
                    let new_hashes = hash_rows(&exec.rows);
                    let schema_changed = *q.cols != exec.cols;
                    // A delivery names the commits its rows show and is labeled with no later position.
                    let (shown, since) =
                        settle_run(q, &exec, &inner.settle_log, inner.settle_log_floor);
                    if q.settle.is_some() {
                        inner.settling.insert(query_id);
                    } else {
                        inner.settling.remove(&query_id);
                    }
                    let mut txids: Vec<String> = Vec::new();
                    for t in shown.iter().filter_map(|p| p.txid.as_ref()) {
                        if !txids.contains(t) {
                            txids.push(t.clone());
                        }
                    }
                    let delivery_csn = if exact_position(&exec) {
                        exec.csn.max(q.csn)
                    } else {
                        let named = shown.iter().map(|p| p.csn).max().unwrap_or(0);
                        exec.csn.max(q.csn).max(named)
                    };

                    let shared_delta = if schema_changed {
                        Some(SharedDelta::from_schema_change(
                            delivery_csn,
                            &txids,
                            &exec.cols,
                            &exec.rows,
                        ))
                    } else {
                        let edits = compute_edits(&q.rows, &q.row_hashes, &exec.rows, &new_hashes);
                        if edits.is_empty() {
                            None
                        } else {
                            Some(SharedDelta::from_edits(delivery_csn, &txids, &edits))
                        }
                    };

                    q.cols = Arc::new(exec.cols);
                    q.rows = Arc::new(exec.rows);
                    q.row_hashes = new_hashes;
                    q.csn = delivery_csn;
                    q.locks = exec.locks;

                    // Queued under the lock, so each subscriber's deltas are in the order of the states they lead
                    // to. One whose queue is full misses this delta, so it takes no later one until the whole
                    // state reaches it. A closed queue is its connection ending, whose cleanup unsubscribes.
                    if let Some(shared) = shared_delta {
                        for (&sub_id, tx) in &q.subscribers {
                            if q.lagged.contains(&sub_id) {
                                continue;
                            }
                            let frame = ServerFrame::Delta {
                                sub_id,
                                shared: shared.clone(),
                            };
                            if let Err(TrySendError::Full(_)) = tx.try_send(frame) {
                                lagging.push((sub_id, tx.clone()));
                            }
                        }
                        for (sub_id, _) in &lagging {
                            q.lagged.insert(*sub_id);
                        }
                    }

                    // A commit the run did not show dirtied it: run again.
                    q.dirty = false;
                    if let Some(since) = since {
                        q.in_flight = true;
                        q.dirty_since_csn = since;
                        re_enqueue = true;
                    } else {
                        q.in_flight = false;
                        q.dirty_since_csn = 0;
                    }

                    if delivery_csn > inner.latest_csn {
                        inner.latest_csn = delivery_csn;
                    }
                }
                Err(msg) => {
                    // Query failed on rerun (e.g. table dropped or permissions revoked):
                    // deliver ERROR to subscribers and mark clean so SYNC cannot hang forever.
                    q.dirty = false;
                    q.in_flight = false;
                    q.dirty_since_csn = 0;
                    q.pending.clear();
                    q.settle = None;
                    inner.settling.remove(&query_id);
                    for (&sub_id, tx) in &q.subscribers {
                        let frame = ServerFrame::Error(crate::protocol::ErrorReply {
                            req_id: None,
                            sub_id: Some(sub_id),
                            message: msg.clone(),
                        });
                        if let Err(TrySendError::Full(frame)) = tx.try_send(frame) {
                            errors.push((tx.clone(), frame));
                        }
                    }
                }
            }

            self.recompute_processed_csn_locked(&mut g);
        }

        // What a full queue could not take now, it takes once it has room.
        if let Some(me) = self.me.upgrade() {
            for (sub_id, tx) in lagging {
                tokio::spawn(Arc::clone(&me).resync(query_id, sub_id, tx));
            }
        }
        for (tx, frame) in errors {
            tokio::spawn(async move {
                let _ = tx.send(frame).await;
            });
        }

        if re_enqueue {
            let _ = self.rerun_tx.send(query_id);
        }
    }

    /// A lagged subscriber's whole state, as a delta of all its rows, once its queue has room: the query's state
    /// when it is sent, which the deltas queued after it lead on from.
    async fn resync(self: Arc<Self>, query_id: i64, sub_id: u64, tx: mpsc::Sender<ServerFrame>) {
        let Ok(permit) = tx.reserve().await else {
            return;
        };
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            if q.lagged.remove(&sub_id) && q.subscribers.contains_key(&sub_id) {
                let shared = SharedDelta::from_schema_change(q.csn, &[], &q.cols, &q.rows);
                permit.send(ServerFrame::Delta { sub_id, shared });
            }
        }
    }

    fn recompute_processed_csn_locked(&self, g: &mut Inner) {
        let mut any_dirty = false;
        let mut min_dirty: Option<u64> = None;
        for q in g.queries.values() {
            if q.dirty || q.in_flight {
                any_dirty = true;
                min_dirty = Some(match min_dirty {
                    Some(m) => m.min(q.dirty_since_csn),
                    None => q.dirty_since_csn,
                });
            }
        }

        let target = match min_dirty {
            None => g.latest_csn,
            Some(m) => m.saturating_sub(1),
        };

        if target > g.processed_csn {
            g.processed_csn = target;
        }
        let next = (g.epoch, g.processed_csn, !any_dirty);
        if *self.processed_tx.borrow() != next {
            self.processed_tx.send_replace(next);
        }
    }

    pub fn snapshot_stats(&self) -> StatsReply {
        let g = self.inner.lock().unwrap();
        StatsReply {
            mode: g.mode.as_str().to_string(),
            clients: self.stats.clients.load(Ordering::Relaxed),
            queries: g.queries.len() as u64,
            subscriptions: g.sub_to_query.len() as u64,
            reruns: self.stats.reruns.load(Ordering::Relaxed),
            recycles: self.stats.recycles.load(Ordering::Relaxed),
            latest_csn: g.latest_csn,
            processed_csn: g.processed_csn,
            ring_polls: self.stats.ring_polls.load(Ordering::Relaxed),
            hits_processed: self.stats.hits_processed.load(Ordering::Relaxed),
            ivm_syncs: self.stats.ivm_syncs.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_key(sql: &str) -> QueryKey {
        QueryKey {
            sql: sql.to_string(),
            params: vec![],
            settings: vec![],
            as_role: None,
        }
    }

    fn sample_result(csn: u64, rows: Vec<Row>) -> WatchExecResult {
        WatchExecResult {
            csn,
            locks: 2,
            cols: vec![("id".to_string(), 23)],
            rows,
            ..Default::default()
        }
    }

    #[test]
    fn fleet_wide_deduplication_and_unsubscribe_cleanup() {
        let (rerun_tx, _rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        let key = sample_key("SELECT id FROM items ORDER BY id");

        let (tx1, _rx1) = mpsc::channel(16);
        let (tx2, _rx2) = mpsc::channel(16);
        let (tx3, _rx3) = mpsc::channel(16);

        // First subscriber triggers initial run.
        let qid = match state.begin_subscribe(key.clone(), tx1.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!("expected RunInitial"),
        };

        // Concurrent second subscriber waits on init instead of duplicating query.
        match state.begin_subscribe(key.clone(), tx2.clone()) {
            SubscribePlan::WaitInit { query_id, .. } => assert_eq!(query_id, qid),
            _ => panic!("expected WaitInit"),
        }

        // Complete initial exec.
        let snap1 = state
            .finish_initial_subscribe(
                qid,
                Ok(sample_result(10, vec![vec![Some("1".into())]])),
                tx1,
            )
            .unwrap();
        assert_eq!(snap1.query_id, qid);
        assert_eq!(snap1.csn, 10);

        // Waiting subscriber attaches cleanly.
        let snap2 = state.attach_after_wait(qid, tx2).unwrap();
        assert_eq!(snap2.query_id, qid);
        assert_ne!(snap1.sub_id, snap2.sub_id);

        // Third subscriber attaches immediately (zero PG round-trips).
        let snap3 = match state.begin_subscribe(key.clone(), tx3) {
            SubscribePlan::Attached(s) => s,
            _ => panic!("expected Attached"),
        };
        assert_eq!(snap3.query_id, qid);

        let stats = state.snapshot_stats();
        assert_eq!(stats.queries, 1);
        assert_eq!(stats.subscriptions, 3);
        assert_eq!(stats.mode, "ring");

        // Unsubscribing first two leaves canonical query alive.
        assert_eq!(state.unsubscribe(snap1.sub_id), None);
        assert_eq!(state.unsubscribe(snap2.sub_id), None);
        assert_eq!(state.snapshot_stats().queries, 1);

        // Unsubscribing last returns query_id for watch_unregister.
        assert_eq!(state.unsubscribe(snap3.sub_id), Some(qid));
        assert_eq!(state.snapshot_stats().queries, 0);
        assert_eq!(state.snapshot_stats().subscriptions, 0);
    }

    #[test]
    fn dirty_coalescing_delta_fanout_and_processed_csn() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);

        let (tx1, mut rx1) = mpsc::channel(16);
        let (tx2, mut rx2) = mpsc::channel(16);

        let q1 = match state.begin_subscribe(sample_key("SELECT 1"), tx1.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        state
            .finish_initial_subscribe(q1, Ok(sample_result(5, vec![vec![Some("a".into())]])), tx1)
            .unwrap();

        let q2 = match state.begin_subscribe(sample_key("SELECT 2"), tx2.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        state
            .finish_initial_subscribe(q2, Ok(sample_result(5, vec![vec![Some("x".into())]])), tx2)
            .unwrap();

        // Commit CSN=10 hits q1; Commit CSN=12 hits q2.
        state.handle_ring_frame(10, 1001, false, &[q1]);
        state.handle_ring_frame(12, 1002, false, &[q2]);

        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        assert_eq!(rerun_rx.try_recv().unwrap(), q2);
        // Neither finished yet: processed_csn must stay below 10 (at 9).
        assert_eq!(state.snapshot_stats().processed_csn, 9);

        // While q1 is in flight, commit CSN=13 also hits q1 -> coalesced, not double-dispatched.
        state.handle_ring_frame(13, 1003, false, &[q1]);
        assert!(rerun_rx.try_recv().is_err());

        // q1 completes at snapshot CSN=11 (< pending 13) -> delivers delta AND re-enqueues q1!
        state.complete_rerun(
            q1,
            Ok(sample_result(
                11,
                vec![vec![Some("a".into())], vec![Some("b".into())]],
            )),
        );
        assert!(matches!(rx1.try_recv().unwrap(), ServerFrame::Delta { .. }));
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        // q2 is still in flight since CSN 12 -> processed_csn advances to 11!
        assert_eq!(state.snapshot_stats().processed_csn, 11);

        // q2 finishes at CSN=13 with unchanged rows -> no delta sent to rx2.
        state.complete_rerun(q2, Ok(sample_result(13, vec![vec![Some("x".into())]])));
        assert!(rx2.try_recv().is_err());
        // q1 is still re-running for CSN 13 -> processed_csn advances to 12.
        assert_eq!(state.snapshot_stats().processed_csn, 12);

        // q1 finishes its re-run at CSN=13 -> all clean, processed_csn reaches 13!
        state.complete_rerun(
            q1,
            Ok(sample_result(
                13,
                vec![vec![Some("a".into())], vec![Some("b".into())]],
            )),
        );
        assert_eq!(state.snapshot_stats().processed_csn, 13);
    }

    fn ring_result(csn: u64, rows: Vec<Row>) -> WatchExecResult {
        WatchExecResult {
            mode: Some("ring".to_string()),
            ..sample_result(csn, rows)
        }
    }

    fn delta_of(frame: ServerFrame) -> serde_json::Value {
        match frame {
            ServerFrame::Delta { sub_id, shared } => {
                serde_json::from_slice(&shared.encode_for_sub(sub_id)).unwrap()
            }
            _ => panic!("expected a delta"),
        }
    }

    fn ring_query(state: &CoordinatorState, tx: mpsc::Sender<ServerFrame>, csn: u64) -> i64 {
        let q = match state.begin_subscribe(sample_key("SELECT id FROM t"), tx.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        state
            .finish_initial_subscribe(q, Ok(ring_result(csn, vec![])), tx)
            .unwrap();
        q
    }

    #[test]
    fn a_delivery_names_only_the_commits_its_run_shows() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);
        let (tx, mut rx) = mpsc::channel(16);
        let q = ring_query(&state, tx, 5);

        // CSN 6 dispatches a run; CSN 8 arrives while it runs, and the run's position is 7.
        state.handle_ring_frame(6, 600, false, &[q]);
        assert_eq!(rerun_rx.try_recv().unwrap(), q);
        state.handle_ring_frame(8, 800, false, &[q]);
        state.complete_rerun(q, Ok(ring_result(7, vec![vec![Some("1".into())]])));
        let d = delta_of(rx.try_recv().unwrap());
        assert_eq!(d["csn"], 7, "labeled with the run's own position, not a later commit's");
        assert_eq!(d["txids"], serde_json::json!(["600"]));
        assert_eq!(rerun_rx.try_recv().unwrap(), q, "CSN 8 is not shown, so it runs again");
        assert_eq!(state.snapshot_stats().processed_csn, 7);

        state.complete_rerun(q, Ok(ring_result(8, vec![vec![Some("1".into())], vec![Some("2".into())]])));
        let d = delta_of(rx.try_recv().unwrap());
        assert_eq!(d["csn"], 8);
        assert_eq!(d["txids"], serde_json::json!(["800"]));
        assert!(rerun_rx.try_recv().is_err());
        assert_eq!(state.snapshot_stats().processed_csn, 8);
    }

    #[test]
    fn a_z_set_views_sync_names_only_the_commits_at_its_csn() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);
        let (tx, mut rx) = mpsc::channel(16);
        let q = ring_query(&state, tx, 5);
        let ivm_result = |csn, rows| WatchExecResult {
            mode: Some("ivm".to_string()),
            ..sample_result(csn, rows)
        };

        // CSNs 7 and 8 arrive while the sync for CSN 6 runs, and the view's own CSN is 7: it has 7, and 8 is still to come.
        state.handle_ring_frame(6, 600, false, &[q]);
        assert_eq!(rerun_rx.try_recv().unwrap(), q);
        state.handle_ring_frame(7, 700, false, &[q]);
        state.handle_ring_frame(8, 800, false, &[q]);
        state.complete_rerun(q, Ok(ivm_result(7, vec![vec![Some("1".into())]])));
        let d = delta_of(rx.try_recv().unwrap());
        assert_eq!(d["csn"], 7);
        assert_eq!(d["txids"], serde_json::json!(["600", "700"]), "the view's CSN says it shows 7, which arrived during the sync");
        assert_eq!(rerun_rx.try_recv().unwrap(), q, "CSN 8 is not in the view, so it syncs again");
    }

    #[test]
    fn a_run_told_of_a_missed_commit_runs_again() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);
        let (tx, _rx) = mpsc::channel(16);
        let q = match state.begin_subscribe(sample_key("SELECT 1"), tx.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        state
            .finish_initial_subscribe(q, Ok(WatchExecResult { rerun: true, ..ring_result(5, vec![]) }), tx)
            .unwrap();
        assert_eq!(rerun_rx.try_recv().unwrap(), q);
        assert_eq!(state.snapshot_stats().processed_csn, 5);
    }

    #[test]
    fn a_settle_window_catches_a_commit_its_locks_missed() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);
        let (tx, _rx) = mpsc::channel(16);
        let q = match state.begin_subscribe(sample_key("SELECT 1"), tx.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        let window = SettleWindow { until: 110, xmax: 105, xip: vec![101] };
        // xid 101 commits while the first run is still in flight, with no hit.
        state.handle_ring_frame_with_rels(6, 101, false, &[], &[], true);
        state
            .finish_initial_subscribe(
                q,
                Ok(WatchExecResult { settle: Some(window.clone()), ..ring_result(5, vec![]) }),
                tx,
            )
            .unwrap();
        assert_eq!(rerun_rx.try_recv().unwrap(), q, "a covered commit that arrived during the run");
        state.complete_rerun(
            q,
            Ok(WatchExecResult { settle: Some(window), ..ring_result(6, vec![]) }),
        );
        assert!(rerun_rx.try_recv().is_err());

        // After: a shown xid (102, below xmax and not in progress), one past the window (110), and one in it (107).
        state.handle_ring_frame_with_rels(7, 102, false, &[], &[], true);
        state.handle_ring_frame_with_rels(8, 110, false, &[], &[], true);
        assert!(rerun_rx.try_recv().is_err());
        state.handle_ring_frame_with_rels(9, 107, false, &[], &[], true);
        assert_eq!(rerun_rx.try_recv().unwrap(), q);
        assert_eq!(state.snapshot_stats().processed_csn, 8);
    }

    #[tokio::test]
    async fn a_subscriber_whose_queue_is_full_takes_the_whole_state_once_it_has_room() {
        let (rerun_tx, _rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(5);
        let (tx, mut rx) = mpsc::channel(1);
        let q = ring_query(&state, tx, 5);
        let rows = |n: usize| (1..=n).map(|i| vec![Some(i.to_string())]).collect::<Vec<Row>>();

        // The first delta fills the queue; the second and third cannot be queued.
        for (csn, n) in [(6u64, 1usize), (7, 2), (8, 3)] {
            state.handle_ring_frame(csn, csn as i64 * 100, false, &[q]);
            state.complete_rerun(q, Ok(ring_result(csn, rows(n))));
        }
        let first = delta_of(rx.recv().await.unwrap());
        assert_eq!(first["csn"], 6);
        assert!(first["edits"].is_array());
        let whole = delta_of(rx.recv().await.unwrap());
        assert_eq!(whole["csn"], 8, "the state when it is sent, not a delta from one the subscriber never saw");
        assert_eq!(whole["rows"], serde_json::json!([["1"], ["2"], ["3"]]));

        // Deltas resume from there.
        state.handle_ring_frame(9, 900, false, &[q]);
        state.complete_rerun(q, Ok(ring_result(9, rows(4))));
        let next = delta_of(rx.recv().await.unwrap());
        assert_eq!(next["csn"], 9);
        assert_eq!(next["edits"], serde_json::json!([["a", 3, ["4"]]]));
    }

    #[test]
    fn a_settle_window_reads_xids_across_wraparound() {
        let base: u64 = (3u64 << 32) + 10;
        let w = SettleWindow { until: base, xmax: base - 20, xip: vec![] };
        let xid = |full: u64| (full as u32) as i64;
        assert!(w.covers(xid(base - 15)));
        assert!(w.covers(xid(base - 1)));
        assert!(!w.covers(xid(base)));
        assert!(!w.covers(xid(base - 21)));
        assert!(!w.covers(0));
    }

    #[test]
    fn ivm_changed_rels_and_hit_during_init_catchup() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        state.init_csn(1);

        let (tx1, _rx1) = mpsc::channel(16);
        let q1 = match state.begin_subscribe(sample_key("SELECT COUNT(*) FROM orders"), tx1.clone())
        {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };

        // Simulate Gear 1 logical_set report_recent() hitting q1 BEFORE finish_initial_subscribe!
        state.handle_ring_frame(2, 0, false, &[q1]);
        assert!(rerun_rx.try_recv().is_err()); // waits until initialized

        state.mark_query_ivm(q1, vec![16384], 0);
        state
            .finish_initial_subscribe(q1, Ok(sample_result(1, vec![vec![Some("0".into())]])), tx1)
            .unwrap();
        // Catch-up rerun must be dispatched immediately upon initialization!
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        assert_eq!(state.snapshot_stats().processed_csn, 1);

        // Complete catch-up rerun
        state.complete_rerun(q1, Ok(sample_result(2, vec![vec![Some("1".into())]])));
        assert_eq!(state.snapshot_stats().processed_csn, 2);

        // Commit touching unrelated rel OID 99999 must NOT dirty IVM query q1
        state.handle_ring_frame_with_rels(3, 2001, false, &[], &[99999], false);
        assert!(rerun_rx.try_recv().is_err());
        assert_eq!(state.snapshot_stats().processed_csn, 3);

        // Commit touching watched rel OID 16384 MUST dirty IVM query q1!
        state.handle_ring_frame_with_rels(4, 2002, false, &[], &[16384], false);
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        assert_eq!(state.snapshot_stats().processed_csn, 3);
    }

    #[test]
    fn postgres_restart_resets_csn_without_spin_loop_and_keeps_sync_linearizable() {
        let (rerun_tx, mut rerun_rx) = mpsc::unbounded_channel();
        let state = CoordinatorState::new(rerun_tx);
        assert!(!state.on_ring_connected(0, Some("2026-01-01 00:00:00+00"), false));

        let (tx1, _rx1) = mpsc::channel(16);
        let (tx2, _rx2) = mpsc::channel(16);
        let q1 = ring_query(&state, tx1, 0);
        let q2 = match state.begin_subscribe(sample_key("SELECT sum(v) FROM t"), tx2.clone()) {
            SubscribePlan::RunInitial { query_id } => query_id,
            _ => panic!(),
        };
        state.mark_query_ivm(q2, vec![16384], 0);
        state
            .finish_initial_subscribe(
                q2,
                Ok(WatchExecResult {
                    mode: Some("ivm".to_string()),
                    ..sample_result(0, vec![vec![Some("10".into())]])
                }),
                tx2,
            )
            .unwrap();

        // Advance pre-crash CSN to 23.
        state.handle_ring_frame(23, 2300, false, &[q1]);
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        let pre_crash_epoch = state.epoch();
        assert_eq!(pre_crash_epoch, 0);

        // Before the feed reconnects, core_info() already sees the restarted postmaster (T2, csn=1):
        // SYNC must require epoch + 1 rather than returning immediately on pre-crash processed_csn.
        let post_restart_info = CoreInfo {
            core_hooks: true,
            ring_enabled: true,
            latest_csn: 1,
            write_pos: 128,
            boot_time: Some("2026-01-01 00:05:00+00".to_string()),
        };
        assert_eq!(
            state.sync_target_for_core_info(&post_restart_info),
            (1, 1),
            "SYNC must wait for the new epoch when Postgres restarted"
        );

        // Feed reconnects to restarted Postgres at csn=0: epoch bumps to 1, IVM OIDs cleared
        // (preserving wants_ivm), q2 is dispatched immediately, and q1 (still in_flight from
        // pre-crash epoch 0) is marked dirty for re-dispatch once its stale run finishes.
        assert!(state.on_ring_connected(0, Some("2026-01-01 00:05:00+00"), true));
        assert_eq!(state.epoch(), 1);
        assert!(!state.is_query_ivm(q2));
        assert!(state.wants_ivm(q2));
        assert_eq!(rerun_rx.try_recv().unwrap(), q2);
        assert!(rerun_rx.try_recv().is_err());

        // Stale pre-crash rerun for q1 (epoch 0, csn 23) finishes late: must NOT pollute CSN
        // with 23 and must re-enqueue q1 cleanly in epoch 1.
        state.complete_rerun_for_epoch(
            q1,
            pre_crash_epoch,
            Ok(ring_result(23, vec![vec![Some("stale".into())]])),
        );
        assert_eq!(state.snapshot_stats().latest_csn, 0);
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);

        // Both queries complete in epoch 1 at csn=0: must settle cleanly with ZERO spin-loop!
        state.complete_rerun_for_epoch(q1, 1, Ok(ring_result(0, vec![vec![Some("1".into())]])));
        state.complete_rerun_for_epoch(
            q2,
            1,
            Ok(WatchExecResult {
                mode: Some("ivm".to_string()),
                ..sample_result(0, vec![vec![Some("10".into())]])
            }),
        );
        assert!(
            rerun_rx.try_recv().is_err(),
            "post-restart reruns at csn=0 must not re-enqueue in a spin-loop"
        );
        let rx = state.processed_csn_receiver();
        assert_eq!(*rx.borrow(), (1, 0, true));

        // Post-restart commit at csn=1 dirties q1 and advances processed_csn cleanly to 1.
        state.handle_ring_frame(1, 100, false, &[q1]);
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        assert_eq!(*rx.borrow(), (1, 0, false));
        state.complete_rerun_for_epoch(q1, 1, Ok(ring_result(1, vec![vec![Some("2".into())]])));
        assert!(rerun_rx.try_recv().is_err());
        assert_eq!(*rx.borrow(), (1, 1, true));
    }
}
