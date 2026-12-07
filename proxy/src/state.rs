use crate::diff::{compute_edits, hash_rows, ColumnDef, Row};
use crate::feed::FeedMode;
use crate::protocol::{ServerFrame, SharedDelta, StatsReply};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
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
#[derive(Debug, Clone, Deserialize)]
pub struct WatchExecResult {
    pub csn: u64,
    #[serde(default)]
    pub locks: i32,
    pub cols: Vec<ColumnDef>,
    pub rows: Vec<Row>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub readset: Option<String>,
}

/// JSON payload returned by `SELECT kyber.core_info()`.
#[derive(Debug, Clone, Deserialize)]
pub struct CoreInfo {
    #[serde(default)]
    pub core_hooks: bool,
    #[serde(default)]
    pub ring_enabled: bool,
    #[serde(default)]
    pub latest_csn: u64,
    #[serde(default)]
    pub write_pos: i64,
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
    /// If backed by Gear 2 Z-Set IVM, holds the watched relation OID.
    ivm_rel_oid: Option<u32>,
    /// Set when a commit invalidates this query.
    dirty: bool,
    /// Set while an executor worker is running `watch_exec` or `ivm_agg_sync` for this query.
    in_flight: bool,
    /// Earliest CSN that dirtied this query since it was last clean (0 when clean).
    dirty_since_csn: u64,
    /// Highest CSN that dirtied this query.
    pending_csn: u64,
    /// Committed transaction IDs accumulated for the next rerun delivery.
    pending_txids: Vec<String>,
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
    processed_tx: watch::Sender<u64>,
    rerun_tx: mpsc::UnboundedSender<i64>,
}

impl CoordinatorState {
    pub fn new(rerun_tx: mpsc::UnboundedSender<i64>) -> Arc<Self> {
        let (processed_tx, _) = watch::channel(0u64);
        Arc::new(Self {
            inner: Mutex::new(Inner {
                mode: FeedMode::Ring,
                by_key: HashMap::new(),
                queries: HashMap::new(),
                sub_to_query: HashMap::new(),
                next_query_id: 1,
                next_sub_id: 1,
                latest_csn: 0,
                processed_csn: 0,
            }),
            stats: StatsCounters::default(),
            processed_tx,
            rerun_tx,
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

    /// Initialize `latest_csn` and `processed_csn` after `kyber.core_enable(true)`.
    pub fn init_csn(&self, csn: u64) {
        let mut g = self.inner.lock().unwrap();
        if csn > g.latest_csn {
            g.latest_csn = csn;
        }
        if csn > g.processed_csn {
            g.processed_csn = csn;
            self.processed_tx.send_replace(csn);
        }
    }

    /// Subscribe to `processed_csn` updates for `SYNC` waiters.
    pub fn processed_csn_receiver(&self) -> watch::Receiver<u64> {
        self.processed_tx.subscribe()
    }

    /// Look up the canonical `QueryKey` for a `query_id` (used by executor workers).
    pub fn get_query_key(&self, query_id: i64) -> Option<QueryKey> {
        let g = self.inner.lock().unwrap();
        g.queries.get(&query_id).map(|q| q.key.clone())
    }

    /// Mark a query as backed by Gear 2 Z-Set IVM watching `rel_oid`.
    pub fn mark_query_ivm(&self, query_id: i64, rel_oid: u32) {
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            q.ivm_rel_oid = Some(rel_oid);
        }
    }

    /// Clear the IVM flag on a query (e.g., on fallback to standard `watch_exec`).
    /// Returns `true` if the query was marked IVM.
    pub fn clear_query_ivm(&self, query_id: i64) -> bool {
        let mut g = self.inner.lock().unwrap();
        if let Some(q) = g.queries.get_mut(&query_id) {
            q.ivm_rel_oid.take().is_some()
        } else {
            false
        }
    }

    /// Return whether `query_id` is currently maintained via Z-Set IVM.
    pub fn is_query_ivm(&self, query_id: i64) -> bool {
        let g = self.inner.lock().unwrap();
        g.queries
            .get(&query_id)
            .map(|q| q.ivm_rel_oid.is_some())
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
                ivm_rel_oid: None,
                dirty: false,
                in_flight: false,
                dirty_since_csn: 0,
                pending_csn: 0,
                pending_txids: Vec::new(),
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
                    let cols = Arc::new(exec.cols);
                    let rows = Arc::new(exec.rows);

                    let q = match g.queries.get_mut(&query_id) {
                        Some(q) => q,
                        None => return Err("query removed during initialization".to_string()),
                    };
                    q.cols = Arc::clone(&cols);
                    q.rows = Arc::clone(&rows);
                    q.row_hashes = hashes;
                    q.csn = exec.csn;
                    q.locks = exec.locks;
                    q.initialized = true;
                    q.subscribers.insert(sub_id, client_tx);
                    q.init_tx.send_replace(InitStatus::Ready);

                    // If a commit hit this query between snapshot and registration (e.g. from
                    // Gear 1 logical_set's report_recent), immediately trigger a catch-up rerun!
                    if q.dirty {
                        q.dirty = false;
                        q.in_flight = true;
                        dispatch_rerun = true;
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
                        q.init_tx.send_replace(InitStatus::Failed(msg.clone()));
                    }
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
            q.subscribers.is_empty()
        } else {
            false
        };
        if should_remove {
            if let Some(q) = g.queries.remove(&qid) {
                g.by_key.remove(&q.key);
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
        self.handle_ring_frame_with_rels(csn, xid, invalidate_all, hit_ids, &[]);
    }

    /// Process a committed frame including `changed_rels` OIDs (for Gear 2 IVM queries).
    pub fn handle_ring_frame_with_rels(
        &self,
        csn: u64,
        xid: i64,
        invalidate_all: bool,
        hit_ids: &[i64],
        changed_rels: &[u32],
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
                        if let Some(rel_oid) = q.ivm_rel_oid {
                            if rel_oid == 0 || changed_rels.contains(&rel_oid) {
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
        if csn > q.pending_csn {
            q.pending_csn = csn;
        }
        if let Some(x) = xid {
            if q.pending_txids.last().map(|s| s.as_str()) != Some(x) {
                q.pending_txids.push(x.to_string());
            }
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
        self.stats.reruns.fetch_add(1, Ordering::Relaxed);

        let mut re_enqueue = false;
        let mut fanout: Vec<(u64, mpsc::Sender<ServerFrame>, ServerFrame)> = Vec::new();
        let mut dead_subs: Vec<u64> = Vec::new();

        {
            let mut g = self.inner.lock().unwrap();
            let q = match g.queries.get_mut(&query_id) {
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
                    let txids = std::mem::take(&mut q.pending_txids);
                    let delivery_csn = exec.csn.max(q.pending_csn);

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

                    if let Some(shared) = shared_delta {
                        for (&sub_id, tx) in &q.subscribers {
                            fanout.push((
                                sub_id,
                                tx.clone(),
                                ServerFrame::Delta {
                                    sub_id,
                                    shared: shared.clone(),
                                },
                            ));
                        }
                    }

                    // If another commit with CSN > exec.csn arrived while we ran, rerun again.
                    if q.dirty && q.pending_csn > exec.csn {
                        q.dirty = false;
                        q.in_flight = true;
                        q.dirty_since_csn = q.pending_csn;
                        re_enqueue = true;
                    } else {
                        q.dirty = false;
                        q.in_flight = false;
                        q.dirty_since_csn = 0;
                    }

                    if delivery_csn > g.latest_csn {
                        g.latest_csn = delivery_csn;
                    }
                }
                Err(msg) => {
                    // Query failed on rerun (e.g. table dropped or permissions revoked):
                    // deliver ERROR to subscribers and mark clean so SYNC cannot hang forever.
                    q.dirty = false;
                    q.in_flight = false;
                    q.dirty_since_csn = 0;
                    q.pending_txids.clear();
                    for (&sub_id, tx) in &q.subscribers {
                        fanout.push((
                            sub_id,
                            tx.clone(),
                            ServerFrame::Error(crate::protocol::ErrorReply {
                                req_id: None,
                                sub_id: Some(sub_id),
                                message: msg.clone(),
                            }),
                        ));
                    }
                }
            }

            self.recompute_processed_csn_locked(&mut g);
        }

        // Fan out outside the state lock!
        for (sub_id, tx, frame) in fanout {
            if tx.try_send(frame).is_err() && tx.is_closed() {
                dead_subs.push(sub_id);
            }
        }

        for sub_id in dead_subs {
            self.unsubscribe(sub_id);
        }

        if re_enqueue {
            let _ = self.rerun_tx.send(query_id);
        }
    }

    fn recompute_processed_csn_locked(&self, g: &mut Inner) {
        let mut min_dirty: Option<u64> = None;
        for q in g.queries.values() {
            if (q.dirty || q.in_flight) && q.dirty_since_csn > 0 {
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
            self.processed_tx.send_replace(target);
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
            mode: None,
            readset: None,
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

        state.mark_query_ivm(q1, 16384);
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
        state.handle_ring_frame_with_rels(3, 2001, false, &[], &[99999]);
        assert!(rerun_rx.try_recv().is_err());
        assert_eq!(state.snapshot_stats().processed_csn, 3);

        // Commit touching watched rel OID 16384 MUST dirty IVM query q1!
        state.handle_ring_frame_with_rels(4, 2002, false, &[], &[16384]);
        assert_eq!(rerun_rx.try_recv().unwrap(), q1);
        assert_eq!(state.snapshot_stats().processed_csn, 3);
    }
}
