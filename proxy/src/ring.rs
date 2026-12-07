pub use crate::feed::{
    run_change_feed, ChangeFeedHandle, FeedCmd, FeedMode, FeedModeArg, FeedStartInfo,
};

use crate::state::{CoordinatorState, CoreInfo};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// Backward-compatible entry point that runs the unified ChangeFeed in Ring mode (Gear 2).
pub async fn run_ring_consumer(
    pg_url: String,
    state: Arc<CoordinatorState>,
    ready_tx: Option<oneshot::Sender<Result<CoreInfo, String>>>,
) {
    let (_cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (inner_tx, inner_rx) = oneshot::channel::<Result<FeedStartInfo, String>>();
    if let Some(tx) = ready_tx {
        tokio::spawn(async move {
            match inner_rx.await {
                Ok(Ok(info)) => {
                    let _ = tx.send(Ok(info.core_info));
                }
                Ok(Err(e)) => {
                    let _ = tx.send(Err(e));
                }
                Err(_) => {}
            }
        });
    }
    run_change_feed(pg_url, FeedModeArg::Ring, state, cmd_rx, Some(inner_tx)).await;
}
