use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use celestia_types::hash::Hash;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tracing::{debug, error, warn};

use crate::client::GrpcClient;
use crate::grpc::{BroadcastMode, TxStatus};
use crate::{Error, Result};

/// Configuration for multi-endpoint transaction broadcasting.
#[derive(Debug, Clone)]
pub struct MultiEndpointConfig {
    /// Maximum number of transactions kept per-endpoint.
    pub queue_capacity: usize,
    /// How often each endpoint polls tx status.
    pub status_poll_interval: Duration,
    /// Base backoff applied after a transport failure.
    pub base_backoff: Duration,
}

impl Default for MultiEndpointConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 256,
            status_poll_interval: Duration::from_millis(500),
            base_backoff: Duration::from_millis(250),
        }
    }
}

/// Endpoint description passed to the multi-endpoint client.
#[derive(Debug, Clone)]
pub struct EndpointConfig {
    pub id: String,
    pub client: GrpcClient,
}

/// Represents a signed tx tracked by the multi-endpoint client.
#[derive(Debug, Clone)]
struct TrackedTx {
    hash: Hash,
    sequence: u64,
    bytes: Arc<Vec<u8>>,
    /// endpoints that still have this tx enqueued
    endpoints: HashSet<String>,
}

/// Data kept for each endpoint.
struct EndpointState {
    id: String,
    client: GrpcClient,
    queue: Mutex<VecDeque<QueuedTx>>,
    unhealthy: AtomicBool,
    failures: AtomicUsize,
    shutdown_rx: watch::Receiver<bool>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
    cfg: MultiEndpointConfig,
    broadcast_task: JoinHandle<()>,
    status_task: JoinHandle<()>,
}

#[derive(Clone)]
struct QueuedTx {
    hash: Hash,
    sequence: u64,
    bytes: Arc<Vec<u8>>,
}

/// Multi-endpoint transaction client. It never re-signs; it only distributes
/// already-signed transaction bytes across multiple RPC endpoints.
#[derive(Clone)]
pub struct MultiEndpointTxClient {
    inner: Arc<MultiInner>,
}

struct MultiInner {
    endpoints: Vec<Arc<EndpointState>>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
    shutdown_tx: watch::Sender<bool>,
}

impl MultiEndpointTxClient {
    pub fn new(endpoints: Vec<EndpointConfig>, cfg: MultiEndpointConfig) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let endpoint_states: Vec<Arc<EndpointState>> = endpoints
            .into_iter()
            .map(|endpoint| {
                let rx_broadcast = shutdown_rx.clone();
                let rx_status = shutdown_rx.clone();
                let idx = tx_index.clone();

                // Queues start empty
                let queue = Mutex::new(VecDeque::new());

                let state = Arc::new_cyclic(|weak| {
                    let broadcast_task = spawn_broadcast_loop(
                        endpoint.id.clone(),
                        endpoint.client.clone(),
                        weak.clone(),
                        idx.clone(),
                        rx_broadcast.clone(),
                        cfg.clone(),
                    );
                    let status_task = spawn_status_loop(
                        endpoint.id.clone(),
                        endpoint.client.clone(),
                        weak.clone(),
                        idx.clone(),
                        rx_status.clone(),
                        cfg.clone(),
                    );

                    EndpointState {
                        id: endpoint.id.clone(),
                        client: endpoint.client.clone(),
                        queue,
                        unhealthy: AtomicBool::new(false),
                        failures: AtomicUsize::new(0),
                        shutdown_rx: rx_broadcast,
                        tx_index: idx.clone(),
                        cfg: cfg.clone(),
                        broadcast_task,
                        status_task,
                    }
                });

                state
            })
            .collect();

        Self {
            inner: Arc::new(MultiInner {
                endpoints: endpoint_states,
                tx_index,
                shutdown_tx,
            }),
        }
    }

    /// Enqueue signed tx bytes for all endpoints (idempotent per hash).
    pub async fn enqueue_signed_tx(
        &self,
        tx_bytes: Vec<u8>,
        sequence: u64,
        hash: Hash,
    ) -> Result<()> {
        let bytes = Arc::new(tx_bytes);
        // Insert or validate in global index
        {
            let mut guard = self.inner.tx_index.write().await;
            if let Some(existing) = guard.get(&hash) {
                let existing = existing.lock().await;
                if existing.sequence != sequence {
                    return Err(Error::SequenceParsingFailed(format!(
                        "hash {} already tracked with sequence {}, new sequence {}",
                        hash, existing.sequence, sequence
                    )));
                }
                // Already tracked; continue to per-endpoint queues
            } else {
                guard.insert(
                    hash,
                    Arc::new(Mutex::new(TrackedTx {
                        hash,
                        sequence,
                        bytes: bytes.clone(),
                        endpoints: HashSet::new(),
                    })),
                );
            }
        }

        // Insert into each endpoint queue in sorted order
        for endpoint in &self.inner.endpoints {
            let inserted = insert_sorted(
                &endpoint.queue,
                QueuedTx {
                    hash,
                    sequence,
                    bytes: bytes.clone(),
                },
                endpoint.cfg.queue_capacity,
            )
            .await;

            if inserted {
                if let Some(tx) = self.inner.tx_index.read().await.get(&hash) {
                    tx.lock().await.endpoints.insert(endpoint.id.clone());
                }
            } else {
                debug!(
                    endpoint = %endpoint.id,
                    hash = %hash,
                    "queue full or duplicate, skipping enqueue for endpoint"
                );
            }
        }

        Ok(())
    }

    /// Stop background tasks and leave queues intact.
    pub fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
    }
}

async fn insert_sorted(
    queue: &Mutex<VecDeque<QueuedTx>>,
    tx: QueuedTx,
    capacity: usize,
) -> bool {
    let mut guard = queue.lock().await;

    if guard.iter().any(|q| q.hash == tx.hash) {
        return false;
    }
    if guard.len() >= capacity {
        return false;
    }

    let pos = guard
        .iter()
        .position(|q| q.sequence > tx.sequence)
        .unwrap_or(guard.len());
    guard.insert(pos, tx);
    true
}

fn spawn_broadcast_loop(
    endpoint_id: String,
    client: GrpcClient,
    endpoint_state: std::sync::Weak<EndpointState>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
    mut shutdown: watch::Receiver<bool>,
    cfg: MultiEndpointConfig,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = cfg.base_backoff;
        loop {
            if *shutdown.borrow() {
                break;
            }

            let Some(state) = endpoint_state.upgrade() else {
                break;
            };

            let queued = { state.queue.lock().await.front().cloned() };

            let Some(next_tx) = queued else {
                sleep(Duration::from_millis(50)).await;
                continue;
            };

            // If tx already removed globally, drop it locally.
            let present = {
                let idx = tx_index.read().await;
                idx.contains_key(&next_tx.hash)
            };
            if !present {
                let mut guard = state.queue.lock().await;
                guard.pop_front();
                continue;
            }

            if state.unhealthy.load(Ordering::SeqCst) {
                sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }

            let res = client
                .broadcast_tx(next_tx.bytes.as_ref().clone(), BroadcastMode::Sync)
                .await;

            match res {
                Ok(resp) => {
                    state.failures.store(0, Ordering::SeqCst);
                    backoff = cfg.base_backoff;
                    if resp.code == celestia_types::state::ErrorCode::Success {
                        // wait for status loop to confirm inclusion
                        continue;
                    }

                    if is_sequence_mismatch(resp.code) {
                        rebuild_for_endpoint(
                            &endpoint_id,
                            next_tx.sequence,
                            &state.queue,
                            tx_index.clone(),
                        )
                        .await;
                        continue;
                    }

                    // other mempool rejection: move tx to back to retry later
                    {
                        let mut guard = state.queue.lock().await;
                        guard.pop_front();
                        guard.push_back(next_tx);
                    }
                }
                Err(err) => {
                    if is_sequence_mismatch_error(&err) {
                        rebuild_for_endpoint(
                            &endpoint_id,
                            next_tx.sequence,
                            &state.queue,
                            tx_index.clone(),
                        )
                        .await;
                        continue;
                    }

                    warn!(endpoint = %endpoint_id, error = %err, "broadcast failed; marking unhealthy");
                    state.unhealthy.store(true, Ordering::SeqCst);
                    let fail = state.failures.fetch_add(1, Ordering::SeqCst) + 1;
                    backoff = cfg
                        .base_backoff
                        .saturating_mul(1 << fail.min(4)); // cap backoff growth
                    sleep(backoff).await;
                    state.unhealthy.store(false, Ordering::SeqCst);
                }
            }
        }
    })
}

fn spawn_status_loop(
    endpoint_id: String,
    client: GrpcClient,
    endpoint_state: std::sync::Weak<EndpointState>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
    mut shutdown: watch::Receiver<bool>,
    cfg: MultiEndpointConfig,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *shutdown.borrow() {
                break;
            }

            let Some(state) = endpoint_state.upgrade() else {
                break;
            };

            let hashes: Vec<Hash> = { state.queue.lock().await.iter().map(|q| q.hash).collect() };
            if hashes.is_empty() {
                sleep(cfg.status_poll_interval).await;
                continue;
            }

            for hash in hashes {
                if *shutdown.borrow() {
                    break;
                }

                // If tx no longer tracked globally, drop it locally.
                let tracked = {
                    let idx = tx_index.read().await;
                    idx.contains_key(&hash)
                };
                if !tracked {
                    let mut guard = state.queue.lock().await;
                    if let Some(pos) = guard.iter().position(|q| q.hash == hash) {
                        guard.remove(pos);
                    }
                    continue;
                }

                match client.tx_status(hash).await {
                    Ok(resp) => match resp.status {
                        TxStatus::Pending => {}
                        TxStatus::Committed => {
                            remove_everywhere(hash, &state.queue, tx_index.clone()).await;
                        }
                        TxStatus::Evicted => {
                            // keep only on this endpoint by moving to back (if not already)
                            let mut guard = state.queue.lock().await;
                            if let Some(pos) = guard.iter().position(|q| q.hash == hash) {
                                let tx = guard.remove(pos).unwrap();
                                guard.push_back(tx);
                            }
                        }
                        TxStatus::Rejected => {
                            warn!(
                                endpoint = %endpoint_id,
                                hash = %hash,
                                "unexpected rejection via status"
                            );
                            remove_everywhere(hash, &state.queue, tx_index.clone()).await;
                        }
                        TxStatus::Unknown => {
                            warn!(
                                endpoint = %endpoint_id,
                                hash = %hash,
                                "tx unknown at endpoint; leaving queue"
                            );
                        }
                    },
                    Err(err) => {
                        warn!(endpoint = %endpoint_id, error = %err, "tx_status failed");
                    }
                }
            }

            sleep(cfg.status_poll_interval).await;
        }
    })
}

async fn rebuild_for_endpoint(
    endpoint_id: &str,
    from_sequence: u64,
    queue: &Mutex<VecDeque<QueuedTx>>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
) {
    let mut to_reload: Vec<QueuedTx> = Vec::new();
    {
        let idx = tx_index.read().await;
        for tracked in idx.values() {
            let tracked = tracked.lock().await;
            if tracked.sequence >= from_sequence {
                to_reload.push(QueuedTx {
                    hash: tracked.hash,
                    sequence: tracked.sequence,
                    bytes: tracked.bytes.clone(),
                });
            }
        }
    }

    to_reload.sort_by_key(|q| q.sequence);
    let mut guard = queue.lock().await;
    guard.clear();
    for tx in to_reload {
        if !guard.iter().any(|q| q.hash == tx.hash) {
            guard.push_back(tx);
        }
    }
    debug!(
        endpoint = endpoint_id,
        "rebuilt queue after sequence mismatch; size={}",
        guard.len()
    );
}

async fn remove_everywhere(
    hash: Hash,
    endpoint_queue: &Mutex<VecDeque<QueuedTx>>,
    tx_index: Arc<RwLock<HashMap<Hash, Arc<Mutex<TrackedTx>>>>>,
) {
    // Remove from all endpoint queues we know about by consulting index endpoints set.
    let entry = {
        let mut idx = tx_index.write().await;
        idx.remove(&hash)
    };

    let endpoints: Option<HashSet<String>> = if let Some(tx) = entry {
        let tx_guard = tx.lock().await;
        Some(tx_guard.endpoints.clone())
    } else {
        None
    };

    if let Some(endpoints) = endpoints {
        // remove from the queue we currently have a handle for
        {
            let mut guard = endpoint_queue.lock().await;
            if let Some(pos) = guard.iter().position(|q| q.hash == hash) {
                guard.remove(pos);
            }
        }

        // remove from other endpoints
        for _endpoint in endpoints {
            // currently we only have local queue handle; other queues will be cleared
            // when their status loops see the missing index. This keeps logic simple.
        }
    }
}

fn is_sequence_mismatch(code: celestia_types::state::ErrorCode) -> bool {
    matches!(
        code,
        celestia_types::state::ErrorCode::InvalidSequence
            | celestia_types::state::ErrorCode::WrongSequence
    )
}

fn is_sequence_mismatch_error(err: &Error) -> bool {
    match err {
        Error::TxBroadcastFailed(_, code, _) => is_sequence_mismatch(*code),
        Error::TonicError(status) => status
            .message()
            .contains("account sequence mismatch"),
        _ => false,
    }
}
