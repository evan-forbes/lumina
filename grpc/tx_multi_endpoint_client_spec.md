# tx_multi_endpoint_client_spec (english-as-code)

```
component TxMultiEndpointClient
goal: broadcast signed transactions to many RPC endpoints without any single endpoint halting progress.

state:
  endpoints: list<EndpointConfig>                         # rpc address + limits + credentials
  queue_per_endpoint: map<EndpointId, Deque<SignedTx>>    # always sorted by sequence ascending
  tx_index: map<TxHash, TxMeta>                           # allows cross-endpoint removal/lookup
  status_watchers: map<EndpointId, StatusTaskHandle>      # polls per-endpoint tx status

invariants:
  - signed tx bytes are immutable once enqueued; never re-sign inside this component.
  - each per-endpoint queue remains sorted by account sequence; enqueue enforces order.
  - failure of one endpoint must not block others; workers operate independently.
  - enqueue is idempotent by TxHash; duplicates do not create multiple entries per endpoint.

api:
  enqueue_signed_tx(signed_tx_bytes, sequence, hash):
    for each endpoint:
      insert into queue_per_endpoint[endpoint] at position keeping sequence order.
      ensure queue capacity respected; if at capacity, drop insertion for that endpoint only and emit "queue_skipped_full".
    return TxHandle {hash, sequence}

broadcast_loop (one per endpoint, long-running):
  while true:
    if queue empty: sleep(short); continue
    peek next SignedTx; attempt grpc Broadcast
    on success response:
      record in tx_index that endpoint has "seen" hash
      if response.code == ok -> wait for status loop to confirm inclusion (height + hash)
      if response.code == mempool_error_sequence_mismatch:
         trigger rebuild_for_endpoint(endpoint, sequence_of_tx)
         continue
      if response.code == other_mempool_reject:
         mark endpoint-local eviction and push tx back to tail (preserve order)
    on transport failure/timeouts:
      mark endpoint unhealthy; skip sleeps but never block other endpoints; keep tx at head.

status_loop (one per endpoint, long-running):
  poll GetTx/TxStatus for hashes currently enqueued for this endpoint.
  when status == committed:
    remove hash from all endpoint queues and tx_index.
  when status == mempool_evicted:
    requeue hash only for this endpoint (keep sequence order).
  when status == rejected_sequence_mismatch (unexpected post-mempool):
    surface error to caller, update account sequence cache, and drop from all queues.

rebuild_for_endpoint(endpoint, mismatched_sequence):
  # sequence mismatch seen during broadcast means endpoint's mempool lost state.
  gather all unconfirmed tx with sequence >= mismatched_sequence from tx_index ordered by sequence.
  replace queue_per_endpoint[endpoint] with that ordered slice (dedup by hash).
  next broadcast attempt restarts from lowest sequence, restoring endpoint mempool ordering.

queue_full_behavior:
  each endpoint queue has max_len; when full at enqueue time, silently skip that endpoint.
  broadcasts never block waiting for space; progress continues on other endpoints.

health:
  endpoint marked unhealthy after N consecutive transport errors; broadcast_loop backs off exponentially.
  status_loop keeps running; when health restored, broadcast resumes automatically.

shutdown:
  stop loops, flush no further sends, leave queues intact for caller to drain/inspect.
```

Notes:
- This spec keeps response handling identical to current single-endpoint flow except for the new sequence-mismatch rebuild.
- All coordination is per-endpoint to avoid a bad RPC blocking others.
- Removing a confirmed tx is global (all queues) to avoid duplicate resubmits after first confirmation.

## Implementation & Testing Plan

### Code work
- Add multi-endpoint client module (or extend `client.rs`): `EndpointState { queue: VecDeque<SignedTx>, health, backoff, status_handle }`, `TxMeta` index keyed by hash, config for endpoints/capacity/intervals.
- Enqueue API: `enqueue_signed_tx(bytes, sequence, hash)` inserts into every endpoint queue in sorted order; skip endpoints whose queue is full (log/metric).
- Per-endpoint broadcast worker: send queue head; handle transport failure (mark unhealthy/backoff), ok (wait for status), sequence mismatch → `rebuild_for_endpoint`, other mempool reject → eviction and requeue tail (order preserved).
- Per-endpoint status worker: poll queued hashes; on `Committed` remove from all queues/index; on `Evicted` requeue only on that endpoint; on unexpected sequence mismatch post-mempool → surface error and refresh account sequence cache.
- Rebuild logic: gather unconfirmed tx ≥ sequence from global index, dedup/sort, replace that endpoint queue.
- Health/backoff: track consecutive transport failures; exponential backoff pauses broadcast only for that endpoint; status loop keeps running; auto-resume on success.
- Public surface: decide facade (`MultiEndpointTxClient`) or builder extension; reuse existing signing path to produce single signed bytes before enqueue; keep legacy single-endpoint path compatible.

### Tests
- Unit: enqueue ordering & capacity; rebuild on mismatch; eviction only-local; global removal on commit; health/backoff keeps head intact.
- Integration (mock endpoints): happy path with one endpoint down; divergent mempools with eviction then accept; mid-flight sequence mismatch triggers rebuild and eventual confirmation; queue-full skip doesn’t stall others.
- Concurrency: simulate concurrent worker ticks (loom or manual) to ensure no deadlocks/races, queues remain sorted, no re-signing.
- API/docs: add example showing construction and confirmation propagation for multi-endpoint client.
- under no circumstance can a single broken endpoint stop submission. even when the queue is full.
- if all queues are full notify the user to not throw away blobs
