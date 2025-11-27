use std::fmt;
use std::sync::Arc;
use std::collections::VecDeque;

use ::tendermint::chain::Id;
use celestia_types::any::IntoProtobufAny;
use futures::future::join_all;
use k256::ecdsa::VerifyingKey;
use k256::sha2::{Digest, Sha256};
use lumina_utils::time::Interval;
use lumina_utils::executor::spawn;
use prost::Message;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Mutex, MutexGuard, Notify, OnceCell};

use celestia_grpc_macros::grpc_method;
use celestia_proto::celestia::blob::v1::query_client::QueryClient as BlobQueryClient;
use celestia_proto::celestia::core::v1::gas_estimation::gas_estimator_client::GasEstimatorClient;
use celestia_proto::celestia::core::v1::tx::tx_client::TxClient as TxStatusClient;
use celestia_proto::cosmos::auth::v1beta1::query_client::QueryClient as AuthQueryClient;
use celestia_proto::cosmos::bank::v1beta1::query_client::QueryClient as BankQueryClient;
use celestia_proto::cosmos::base::node::v1beta1::service_client::ServiceClient as ConfigServiceClient;
use celestia_proto::cosmos::base::tendermint::v1beta1::service_client::ServiceClient as TendermintServiceClient;
use celestia_proto::cosmos::staking::v1beta1::query_client::QueryClient as StakingQueryClient;
use celestia_proto::cosmos::tx::v1beta1::service_client::ServiceClient as TxServiceClient;
use celestia_types::blob::{BlobParams, MsgPayForBlobs, RawBlobTx, RawMsgPayForBlobs};
use celestia_types::block::Block;
use celestia_types::consts::appconsts;
use celestia_types::hash::Hash;
use celestia_types::state::auth::{Account, AuthParams, BaseAccount};
use celestia_types::state::{
    AbciQueryResponse, PageRequest, QueryDelegationResponse, QueryRedelegationsResponse,
    QueryUnbondingDelegationResponse, RawTxBody, ValAddress,
};
use celestia_types::state::{
    AccAddress, Address, AddressTrait, BOND_DENOM, Coin, ErrorCode, TxResponse,
};
use celestia_types::{AppVersion, Blob, ExtendedHeader};

use crate::abci_proofs::ProofChain;
use crate::boxed::BoxedTransport;
use crate::builder::GrpcClientBuilder;
use crate::grpc::{
    AsyncGrpcCall, BroadcastMode, ConfigResponse, Context, GasEstimate, GasInfo, GetTxResponse,
    TxPriority, TxStatus, TxStatusResponse,
};
use crate::signer::{BoxedDocSigner, sign_tx};
use crate::tx::TxInfo;
use crate::{Error, Result, TxConfig};

// source https://github.com/celestiaorg/celestia-core/blob/v1.43.0-tm-v0.34.35/pkg/consts/consts.go#L19
const BLOB_TX_TYPE_ID: &str = "BLOB";
/// Message returned on errors related to sequence
const SEQUENCE_ERROR_PAT: &str = "account sequence mismatch, expected ";

#[derive(Debug, Clone)]
struct ChainState {
    app_version: AppVersion,
    chain_id: Id,
}

#[derive(Debug)]
struct TxQueueItem {
    hash: Hash,
    tx_bytes: Vec<u8>,
    #[allow(dead_code)]
    blobs: Vec<Blob>,
    #[allow(dead_code)]
    submitted_at: Instant,
    result_tx: broadcast::Sender<Arc<Result<TxInfo>>>,
}

#[derive(Debug)]
struct TxManager {
    queue: Mutex<VecDeque<TxQueueItem>>,
    notify: Notify,
}

impl TxManager {
    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct AccountState {
    base: OnceCell<Mutex<BaseAccount>>,
    pubkey: VerifyingKey,
    signer: BoxedDocSigner,
}

#[derive(Debug)]
struct AccountGuard<'a> {
    base: MutexGuard<'a, BaseAccount>,
    pubkey: &'a VerifyingKey,
    signer: &'a BoxedDocSigner,
}

impl AccountState {
    pub fn new(pubkey: VerifyingKey, signer: BoxedDocSigner) -> Self {
        Self {
            base: OnceCell::new(),
            pubkey,
            signer,
        }
    }
}

/// A transaction that was broadcasted
#[derive(Debug)]
#[allow(dead_code)]
struct BroadcastedTx {
    /// Broadcasted bytes
    tx: Vec<u8>,
    /// Transaction hash
    hash: Hash,
    /// Transaction sequence
    sequence: u64,
}

/// gRPC client for the Celestia network
///
/// Under the hood, this struct wraps tonic and does type conversion
#[derive(Clone)]
pub struct GrpcClient {
    inner: Arc<GrpcClientInner>,
}

struct GrpcClientInner {
    transport: BoxedTransport,
    account: Option<AccountState>,
    chain_state: OnceCell<ChainState>,
    context: Context,
    tx_manager: Arc<TxManager>,
}

impl GrpcClient {
    /// Create a new client wrapping given transport
    pub(crate) fn new(
        transport: BoxedTransport,
        account: Option<AccountState>,
        context: Context,
    ) -> Self {
        let inner = Arc::new(GrpcClientInner {
            transport,
            account,
            chain_state: OnceCell::new(),
            context,
            tx_manager: Arc::new(TxManager::new()),
        });

        let client = Self { inner };
        let weak_inner = Arc::downgrade(&client.inner);
        let tx_manager = client.inner.tx_manager.clone();
        
        spawn(async move {
            Self::run_global_state_manager(weak_inner, tx_manager).await;
        });

        client
    }

    /// Create a builder for [`GrpcClient`] connected to `url`
    pub fn builder() -> GrpcClientBuilder {
        GrpcClientBuilder::new()
    }

    // cosmos.auth

    /// Get auth params
    #[grpc_method(AuthQueryClient::params)]
    fn get_auth_params(&self) -> AsyncGrpcCall<AuthParams>;

    /// Get account
    #[grpc_method(AuthQueryClient::account)]
    fn get_account(&self, account: &AccAddress) -> AsyncGrpcCall<Account>;

    /// Get accounts
    #[grpc_method(AuthQueryClient::accounts)]
    fn get_accounts(&self) -> AsyncGrpcCall<Vec<Account>>;

    // cosmos.bank

    /// Retrieves the verified Celestia coin balance for the address.
    ///
    /// # Notes
    ///
    /// This returns the verified balance which is the one that was reported by
    /// the previous network block. In other words, if you transfer some coins,
    /// you need to wait 1 more block in order to see the new balance. If you want
    /// something more immediate then use [`GrpcClient::get_balance`].
    pub fn get_verified_balance(
        &self,
        address: &Address,
        header: &ExtendedHeader,
    ) -> AsyncGrpcCall<Coin> {
        let this = self.clone();
        let address = *address;
        let header = header.clone();

        AsyncGrpcCall::new(move |context| async move {
            this.get_verified_balance_impl(&address, &header, &context)
                .await
        })
        .context(&self.inner.context)
    }

    /// Retrieves the Celestia coin balance for the given address.
    #[grpc_method(BankQueryClient::balance)]
    fn get_balance(&self, address: &Address, denom: impl Into<String>) -> AsyncGrpcCall<Coin>;

    /// Get balance of all coins
    #[grpc_method(BankQueryClient::all_balances)]
    fn get_all_balances(&self, address: &Address) -> AsyncGrpcCall<Vec<Coin>>;

    /// Get balance of all spendable coins
    #[grpc_method(BankQueryClient::spendable_balances)]
    fn get_spendable_balances(&self, address: &Address) -> AsyncGrpcCall<Vec<Coin>>;

    /// Get total supply
    #[grpc_method(BankQueryClient::total_supply)]
    fn get_total_supply(&self) -> AsyncGrpcCall<Vec<Coin>>;

    // cosmos.base.node

    /// Get node configuration
    #[grpc_method(ConfigServiceClient::config)]
    fn get_node_config(&self) -> AsyncGrpcCall<ConfigResponse>;

    // cosmos.base.tendermint

    /// Get latest block
    #[grpc_method(TendermintServiceClient::get_latest_block)]
    fn get_latest_block(&self) -> AsyncGrpcCall<Block>;

    /// Get block by height
    #[grpc_method(TendermintServiceClient::get_block_by_height)]
    fn get_block_by_height(&self, height: i64) -> AsyncGrpcCall<Block>;

    /// Issue a direct ABCI query to the application
    #[grpc_method(TendermintServiceClient::abci_query)]
    fn abci_query(
        &self,
        data: impl AsRef<[u8]>,
        path: impl Into<String>,
        height: u64,
        prove: bool,
    ) -> AsyncGrpcCall<AbciQueryResponse>;

    // cosmos.tx

    /// Broadcast prepared and serialised transaction
    #[grpc_method(TxServiceClient::broadcast_tx)]
    fn broadcast_tx(&self, tx_bytes: Vec<u8>, mode: BroadcastMode) -> AsyncGrpcCall<TxResponse>;

    /// Get Tx
    #[grpc_method(TxServiceClient::get_tx)]
    fn get_tx(&self, hash: Hash) -> AsyncGrpcCall<GetTxResponse>;

    /// Broadcast prepared and serialised transaction
    #[grpc_method(TxServiceClient::simulate)]
    fn simulate(&self, tx_bytes: Vec<u8>) -> AsyncGrpcCall<GasInfo>;

    // cosmos.staking

    /// Retrieves the delegation information between a delegator and a validator
    // TODO: Expose this to JS and  UniFFI
    #[grpc_method(StakingQueryClient::delegation)]
    fn query_delegation(
        &self,
        delegator_address: &AccAddress,
        validator_address: &ValAddress,
    ) -> AsyncGrpcCall<QueryDelegationResponse>;

    /// Retrieves the unbonding status between a delegator and a validator
    // TODO: Expose this to JS and  UniFFI
    #[grpc_method(StakingQueryClient::unbonding_delegation)]
    fn query_unbonding(
        &self,
        delegator_address: &AccAddress,
        validator_address: &ValAddress,
    ) -> AsyncGrpcCall<QueryUnbondingDelegationResponse>;

    /// Retrieves the status of the redelegations between a delegator and a validator
    // TODO: Expose this to JS and  UniFFI
    #[grpc_method(StakingQueryClient::redelegations)]
    fn query_redelegations(
        &self,
        delegator_address: &AccAddress,
        src_validator_address: &ValAddress,
        dest_validator_address: &ValAddress,
        pagination: Option<PageRequest>,
    ) -> AsyncGrpcCall<QueryRedelegationsResponse>;

    // celestia.blob

    /// Get blob params
    #[grpc_method(BlobQueryClient::params)]
    fn get_blob_params(&self) -> AsyncGrpcCall<BlobParams>;

    // celestia.core.tx

    /// Get status of the transaction
    #[grpc_method(TxStatusClient::tx_status)]
    fn tx_status(&self, hash: Hash) -> AsyncGrpcCall<TxStatusResponse>;

    // celestia.core.gas_estimation

    /// Estimate gas price for given transaction priority based
    /// on the gas prices of the transactions in the last five blocks.
    ///
    /// If no transaction is found in the last five blocks, return the network
    /// min gas price.
    #[grpc_method(GasEstimatorClient::estimate_gas_price)]
    fn estimate_gas_price(&self, priority: TxPriority) -> AsyncGrpcCall<f64>;

    /// Estimate gas price for transaction with given priority and estimate gas usage
    /// for the provided serialised transaction.
    ///
    /// The gas price estimation is based on the gas prices of the transactions
    /// in the last five blocks.
    /// If no transaction is found in the last five blocks, return the network
    /// min gas price.
    ///
    /// The gas used is estimated using the state machine simulation.
    #[grpc_method(GasEstimatorClient::estimate_gas_price_and_usage)]
    fn estimate_gas_price_and_usage(
        &self,
        priority: TxPriority,
        tx_bytes: Vec<u8>,
    ) -> AsyncGrpcCall<GasEstimate>;

    /// Submit given message to celestia network.
    ///
    /// # Example
    /// ```no_run
    /// # async fn docs() {
    /// use celestia_grpc::{GrpcClient, TxConfig};
    /// use celestia_proto::cosmos::bank::v1beta1::MsgSend;
    /// use celestia_types::state::{Address, Coin};
    /// use tendermint::crypto::default::ecdsa_secp256k1::SigningKey;
    ///
    /// let signing_key = SigningKey::random(&mut rand::rngs::OsRng);
    /// let address = Address::from_account_verifying_key(*signing_key.verifying_key());
    /// let grpc_url = "public-celestia-mocha4-consensus.numia.xyz:9090";
    ///
    /// let tx_client = GrpcClient::builder()
    ///     .url(grpc_url)
    ///     .signer_keypair(signing_key)
    ///     .build()
    ///     .unwrap();
    ///
    /// let msg = MsgSend {
    ///     from_address: address.to_string(),
    ///     to_address: "celestia169s50psyj2f4la9a2235329xz7rk6c53zhw9mm".to_string(),
    ///     amount: vec![Coin::utia(12345).into()],
    /// };
    ///
    /// tx_client
    ///     .submit_message(msg.clone(), TxConfig::default())
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    pub fn submit_message<M>(&self, message: M, cfg: TxConfig) -> AsyncGrpcCall<TxInfo>
    where
        M: IntoProtobufAny + Send + 'static,
    {
        let this = self.clone();

        AsyncGrpcCall::new(move |context| async move {
            this.submit_message_impl(message, cfg, &context).await
        })
        .context(&self.inner.context)
    }

    /// Submit given blobs to celestia network.
    ///
    /// # Example
    /// ```no_run
    /// # async fn docs() {
    /// use celestia_grpc::{GrpcClient, TxConfig};
    /// use celestia_types::state::{Address, Coin};
    /// use celestia_types::{AppVersion, Blob};
    /// use celestia_types::nmt::Namespace;
    /// use tendermint::crypto::default::ecdsa_secp256k1::SigningKey;
    ///
    /// let signing_key = SigningKey::random(&mut rand::rngs::OsRng);
    /// let address = Address::from_account_verifying_key(*signing_key.verifying_key());
    /// let grpc_url = "public-celestia-mocha4-consensus.numia.xyz:9090";
    ///
    /// let tx_client = GrpcClient::builder()
    ///     .url(grpc_url)
    ///     .signer_keypair(signing_key)
    ///     .build()
    ///     .unwrap();
    ///
    /// let ns = Namespace::new_v0(b"abcd").unwrap();
    /// let blob = Blob::new(ns, "some data".into(), None, AppVersion::V3).unwrap();
    ///
    /// tx_client
    ///     .submit_blobs(&[blob], TxConfig::default())
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    pub fn submit_blobs(&self, blobs: &[Blob], cfg: TxConfig) -> AsyncGrpcCall<TxInfo> {
        let this = self.clone();
        let blobs = blobs.to_vec();

        AsyncGrpcCall::new(move |context| async move {
            this.submit_blobs_impl(&blobs, cfg, &context).await
        })
        .context(&self.inner.context)
    }

    /// Get client's app version
    pub fn app_version(&self) -> AsyncGrpcCall<AppVersion> {
        let this = self.clone();

        AsyncGrpcCall::new(move |context| async move {
            let ChainState { app_version, .. } = this.load_chain_state(&context).await?;
            Ok(*app_version)
        })
        .context(&self.inner.context)
    }

    /// Get client's chain id
    pub fn chain_id(&self) -> AsyncGrpcCall<Id> {
        let this = self.clone();

        AsyncGrpcCall::new(move |context| async move {
            let ChainState { chain_id, .. } = this.load_chain_state(&context).await?;
            Ok(chain_id.clone())
        })
        .context(&self.inner.context)
    }

    /// Get client's account public key if the signer is set
    pub fn get_account_pubkey(&self) -> Option<VerifyingKey> {
        self.account().map(|account| account.pubkey).ok()
    }

    /// Get client's account address if the signer is set
    pub fn get_account_address(&self) -> Option<AccAddress> {
        self.get_account_pubkey().map(Into::into)
    }
}

impl GrpcClient {
    async fn get_verified_balance_impl(
        &self,
        address: &Address,
        header: &ExtendedHeader,
        context: &Context,
    ) -> Result<Coin> {
        // construct the key for querying account balance from bank state
        let mut prefixed_account_key = Vec::with_capacity(1 + 1 + appconsts::SIGNER_SIZE + 4);
        prefixed_account_key.push(0x02); // balances prefix
        prefixed_account_key.push(address.as_bytes().len() as u8); // address length
        prefixed_account_key.extend_from_slice(address.as_bytes()); // address
        prefixed_account_key.extend_from_slice(BOND_DENOM.as_bytes()); // denom

        // abci queries are possible only from 2nd block, but we can rely on the node to
        // return an error if that is the case. We only want to prevent height == 0 here,
        // because that will make node interpret that as a network head. It would also fail,
        // on proof verification, but it would be harder to debug as the message would just
        // say that computed root is different than expected.
        let height = 1.max(header.height().value().saturating_sub(1));

        let response = self
            .abci_query(&prefixed_account_key, "store/bank/key", height, true)
            .context(context)
            .await?;
        if response.code != ErrorCode::Success {
            return Err(Error::AbciQuery(response.code, response.log));
        }

        // If account doesn't exist yet, just return 0
        if response.value.is_empty() {
            return Ok(Coin::utia(0));
        }

        // NOTE: don't put `ProofChain` directly in the AbciQueryResponse, because
        // it supports only small subset of proofs that are required for the balance
        // queries
        let proof: ProofChain = response.proof_ops.unwrap_or_default().try_into()?;
        proof.verify_membership(
            &header.header.app_hash,
            [prefixed_account_key.as_slice(), b"bank"],
            &response.value,
        )?;

        let amount = std::str::from_utf8(&response.value)
            .map_err(|_| Error::FailedToParseResponse)?
            .parse()
            .map_err(|_| Error::FailedToParseResponse)?;

        Ok(Coin::utia(amount))
    }

    async fn run_global_state_manager(
        weak_inner: std::sync::Weak<GrpcClientInner>,
        tx_manager: Arc<TxManager>,
    ) {
        let mut interval = Interval::new(Duration::from_millis(1000)); // Poll every 1s
        
        loop {
            tokio::select! {
                _ = interval.tick() => {},
                _ = tx_manager.notify.notified() => {},
            }

            let inner = match weak_inner.upgrade() {
                Some(inner) => inner,
                None => break, // Client dropped
            };
            let client = GrpcClient { inner };

            // Snapshot the queue to avoid holding lock during network calls
            let queue_snapshot: Vec<(Hash, Vec<u8>, broadcast::Sender<Arc<Result<TxInfo>>>)> = {
                let queue = tx_manager.queue.lock().await;
                queue.iter().map(|item| (item.hash, item.tx_bytes.clone(), item.result_tx.clone())).collect()
            };

            if queue_snapshot.is_empty() {
                continue;
            }

            let mut to_remove = Vec::new();

            let tasks = queue_snapshot.into_iter().map(|(hash, tx_bytes, sender)| {
                let client = client.clone();
                async move {
                    let status_res = lumina_utils::time::timeout(
                        Duration::from_secs(5),
                        client.tx_status(hash),
                    )
                    .await;
                    (hash, tx_bytes, sender, status_res)
                }
            });

            let results = join_all(tasks).await;

            for (hash, tx_bytes, sender, status_res_outer) in results {
                // Check status
                let status_res = match status_res_outer {
                    Ok(res) => res,
                    Err(_) => {
                        append_trace_log(&hash.to_string(), "POLL_TIMEOUT", "Timeout 5s");
                        continue;
                    }
                };
                
                match status_res {
                    Ok(status_resp) => {
                        append_trace_log(&hash.to_string(), "POLL_STATUS", &status_resp.status.to_string());
                        match status_resp.status {
                            TxStatus::Committed => {
                                // Confirmed
                                let res = if status_resp.execution_code == ErrorCode::Success {
                                    Ok(TxInfo {
                                        hash,
                                        height: status_resp.height,
                                    })
                                } else {
                                    Err(Error::TxExecutionFailed(
                                        hash,
                                        status_resp.execution_code,
                                        status_resp.error,
                                    ))
                                };
                                let _ = sender.send(Arc::new(res));
                                to_remove.push(hash);
                            }
                            TxStatus::Pending => {
                                // Do nothing
                            }
                            TxStatus::Evicted | TxStatus::Unknown => {
                                // Resubmit
                                append_trace_log(&hash.to_string(), "BROADCAST_RETRY", "Evicted/Unknown");
                                let _ = client.broadcast_tx(tx_bytes, BroadcastMode::Sync).await;
                            }
                            TxStatus::Rejected => {
                                // Resubmit
                                append_trace_log(&hash.to_string(), "BROADCAST_RETRY", "Rejected");
                                let _ = client.broadcast_tx(tx_bytes, BroadcastMode::Sync).await;
                            }
                        }
                    }
                    Err(e) => {
                        // Network error or other, retry next loop
                        // Log the error to help debugging
                        append_trace_log(&hash.to_string(), "POLL_ERROR", &e.to_string());
                    }
                }
            }

            if !to_remove.is_empty() {
                let mut queue = tx_manager.queue.lock().await;
                queue.retain(|item| !to_remove.contains(&item.hash));
            }
        }
    }

    async fn submit_message_impl<M>(
        &self,
        message: M,
        cfg: TxConfig,
        context: &Context,
    ) -> Result<TxInfo>
    where
        M: IntoProtobufAny,
    {
        let tx_body = RawTxBody {
            messages: vec![message.into_any()],
            memo: cfg.memo.clone().unwrap_or_default(),
            ..RawTxBody::default()
        };

        let (tx_info, tx_sender) = self
            .prepare_and_enqueue_tx(tx_body, cfg.clone(), context)
            .await?;
            
        // Wait for confirmation
        match tx_sender.subscribe().recv().await {
            Ok(res) => match &*res {
                Ok(info) => Ok(info.clone()),
                Err(e) => match e {
                    Error::TxExecutionFailed(_, code, msg) => Err(Error::TxExecutionFailed(tx_info.hash, *code, msg.clone())),
                    Error::TxBroadcastFailed(_, code, msg) => Err(Error::TxBroadcastFailed(tx_info.hash, *code, msg.clone())),
                    Error::TxRejected(_, code, msg) => Err(Error::TxRejected(tx_info.hash, *code, msg.clone())),
                    Error::TxEvicted(_) => Err(Error::TxEvicted(tx_info.hash)),
                    Error::TxNotFound(_) => Err(Error::TxNotFound(tx_info.hash)),
                    _ => Err(Error::TxExecutionFailed(tx_info.hash, ErrorCode::try_from(2).unwrap_or(ErrorCode::Success), e.to_string())),
                },
            },
            Err(_) => Err(Error::TxNotFound(tx_info.hash))
        }
    }

    async fn submit_blobs_impl(
        &self,
        blobs: &[Blob],
        cfg: TxConfig,
        context: &Context,
    ) -> Result<TxInfo> {
        if blobs.is_empty() {
            return Err(Error::TxEmptyBlobList);
        }
        let app_version = self.app_version().await?;
        for blob in blobs {
            blob.validate(app_version)?;
        }

        let (tx_info, tx_sender) = self
            .prepare_and_enqueue_blobs(blobs.to_vec(), cfg.clone(), context)
            .await?;

        // Wait for confirmation
        match tx_sender.subscribe().recv().await {
            Ok(res) => match &*res {
                Ok(info) => Ok(info.clone()),
                Err(e) => match e {
                    Error::TxExecutionFailed(_, code, msg) => Err(Error::TxExecutionFailed(tx_info.hash, *code, msg.clone())),
                    Error::TxBroadcastFailed(_, code, msg) => Err(Error::TxBroadcastFailed(tx_info.hash, *code, msg.clone())),
                    Error::TxRejected(_, code, msg) => Err(Error::TxRejected(tx_info.hash, *code, msg.clone())),
                    Error::TxEvicted(_) => Err(Error::TxEvicted(tx_info.hash)),
                    Error::TxNotFound(_) => Err(Error::TxNotFound(tx_info.hash)),
                    _ => Err(Error::TxExecutionFailed(tx_info.hash, ErrorCode::try_from(2).unwrap_or(ErrorCode::Success), e.to_string())),
                },
            },
            Err(_) => Err(Error::TxNotFound(tx_info.hash))
        }
    }

    async fn load_chain_state(&self, context: &Context) -> Result<&ChainState> {
        self.inner
            .chain_state
            .get_or_try_init(|| async {
                let block = self.get_latest_block().context(context).await?;
                let app_version = block.header.version.app;
                let app_version = AppVersion::from_u64(app_version)
                    .ok_or(celestia_types::Error::UnsupportedAppVersion(app_version))?;
                let chain_id = block.header.chain_id;

                Ok::<_, Error>(ChainState {
                    app_version,
                    chain_id,
                })
            })
            .await
    }

    fn account(&self) -> Result<&AccountState> {
        self.inner.account.as_ref().ok_or(Error::MissingSigner)
    }

    async fn lock_account(&self, context: &Context) -> Result<AccountGuard<'_>> {
        let account = self.account()?;

        let base = account
            .base
            .get_or_try_init(|| async {
                let address = AccAddress::from(account.pubkey);
                let account = self.get_account(&address).context(context).await?;
                Ok::<_, Error>(Mutex::new(account.into()))
            })
            .await?
            .lock()
            .await;

        Ok(AccountGuard {
            base,
            pubkey: &account.pubkey,
            signer: &account.signer,
        })
    }

    /// compute gas limit and gas price according to provided TxConfig for serialised
    /// transaction, potentially calling gas estimation service
    async fn calculate_transaction_gas_params(
        &self,
        tx_body: &RawTxBody,
        cfg: &TxConfig,
        chain_id: Id,
        account: &mut AccountGuard<'_>,
        context: &Context,
    ) -> Result<(u64, f64)> {
        if let Some(gas_limit) = cfg.gas_limit {
            let gas_price = if let Some(gas_price) = cfg.gas_price {
                gas_price
            } else {
                self.estimate_gas_price(cfg.priority)
                    .context(context)
                    .await?
            };

            return Ok((gas_limit, gas_price));
        }

        let tx = sign_tx(
            tx_body.clone(),
            chain_id.clone(),
            &account.base,
            account.pubkey,
            account.signer,
            0,
            1,
        )
        .await?;

        let GasEstimate { price, usage } = self
            .estimate_gas_price_and_usage(cfg.priority, tx.encode_to_vec())
            .context(context)
            .await?;

        Ok((usage, cfg.gas_price.unwrap_or(price)))
    }

    async fn prepare_and_enqueue_blobs(
        &self,
        blobs: Vec<Blob>,
        cfg: TxConfig,
        context: &Context,
    ) -> Result<(BroadcastedTx, broadcast::Sender<Arc<Result<TxInfo>>>)> {
        let ChainState { chain_id, .. } = self.load_chain_state(context).await?;
        let mut account = self.lock_account(context).await?;

        let pfb = MsgPayForBlobs::new(&blobs, account.base.address)?;
        let pfb = RawTxBody {
            messages: vec![RawMsgPayForBlobs::from(pfb).into_any()],
            memo: cfg.memo.clone().unwrap_or_default(),
            ..RawTxBody::default()
        };
        let blobs_converted: Vec<_> = blobs.into_iter().map(Into::into).collect();

        // Simulation loop for sequence mismatch
        loop {
            let res = self
                .calculate_transaction_gas_params(
                    &pfb,
                    &cfg,
                    chain_id.clone(),
                    &mut account,
                    context,
                )
                .await;

            if let Some(new_sequence) = res.as_ref().err().and_then(extract_sequence_on_mismatch) {
                account.base.sequence = new_sequence?;
                continue;
            }

            let (gas_limit, gas_price) = res?;
            let fee = (gas_limit as f64 * gas_price).ceil() as u64;

            let inner_tx = sign_tx(
                pfb.clone(),
                chain_id.clone(),
                &account.base,
                account.pubkey,
                account.signer,
                gas_limit,
                fee,
            )
            .await?;

            let inner_tx_bytes = inner_tx.encode_to_vec();
            let hash = Hash::Sha256(Sha256::digest(&inner_tx_bytes).into());

            let blob_tx = RawBlobTx {
                tx: inner_tx_bytes,
                blobs: blobs_converted.clone(),
                type_id: BLOB_TX_TYPE_ID.to_string(),
            }
            .encode_to_vec();

            // Enqueue and Broadcast
            return self.enqueue_and_broadcast(hash, blob_tx, &mut account, context).await;
        }
    }

    async fn prepare_and_enqueue_tx(
        &self,
        tx: RawTxBody,
        cfg: TxConfig,
        context: &Context,
    ) -> Result<(BroadcastedTx, broadcast::Sender<Arc<Result<TxInfo>>>)> {
        let ChainState { chain_id, .. } = self.load_chain_state(context).await?;
        let mut account = self.lock_account(context).await?;

        // Simulation loop
        loop {
            let res = self
                .calculate_transaction_gas_params(
                    &tx,
                    &cfg,
                    chain_id.clone(),
                    &mut account,
                    context,
                )
                .await;

            if let Some(new_sequence) = res.as_ref().err().and_then(extract_sequence_on_mismatch) {
                account.base.sequence = new_sequence?;
                continue;
            }

            let (gas_limit, gas_price) = res?;
            let fee = (gas_limit as f64 * gas_price).ceil() as u64;

            let signed_tx = sign_tx(
                tx.clone(),
                chain_id.clone(),
                &account.base,
                account.pubkey,
                account.signer,
                gas_limit,
                fee,
            )
            .await?;

            let tx_bytes = signed_tx.encode_to_vec();
            let hash = Hash::Sha256(Sha256::digest(&tx_bytes).into());

            return self.enqueue_and_broadcast(hash, tx_bytes, &mut account, context).await;
        }
    }

    async fn enqueue_and_broadcast(
        &self,
        hash: Hash,
        tx_bytes: Vec<u8>,
        account: &mut AccountGuard<'_>,
        _context: &Context,
    ) -> Result<(BroadcastedTx, broadcast::Sender<Arc<Result<TxInfo>>>)> {
        let (tx_sender, _) = broadcast::channel(1);
        
        {
            let mut queue = self.inner.tx_manager.queue.lock().await;
            queue.push_back(TxQueueItem {
                hash,
                tx_bytes: tx_bytes.clone(),
                blobs: vec![], 
                submitted_at: Instant::now(),
                result_tx: tx_sender.clone(),
            });
            self.inner.tx_manager.notify.notify_one();
        }

        // Increment sequence LOCALLY immediately
        let sequence = account.base.sequence;
        account.base.sequence += 1;

        let broadcasted_tx = BroadcastedTx {
            tx: tx_bytes.clone(),
            hash,
            sequence,
        };

        // Try initial broadcast
        match self.broadcast_tx(tx_bytes, BroadcastMode::Sync).await {
            Ok(resp) => append_trace_log(&hash.to_string(), "SUBMIT", &format!("Success: code={}", resp.code)),
            Err(e) => append_trace_log(&hash.to_string(), "SUBMIT_FAIL", &e.to_string()),
        }
        
        Ok((broadcasted_tx, tx_sender))
    }
}

impl fmt::Debug for GrpcClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GrpcClient { .. }")
    }
}

fn is_wrong_sequence(code: ErrorCode) -> bool {
    code == ErrorCode::InvalidSequence || code == ErrorCode::WrongSequence
}

/// Returns Some if error is related to the wrong sequence.
/// Inner result is the outcome of the parsing operation.
fn extract_sequence_on_mismatch(err: &Error) -> Option<Result<u64>> {
    let msg = match err {
        Error::TonicError(status) if status.message().contains(SEQUENCE_ERROR_PAT) => {
            status.message()
        }
        Error::TxBroadcastFailed(_, code, message) if is_wrong_sequence(*code) => message.as_str(),
        _ => return None,
    };

    Some(extract_sequence(msg))
}

fn extract_sequence(msg: &str) -> Result<u64> {
    // get the `{expected_sequence}, {rest of the message}` part
    let (_, msg_with_sequence) = msg
        .split_once(SEQUENCE_ERROR_PAT)
        .ok_or_else(|| Error::SequenceParsingFailed(msg.into()))?;

    // drop the comma and rest of the message
    let (sequence, _) = msg_with_sequence
        .split_once(',')
        .ok_or_else(|| Error::SequenceParsingFailed(msg.into()))?;

    sequence
        .parse()
        .map_err(|_| Error::SequenceParsingFailed(msg.into()))
}

#[cfg(test)]
mod tests {
    use std::future::IntoFuture;
    use std::ops::RangeInclusive;
    use std::sync::Arc;

    use celestia_proto::cosmos::bank::v1beta1::MsgSend;
    use celestia_rpc::HeaderClient;
    use celestia_types::nmt::Namespace;
    use celestia_types::state::{Coin, ErrorCode};
    use celestia_types::{AppVersion, Blob};
    use futures::FutureExt;
    use lumina_utils::test_utils::async_test;
    use rand::{Rng, RngCore};

    use super::GrpcClient;
    use crate::grpc::Context;
    use crate::test_utils::{
        TestAccount, load_account, new_grpc_client, new_rpc_client, new_tx_client, spawn,
    };
    use crate::{Error, TxConfig};

    #[async_test]
    async fn extending_client_context() {
        let client = GrpcClient::builder()
            .url("http://foo")
            .metadata("x-token", "secret-token")
            .build()
            .unwrap();
        let call = client.app_version().block_height(1234);

        assert!(call.context.metadata.contains_key("x-token"));
        assert!(call.context.metadata.contains_key("x-cosmos-block-height"));
    }

    #[async_test]
    async fn get_auth_params() {
        let client = new_grpc_client();
        let params = client.get_auth_params().await.unwrap();
        assert!(params.max_memo_characters > 0);
        assert!(params.tx_sig_limit > 0);
        assert!(params.tx_size_cost_per_byte > 0);
        assert!(params.sig_verify_cost_ed25519 > 0);
        assert!(params.sig_verify_cost_secp256k1 > 0);
    }

    #[async_test]
    async fn get_account() {
        let client = new_grpc_client();

        let accounts = client.get_accounts().await.unwrap();

        let first_account = accounts.first().expect("account to exist");
        let account = client.get_account(&first_account.address).await.unwrap();

        assert_eq!(&account, first_account);
    }

    #[async_test]
    async fn get_balance() {
        let account = load_account();
        let client = new_grpc_client();

        let coin = client.get_balance(&account.address, "utia").await.unwrap();
        assert_eq!("utia", coin.denom());
        assert!(coin.amount() > 0);

        let all_coins = client.get_all_balances(&account.address).await.unwrap();
        assert!(!all_coins.is_empty());
        assert!(all_coins.iter().map(|c| c.amount()).sum::<u64>() > 0);

        let spendable_coins = client
            .get_spendable_balances(&account.address)
            .await
            .unwrap();
        assert!(!spendable_coins.is_empty());
        assert!(spendable_coins.iter().map(|c| c.amount()).sum::<u64>() > 0);

        let total_supply = client.get_total_supply().await.unwrap();
        assert!(!total_supply.is_empty());
        assert!(total_supply.iter().map(|c| c.amount()).sum::<u64>() > 0);
    }

    #[async_test]
    async fn get_verified_balance() {
        let client = new_grpc_client();
        let account = load_account();

        let jrpc_client = new_rpc_client().await;

        let (head, expected_balance) = tokio::join!(
            jrpc_client.header_network_head().map(Result::unwrap),
            client
                .get_balance(&account.address, "utia")
                .into_future()
                .map(Result::unwrap)
        );

        // trustless balance queries represent state at header.height - 1, so
        // we need to wait for a new head to compare it with the expected balance
        let head = jrpc_client
            .header_wait_for_height(head.height().value() + 1)
            .await
            .unwrap();

        let verified_balance = client
            .get_verified_balance(&account.address, &head)
            .await
            .unwrap();

        assert_eq!(expected_balance, verified_balance);
    }

    #[async_test]
    async fn get_verified_balance_not_funded_account() {
        let client = new_grpc_client();
        let account = TestAccount::random();

        let jrpc_client = new_rpc_client().await;
        let head = jrpc_client.header_network_head().await.unwrap();

        let verified_balance = client
            .get_verified_balance(&account.address, &head)
            .await
            .unwrap();

        assert_eq!(Coin::utia(0), verified_balance);
    }

    #[async_test]
    async fn get_node_config() {
        let client = new_grpc_client();
        let config = client.get_node_config().await.unwrap();

        // we don't set any explicit value for it in the config
        // so it should be empty since v6
        assert!(config.minimum_gas_price.is_none());
    }

    #[async_test]
    async fn get_block() {
        let client = new_grpc_client();

        let latest_block = client.get_latest_block().await.unwrap();
        let height = latest_block.header.height.value() as i64;

        let block = client.get_block_by_height(height).await.unwrap();
        assert_eq!(block.header, latest_block.header);
    }

    #[async_test]
    async fn get_blob_params() {
        let client = new_grpc_client();
        let params = client.get_blob_params().await.unwrap();
        assert!(params.gas_per_blob_byte > 0);
        assert!(params.gov_max_square_size > 0);
    }

    #[async_test]
    async fn query_state_at_block_height_with_metadata() {
        let (_lock, tx_client) = new_tx_client().await;

        let tx = tx_client
            .submit_blobs(&[random_blob(10..=1000)], TxConfig::default())
            .await
            .unwrap();

        let addr = tx_client.get_account_address().unwrap().into();
        let new_balance = tx_client.get_balance(&addr, "utia").await.unwrap();
        let old_balance = tx_client
            .get_balance(&addr, "utia")
            .block_height(tx.height.value() - 1)
            .await
            .unwrap();

        assert!(new_balance.amount() < old_balance.amount());
    }

    #[async_test]
    async fn submit_and_get_tx() {
        let (_lock, tx_client) = new_tx_client().await;

        let tx = tx_client
            .submit_blobs(
                &[random_blob(10..=1000)],
                TxConfig::default().with_memo("foo"),
            )
            .await
            .unwrap();
        let tx2 = tx_client.get_tx(tx.hash).await.unwrap();

        assert_eq!(tx.hash, tx2.tx_response.txhash);
        assert_eq!(tx2.tx.body.memo, "foo");
    }

    #[async_test]
    async fn parallel_submission() {
        let (_lock, tx_client) = new_tx_client().await;
        let tx_client = Arc::new(tx_client);

        let futs = (0..100)
            .map(|_| {
                let tx_client = tx_client.clone();
                spawn(async move {
                    let response = if rand::random() {
                        tx_client
                            .submit_blobs(&[random_blob(10..=10000)], TxConfig::default())
                            .await
                    } else {
                        tx_client
                            .submit_message(random_transfer(&tx_client), TxConfig::default())
                            .await
                    };

                    match response {
                        Ok(_) => (),
                        // some wrong sequence errors are still expected until we implement
                        // multi-account submission
                        Err(Error::TxRejected(_, ErrorCode::WrongSequence, _)) => {}
                        err => panic!("{err:?}"),
                    }
                })
            })
            .collect::<Vec<_>>();

        for fut in futs {
            fut.await.unwrap();
        }
    }

    #[async_test]
    async fn updating_sequence_and_resigning() {
        let (_lock, tx_client) = new_tx_client().await;

        // submit blob without providing gas limit, this will fail on gas estimation
        // with a dummy tx with invalid sequence
        invalidate_sequence(&tx_client).await;
        tx_client
            .submit_blobs(&[random_blob(10..=1000)], TxConfig::default())
            .await
            .unwrap();

        // submit blob with provided gas limit, this will fail on broadcasting the tx
        invalidate_sequence(&tx_client).await;
        tx_client
            .submit_blobs(
                &[random_blob(10..=1000)],
                TxConfig::default().with_gas_limit(100000),
            )
            .await
            .unwrap();

        // submit message without providing gas limit, this will fail on gas estimation
        // with a dummy tx with invalid sequence
        invalidate_sequence(&tx_client).await;
        tx_client
            .submit_message(random_transfer(&tx_client), TxConfig::default())
            .await
            .unwrap();

        // submit message with provided gas limit, this will fail on broadcasting the tx
        invalidate_sequence(&tx_client).await;
        tx_client
            .submit_message(
                random_transfer(&tx_client),
                TxConfig::default().with_gas_limit(100000),
            )
            .await
            .unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn retransmit_evicted() {
        use tokio::task::JoinSet;

        const EVICTION_TESTING_VAL_URL: &str = "http://localhost:29090";

        let account = load_account();
        let client = GrpcClient::builder()
            .url(EVICTION_TESTING_VAL_URL)
            .signer_keypair(account.signing_key)
            .build()
            .unwrap();

        let txs = (0..10)
            .map(|_| {
                let client = client.clone();
                async move {
                    let blobs: Vec<Blob> = (0..2).map(|_| random_blob(500000..=500000)).collect();
                    client
                        .submit_blobs(&blobs, TxConfig::default())
                        .await
                }
            })
            .collect::<JoinSet<_>>()
            .join_all()
            .await;

        assert!(txs.into_iter().all(|res| res.is_ok()));
    }

    #[async_test]
    async fn submit_blobs_insufficient_gas_price_and_limit() {
        let (_lock, tx_client) = new_tx_client().await;

        let blobs = vec![random_blob(10..=1000)];

        let err = tx_client
            .submit_blobs(&blobs, TxConfig::default().with_gas_limit(10000))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::TxBroadcastFailed(_, ErrorCode::OutOfGas, _)
        ));

        let err = tx_client
            .submit_blobs(&blobs, TxConfig::default().with_gas_price(0.0005))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::TxBroadcastFailed(_, ErrorCode::InsufficientFee, _)
        ));
    }

    #[async_test]
    async fn submit_message() {
        let account = load_account();
        let other_account = TestAccount::random();
        let amount = Coin::utia(12345);
        let (_lock, tx_client) = new_tx_client().await;

        let msg = MsgSend {
            from_address: account.address.to_string(),
            to_address: other_account.address.to_string(),
            amount: vec![amount.clone().into()],
        };

        tx_client
            .submit_message(msg, TxConfig::default())
            .await
            .unwrap();

        let coins = tx_client
            .get_all_balances(&other_account.address)
            .await
            .unwrap();

        assert_eq!(coins.len(), 1);
        assert_eq!(amount, coins[0]);
    }

    #[async_test]
    async fn submit_message_insufficient_gas_price_and_limit() {
        let account = load_account();
        let other_account = TestAccount::random();
        let amount = Coin::utia(12345);
        let (_lock, tx_client) = new_tx_client().await;

        let msg = MsgSend {
            from_address: account.address.to_string(),
            to_address: other_account.address.to_string(),
            amount: vec![amount.clone().into()],
        };

        let err = tx_client
            .submit_message(msg.clone(), TxConfig::default().with_gas_limit(10000))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::TxBroadcastFailed(_, ErrorCode::OutOfGas, _)
        ));

        let err = tx_client
            .submit_message(msg, TxConfig::default().with_gas_price(0.0005))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            Error::TxBroadcastFailed(_, ErrorCode::InsufficientFee, _)
        ));
    }

    #[async_test]
    async fn tx_client_is_send_and_sync() {
        fn is_send_and_sync<T: Send + Sync>(_: &T) {}
        fn is_send<T: Send>(_: &T) {}

        let (_lock, tx_client) = new_tx_client().await;
        is_send_and_sync(&tx_client);

        is_send(
            &tx_client
                .submit_blobs(&[], TxConfig::default())
                .into_future(),
        );
        is_send(
            &tx_client
                .submit_message(
                    MsgSend {
                        from_address: "".into(),
                        to_address: "".into(),
                        amount: vec![],
                    },
                    TxConfig::default(),
                )
                .into_future(),
        );
    }

    fn random_blob(size: RangeInclusive<usize>) -> Blob {
        let rng = &mut rand::thread_rng();

        let mut ns_bytes = vec![0u8; 10];
        rng.fill_bytes(&mut ns_bytes);
        let namespace = Namespace::new_v0(&ns_bytes).unwrap();

        let len = rng.gen_range(size);
        let mut blob = vec![0; len];
        rng.fill_bytes(&mut blob);
        blob.resize(len, 1);

        Blob::new(namespace, blob, None, AppVersion::latest()).unwrap()
    }

    fn random_transfer(client: &GrpcClient) -> MsgSend {
        let address = client.get_account_address().unwrap();
        let other_account = TestAccount::random();
        let amount = rand::thread_rng().gen_range(10..1000);

        MsgSend {
            from_address: address.to_string(),
            to_address: other_account.address.to_string(),
            amount: vec![Coin::utia(amount).into()],
        }
    }

    async fn invalidate_sequence(client: &GrpcClient) {
        client
            .lock_account(&Context::default())
            .await
            .unwrap()
            .base
            .sequence += rand::thread_rng().gen_range(2..200);
    }
}

fn append_trace_log(hash: &str, event: &str, info: &str) {
    use std::fs::OpenOptions;
    use std::io::Write;
    
    let hash = hash.to_string();
    let event = event.to_string();
    let info = info.to_string();

    let _ = std::thread::spawn(move || {
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open("tx_traces.csv") 
        {
            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs_f64();
                
            let _ = writeln!(file, "{:.6},{},{},{}", timestamp, event, hash, info);
        }
    }).join();
}
