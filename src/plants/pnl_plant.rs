use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::Instant;
use tracing::{error, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotMode {
    Account,
    Positions,
}

use crate::{
    ConnectStrategy,
    api::receiver_api::RithmicResponse,
    config::{LoginConfig, RithmicAccount, RithmicConfig},
    error::RithmicError,
    health::PlantHealthSnapshot,
    plants::{
        actor::Plant,
        await_first_response,
        kind::{Cx, PlantCommand, PlantKind},
        pnl_snapshot::{AccountSummaryRow, PositionRow, SnapshotOptions},
        subscription::SubscriptionFilter,
        tag::answer_caller,
    },
    request_handler::{RequestResult, Responder},
    rti::{messages::RithmicMessage, request_login::SysInfraType, request_pn_l_position_updates},
    supervisor::{ReconnectPolicy, SupervisorEvent, SupervisorShared, SupervisorStats},
    types::SessionConfig,
};

/// Default subscription channel capacity.
const DEFAULT_SUBSCRIPTION_CAPACITY: usize = 10_000;

/// What a [`RithmicPnlPlantHandle`] asks the plant's task to do.
pub(crate) enum PnlPlantCommand {
    Close,
    Abort,
    GetSystemInfo {
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    Login {
        config: LoginConfig,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    Logout {
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    GetPnlPositionSnapshot {
        account: Arc<RithmicAccount>,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    SubscribePnlUpdates {
        account: Arc<RithmicAccount>,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    UnsubscribePnlUpdates {
        account: Arc<RithmicAccount>,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    SetSessionConfig {
        config: SessionConfig,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
}

/// Positions and profit and loss (PnL) from Rithmic, per account.
///
/// Get one handle per account with [`get_handle`](Self::get_handle). Through
/// it you can ask for the account's current positions and subscribe to
/// changes. Both deliver data as
/// [`RithmicMessage::AccountPnLPositionUpdate`] (account totals) and
/// [`RithmicMessage::InstrumentPnLPositionUpdate`] (one per instrument) on the
/// handle's [`subscription_receiver`](RithmicPnlPlantHandle::subscription_receiver).
/// The calls themselves return only the server's acknowledgement.
///
/// # Example
///
/// ```no_run
/// use tokio::time::{sleep, Duration};
///
/// use rithmic_rs::{
///     RithmicAccount, RithmicConfig, RithmicEnv, ConnectStrategy, RithmicPnlPlant,
///     rti::messages::RithmicMessage,
/// };
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // Step 1: Create connection configuration
///     let config = RithmicConfig::from_env(RithmicEnv::Demo)?;
///     let account = RithmicAccount::from_env(RithmicEnv::Demo)?;
///
///     // Step 2: Connect to the PnL plant
///     let pnl_plant =
///         RithmicPnlPlant::connect(&config, ConnectStrategy::Retry).await?;
///
///     // Step 3: Get a handle to interact with the plant
///     let mut handle = pnl_plant.get_handle(&account);
///
///     // Step 4: Login to the PnL plant
///     handle.login().await?;
///
///     // Step 5: Ask for the current positions. They arrive on the receiver.
///     handle.get_pnl_position_snapshot().await?;
///
///     // Step 6: Subscribe to ongoing PnL updates
///     handle.subscribe_pnl_updates().await?;
///
///     // Step 7: Process real-time PnL updates
///     for _ in 0..5 {
///         match handle.subscription_receiver.recv().await {
///             Ok(update) => {
///                 match update.message {
///                     RithmicMessage::AccountPnLPositionUpdate(_) => {}
///                     RithmicMessage::InstrumentPnLPositionUpdate(_) => {}
///                     _ => {}
///                 }
///             },
///
///             Err(e) => println!("Error receiving update: {}", e),
///         }
///     }
///
///     // Step 8: Disconnect when done
///     handle.disconnect().await?;
///
///     Ok(())
/// }
/// ```
#[derive(Debug)]
pub struct RithmicPnlPlant {
    pub(crate) connection_handle: tokio::task::JoinHandle<()>,
    sender: mpsc::Sender<PnlPlantCommand>,
    subscription_sender: broadcast::Sender<RithmicResponse>,
    shared: Arc<SupervisorShared>,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
}

impl RithmicPnlPlant {
    /// Connect to the Rithmic PnL plant.
    ///
    /// # Arguments
    /// * `config` - Rithmic configuration
    /// * `strategy` - Connection strategy; see [`ConnectStrategy`]
    ///
    /// # Returns
    /// The connected plant, not yet logged in. Log in through
    /// [`get_handle`](Self::get_handle) before making requests.
    ///
    /// # Errors
    /// [`RithmicError::ConnectionFailed`] under [`ConnectStrategy::Simple`] when
    /// its one attempt fails. `Retry` and `AlternateWithRetry` return it only
    /// once the config's
    /// [`connect_total_timeout`](crate::RithmicConfigBuilder::connect_total_timeout)
    /// passes, with the attempt count and the timeout in the message. Without
    /// one they retry until they connect, so this call can block
    /// indefinitely if the server is unreachable.
    pub async fn connect(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        Self::connect_inner(config, strategy, None).await
    }

    /// Connect with opt-in reconnection supervision. The last accepted PnL
    /// subscription for each account is replayed after every reconnect.
    pub async fn connect_with_supervisor(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        Self::connect_inner(config, strategy, Some(policy)).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_supervised(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_with_policy(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_with_reconnect(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    async fn connect_inner(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: Option<ReconnectPolicy>,
    ) -> Result<RithmicPnlPlant, RithmicError> {
        let (req_tx, req_rx) = mpsc::channel::<PnlPlantCommand>(64);

        let capacity = config
            .subscription_capacity
            .unwrap_or(DEFAULT_SUBSCRIPTION_CAPACITY);

        let (sub_tx, _sub_rx) = broadcast::channel(capacity);
        let mut pnl_plant = match policy {
            Some(policy) => {
                let shared = SupervisorShared::new(PnlPlant::SOURCE);
                Plant::new_supervised(
                    PnlPlant::default(),
                    req_rx,
                    sub_tx.clone(),
                    config,
                    strategy,
                    policy,
                    shared,
                )
                .await?
            }
            None => {
                Plant::new(
                    PnlPlant::default(),
                    req_rx,
                    sub_tx.clone(),
                    config,
                    strategy,
                )
                .await?
            }
        };
        let shared = pnl_plant.shared.clone();

        let connection_handle = tokio::spawn(async move {
            pnl_plant.run().await;
        });

        Ok(RithmicPnlPlant {
            connection_handle,
            sender: req_tx,
            subscription_sender: sub_tx,
            shared,
            snapshot_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }
}

impl RithmicPnlPlant {
    /// Wait for the plant's background task to finish.
    ///
    /// It finishes after a disconnect or abort, or once the connection is
    /// lost. Until then this waits.
    pub async fn await_shutdown(self) -> Result<(), tokio::task::JoinError> {
        self.connection_handle.await
    }

    /// True while the plant is logged in and ready.
    pub fn is_connected(&self) -> bool {
        self.shared.is_connected()
    }

    /// Connection and reconnect counters.
    pub fn supervisor_stats(&self) -> SupervisorStats {
        self.shared.stats()
    }

    /// Alias for [`Self::supervisor_stats`].
    pub fn stats(&self) -> SupervisorStats {
        self.shared.stats()
    }

    /// Subscribe to lifecycle events (`Connected`, `Disconnected`, `Fatal`).
    pub fn subscribe_events(&self) -> broadcast::Receiver<SupervisorEvent> {
        self.shared.subscribe_events()
    }

    /// Timestamped health snapshot for detecting wedged streams.
    pub fn health(&self) -> PlantHealthSnapshot {
        self.shared.health()
    }

    /// Get a handle for one account.
    ///
    /// Every handle talks to the same connection, so one login covers all of
    /// them. Each handle's receiver yields only its own account's PnL
    /// updates, plus connection events and messages that carry no account.
    /// It sees updates sent after the handle was made.
    pub fn get_handle(&self, account: &RithmicAccount) -> RithmicPnlPlantHandle {
        let account = Arc::new(account.clone());
        let account_for_filter = Arc::clone(&account);

        RithmicPnlPlantHandle {
            account,
            sender: self.sender.clone(),
            subscription_receiver: SubscriptionFilter::new(
                account_for_filter,
                self.subscription_sender.subscribe(),
            ),
            shared: Arc::clone(&self.shared),
            snapshot_lock: Arc::clone(&self.snapshot_lock),
        }
    }

    /// Subscribe to this plant's updates for every account, unfiltered.
    ///
    /// Unlike the handle from [`Self::get_handle`], which only yields updates
    /// for its own account, this receiver yields updates for every account on
    /// the login.
    pub fn subscribe_all(&self) -> broadcast::Receiver<RithmicResponse> {
        self.subscription_sender.subscribe()
    }
}

#[derive(Debug)]
struct PnlTag {
    responder: Option<Responder>,
    account: Arc<RithmicAccount>,
    subscribe: bool,
    replay: bool,
}

fn same_account(left: &RithmicAccount, right: &RithmicAccount) -> bool {
    left.fcm_id == right.fcm_id && left.ib_id == right.ib_id && left.account_id == right.account_id
}

/// The PnL plant's commands, plus the subscription registry used to replay
/// updates after a supervised reconnect.
#[derive(Debug, Default)]
struct PnlPlant {
    subscribed_accounts: Vec<Arc<RithmicAccount>>,
}

impl PnlPlant {
    fn record_subscription(&mut self, account: Arc<RithmicAccount>, subscribe: bool) {
        if subscribe {
            if !self
                .subscribed_accounts
                .iter()
                .any(|existing| same_account(existing, &account))
            {
                self.subscribed_accounts.push(account);
            }
        } else {
            self.subscribed_accounts
                .retain(|existing| !same_account(existing, &account));
        }
    }
}

impl PlantKind for PnlPlant {
    type Command = PnlPlantCommand;
    type Tag = PnlTag;

    const SOURCE: &'static str = "pnl_plant";
    const INFRA: SysInfraType = SysInfraType::PnlPlant;

    fn shared(command: PnlPlantCommand) -> Result<PlantCommand, PnlPlantCommand> {
        match command {
            PnlPlantCommand::Close => Ok(PlantCommand::Close),
            PnlPlantCommand::Abort => Ok(PlantCommand::Abort),

            PnlPlantCommand::GetSystemInfo { response_sender } => {
                Ok(PlantCommand::GetSystemInfo { response_sender })
            }

            PnlPlantCommand::Login {
                config,
                response_sender,
            } => Ok(PlantCommand::Login {
                config,
                response_sender,
            }),

            PnlPlantCommand::Logout { response_sender } => {
                Ok(PlantCommand::Logout { response_sender })
            }

            command => Err(command),
        }
    }

    fn after_ready(&mut self, cx: &mut Cx<'_, PnlTag>) {
        for account in self.subscribed_accounts.clone() {
            cx.send(
                |api| {
                    api.request_pnl_position_updates(
                        request_pn_l_position_updates::Request::Subscribe,
                        &account,
                    )
                },
                PnlTag {
                    responder: None,
                    account: Arc::clone(&account),
                    subscribe: true,
                    replay: true,
                },
            );
        }
    }

    fn on_connection_reset(&mut self) {
        // The subscription registry survives reconnects.
    }

    fn on_command(&mut self, command: PnlPlantCommand, cx: &mut Cx<'_, PnlTag>) {
        match command {
            PnlPlantCommand::SubscribePnlUpdates {
                account,
                response_sender,
            } => cx.send(
                |api| {
                    api.request_pnl_position_updates(
                        request_pn_l_position_updates::Request::Subscribe,
                        &account,
                    )
                },
                PnlTag {
                    responder: Some(response_sender),
                    account: Arc::clone(&account),
                    subscribe: true,
                    replay: false,
                },
            ),

            PnlPlantCommand::GetPnlPositionSnapshot {
                account,
                response_sender,
            } => cx.send_for(
                |api| api.request_pnl_position_snapshot(&account),
                response_sender,
            ),

            PnlPlantCommand::UnsubscribePnlUpdates {
                account,
                response_sender,
            } => cx.send(
                |api| {
                    api.request_pnl_position_updates(
                        request_pn_l_position_updates::Request::Unsubscribe,
                        &account,
                    )
                },
                PnlTag {
                    responder: Some(response_sender),
                    account: Arc::clone(&account),
                    subscribe: false,
                    replay: false,
                },
            ),

            PnlPlantCommand::SetSessionConfig {
                config,
                response_sender,
            } => cx.send_for(
                |api| api.request_session_config("pnl", &config),
                response_sender,
            ),

            PnlPlantCommand::Close
            | PnlPlantCommand::Abort
            | PnlPlantCommand::GetSystemInfo { .. }
            | PnlPlantCommand::Login { .. }
            | PnlPlantCommand::Logout { .. } => {
                unreachable!("the plant handles the commands every plant shares")
            }
        }
    }

    fn on_reply(&mut self, tag: PnlTag, reply: RequestResult) {
        let accepted = reply
            .as_ref()
            .ok()
            .and_then(|frames| frames.first())
            .is_some_and(|frame| frame.error.is_none());

        if accepted {
            self.record_subscription(tag.account, tag.subscribe);
        } else if tag.replay {
            match &reply {
                Ok(frames) => {
                    if let Some(error) = frames.iter().find_map(|frame| frame.error.as_ref()) {
                        warn!("pnl_plant: replayed PnL subscription rejected: {error}");
                    }
                }
                Err(error) => warn!("pnl_plant: replayed PnL subscription failed: {error}"),
            }
        }

        if let Some(responder) = tag.responder {
            answer_caller(responder, reply);
        }
    }
}

/// Handle for sending commands to a [`RithmicPnlPlant`] and receiving P&L updates.
///
/// Obtained from [`RithmicPnlPlant::get_handle`], one per account. Use the methods on this handle to
/// log in and subscribe to real-time P&L and position updates. Updates arrive on
/// [`subscription_receiver`](Self::subscription_receiver).
///
/// A server refusal comes back as `Ok` with [`RithmicResponse::error`] set,
/// so check it; only [`login`](Self::login) turns a refusal into `Err`.
/// `Err(ConnectionClosed)` means the plant has stopped or is disconnecting.
pub struct RithmicPnlPlantHandle {
    account: Arc<RithmicAccount>,
    sender: mpsc::Sender<PnlPlantCommand>,
    shared: Arc<SupervisorShared>,
    pub(crate) snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    /// This account's P&L and position updates, and connection events.
    pub subscription_receiver: SubscriptionFilter,
}

impl std::fmt::Debug for RithmicPnlPlantHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RithmicPnlPlantHandle")
            .field("account", &self.account)
            .field("sender", &self.sender)
            .finish_non_exhaustive()
    }
}

impl RithmicPnlPlantHandle {
    /// True while the plant is logged in and ready.
    pub fn is_connected(&self) -> bool {
        self.shared.is_connected()
    }

    /// Connection and reconnect counters.
    pub fn supervisor_stats(&self) -> SupervisorStats {
        self.shared.stats()
    }

    /// Alias for [`Self::supervisor_stats`].
    pub fn stats(&self) -> SupervisorStats {
        self.shared.stats()
    }

    /// Subscribe to lifecycle events (`Connected`, `Disconnected`, `Fatal`).
    pub fn subscribe_events(&self) -> broadcast::Receiver<SupervisorEvent> {
        self.shared.subscribe_events()
    }

    /// Timestamped health snapshot for detecting wedged streams.
    pub fn health(&self) -> PlantHealthSnapshot {
        self.shared.health()
    }

    /// Record a subscriber lag on the plant's health counters.
    pub fn record_lag(&self, skipped: u64) {
        self.shared.health_state().record_lag(skipped);
    }

    /// The address of this handle's account identity.
    pub fn account(&self) -> &RithmicAccount {
        &self.account
    }

    /// Ask the server which Rithmic systems it offers.
    ///
    /// The reply is a [`RithmicMessage::ResponseRithmicSystemInfo`] listing
    /// the system names and whether each supports aggregated quotes.
    pub async fn get_system_info(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::GetSystemInfo {
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Log in to the Rithmic PnL plant
    ///
    /// This must be called before subscribing to any PnL data.
    ///
    /// The plant logs in once per connection. A call with the same config made
    /// while that login is in progress waits for it, and one made after it
    /// returns its response at once. Neither sends anything.
    ///
    /// # Returns
    /// The login response, once the server accepts the login.
    ///
    /// # Errors
    /// * The error the server's refusal carries, usually
    ///   [`RithmicError::RequestRejected`]. You can log in again.
    /// * [`RithmicError::LoginConflict`] if this plant is logging in, or is
    ///   logged in, with a different [`LoginConfig`].
    /// * [`RithmicError::ConnectionClosed`] if the plant disconnects before
    ///   the login is done, or has disconnected.
    pub async fn login(&self) -> Result<RithmicResponse, RithmicError> {
        self.login_with_config(LoginConfig::default()).await
    }

    /// Log in to the Rithmic PnL plant with custom configuration
    ///
    /// This must be called before subscribing to any PnL data.
    /// `aggregated_quotes` does not apply to this plant and is ignored.
    ///
    /// # Arguments
    /// * `config` - Login configuration options. See [`LoginConfig`] for details.
    ///
    /// # Returns
    /// The login response, once the server accepts the login.
    ///
    /// # Errors
    /// As for [`login`](Self::login). [`RithmicError::LoginConflict`] means
    /// this plant logged in, or is logging in, with a config other than
    /// `config`.
    pub async fn login_with_config(
        &self,
        config: LoginConfig,
    ) -> Result<RithmicResponse, RithmicError> {
        info!("pnl_plant: logging in");

        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();
        let mut config = config;

        config.aggregated_quotes = None;

        let command = PnlPlantCommand::Login {
            config,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;
        let response = await_first_response(rx).await?;

        if let Some(err) = response.error.clone() {
            error!("pnl_plant: login failed {:?}", err);

            return Err(err);
        }

        // The actor owns the session: it heartbeats before this reply reaches
        // us, whether or not anyone is still waiting for it.
        if let RithmicMessage::ResponseLogin(resp) = &response.message {
            if let Some(session_id) = &resp.unique_user_id {
                info!("pnl_plant: session id: {}", session_id);
            }
        }

        info!("pnl_plant: logged in");

        Ok(response)
    }

    /// Log out and close the connection.
    ///
    /// This closes the plant for every handle and account.
    /// It waits for the logout reply, then closes the WebSocket whether or not
    /// the logout succeeded. Requests still waiting, and anything sent later
    /// from any handle, fail with [`RithmicError::ConnectionClosed`].
    ///
    /// # Returns
    /// The logout reply, or [`RithmicError::ConnectionClosed`] if the plant
    /// had already stopped.
    pub async fn disconnect(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::Logout {
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;
        // Held rather than propagated here so that `Close` is queued either way.
        // See `RithmicOrderPlantHandle::disconnect`.
        let outcome = rx.await.map_err(|_| RithmicError::ConnectionClosed);
        let _ = self.sender.send(PnlPlantCommand::Close).await;

        outcome??
            .into_iter()
            .next()
            .ok_or(RithmicError::EmptyResponse)
    }

    /// Immediately shut down the PnL plant actor without a graceful logout.
    ///
    /// Use when the connection is known to be dead and a graceful
    /// [`disconnect`](Self::disconnect) would not get through. This stops the
    /// plant for every handle. Waiting requests fail with
    /// [`RithmicError::ConnectionClosed`], and the subscription channel gets a
    /// [`RithmicMessage::ConnectionError`].
    ///
    /// Does not wait. Safe to call if the plant has already stopped. If the
    /// plant's command queue is full, the abort is dropped.
    pub fn abort(&self) {
        let _ = self.sender.try_send(PnlPlantCommand::Abort);
    }

    /// Subscribe to PnL and position updates for this handle's account.
    ///
    /// The updates arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::AccountPnLPositionUpdate`] and
    /// [`RithmicMessage::InstrumentPnLPositionUpdate`].
    ///
    /// # Returns
    /// The server's acknowledgement. A refusal is `Ok` with
    /// [`error`](RithmicResponse::error) set.
    pub async fn subscribe_pnl_updates(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::SubscribePnlUpdates {
            account: self.account.clone(),
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Ask for this account's current positions and PnL.
    ///
    /// The positions do not come back from this call. They arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::InstrumentPnLPositionUpdate`] and
    /// [`RithmicMessage::AccountPnLPositionUpdate`] messages.
    ///
    /// # Returns
    /// The server's acknowledgement, a
    /// [`RithmicMessage::ResponsePnLPositionSnapshot`] that carries no
    /// position data. A refusal is `Ok` with [`error`](RithmicResponse::error)
    /// set.
    pub async fn get_pnl_position_snapshot(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::GetPnlPositionSnapshot {
            account: self.account.clone(),
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Request a PnL snapshot and return its typed account-summary rows.
    ///
    /// The call is serialized with every other snapshot helper on this plant
    /// (across cloned handles), so two callers never consume each other's
    /// stream. An account with no snapshot frames before the deadline returns
    /// [`RithmicError::Timeout`]; a connection loss mid-request returns
    /// [`RithmicError::ConnectionClosed`] promptly.
    pub async fn list_account_summary(&self) -> Result<Vec<AccountSummaryRow>, RithmicError> {
        self.list_account_summary_with_options(SnapshotOptions::default())
            .await
    }

    /// [`Self::list_account_summary`] with explicit deadlines.
    pub async fn list_account_summary_with_options(
        &self,
        options: SnapshotOptions,
    ) -> Result<Vec<AccountSummaryRow>, RithmicError> {
        let (account, _positions) = self
            .collect_snapshot(options, SnapshotMode::Account, "account summary")
            .await?;

        Ok(account)
    }

    /// Request a PnL snapshot and return its typed instrument position rows.
    ///
    /// The rows are collected from `InstrumentPnLPositionUpdate` frames marked
    /// `is_snapshot = true`. An account whose snapshot contains only the
    /// account-summary row returns `Ok(vec![])`, while a timeout with no
    /// snapshot frames at all returns [`RithmicError::Timeout`].
    pub async fn list_positions(&self) -> Result<Vec<PositionRow>, RithmicError> {
        self.list_positions_with_options(SnapshotOptions::default())
            .await
    }

    /// [`Self::list_positions`] with explicit deadlines.
    pub async fn list_positions_with_options(
        &self,
        options: SnapshotOptions,
    ) -> Result<Vec<PositionRow>, RithmicError> {
        let (_account, positions) = self
            .collect_snapshot(options, SnapshotMode::Positions, "positions")
            .await?;

        Ok(positions)
    }

    async fn collect_snapshot(
        &self,
        options: SnapshotOptions,
        mode: SnapshotMode,
        label: &str,
    ) -> Result<(Vec<AccountSummaryRow>, Vec<PositionRow>), RithmicError> {
        // Keep the lock alive for the whole request/collection so cloned
        // handles sharing this plant are serialized.
        let lock = Arc::clone(&self.snapshot_lock);
        let _guard = lock.lock().await;

        // Subscribe before asking: snapshot frames can arrive on the
        // subscription channel before the acknowledgement reaches us.
        let mut receiver = self.subscription_receiver.resubscribe();
        let started = Instant::now();
        let deadline = started + options.timeout;

        let ack = tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            self.get_pnl_position_snapshot(),
        )
        .await
        .map_err(|_| {
            RithmicError::Timeout(format!("{label} snapshot acknowledgement timed out"))
        })??;

        if let Some(error) = ack.error {
            return Err(error);
        }

        let mut account_rows = Vec::new();
        let mut position_rows = Vec::new();
        let mut saw_snapshot_frame = false;
        let mut last_frame_at: Option<Instant> = None;

        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err(if saw_snapshot_frame {
                    RithmicError::Timeout(format!(
                        "{label} snapshot did not finish before the deadline"
                    ))
                } else {
                    RithmicError::Timeout(format!(
                        "{label} snapshot timed out with no snapshot frames"
                    ))
                });
            }

            let wake_at = match last_frame_at {
                Some(last) => {
                    let idle_at = last + options.idle_timeout;

                    if now >= idle_at {
                        break;
                    }

                    idle_at.min(deadline)
                }
                None => deadline,
            };

            tokio::select! {
                _ = tokio::time::sleep_until(wake_at) => {
                    let now = Instant::now();

                    if now >= deadline {
                        return Err(if saw_snapshot_frame {
                            RithmicError::Timeout(format!(
                                "{label} snapshot did not finish before the deadline"
                            ))
                        } else {
                            RithmicError::Timeout(format!(
                                "{label} snapshot timed out with no snapshot frames"
                            ))
                        });
                    }

                    break;
                }

                update = receiver.recv() => match update {
                    Ok(update) => {
                        if let Some(error) = &update.error {
                            if error.is_connection_issue() {
                                return Err(error.clone());
                            }
                        }

                        match &update.message {
                            crate::rti::messages::RithmicMessage::AccountPnLPositionUpdate(pnl) => {
                                let is_snapshot = pnl.is_snapshot == Some(true)
                                    || (options.accept_unspecified_snapshot && pnl.is_snapshot.is_none());

                                if is_snapshot {
                                    saw_snapshot_frame = true;
                                    last_frame_at = Some(Instant::now());
                                    account_rows.push(AccountSummaryRow::from(pnl));

                                    if mode == SnapshotMode::Account && !account_rows.is_empty() {
                                        break;
                                    }
                                }
                            }

                            crate::rti::messages::RithmicMessage::InstrumentPnLPositionUpdate(pnl) => {
                                let is_snapshot = pnl.is_snapshot == Some(true)
                                    || (options.accept_unspecified_snapshot && pnl.is_snapshot.is_none());

                                if is_snapshot {
                                    saw_snapshot_frame = true;
                                    last_frame_at = Some(Instant::now());
                                    position_rows.push(PositionRow::from(pnl));
                                }
                            }

                            crate::rti::messages::RithmicMessage::ForcedLogout(_) => {
                                return Err(RithmicError::ForcedLogout(
                                    "forced logout during snapshot".to_string(),
                                ));
                            }

                            crate::rti::messages::RithmicMessage::ConnectionError
                            | crate::rti::messages::RithmicMessage::HeartbeatTimeout => {
                                return Err(RithmicError::ConnectionClosed);
                            }

                            _ => {}
                        }
                    }

                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        self.record_lag(skipped);
                        continue;
                    }

                    Err(broadcast::error::RecvError::Closed) => {
                        return Err(RithmicError::ConnectionClosed);
                    }
                }
            }
        }

        if !saw_snapshot_frame {
            return Err(RithmicError::Timeout(format!(
                "{label} snapshot timed out with no snapshot frames"
            )));
        }

        Ok((account_rows, position_rows))
    }

    /// Stop PnL and position updates for this handle's account.
    ///
    /// # Returns
    /// The server's acknowledgement. A refusal is `Ok` with
    /// [`error`](RithmicResponse::error) set.
    pub async fn unsubscribe_pnl_updates(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::UnsubscribePnlUpdates {
            account: self.account.clone(),
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Configure this PnL plant session (template 24).
    ///
    /// Rithmic applies only `add_proto_srvr_timestamp` here, and only on a
    /// `user_type` `Fcm` or `Ib` login. Without that flag, updates carry no
    /// `proto_srvr_rcvd_*` stamps.
    ///
    /// # Returns
    /// The server's acknowledgement. A refusal is `Ok` with
    /// [`error`](RithmicResponse::error) set.
    pub async fn set_session_config(
        &self,
        config: SessionConfig,
    ) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = PnlPlantCommand::SetSessionConfig {
            config,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }
}

impl Clone for RithmicPnlPlantHandle {
    fn clone(&self) -> Self {
        RithmicPnlPlantHandle {
            account: Arc::clone(&self.account),
            sender: self.sender.clone(),
            shared: Arc::clone(&self.shared),
            snapshot_lock: Arc::clone(&self.snapshot_lock),
            subscription_receiver: self.subscription_receiver.resubscribe(),
        }
    }
}

#[cfg(test)]
mod tests;
