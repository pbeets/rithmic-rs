use std::{convert::Infallible, sync::Arc};
use tracing::{error, info};

use tokio::{
    sync::{broadcast, mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    ConnectStrategy,
    api::receiver_api::RithmicResponse,
    config::{LoginConfig, RithmicConfig},
    error::RithmicError,
    health::PlantHealthSnapshot,
    plants::{
        actor::Plant,
        await_all_responses, await_first_response,
        kind::{Cx, PlantCommand, PlantKind},
    },
    request_handler::{PendingReplay, RequestResult},
    rti::{
        messages::RithmicMessage, request_login::SysInfraType, request_tick_bar_update,
        request_time_bar_update,
    },
    supervisor::{ReconnectPolicy, SupervisorEvent, SupervisorShared, SupervisorStats},
    types::{
        BarReplayRequest, TickBarReplayRequest, TimeBarReplayRequest, TimeBarType,
        VolumeProfileMinuteBarsRequest,
    },
};

/// Default subscription channel capacity.
const DEFAULT_SUBSCRIPTION_CAPACITY: usize = 10_000;

/// What a [`RithmicHistoryPlantHandle`] asks the plant's task to do.
pub(crate) enum HistoryPlantCommand {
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
    Replay {
        query: ReplayQuery,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    SubscribeTimeBarUpdates {
        symbol: String,
        exchange: String,
        bar_type: TimeBarType,
        bar_type_period: i32,
        request: request_time_bar_update::Request,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
    SubscribeTickBarUpdates {
        symbol: String,
        exchange: String,
        bar_type: request_tick_bar_update::BarType,
        bar_sub_type: request_tick_bar_update::BarSubType,
        bar_type_specifier: String,
        request: request_tick_bar_update::Request,
        response_sender: oneshot::Sender<Result<Vec<RithmicResponse>, RithmicError>>,
    },
}

/// The request behind a [`HistoryPlantCommand::Replay`].
pub(crate) enum ReplayQuery {
    Time(TimeBarReplayRequest),
    Tick(TickBarReplayRequest),
    Volume(VolumeProfileMinuteBarsRequest),
    RangeBar(BarReplayRequest),
    VolumeBar(BarReplayRequest),
}

impl ReplayQuery {
    fn complete_past(&self) -> Option<i32> {
        match self {
            ReplayQuery::Time(query) => query.complete_past,
            ReplayQuery::Tick(query) => query.complete_past,
            ReplayQuery::Volume(_) | ReplayQuery::RangeBar(_) | ReplayQuery::VolumeBar(_) => None,
        }
    }
}

/// Historical market data from Rithmic: past ticks and past bars.
///
/// Connect once, log in, then ask for whatever window of history you need. The
/// plant runs on its own background task; you talk to it through a
/// [`RithmicHistoryPlantHandle`], which is cheap to clone and safe to share
/// between tasks.
///
/// # Getting data out
///
/// Every loader returns a `Vec<RithmicResponse>`. Each entry wraps a
/// [`RithmicMessage`], so you match on it to get at the numbers:
///
/// ```no_run
/// # use rithmic_rs::{RithmicResponse, rti::messages::RithmicMessage};
/// # fn demo(ticks: Vec<RithmicResponse>) {
/// for response in &ticks {
///     if let Some(error) = &response.error {
///         eprintln!("{error}");
///         continue;
///     }
///
///     let RithmicMessage::ResponseTickBarReplay(tick) = &response.message else { continue };
///     if !tick.data_bar_ssboe.is_empty() {
///         println!("{:?} @ {:?}", tick.close_price, tick.data_bar_ssboe);
///     }
/// }
/// # }
/// ```
///
/// The `Vec` has three quirks:
///
/// - **An end marker carries no bar.** It has the same message type as the
///   data frames, with empty `data_bar_ssboe` for tick, range and volume bars
///   or no `marker` for time bars. Check its
///   [`error`](RithmicResponse::error) for a replay the server ended early.
///   With `complete_past`, the last entry can be a data bar whose
///   [`has_more`](RithmicResponse::has_more) is still true.
/// - **Times are Unix seconds as `i32`,** both going in and coming back. This
///   is Rithmic's own type and it overflows in 2038. Daily and weekly time bars
///   are the exception: they use `YYYYMMDD` dates; see
///   [`load_time_bars`](RithmicHistoryPlantHandle::load_time_bars).
/// - **Tick bars carry two timestamps.** `data_bar_ssboe` and `data_bar_usecs`
///   are two-element arrays holding the bar's open and close: index 0 is when
///   the bar started, index 1 is when it ended. For one-tick bars both describe
///   the same trade. See [`load_ticks_all`](RithmicHistoryPlantHandle::load_ticks_all)
///   for a quirk in the first record's open.
///
/// # Which loader do I want?
///
/// | You want | Use | Records |
/// |---|---|---|
/// | Individual trades | [`load_ticks_all`] | one per trade |
/// | Bars of N trades | [`load_tick_bars`] / [`load_tick_bars_all`] | one per N trades |
/// | Bars of a fixed duration | [`load_time_bars`] / [`load_time_bars_all`] | one per interval |
/// | Range bars | [`load_range_bar_replay`] | one per range bar |
/// | Volume bars | [`load_volume_bar_replay`] | one per volume bar |
/// | Volume traded at each price | [`load_volume_profile_minute_bars`] | one per minute |
/// | Tick bars from a [`TickBarReplayRequest`] | [`load_tick_bar_replay`] | one per N trades |
/// | Time bars from a [`TimeBarReplayRequest`] | [`load_time_bar_replay`] | one per interval |
///
/// The struct forms take every field of the request, including
/// `user_max_count`, and send it as given: set `resume_bars` yourself to lift
/// the 10,000-record cap.
///
/// # Limits on one replay
///
/// - **10,000 records.** The plain methods stop there without saying so. The
///   `_all` methods lift the cap; prefer them.
/// - **About four seconds of streaming.** The server then cuts the reply short
///   and the plant asks it to continue, so you still get the whole window.
///   Time bar replays can occasionally stop here without warning, so check the
///   last bar reaches the end of your window. See [`load_ticks_all`].
///
/// [`load_ticks_all`]: RithmicHistoryPlantHandle::load_ticks_all
/// [`load_tick_bars`]: RithmicHistoryPlantHandle::load_tick_bars
/// [`load_tick_bars_all`]: RithmicHistoryPlantHandle::load_tick_bars_all
/// [`load_time_bars`]: RithmicHistoryPlantHandle::load_time_bars
/// [`load_time_bars_all`]: RithmicHistoryPlantHandle::load_time_bars_all
/// [`load_range_bar_replay`]: RithmicHistoryPlantHandle::load_range_bar_replay
/// [`load_volume_bar_replay`]: RithmicHistoryPlantHandle::load_volume_bar_replay
/// [`load_volume_profile_minute_bars`]: RithmicHistoryPlantHandle::load_volume_profile_minute_bars
/// [`load_tick_bar_replay`]: RithmicHistoryPlantHandle::load_tick_bar_replay
/// [`load_time_bar_replay`]: RithmicHistoryPlantHandle::load_time_bar_replay
///
/// # Example
///
/// ```no_run
/// use rithmic_rs::{
///     ConnectStrategy, RithmicConfig, RithmicEnv, RithmicHistoryPlant,
///     rti::messages::RithmicMessage,
/// };
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // Credentials come from the environment; see examples/.env.blank.
///     let config = RithmicConfig::from_env(RithmicEnv::Demo)?;
///
///     let plant =
///         RithmicHistoryPlant::connect(&config, ConnectStrategy::Retry).await?;
///
///     let handle = plant.get_handle();
///     handle.login().await?;
///
///     let now = std::time::SystemTime::now()
///         .duration_since(std::time::UNIX_EPOCH)?
///         .as_secs() as i32;
///
///     // Every trade in the last hour, however many that is.
///     let ticks = handle
///         .load_ticks_all("ESZ6".to_string(), "CME".to_string(), now - 3600, now)
///         .await?;
///
///     for response in &ticks {
///         if let RithmicMessage::ResponseTickBarReplay(tick) = &response.message {
///             println!("{:?}", tick.close_price);
///         }
///     }
///
///     handle.disconnect().await?;
///     Ok(())
/// }
/// ```
///
/// # Runnable examples
///
/// - [`load_historical_ticks.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/load_historical_ticks.rs)
///   Load a window of trades.
/// - [`backfill.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/backfill.rs)
///   Backfill large windows and check you got all of them.
/// - [`load_historical_bars.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/load_historical_bars.rs)
///   Load five-minute bars.
/// - [`reconnect.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/reconnect.rs)
///   Survive a dropped connection.
/// - [`.env.blank`](https://github.com/pbeets/rithmic-rs/blob/main/examples/.env.blank)
///   The credentials the examples expect.
#[derive(Debug)]
pub struct RithmicHistoryPlant {
    pub(crate) connection_handle: JoinHandle<()>,
    sender: mpsc::Sender<HistoryPlantCommand>,
    subscription_sender: broadcast::Sender<RithmicResponse>,
    shared: Arc<SupervisorShared>,
}

impl RithmicHistoryPlant {
    /// Connect to the Rithmic history plant.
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
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        Self::connect_inner(config, strategy, None).await
    }

    /// Connect with opt-in reconnection supervision.
    pub async fn connect_with_supervisor(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        Self::connect_inner(config, strategy, Some(policy)).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_supervised(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_with_policy(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    /// Alias for [`Self::connect_with_supervisor`].
    pub async fn connect_with_reconnect(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: ReconnectPolicy,
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        Self::connect_with_supervisor(config, strategy, policy).await
    }

    async fn connect_inner(
        config: &RithmicConfig,
        strategy: ConnectStrategy,
        policy: Option<ReconnectPolicy>,
    ) -> Result<RithmicHistoryPlant, RithmicError> {
        let (req_tx, req_rx) = mpsc::channel::<HistoryPlantCommand>(32);

        let capacity = config
            .subscription_capacity
            .unwrap_or(DEFAULT_SUBSCRIPTION_CAPACITY);

        let (sub_tx, _sub_rx) = broadcast::channel::<RithmicResponse>(capacity);

        let mut history_plant = match policy {
            Some(policy) => {
                let shared = SupervisorShared::new(HistoryPlant::SOURCE);
                Plant::new_supervised(
                    HistoryPlant,
                    req_rx,
                    sub_tx.clone(),
                    config,
                    strategy,
                    policy,
                    shared,
                )
                .await?
            }
            None => Plant::new(HistoryPlant, req_rx, sub_tx.clone(), config, strategy).await?,
        };
        let shared = history_plant.shared.clone();

        let connection_handle = tokio::spawn(async move {
            history_plant.run().await;
        });

        Ok(RithmicHistoryPlant {
            connection_handle,
            sender: req_tx,
            subscription_sender: sub_tx,
            shared,
        })
    }
}

impl RithmicHistoryPlant {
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

    /// Get a handle to log in, load history and subscribe to live bars.
    ///
    /// Every handle talks to the same connection. Each gets its own
    /// [`subscription_receiver`](RithmicHistoryPlantHandle::subscription_receiver),
    /// which sees every update sent after the handle was made.
    pub fn get_handle(&self) -> RithmicHistoryPlantHandle {
        RithmicHistoryPlantHandle {
            sender: self.sender.clone(),
            subscription_receiver: self.subscription_sender.subscribe(),
            subscription_sender: self.subscription_sender.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The history plant's commands. It loads nothing after login.
#[derive(Debug, Default)]
struct HistoryPlant;

impl PlantKind for HistoryPlant {
    type Command = HistoryPlantCommand;
    type Tag = Infallible;

    const SOURCE: &'static str = "history_plant";
    const INFRA: SysInfraType = SysInfraType::HistoryPlant;

    fn shared(command: HistoryPlantCommand) -> Result<PlantCommand, HistoryPlantCommand> {
        match command {
            HistoryPlantCommand::Close => Ok(PlantCommand::Close),
            HistoryPlantCommand::Abort => Ok(PlantCommand::Abort),

            HistoryPlantCommand::GetSystemInfo { response_sender } => {
                Ok(PlantCommand::GetSystemInfo { response_sender })
            }

            HistoryPlantCommand::Login {
                config,
                response_sender,
            } => Ok(PlantCommand::Login {
                config,
                response_sender,
            }),

            HistoryPlantCommand::Logout { response_sender } => {
                Ok(PlantCommand::Logout { response_sender })
            }

            command => Err(command),
        }
    }

    fn on_command(&mut self, command: HistoryPlantCommand, cx: &mut Cx<'_, Infallible>) {
        match command {
            HistoryPlantCommand::Replay {
                query,
                response_sender,
            } => {
                let replay =
                    PendingReplay::new(response_sender).complete_past(query.complete_past());

                cx.send_replay(
                    |api| match query {
                        ReplayQuery::Time(query) => api.request_time_bar_replay(&query),
                        ReplayQuery::Tick(query) => api.request_tick_bar_replay(&query),
                        ReplayQuery::RangeBar(query) => api.request_range_bar_replay(&query),
                        ReplayQuery::VolumeBar(query) => api.request_volume_bar_replay(&query),
                        ReplayQuery::Volume(query) => {
                            api.request_volume_profile_minute_bars(&query)
                        }
                    },
                    replay,
                )
            }

            HistoryPlantCommand::SubscribeTimeBarUpdates {
                symbol,
                exchange,
                bar_type,
                bar_type_period,
                request,
                response_sender,
            } => cx.send_for(
                |api| {
                    api.request_time_bar_update(
                        &symbol,
                        &exchange,
                        bar_type,
                        bar_type_period,
                        request,
                    )
                },
                response_sender,
            ),

            HistoryPlantCommand::SubscribeTickBarUpdates {
                symbol,
                exchange,
                bar_type,
                bar_sub_type,
                bar_type_specifier,
                request,
                response_sender,
            } => cx.send_for(
                |api| {
                    api.request_tick_bar_update(
                        &symbol,
                        &exchange,
                        bar_type,
                        bar_sub_type,
                        &bar_type_specifier,
                        request,
                    )
                },
                response_sender,
            ),

            HistoryPlantCommand::Close
            | HistoryPlantCommand::Abort
            | HistoryPlantCommand::GetSystemInfo { .. }
            | HistoryPlantCommand::Login { .. }
            | HistoryPlantCommand::Logout { .. } => {
                unreachable!("the plant handles the commands every plant shares")
            }
        }
    }

    fn on_reply(&mut self, tag: Infallible, _reply: RequestResult) {
        match tag {}
    }
}

/// The way you talk to a [`RithmicHistoryPlant`].
///
/// Get one from [`RithmicHistoryPlant::get_handle`], call
/// [`login`](Self::login), then use the `load_*` methods to pull history. The
/// handle is cheap to clone and can be shared across tasks; every clone talks to
/// the same connection.
///
/// Live bar subscriptions are different from the loaders: `subscribe_*` returns
/// only an acknowledgement, and the bars arrive on
/// [`subscription_receiver`](Self::subscription_receiver).
///
/// A server refusal of a subscription, or of [`get_system_info`](Self::get_system_info),
/// comes back as `Ok` with [`RithmicResponse::error`] set, so check it.
/// `Err(ConnectionClosed)` means the plant has stopped or is disconnecting.
///
/// See [`RithmicHistoryPlant`] for what the responses look like and which loader
/// to reach for.
pub struct RithmicHistoryPlantHandle {
    sender: mpsc::Sender<HistoryPlantCommand>,
    subscription_sender: broadcast::Sender<RithmicResponse>,
    shared: Arc<SupervisorShared>,

    /// Live bars from the `subscribe_*` methods, and connection events.
    ///
    /// Replayed history does not come here; the `load_*` calls return it. A
    /// [`broadcast`] receiver: if you fall more than the
    /// [`subscription_capacity`](crate::RithmicConfigBuilder::subscription_capacity)
    /// behind (10,000 by default), `recv` returns `RecvError::Lagged` and the
    /// skipped updates are gone.
    pub subscription_receiver: broadcast::Receiver<RithmicResponse>,
}

impl std::fmt::Debug for RithmicHistoryPlantHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RithmicHistoryPlantHandle")
            .field("sender", &self.sender)
            .field("subscription_sender", &self.subscription_sender)
            .finish_non_exhaustive()
    }
}

impl RithmicHistoryPlantHandle {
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

    /// Ask the server which Rithmic systems it offers.
    ///
    /// The reply is a [`RithmicMessage::ResponseRithmicSystemInfo`] listing
    /// the system names and whether each supports aggregated quotes.
    pub async fn get_system_info(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = HistoryPlantCommand::GetSystemInfo {
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Log in to the Rithmic History plant
    ///
    /// This must be called before requesting historical data.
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

    /// Log in to the Rithmic History plant with custom configuration
    ///
    /// This must be called before requesting historical data.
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
        info!("history_plant: logging in");

        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();
        let mut config = config;

        config.aggregated_quotes = None;

        let command = HistoryPlantCommand::Login {
            config,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;
        let response = await_first_response(rx).await?;

        if let Some(err) = response.error.clone() {
            error!("history_plant: login failed {:?}", err);

            return Err(err);
        }

        // The actor owns the session: it heartbeats before this reply reaches
        // us, whether or not anyone is still waiting for it.
        if let RithmicMessage::ResponseLogin(resp) = &response.message {
            if let Some(session_id) = &resp.unique_user_id {
                info!("history_plant: session id: {}", session_id);
            }
        }

        info!("history_plant: logged in");

        Ok(response)
    }

    /// Log out and close the connection.
    ///
    /// Waits for the logout reply, then closes the WebSocket whether or not
    /// the logout succeeded. Requests still waiting, and anything sent later
    /// from any handle, fail with [`RithmicError::ConnectionClosed`]. Use
    /// [`RithmicHistoryPlant::await_shutdown`] to wait for the plant to stop.
    ///
    /// # Returns
    /// The logout reply, or [`RithmicError::ConnectionClosed`] if the plant
    /// had already stopped.
    pub async fn disconnect(&self) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = HistoryPlantCommand::Logout {
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;
        // Held rather than propagated here so that `Close` is queued either way.
        // See `RithmicOrderPlantHandle::disconnect`.
        let outcome = rx.await.map_err(|_| RithmicError::ConnectionClosed);
        let _ = self.sender.send(HistoryPlantCommand::Close).await;

        let response = outcome??
            .into_iter()
            .next()
            .ok_or(RithmicError::EmptyResponse)?;

        Ok(response)
    }

    /// Immediately shut down the history plant actor without a graceful logout.
    ///
    /// Use when the connection is known to be dead and a graceful
    /// [`disconnect`](Self::disconnect) would not get through. Waiting
    /// requests, replays included, fail with [`RithmicError::ConnectionClosed`],
    /// and the subscription channel gets a [`RithmicMessage::ConnectionError`].
    ///
    /// Does not wait. Safe to call if the plant has already stopped. If the
    /// plant's command queue is full, the abort is dropped.
    pub fn abort(&self) {
        let _ = self.sender.try_send(HistoryPlantCommand::Abort);
    }

    /// Load bars that each aggregate a fixed number of trades.
    ///
    /// `bar_length = 5` gives one bar per five trades. `bar_length = 1` gives one
    /// bar per trade.
    ///
    /// Returns **at most 10,000 bars**, with no sign when the result was cut
    /// short. Use [`load_tick_bars_all`](Self::load_tick_bars_all) for the whole
    /// window.
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_length` - Trades per bar, at least 1
    /// * `start_time_sec` - Window start, Unix seconds
    /// * `end_time_sec` - Window end, Unix seconds
    ///
    /// # Returns
    /// One response per bar, followed by an end marker carrying no data.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the symbol or exchange is empty,
    ///   `bar_length` is 0, either timestamp is not positive, or the window ends
    ///   before it starts. Nothing is sent.
    /// * [`RithmicError::ConnectionClosed`] if the history plant has shut down.
    pub async fn load_tick_bars(
        &self,
        symbol: String,
        exchange: String,
        bar_length: u32,
        start_time_sec: i32,
        end_time_sec: i32,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.load_tick_bar_replay(
            TickBarReplayRequest::new()
                .symbol(symbol)
                .exchange(exchange)
                .bar_length(bar_length)
                .start_time_sec(start_time_sec)
                .end_time_sec(end_time_sec),
        )
        .await
    }

    /// Load tick bars from a [`TickBarReplayRequest`] you build yourself.
    ///
    /// The positional tick loaders all end up here. Use this form to reach
    /// fields they do not expose, such as
    /// [`user_max_count`](TickBarReplayRequest::user_max_count) or a raw
    /// [`bar_type_specifier`](TickBarReplayRequest::bar_type_specifier), or
    /// [`complete_past`](TickBarReplayRequest::complete_past). The request is
    /// sent exactly as given; `complete_past` stays on the client.
    ///
    /// Without [`.resume_bars(true)`](TickBarReplayRequest::resume_bars), the
    /// server caps the reply at 10,000 records and gives no sign it did. The
    /// `_all` loaders set that flag for you. See
    /// [`load_ticks_all`](Self::load_ticks_all) for how truncated replies are
    /// continued.
    ///
    /// The window here is always Unix seconds. Only daily and weekly time bars
    /// take `YYYYMMDD` dates; see [`load_time_bar_replay`](Self::load_time_bar_replay).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rithmic_rs::{RithmicHistoryPlantHandle, TickBarReplayRequest};
    /// # async fn example(
    /// #     handle: RithmicHistoryPlantHandle,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let request = TickBarReplayRequest::new()
    ///     .symbol("ESZ6")
    ///     .exchange("CME")
    ///     .bar_length(5)
    ///     .start_time_sec(1_750_000_000)
    ///     .end_time_sec(1_750_003_600)
    ///     .resume_bars(true)
    ///     .user_max_count(50_000);
    ///
    /// let bars = handle.load_tick_bar_replay(request).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Returns
    /// One response per bar, followed by an end marker carrying no data. With
    /// `complete_past` set, the last entry may instead be the first bar
    /// starting after that second.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the request fails
    ///   [`validate`](TickBarReplayRequest::validate). Nothing is sent.
    /// * [`RithmicError::ConnectionClosed`] if the history plant has shut down.
    pub async fn load_tick_bar_replay(
        &self,
        request: TickBarReplayRequest,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        request.validate()?;

        self.replay(ReplayQuery::Tick(request)).await
    }

    /// Load range bars from a [`BarReplayRequest`] you build yourself.
    ///
    /// Without [`.resume_bars(true)`](BarReplayRequest::resume_bars), the server
    /// caps the reply at 10,000 records and gives no sign it did.
    ///
    /// For live bars, call
    /// [`subscribe_range_bar_updates`](Self::subscribe_range_bar_updates).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rithmic_rs::{BarReplayRequest, RithmicHistoryPlantHandle};
    /// # async fn example(
    /// #     handle: RithmicHistoryPlantHandle,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let request = BarReplayRequest::new()
    ///     .symbol("ESZ6")
    ///     .exchange("CME")
    ///     .bar_type_specifier("10")
    ///     .start_time_sec(1_750_000_000)
    ///     .end_time_sec(1_750_003_600)
    ///     .resume_bars(true);
    ///
    /// let bars = handle.load_range_bar_replay(request).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Returns
    /// One [`RithmicMessage::ResponseTickBarReplay`] per bar, followed by an end
    /// marker carrying no data. If the server refuses the request, the last
    /// response has [`error`](RithmicResponse::error) set.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the request fails
    ///   [`validate`](BarReplayRequest::validate). Nothing is sent.
    /// * [`RithmicError::RequestRejected`] if the server refuses to continue a
    ///   reply it cut short.
    /// * [`RithmicError::ConnectionClosed`] if the history plant has shut down.
    pub async fn load_range_bar_replay(
        &self,
        request: BarReplayRequest,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        request.validate()?;

        self.replay(ReplayQuery::RangeBar(request)).await
    }

    /// Load volume bars from a [`BarReplayRequest`] you build yourself.
    ///
    /// For the volume traded at each price, see
    /// [`load_volume_profile_minute_bars`](Self::load_volume_profile_minute_bars).
    ///
    /// Without [`.resume_bars(true)`](BarReplayRequest::resume_bars), the server
    /// caps the reply at 10,000 records and gives no sign it did.
    ///
    /// For live bars, call
    /// [`subscribe_volume_bar_updates`](Self::subscribe_volume_bar_updates).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rithmic_rs::{BarReplayRequest, RithmicHistoryPlantHandle};
    /// # async fn example(
    /// #     handle: RithmicHistoryPlantHandle,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let request = BarReplayRequest::new()
    ///     .symbol("ESZ6")
    ///     .exchange("CME")
    ///     .bar_type_specifier("500")
    ///     .start_time_sec(1_750_000_000)
    ///     .end_time_sec(1_750_003_600)
    ///     .resume_bars(true);
    ///
    /// let bars = handle.load_volume_bar_replay(request).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Returns
    /// One [`RithmicMessage::ResponseTickBarReplay`] per bar, followed by an end
    /// marker carrying no data. If the server refuses the request, the last
    /// response has [`error`](RithmicResponse::error) set.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the request fails
    ///   [`validate`](BarReplayRequest::validate). Nothing is sent.
    /// * [`RithmicError::RequestRejected`] if the server refuses to continue a
    ///   reply it cut short.
    /// * [`RithmicError::ConnectionClosed`] if the history plant has shut down.
    pub async fn load_volume_bar_replay(
        &self,
        request: BarReplayRequest,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        request.validate()?;

        self.replay(ReplayQuery::VolumeBar(request)).await
    }

    /// Load every trade in the window, however many there are.
    ///
    /// Each response is one trade. There is no 10,000 record limit, so you get
    /// the whole window in one call: an hour of a liquid contract runs well past
    /// 10,000 trades. For the capped replay, call
    /// [`load_tick_bars`](Self::load_tick_bars) with `bar_length = 1`.
    ///
    /// # How it works
    ///
    /// A normal replay stops at 10,000 records and does not say so. The closing
    /// response looks the same whether it was cut short or not. Setting Rithmic's
    /// `resume_bars` flag on the request lifts that limit, and the server sends
    /// the rest on the same request. There is no paging and no second call.
    ///
    /// # Truncation
    ///
    /// The server also stops streaming a reply after about four seconds and
    /// sends a truncation notice. The plant asks it to continue, so this call
    /// still returns the whole window; each continuation adds about four
    /// seconds. If the server refuses to continue, this returns
    /// [`RithmicError::RequestRejected`] rather than a partial window. If it ends
    /// the replay early any other way, this returns `Ok` and the last frame has
    /// [`error`](RithmicResponse::error) set.
    ///
    /// Replays have also been seen to stop early with no notice. A 60-day window
    /// of one-minute bars came back 7.5 days short, and some servers end a tick
    /// replay at exactly 500,000 ticks. Check that the last record reaches the
    /// end of your window, and request the rest if not.
    ///
    /// A very large window may get no reply at all, so wrap the call in a
    /// timeout of your own.
    ///
    /// Rithmic does not document this. It was observed and may change.
    ///
    /// # Cost
    ///
    /// The whole window is collected in memory before it returns. A full 23-hour
    /// ES session runs to hundreds of thousands of records, so ask for the window
    /// you need rather than a day at a time.
    ///
    /// # First record's open time
    ///
    /// Rithmic stamps the **first** record's open time with the second you asked
    /// for, at microsecond 0, rather than the trade's own time. Since the request
    /// is second-granular, that open can read up to a second early. The close
    /// time (index 1 of `data_bar_ssboe` / `data_bar_usecs`) is always the real
    /// trade time, so prefer it if you are ordering or bucketing trades. The
    /// crate passes the values through untouched.
    ///
    /// # Example
    /// See [`load_historical_ticks.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/load_historical_ticks.rs).
    pub async fn load_ticks_all(
        &self,
        symbol: String,
        exchange: String,
        start_time_sec: i32,
        end_time_sec: i32,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.load_tick_bars_all(symbol, exchange, 1, start_time_sec, end_time_sec)
            .await
    }

    /// Load every fixed-trade-count bar in the window, however many there are.
    ///
    /// The uncapped form of [`load_tick_bars`](Self::load_tick_bars). See
    /// [`load_ticks_all`](Self::load_ticks_all) for how the cap is lifted and
    /// what it costs in memory.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the symbol or exchange is empty,
    ///   `bar_length` is 0, either timestamp is not positive, or the window ends
    ///   before it starts. Nothing is sent.
    pub async fn load_tick_bars_all(
        &self,
        symbol: String,
        exchange: String,
        bar_length: u32,
        start_time_sec: i32,
        end_time_sec: i32,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.load_tick_bar_replay(
            TickBarReplayRequest::new()
                .symbol(symbol)
                .exchange(exchange)
                .bar_length(bar_length)
                .start_time_sec(start_time_sec)
                .end_time_sec(end_time_sec)
                .resume_bars(true),
        )
        .await
    }

    /// Load every time bar in the window, however many there are.
    ///
    /// The uncapped form of [`load_time_bars`](Self::load_time_bars). One-second
    /// bars pass 10,000 in under three hours, so this is the one you usually
    /// want. See [`load_ticks_all`](Self::load_ticks_all) for how the cap is
    /// lifted, the server's other limits, and the memory a window costs.
    ///
    /// Daily and weekly bars use `YYYYMMDD` dates, not Unix seconds; see
    /// [`load_time_bars`](Self::load_time_bars).
    ///
    /// # Example
    ///
    /// Replays occasionally stop early without notice, so for a large window
    /// check the newest bar and ask for the rest:
    ///
    /// ```no_run
    /// # use rithmic_rs::{
    /// #     RithmicHistoryPlantHandle, TimeBarType, rti::messages::RithmicMessage,
    /// # };
    /// # async fn demo(handle: RithmicHistoryPlantHandle, start: i32, end: i32)
    /// #     -> Result<(), rithmic_rs::RithmicError> {
    /// let (symbol, exchange) = ("ESZ6".to_string(), "CME".to_string());
    ///
    /// let mut bars = handle
    ///     .load_time_bars_all(
    ///         symbol.clone(),
    ///         exchange.clone(),
    ///         TimeBarType::MinuteBar,
    ///         1,
    ///         start,
    ///         end,
    ///     )
    ///     .await?;
    ///
    /// loop {
    ///     let newest = bars.iter().rev().find_map(|r| match &r.message {
    ///         RithmicMessage::ResponseTimeBarReplay(bar) => bar.marker,
    ///         _ => None,
    ///     });
    ///
    ///     let Some(from) = newest else { break };
    ///
    ///     if from + 60 > end {
    ///         break;
    ///     }
    ///
    ///     let rest = handle
    ///         .load_time_bars_all(
    ///             symbol.clone(),
    ///             exchange.clone(),
    ///             TimeBarType::MinuteBar,
    ///             1,
    ///             from,
    ///             end,
    ///         )
    ///         .await?;
    ///
    ///     if rest.iter().all(|r| r.rp_code().is_some_and(|c| !c.is_empty())) {
    ///         break; // nothing newer came back
    ///     }
    ///
    ///     bars.pop(); // the previous reply's end marker
    ///     bars.extend(rest);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`backfill.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/backfill.rs)
    /// does this for several windows and reports whether each is complete.
    pub async fn load_time_bars_all(
        &self,
        symbol: String,
        exchange: String,
        bar_type: TimeBarType,
        bar_type_period: i32,
        start_time_sec: i32,
        end_time_sec: i32,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.load_time_bar_replay(
            TimeBarReplayRequest::new()
                .symbol(symbol)
                .exchange(exchange)
                .bar_type(bar_type)
                .bar_type_period(bar_type_period)
                .start_time_sec(start_time_sec)
                .end_time_sec(end_time_sec)
                .resume_bars(true),
        )
        .await
    }

    /// Load bars covering a fixed span of time each.
    ///
    /// `bar_type` picks the unit (second, minute, day or week) and
    /// `bar_type_period` how many of them per bar. `MinuteBar` with a period of
    /// 5 gives five-minute bars.
    ///
    /// Each bar carries a `marker`, plus its open, high, low, close, volume and
    /// trade count. For second and minute bars the `marker` is the time the bar
    /// **closed**, in Unix seconds.
    ///
    /// Daily and weekly bars use `YYYYMMDD` dates instead (e.g. `20260914`), for
    /// both the window and the `marker`, despite the `_sec` argument names.
    /// Unix seconds there return an empty reply, not an error.
    ///
    /// Returns **at most 10,000 bars**, with no sign when the result was cut
    /// short. Use [`load_time_bars_all`](Self::load_time_bars_all) for the whole
    /// window.
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_type` - `SecondBar`, `MinuteBar`, `DailyBar` or `WeeklyBar`
    /// * `bar_type_period` - How many of those units per bar
    /// * `start_time_sec` - Window start: Unix seconds, or `YYYYMMDD` for daily
    ///   and weekly bars
    /// * `end_time_sec` - Window end, in the same form as the start
    ///
    /// # Returns
    /// One response per bar, followed by an end marker carrying no data.
    ///
    /// # Example
    /// See [`load_historical_bars.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/load_historical_bars.rs).
    pub async fn load_time_bars(
        &self,
        symbol: String,
        exchange: String,
        bar_type: TimeBarType,
        bar_type_period: i32,
        start_time_sec: i32,
        end_time_sec: i32,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.load_time_bar_replay(
            TimeBarReplayRequest::new()
                .symbol(symbol)
                .exchange(exchange)
                .bar_type(bar_type)
                .bar_type_period(bar_type_period)
                .start_time_sec(start_time_sec)
                .end_time_sec(end_time_sec),
        )
        .await
    }

    /// Load time bars from a [`TimeBarReplayRequest`] you build yourself.
    ///
    /// The positional time bar loaders all end up here. Use this form to reach
    /// fields they do not expose, such as
    /// [`user_max_count`](TimeBarReplayRequest::user_max_count) or
    /// [`complete_past`](TimeBarReplayRequest::complete_past). The request is
    /// sent exactly as given; `complete_past` stays on the client.
    ///
    /// Without [`.resume_bars(true)`](TimeBarReplayRequest::resume_bars), the
    /// server caps the reply at 10,000 records and gives no sign it did. The
    /// `_all` loaders set that flag for you. See
    /// [`load_ticks_all`](Self::load_ticks_all) for how truncated replies are
    /// continued.
    ///
    /// For daily and weekly bars the window is `YYYYMMDD` dates (e.g.
    /// `20260914`), not Unix seconds; see
    /// [`load_time_bars`](Self::load_time_bars).
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use rithmic_rs::{
    /// #     RithmicHistoryPlantHandle, TimeBarReplayRequest, TimeBarType,
    /// # };
    /// # async fn example(
    /// #     handle: RithmicHistoryPlantHandle,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let request = TimeBarReplayRequest::new()
    ///     .symbol("ESZ6")
    ///     .exchange("CME")
    ///     .bar_type(TimeBarType::MinuteBar)
    ///     .bar_type_period(1)
    ///     .start_time_sec(1_750_000_000)
    ///     .end_time_sec(1_750_086_400)
    ///     .resume_bars(true)
    ///     .user_max_count(20_000);
    ///
    /// let bars = handle.load_time_bar_replay(request).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// See also [`load_historical_bars.rs`](https://github.com/pbeets/rithmic-rs/blob/main/examples/load_historical_bars.rs).
    ///
    /// # Returns
    /// One response per bar, followed by an end marker carrying no data. With
    /// `complete_past` set, the last entry may instead be the first bar
    /// closing after that marker.
    ///
    /// # Errors
    /// * [`RithmicError::InvalidArgument`] if the request fails
    ///   [`validate`](TimeBarReplayRequest::validate). Nothing is sent.
    /// * [`RithmicError::ConnectionClosed`] if the history plant has shut down.
    pub async fn load_time_bar_replay(
        &self,
        request: TimeBarReplayRequest,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        request.validate()?;

        self.replay(ReplayQuery::Time(request)).await
    }

    /// Send a replay request and wait for the whole reply. The plant continues
    /// the replay if the server cuts it short.
    async fn replay(&self, query: ReplayQuery) -> Result<Vec<RithmicResponse>, RithmicError> {
        let (tx, rx) = oneshot::channel();

        let command = HistoryPlantCommand::Replay {
            query,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_all_responses(rx).await
    }

    /// Load minute bars that break volume down by price.
    ///
    /// Each bar reports how much traded at each price during that minute, rather
    /// than a single volume figure. Build the `request` with [`VolumeProfileMinuteBarsRequest`].
    ///
    /// # Returns
    /// One response per minute, followed by an end marker carrying no data.
    ///
    /// # Truncation
    ///
    /// Large windows are cut short and continued automatically, as described on
    /// [`load_ticks_all`](Self::load_ticks_all).
    ///
    /// An empty reply does not always mean nothing traded; it has been seen for
    /// windows that had data moments before. Retry before relying on it.
    pub async fn load_volume_profile_minute_bars(
        &self,
        request: VolumeProfileMinuteBarsRequest,
    ) -> Result<Vec<RithmicResponse>, RithmicError> {
        self.replay(ReplayQuery::Volume(request)).await
    }

    /// Start a live feed of time bars as they complete.
    ///
    /// Unlike the loaders, this does not return the bars. It returns the
    /// server's acknowledgement, and the bars themselves then arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::TimeBar`] when they close.
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_type` - The bar unit: second, minute, day or week
    /// * `bar_type_period` - How many of those units per bar
    pub async fn subscribe_time_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: TimeBarType,
        bar_type_period: i32,
    ) -> Result<RithmicResponse, RithmicError> {
        self.time_bar_updates(
            symbol,
            exchange,
            bar_type,
            bar_type_period,
            request_time_bar_update::Request::Subscribe,
        )
        .await
    }

    /// Stop a feed started by
    /// [`subscribe_time_bar_updates`](Self::subscribe_time_bar_updates). Pass
    /// the same arguments you subscribed with.
    pub async fn unsubscribe_time_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: TimeBarType,
        bar_type_period: i32,
    ) -> Result<RithmicResponse, RithmicError> {
        self.time_bar_updates(
            symbol,
            exchange,
            bar_type,
            bar_type_period,
            request_time_bar_update::Request::Unsubscribe,
        )
        .await
    }

    async fn time_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: TimeBarType,
        bar_type_period: i32,
        request: request_time_bar_update::Request,
    ) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = HistoryPlantCommand::SubscribeTimeBarUpdates {
            symbol: symbol.to_string(),
            exchange: exchange.to_string(),
            bar_type,
            bar_type_period,
            request,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }

    /// Start a live feed of tick bars as they complete.
    ///
    /// Works like [`subscribe_time_bar_updates`](Self::subscribe_time_bar_updates):
    /// the acknowledgement comes back from this call, the bars arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::TickBar`].
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_type` - `TickBar`, `RangeBar` or `VolumeBar`
    /// * `bar_sub_type` - `Regular` or `Custom`
    /// * `bar_type_specifier` - The bar size as a string, e.g. `"1"`; for
    ///   `TickBar`, trades per bar
    pub async fn subscribe_tick_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: request_tick_bar_update::BarType,
        bar_sub_type: request_tick_bar_update::BarSubType,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            bar_type,
            bar_sub_type,
            bar_type_specifier,
            request_tick_bar_update::Request::Subscribe,
        )
        .await
    }

    /// Stop a feed started by
    /// [`subscribe_tick_bar_updates`](Self::subscribe_tick_bar_updates). Pass
    /// the same arguments you subscribed with.
    pub async fn unsubscribe_tick_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: request_tick_bar_update::BarType,
        bar_sub_type: request_tick_bar_update::BarSubType,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            bar_type,
            bar_sub_type,
            bar_type_specifier,
            request_tick_bar_update::Request::Unsubscribe,
        )
        .await
    }

    /// Start a live feed of regular range bars as they complete.
    ///
    /// The acknowledgement comes back from this call, the bars arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::TickBar`].
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_type_specifier` - The bar size as a string
    pub async fn subscribe_range_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            request_tick_bar_update::BarType::RangeBar,
            request_tick_bar_update::BarSubType::Regular,
            bar_type_specifier,
            request_tick_bar_update::Request::Subscribe,
        )
        .await
    }

    /// Stop a feed started by
    /// [`subscribe_range_bar_updates`](Self::subscribe_range_bar_updates). Pass
    /// the same arguments you subscribed with.
    pub async fn unsubscribe_range_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            request_tick_bar_update::BarType::RangeBar,
            request_tick_bar_update::BarSubType::Regular,
            bar_type_specifier,
            request_tick_bar_update::Request::Unsubscribe,
        )
        .await
    }

    /// Start a live feed of regular volume bars as they complete.
    ///
    /// The acknowledgement comes back from this call, the bars arrive on
    /// [`subscription_receiver`](Self::subscription_receiver) as
    /// [`RithmicMessage::TickBar`].
    ///
    /// # Arguments
    /// * `symbol` - The trading symbol, e.g. `"ESZ6"`
    /// * `exchange` - The exchange code, e.g. `"CME"`
    /// * `bar_type_specifier` - The bar size as a string
    pub async fn subscribe_volume_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            request_tick_bar_update::BarType::VolumeBar,
            request_tick_bar_update::BarSubType::Regular,
            bar_type_specifier,
            request_tick_bar_update::Request::Subscribe,
        )
        .await
    }

    /// Stop a feed started by
    /// [`subscribe_volume_bar_updates`](Self::subscribe_volume_bar_updates). Pass
    /// the same arguments you subscribed with.
    pub async fn unsubscribe_volume_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type_specifier: &str,
    ) -> Result<RithmicResponse, RithmicError> {
        self.tick_bar_updates(
            symbol,
            exchange,
            request_tick_bar_update::BarType::VolumeBar,
            request_tick_bar_update::BarSubType::Regular,
            bar_type_specifier,
            request_tick_bar_update::Request::Unsubscribe,
        )
        .await
    }

    async fn tick_bar_updates(
        &self,
        symbol: &str,
        exchange: &str,
        bar_type: request_tick_bar_update::BarType,
        bar_sub_type: request_tick_bar_update::BarSubType,
        bar_type_specifier: &str,
        request: request_tick_bar_update::Request,
    ) -> Result<RithmicResponse, RithmicError> {
        let (tx, rx) = oneshot::channel::<Result<Vec<RithmicResponse>, RithmicError>>();

        let command = HistoryPlantCommand::SubscribeTickBarUpdates {
            symbol: symbol.to_string(),
            exchange: exchange.to_string(),
            bar_type,
            bar_sub_type,
            bar_type_specifier: bar_type_specifier.to_string(),
            request,
            response_sender: tx,
        };

        let _ = self.sender.send(command).await;

        await_first_response(rx).await
    }
}

impl Clone for RithmicHistoryPlantHandle {
    fn clone(&self) -> Self {
        RithmicHistoryPlantHandle {
            sender: self.sender.clone(),
            subscription_receiver: self.subscription_sender.subscribe(),
            subscription_sender: self.subscription_sender.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

#[cfg(test)]
mod tests;
