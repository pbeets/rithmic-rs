//! Opt-in reconnection supervision and connection lifecycle telemetry.
//!
//! The default plant constructors keep their single-connection behaviour. A
//! plant created with [`ReconnectPolicy`] (through `connect_with_supervisor`
//! or one of its aliases) transparently reconnects after a transport failure,
//! logs out the old socket before opening a new one, replays successful
//! subscriptions, and publishes [`SupervisorEvent`]s. Reconnection is
//! per-plant: a ticker plant reconnecting never blocks the order or PnL plants.
//!
//! [`ReconnectPolicy`] is a plain value with builder methods. Its timing
//! helpers are public so callers (and tests) can drive the same backoff and
//! login classification without a network connection.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use tokio::sync::broadcast;
use tracing::warn;

use crate::{
    error::RithmicError,
    health::{PlantHealth, PlantHealthSnapshot, millis_to_time, now_millis},
};

/// Whether a failed login should stop the supervisor or be retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LoginFailure {
    /// Retrying the same credentials/config will not help. The supervisor
    /// stops and emits [`SupervisorEvent::Fatal`].
    Fatal,
    /// The failure looks like a transport or transient server problem. The
    /// supervisor backs off and tries again.
    Transient,
}

impl LoginFailure {
    /// True for [`LoginFailure::Fatal`].
    pub fn is_fatal(self) -> bool {
        matches!(self, Self::Fatal)
    }
}

/// Opt-in reconnection policy for a supervised plant.
///
/// Defaults: 500 ms initial backoff, exponential ×2, capped at 60 s, ±25%
/// jitter, unlimited attempts, 30 s stable-session threshold, 5 forced logouts
/// inside 60 s treated as a storm, and a 2 s best-effort logout of the old
/// socket before reconnecting.
///
/// # Example
/// ```
/// use std::time::Duration;
/// use rithmic_rs::{LoginFailure, ReconnectPolicy, RithmicError};
///
/// let policy = ReconnectPolicy::new()
///     .initial_backoff(Duration::from_millis(250))
///     .max_backoff(Duration::from_secs(30))
///     .max_attempts(10)
///     .jitter(0.2);
///
/// assert_eq!(policy.max_attempts_limit(), Some(10));
/// assert_eq!(
///     policy.classify_login_error(&RithmicError::ConnectionClosed),
///     LoginFailure::Transient
/// );
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ReconnectPolicy {
    initial_backoff: Duration,
    max_backoff: Duration,
    multiplier: f64,
    jitter: f64,
    max_attempts: Option<u32>,
    stable_session_threshold: Duration,
    forced_logout_storm_threshold: usize,
    forced_logout_storm_window: Duration,
    login_timeout: Option<Duration>,
    logout_timeout: Duration,
    transient_login_codes: Vec<String>,
    fatal_login_codes: Vec<String>,
}

/// Alias for [`ReconnectPolicy`] for callers that use the longer name.
pub type SupervisorPolicy = ReconnectPolicy;

/// Alias for [`SupervisorEvent`].
pub type ReconnectEvent = SupervisorEvent;
/// Alias for [`SupervisorStats`].
pub type ReconnectStats = SupervisorStats;
/// Alias for [`SupervisorShared`].
pub type ReconnectSupervisor = SupervisorShared;
/// Alias for [`SupervisorEvent`] used by connection-oriented callers.
pub type ConnectionEvent = SupervisorEvent;
/// Alias for [`SupervisorStats`] used by connection-oriented callers.
pub type ConnectionStats = SupervisorStats;

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(60),
            multiplier: 2.0,
            jitter: 0.25,
            max_attempts: None,
            stable_session_threshold: Duration::from_secs(30),
            forced_logout_storm_threshold: 5,
            forced_logout_storm_window: Duration::from_secs(60),
            login_timeout: Some(Duration::from_secs(30)),
            logout_timeout: Duration::from_secs(2),
            transient_login_codes: Vec::new(),
            fatal_login_codes: Vec::new(),
        }
    }
}

impl ReconnectPolicy {
    /// Start with the defaults described on [`ReconnectPolicy`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Delay before the first reconnect attempt (clamped to at least 1 ms).
    pub fn initial_backoff(mut self, initial_backoff: Duration) -> Self {
        self.initial_backoff = initial_backoff.max(Duration::from_millis(1));
        self
    }

    /// Alias for [`Self::initial_backoff`].
    pub fn base_delay(self, delay: Duration) -> Self {
        self.initial_backoff(delay)
    }

    /// Upper bound on any reconnect delay (clamped to at least 1 ms).
    pub fn max_backoff(mut self, max_backoff: Duration) -> Self {
        self.max_backoff = max_backoff.max(Duration::from_millis(1));
        self
    }

    /// Alias for [`Self::max_backoff`].
    pub fn max_delay(self, delay: Duration) -> Self {
        self.max_backoff(delay)
    }

    /// Growth factor between attempts. Values below 1 are treated as 1.
    pub fn multiplier(mut self, multiplier: f64) -> Self {
        if multiplier.is_finite() {
            self.multiplier = multiplier.max(1.0);
        }
        self
    }

    /// Jitter fraction in `0.0..=1.0`. `0.25` gives a delay between 75% and
    /// 125% of the base backoff.
    pub fn jitter(mut self, jitter: f64) -> Self {
        if jitter.is_finite() {
            self.jitter = jitter.clamp(0.0, 1.0);
        }
        self
    }

    /// Give up after this many consecutive failed reconnect attempts. `None`
    /// (the default) retries indefinitely while transient failures continue.
    pub fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = Some(max_attempts);
        self
    }

    /// Alias for [`Self::max_attempts`].
    pub fn max_retries(self, max_retries: u32) -> Self {
        self.max_attempts(max_retries)
    }

    /// Remove an attempt limit, restoring unlimited retries.
    pub fn unlimited_attempts(mut self) -> Self {
        self.max_attempts = None;
        self
    }

    /// A session that lasted at least this long resets the backoff escalation.
    pub fn stable_session_threshold(mut self, threshold: Duration) -> Self {
        self.stable_session_threshold = threshold;
        self
    }

    /// Stop with [`SupervisorEvent::Fatal`] after this many forced logouts
    /// within [`Self::forced_logout_storm_window`].
    pub fn forced_logout_storm_threshold(mut self, threshold: usize) -> Self {
        self.forced_logout_storm_threshold = threshold.max(1);
        self
    }

    /// Window used to count forced logouts for storm detection.
    pub fn forced_logout_storm_window(mut self, window: Duration) -> Self {
        self.forced_logout_storm_window = window.max(Duration::from_millis(1));
        self
    }

    /// Alias for [`Self::forced_logout_storm_threshold`].
    pub fn max_forced_logouts(self, threshold: usize) -> Self {
        self.forced_logout_storm_threshold(threshold)
    }

    /// Alias for [`Self::forced_logout_storm_window`].
    pub fn forced_logout_window(self, window: Duration) -> Self {
        self.forced_logout_storm_window(window)
    }

    /// Bound an automatic re-login. Defaults to 30 seconds; `None` waits as
    /// long as the existing login path does.
    pub fn login_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.login_timeout = timeout.filter(|t| !t.is_zero());
        self
    }

    /// Bound how long the supervisor tries to send `RequestLogout` and a close
    /// frame to the old socket before opening the new one.
    pub fn logout_timeout(mut self, timeout: Duration) -> Self {
        self.logout_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Treat a server rejection carrying this code as transient on login.
    pub fn transient_login_code(mut self, code: impl Into<String>) -> Self {
        self.transient_login_codes.push(code.into());
        self
    }

    /// Force a server rejection carrying this code to be fatal on login. Fatal
    /// codes win over transient codes for the same value.
    pub fn fatal_login_code(mut self, code: impl Into<String>) -> Self {
        self.fatal_login_codes.push(code.into());
        self
    }

    /// Add several transient login codes at once.
    pub fn transient_login_codes(
        mut self,
        codes: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.transient_login_codes
            .extend(codes.into_iter().map(Into::into));
        self
    }

    /// Add several fatal login codes at once.
    pub fn fatal_login_codes(mut self, codes: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.fatal_login_codes
            .extend(codes.into_iter().map(Into::into));
        self
    }

    /// The configured first backoff.
    pub fn get_initial_backoff(&self) -> Duration {
        self.initial_backoff
    }

    /// The configured maximum backoff.
    pub fn get_max_backoff(&self) -> Duration {
        self.max_backoff
    }

    /// Maximum attempts, if configured.
    pub fn max_attempts_limit(&self) -> Option<u32> {
        self.max_attempts
    }

    /// Alias for [`Self::max_attempts_limit`].
    pub fn get_max_attempts(&self) -> Option<u32> {
        self.max_attempts
    }

    /// Configured stable-session threshold.
    pub fn get_stable_session_threshold(&self) -> Duration {
        self.stable_session_threshold
    }

    /// Configured login timeout.
    pub fn get_login_timeout(&self) -> Option<Duration> {
        self.login_timeout
    }

    /// Configured logout timeout.
    pub fn get_logout_timeout(&self) -> Duration {
        self.logout_timeout
    }

    /// Configured forced-logout storm threshold.
    pub fn get_forced_logout_storm_threshold(&self) -> usize {
        self.forced_logout_storm_threshold
    }

    /// Configured forced-logout storm window.
    pub fn get_forced_logout_storm_window(&self) -> Duration {
        self.forced_logout_storm_window
    }

    /// Base delay before reconnect attempt `attempt` (1-based), without
    /// jitter.
    pub fn base_backoff(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1);
        let initial = self.initial_backoff.as_secs_f64();
        let max = self.max_backoff.as_secs_f64();
        let multiplier = self
            .multiplier
            .powi(i32::try_from(exponent).unwrap_or(i32::MAX));
        let seconds = (initial * multiplier).min(max);
        Duration::from_secs_f64(seconds.max(0.0))
    }

    /// Delay before reconnect attempt `attempt` (1-based), with `sample` in
    /// `0.0..1.0` selecting the jitter corner. Deterministic for tests.
    pub fn backoff_with_sample(&self, attempt: u32, sample: f64) -> Duration {
        let base = self.base_backoff(attempt);
        if self.jitter == 0.0 {
            return base;
        }
        let sample = sample.clamp(0.0, 1.0);
        let factor = 1.0 + (sample * 2.0 - 1.0) * self.jitter;
        base.mul_f64(factor.max(0.05))
    }

    /// Delay before reconnect attempt `attempt` using clock-derived jitter.
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        if self.jitter == 0.0 {
            return self.base_backoff(attempt);
        }
        // A cheap clock-derived sample avoids a rand dependency.
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| u64::from(d.subsec_nanos()))
            .unwrap_or(512);
        let sample = (nanos % 10_000) as f64 / 10_000.0;
        self.backoff_with_sample(attempt, sample)
    }

    /// Classify a login failure as fatal or transient.
    ///
    /// Transport and connection-health errors are transient. A server
    /// `RequestRejected` is fatal unless its code is listed with
    /// [`Self::transient_login_code`] (and not overridden as fatal). Protocol
    /// and argument errors are fatal because retrying cannot fix them.
    pub fn classify_login_error(&self, error: &RithmicError) -> LoginFailure {
        match error {
            RithmicError::ConnectionFailed(_)
            | RithmicError::ConnectionClosed
            | RithmicError::SendFailed
            | RithmicError::HeartbeatTimeout
            | RithmicError::ForcedLogout(_)
            | RithmicError::EmptyResponse
            | RithmicError::Timeout(_) => LoginFailure::Transient,

            RithmicError::RequestRejected(rejected) => {
                let code = rejected.code.as_deref().unwrap_or("");

                if self.fatal_login_codes.iter().any(|c| c == code) {
                    LoginFailure::Fatal
                } else if self.transient_login_codes.iter().any(|c| c == code) {
                    LoginFailure::Transient
                } else {
                    LoginFailure::Fatal
                }
            }

            RithmicError::ProtocolError(_)
            | RithmicError::InvalidArgument(_)
            | RithmicError::NoTradeRoute { .. }
            | RithmicError::LoginConflict
            | RithmicError::ReconnectExhausted(_) => LoginFailure::Fatal,
        }
    }

    /// Alias for [`Self::classify_login_error`].
    pub fn login_failure(&self, error: &RithmicError) -> LoginFailure {
        self.classify_login_error(error)
    }

    /// True when `error` is a fatal login failure.
    pub fn is_fatal_login_error(&self, error: &RithmicError) -> bool {
        self.classify_login_error(error) == LoginFailure::Fatal
    }
}

/// Lifecycle events emitted by a supervised plant.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SupervisorEvent {
    /// The plant logged in and is ready to take requests.
    Connected {
        /// Plant source name, e.g. `"ticker_plant"`.
        plant: String,
        /// `0` for the first login, `1..` for reconnects.
        attempt: u32,
    },
    /// The connection was lost or an automatic login failed transiently.
    Disconnected {
        /// Plant source name.
        plant: String,
        /// What ended the connection.
        error: RithmicError,
        /// The reconnect attempt number that just ended.
        attempt: u32,
    },
    /// A reconnect attempt is scheduled after `delay`.
    Reconnecting {
        /// Plant source name.
        plant: String,
        /// The upcoming attempt number.
        attempt: u32,
        /// Delay before the attempt starts.
        delay: Duration,
    },
    /// The supervisor stopped retrying and the plant will not reconnect.
    Fatal {
        /// Plant source name.
        plant: String,
        /// Why the supervisor gave up.
        error: RithmicError,
    },
}

/// High-level supervisor state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SupervisorStatus {
    /// Connected and not logged in yet, or between attempts.
    Idle,
    /// Logged in and ready.
    Connected,
    /// Reconnecting with backoff.
    Reconnecting,
    /// Stopped permanently after a fatal error.
    Fatal,
    /// Cleanly shut down by `disconnect()` or `abort()`.
    Stopped,
}

impl SupervisorStatus {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Connected,
            2 => Self::Reconnecting,
            3 => Self::Fatal,
            4 => Self::Stopped,
            _ => Self::Idle,
        }
    }
}

/// Snapshot of a plant's connection/supervisor counters.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SupervisorStats {
    /// Current supervisor status.
    pub status: SupervisorStatus,
    /// True while logged in and ready.
    pub is_connected: bool,
    /// Successful connections, including the first.
    pub connects_total: u64,
    /// Successful reconnections (excluding the first connect).
    pub reconnects_total: u64,
    /// Unexpected disconnects observed.
    pub disconnect_count: u64,
    /// Reconnect attempts started.
    pub reconnect_attempts: u64,
    /// Reconnect attempts that failed.
    pub failed_reconnect_attempts: u64,
    /// Failed automatic logins.
    pub login_failures: u64,
    /// Forced logout frames received.
    pub forced_logouts: u64,
    /// Fatal supervisor stops.
    pub fatal_errors: u64,
    /// Consecutive failed attempts.
    pub consecutive_failures: u64,
    /// When the last connection became ready.
    pub last_connected_at: Option<SystemTime>,
    /// When the last unexpected disconnect happened.
    pub last_disconnected_at: Option<SystemTime>,
    /// Text of the last error, if any.
    pub last_error: Option<String>,
}

impl SupervisorStats {
    /// Alias for [`Self::connects_total`].
    pub fn connect_count(&self) -> u64 {
        self.connects_total
    }

    /// Alias for [`Self::reconnects_total`].
    pub fn reconnect_count(&self) -> u64 {
        self.reconnects_total
    }

    /// Alias for [`Self::disconnect_count`].
    pub fn disconnects(&self) -> u64 {
        self.disconnect_count
    }

    /// Alias for [`Self::failed_reconnect_attempts`].
    pub fn reconnect_failures(&self) -> u64 {
        self.failed_reconnect_attempts
    }

    /// True while reconnecting.
    pub fn is_reconnecting(&self) -> bool {
        self.status == SupervisorStatus::Reconnecting
    }

    /// True after a fatal supervisor stop.
    pub fn is_fatal(&self) -> bool {
        self.status == SupervisorStatus::Fatal
    }
}

/// Shared lifecycle state owned by a plant actor and shared with its handles.
#[derive(Debug)]
pub struct SupervisorShared {
    plant: &'static str,
    events: broadcast::Sender<SupervisorEvent>,
    health: Arc<PlantHealth>,
    status: AtomicU8,
    connected: AtomicBool,
    connects_total: AtomicU64,
    reconnects_total: AtomicU64,
    disconnect_count: AtomicU64,
    reconnect_attempts: AtomicU64,
    failed_reconnect_attempts: AtomicU64,
    login_failures: AtomicU64,
    forced_logouts: AtomicU64,
    fatal_errors: AtomicU64,
    consecutive_failures: AtomicU64,
    last_connected_at_ms: AtomicU64,
    last_disconnected_at_ms: AtomicU64,
    last_error: Mutex<Option<String>>,
}

impl SupervisorShared {
    pub(crate) fn new(plant: &'static str) -> Arc<Self> {
        let (events, _) = broadcast::channel(128);
        Arc::new(Self {
            plant,
            events,
            health: Arc::new(PlantHealth::new()),
            status: AtomicU8::new(SupervisorStatus::Idle as u8),
            connected: AtomicBool::new(false),
            connects_total: AtomicU64::new(0),
            reconnects_total: AtomicU64::new(0),
            disconnect_count: AtomicU64::new(0),
            reconnect_attempts: AtomicU64::new(0),
            failed_reconnect_attempts: AtomicU64::new(0),
            login_failures: AtomicU64::new(0),
            forced_logouts: AtomicU64::new(0),
            fatal_errors: AtomicU64::new(0),
            consecutive_failures: AtomicU64::new(0),
            last_connected_at_ms: AtomicU64::new(0),
            last_disconnected_at_ms: AtomicU64::new(0),
            last_error: Mutex::new(None),
        })
    }

    pub(crate) fn health_state(&self) -> &PlantHealth {
        &self.health
    }

    /// Snapshot of the plant's health timestamps.
    pub fn health(&self) -> PlantHealthSnapshot {
        self.health.snapshot()
    }

    /// Subscribe to lifecycle events. Events sent before subscribing are not
    /// replayed, like the subscription channel.
    pub fn subscribe_events(&self) -> broadcast::Receiver<SupervisorEvent> {
        self.events.subscribe()
    }

    /// True while the plant is logged in and ready.
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub(crate) fn status(&self) -> SupervisorStatus {
        SupervisorStatus::from_u8(self.status.load(Ordering::Relaxed))
    }

    pub(crate) fn status_connected(&self, attempt: u32) {
        let was_connected = self.connected.swap(true, Ordering::AcqRel);
        if !was_connected {
            self.health.mark_connected();
        }
        self.status
            .store(SupervisorStatus::Connected as u8, Ordering::Relaxed);
        self.connects_total.fetch_add(1, Ordering::Relaxed);
        if attempt > 0 {
            self.reconnects_total.fetch_add(1, Ordering::Relaxed);
        }
        self.consecutive_failures.store(0, Ordering::Relaxed);
        self.last_connected_at_ms
            .store(now_millis(), Ordering::Relaxed);
        let _ = self.events.send(SupervisorEvent::Connected {
            plant: self.plant.to_string(),
            attempt,
        });
    }

    pub(crate) fn status_disconnected(&self, error: &RithmicError, attempt: u32) {
        self.connected.store(false, Ordering::Release);
        self.health.mark_disconnected();
        self.disconnect_count.fetch_add(1, Ordering::Relaxed);
        self.last_disconnected_at_ms
            .store(now_millis(), Ordering::Relaxed);
        self.set_last_error(error);
        if matches!(error, RithmicError::ForcedLogout(_)) {
            self.forced_logouts.fetch_add(1, Ordering::Relaxed);
        }
        let _ = self.events.send(SupervisorEvent::Disconnected {
            plant: self.plant.to_string(),
            error: error.clone(),
            attempt,
        });
    }

    pub(crate) fn status_reconnecting(&self, attempt: u32, delay: Duration) {
        self.connected.store(false, Ordering::Release);
        self.status
            .store(SupervisorStatus::Reconnecting as u8, Ordering::Relaxed);
        self.reconnect_attempts.fetch_add(1, Ordering::Relaxed);
        let _ = self.events.send(SupervisorEvent::Reconnecting {
            plant: self.plant.to_string(),
            attempt,
            delay,
        });
    }

    pub(crate) fn record_failed_attempt(&self, error: &RithmicError) {
        self.failed_reconnect_attempts
            .fetch_add(1, Ordering::Relaxed);
        self.consecutive_failures.fetch_add(1, Ordering::Relaxed);
        self.set_last_error(error);
    }

    pub(crate) fn record_login_failure(&self, error: &RithmicError) {
        self.login_failures.fetch_add(1, Ordering::Relaxed);
        self.set_last_error(error);
    }

    pub(crate) fn record_forced_logout(&self) {
        self.forced_logouts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn status_fatal(&self, error: &RithmicError) {
        self.connected.store(false, Ordering::Release);
        self.health.mark_disconnected();
        self.status
            .store(SupervisorStatus::Fatal as u8, Ordering::Relaxed);
        self.fatal_errors.fetch_add(1, Ordering::Relaxed);
        self.set_last_error(error);
        let _ = self.events.send(SupervisorEvent::Fatal {
            plant: self.plant.to_string(),
            error: error.clone(),
        });
    }

    pub(crate) fn status_stopped(&self) {
        self.connected.store(false, Ordering::Release);
        self.health.mark_disconnected();
        self.status
            .store(SupervisorStatus::Stopped as u8, Ordering::Relaxed);
    }

    fn set_last_error(&self, error: &RithmicError) {
        match self.last_error.lock() {
            Ok(mut slot) => *slot = Some(error.to_string()),
            Err(poisoned) => {
                warn!("supervisor error mutex poisoned, recovering");
                *poisoned.into_inner() = Some(error.to_string());
            }
        }
    }

    /// Snapshot of the supervisor counters.
    pub fn stats(&self) -> SupervisorStats {
        let last_error = match self.last_error.lock() {
            Ok(slot) => slot.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };

        SupervisorStats {
            status: self.status(),
            is_connected: self.connected.load(Ordering::Acquire),
            connects_total: self.connects_total.load(Ordering::Relaxed),
            reconnects_total: self.reconnects_total.load(Ordering::Relaxed),
            disconnect_count: self.disconnect_count.load(Ordering::Relaxed),
            reconnect_attempts: self.reconnect_attempts.load(Ordering::Relaxed),
            failed_reconnect_attempts: self.failed_reconnect_attempts.load(Ordering::Relaxed),
            login_failures: self.login_failures.load(Ordering::Relaxed),
            forced_logouts: self.forced_logouts.load(Ordering::Relaxed),
            fatal_errors: self.fatal_errors.load(Ordering::Relaxed),
            consecutive_failures: self.consecutive_failures.load(Ordering::Relaxed),
            last_connected_at: millis_to_time(self.last_connected_at_ms.load(Ordering::Relaxed)),
            last_disconnected_at: millis_to_time(
                self.last_disconnected_at_ms.load(Ordering::Relaxed),
            ),
            last_error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RithmicRequestError;

    #[test]
    fn default_policy_has_sane_bounds() {
        let policy = ReconnectPolicy::default();
        assert_eq!(policy.base_backoff(1), Duration::from_millis(500));
        assert_eq!(policy.base_backoff(2), Duration::from_secs(1));
        assert_eq!(policy.base_backoff(100), Duration::from_secs(60));
        assert_eq!(policy.max_attempts_limit(), None);
    }

    #[test]
    fn jitter_bounds_and_determinism() {
        let policy = ReconnectPolicy::new().jitter(0.5);

        assert_eq!(
            policy.backoff_with_sample(1, 0.0),
            Duration::from_millis(250)
        );
        assert_eq!(
            policy.backoff_with_sample(1, 0.5),
            Duration::from_millis(500)
        );
        assert_eq!(
            policy.backoff_with_sample(1, 1.0),
            Duration::from_millis(750)
        );
        assert!(
            policy.delay_for_attempt(1) >= Duration::from_millis(250)
                && policy.delay_for_attempt(1) <= Duration::from_millis(750)
        );

        let no_jitter = ReconnectPolicy::new().jitter(0.0);
        assert_eq!(no_jitter.delay_for_attempt(3), Duration::from_secs(2));
    }

    #[test]
    fn login_classification_uses_codes_and_transport() {
        let policy = ReconnectPolicy::new()
            .transient_login_code("503")
            .fatal_login_code("403");

        assert_eq!(
            policy.classify_login_error(&RithmicError::ConnectionClosed),
            LoginFailure::Transient
        );
        assert_eq!(
            policy.classify_login_error(&RithmicError::ConnectionFailed("x".into())),
            LoginFailure::Transient
        );
        assert_eq!(
            policy.classify_login_error(&RithmicError::RequestRejected(RithmicRequestError {
                rp_code: vec!["503".into(), "busy".into()],
                code: Some("503".into()),
                message: Some("busy".into()),
            })),
            LoginFailure::Transient
        );
        assert_eq!(
            policy.classify_login_error(&RithmicError::RequestRejected(RithmicRequestError {
                rp_code: vec!["403".into(), "denied".into()],
                code: Some("403".into()),
                message: Some("denied".into()),
            })),
            LoginFailure::Fatal
        );
        assert!(policy.is_fatal_login_error(&RithmicError::LoginConflict));
        assert!(policy.is_fatal_login_error(&RithmicError::ProtocolError("bad".into())));
    }

    #[test]
    fn shared_stats_track_lifecycle() {
        let shared = SupervisorShared::new("test_plant");
        let mut events = shared.subscribe_events();
        assert!(!shared.is_connected());
        assert_eq!(shared.stats().connects_total, 0);

        shared.status_connected(0);
        assert!(shared.is_connected());
        assert!(matches!(
            events.try_recv().unwrap(),
            SupervisorEvent::Connected { attempt: 0, .. }
        ));

        shared.status_disconnected(&RithmicError::ConnectionClosed, 0);
        assert!(!shared.is_connected());
        assert!(matches!(
            events.try_recv().unwrap(),
            SupervisorEvent::Disconnected { .. }
        ));

        shared.status_reconnecting(1, Duration::from_millis(10));
        assert!(matches!(
            events.try_recv().unwrap(),
            SupervisorEvent::Reconnecting { attempt: 1, .. }
        ));

        shared.status_connected(1);
        let stats = shared.stats();
        assert_eq!(stats.connects_total, 2);
        assert_eq!(stats.reconnects_total, 1);
        assert_eq!(stats.reconnect_attempts, 1);
        assert_eq!(stats.disconnect_count, 1);
        assert!(stats.last_connected_at.is_some());
        assert!(stats.last_disconnected_at.is_some());
    }
}
