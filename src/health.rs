//! Lightweight connection health tracking for every plant.
//!
//! A plant can be alive at the TCP level while its application stream is
//! wedged. [`PlantHealth`] records the timestamps a watchdog needs to see that
//! (the last frame, pong, heartbeat and connection state), without changing
//! the actor's protocol behaviour. Every plant handle exposes a snapshot
//! through `health()`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Unix milliseconds for `time`, or `0` for times before the epoch.
pub(crate) fn time_to_millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The inverse of [`time_to_millis`]. `0` means "not set".
pub(crate) fn millis_to_time(millis: u64) -> Option<SystemTime> {
    (millis != 0).then(|| UNIX_EPOCH + Duration::from_millis(millis))
}

/// Current time in Unix milliseconds.
pub(crate) fn now_millis() -> u64 {
    time_to_millis(SystemTime::now())
}

/// Shared, lock-free health state updated by a plant actor and read by its
/// handles. All fields are additive operational telemetry.
#[derive(Debug, Default)]
pub struct PlantHealth {
    connected: AtomicBool,
    last_connected_at_ms: AtomicU64,
    last_disconnected_at_ms: AtomicU64,
    last_message_at_ms: AtomicU64,
    last_binary_frame_at_ms: AtomicU64,
    last_pong_at_ms: AtomicU64,
    last_ping_sent_at_ms: AtomicU64,
    last_heartbeat_sent_at_ms: AtomicU64,
    last_heartbeat_reply_at_ms: AtomicU64,
    messages_received: AtomicU64,
    pings_sent: AtomicU64,
    pongs_received: AtomicU64,
    heartbeats_sent: AtomicU64,
    heartbeats_received: AtomicU64,
    lag_events: AtomicU64,
    lagged_messages: AtomicU64,
}

impl PlantHealth {
    /// Create a fresh health record, disconnected and with no timestamps.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn mark_connected(&self) {
        self.connected.store(true, Ordering::Relaxed);
        self.last_connected_at_ms
            .store(now_millis(), Ordering::Relaxed);
    }

    pub(crate) fn mark_disconnected(&self) {
        self.connected.store(false, Ordering::Relaxed);
        self.last_disconnected_at_ms
            .store(now_millis(), Ordering::Relaxed);
    }

    pub(crate) fn mark_message(&self) {
        self.last_message_at_ms
            .store(now_millis(), Ordering::Relaxed);
    }

    pub(crate) fn mark_binary_frame(&self) {
        let now = now_millis();

        self.last_binary_frame_at_ms.store(now, Ordering::Relaxed);
        self.last_message_at_ms.store(now, Ordering::Relaxed);
        self.messages_received.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mark_pong(&self) {
        self.last_pong_at_ms.store(now_millis(), Ordering::Relaxed);
        self.pongs_received.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mark_ping_sent(&self) {
        self.last_ping_sent_at_ms
            .store(now_millis(), Ordering::Relaxed);
        self.pings_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mark_heartbeat_sent(&self) {
        self.last_heartbeat_sent_at_ms
            .store(now_millis(), Ordering::Relaxed);
        self.heartbeats_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mark_heartbeat_reply(&self) {
        self.last_heartbeat_reply_at_ms
            .store(now_millis(), Ordering::Relaxed);
        self.heartbeats_received.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a subscriber missed `skipped` broadcast messages.
    ///
    /// A receiver calls this when `recv` returns
    /// [`tokio::sync::broadcast::error::RecvError::Lagged`]. Keeping the count
    /// on the plant makes a noisy or too-small channel visible next to the
    /// connection timestamps.
    pub fn record_lag(&self, skipped: u64) {
        self.lag_events.fetch_add(1, Ordering::Relaxed);
        self.lagged_messages.fetch_add(skipped, Ordering::Relaxed);
    }

    /// A consistent-enough snapshot for monitoring and tests.
    pub fn snapshot(&self) -> PlantHealthSnapshot {
        PlantHealthSnapshot {
            connected: self.connected.load(Ordering::Relaxed),
            last_connected_at: millis_to_time(self.last_connected_at_ms.load(Ordering::Relaxed)),
            last_disconnected_at: millis_to_time(
                self.last_disconnected_at_ms.load(Ordering::Relaxed),
            ),
            last_message_at: millis_to_time(self.last_message_at_ms.load(Ordering::Relaxed)),
            last_binary_frame_at: millis_to_time(
                self.last_binary_frame_at_ms.load(Ordering::Relaxed),
            ),
            last_pong_at: millis_to_time(self.last_pong_at_ms.load(Ordering::Relaxed)),
            last_ping_sent_at: millis_to_time(self.last_ping_sent_at_ms.load(Ordering::Relaxed)),
            last_heartbeat_sent_at: millis_to_time(
                self.last_heartbeat_sent_at_ms.load(Ordering::Relaxed),
            ),
            last_heartbeat_reply_at: millis_to_time(
                self.last_heartbeat_reply_at_ms.load(Ordering::Relaxed),
            ),
            messages_received: self.messages_received.load(Ordering::Relaxed),
            pings_sent: self.pings_sent.load(Ordering::Relaxed),
            pongs_received: self.pongs_received.load(Ordering::Relaxed),
            heartbeats_sent: self.heartbeats_sent.load(Ordering::Relaxed),
            heartbeats_received: self.heartbeats_received.load(Ordering::Relaxed),
            lag_events: self.lag_events.load(Ordering::Relaxed),
            lagged_messages: self.lagged_messages.load(Ordering::Relaxed),
        }
    }
}

/// A point-in-time copy of [`PlantHealth`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlantHealthSnapshot {
    /// Whether the plant actor currently holds a logged-in connection.
    pub connected: bool,
    /// When the last connection became ready.
    pub last_connected_at: Option<SystemTime>,
    /// When the last connection ended unexpectedly.
    pub last_disconnected_at: Option<SystemTime>,
    /// When any frame (binary, ping, pong or close) last arrived.
    pub last_message_at: Option<SystemTime>,
    /// When a Rithmic protobuf frame last arrived.
    pub last_binary_frame_at: Option<SystemTime>,
    /// When a WebSocket pong last arrived.
    pub last_pong_at: Option<SystemTime>,
    /// When a WebSocket ping was last sent.
    pub last_ping_sent_at: Option<SystemTime>,
    /// When a Rithmic heartbeat was last sent.
    pub last_heartbeat_sent_at: Option<SystemTime>,
    /// When a Rithmic heartbeat reply was last received.
    pub last_heartbeat_reply_at: Option<SystemTime>,
    /// Number of Rithmic frames received on the current/total connection.
    pub messages_received: u64,
    /// Number of WebSocket pings sent.
    pub pings_sent: u64,
    /// Number of WebSocket pongs received.
    pub pongs_received: u64,
    /// Number of Rithmic heartbeats sent.
    pub heartbeats_sent: u64,
    /// Number of Rithmic heartbeat replies received.
    pub heartbeats_received: u64,
    /// How many times a subscriber reported `RecvError::Lagged`.
    pub lag_events: u64,
    /// Total messages missed across all reported lags.
    pub lagged_messages: u64,
}

impl PlantHealthSnapshot {
    /// True when a frame arrived within `max_age`, or no frame has arrived yet
    /// and the connection is still young. Useful to detect a wedged stream.
    pub fn is_stale(&self, max_age: Duration) -> bool {
        if !self.connected {
            return true;
        }

        match self.last_message_at {
            Some(at) => SystemTime::now()
                .duration_since(at)
                .map(|age| age > max_age)
                .unwrap_or(false),
            None => self
                .last_connected_at
                .and_then(|at| SystemTime::now().duration_since(at).ok())
                .map(|age| age > max_age)
                .unwrap_or(true),
        }
    }

    /// Convenience alias for [`Self::is_stale`].
    pub fn is_stream_wedged(&self, max_age: Duration) -> bool {
        self.is_stale(max_age)
    }

    /// Time since the last frame arrived, if any.
    pub fn time_since_last_message(&self) -> Option<Duration> {
        self.last_message_at
            .and_then(|at| SystemTime::now().duration_since(at).ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_tracks_timestamps_and_lags() {
        let health = PlantHealth::new();
        assert!(health.snapshot().last_message_at.is_none());

        health.mark_connected();
        health.mark_binary_frame();
        health.mark_heartbeat_sent();
        health.mark_heartbeat_reply();
        health.mark_ping_sent();
        health.mark_pong();
        health.record_lag(7);

        let snap = health.snapshot();
        assert!(snap.connected);
        assert!(snap.last_connected_at.is_some());
        assert!(snap.last_message_at.is_some());
        assert!(snap.last_binary_frame_at.is_some());
        assert!(snap.last_pong_at.is_some());
        assert_eq!(snap.messages_received, 1);
        assert_eq!(snap.heartbeats_sent, 1);
        assert_eq!(snap.heartbeats_received, 1);
        assert_eq!(snap.pings_sent, 1);
        assert_eq!(snap.pongs_received, 1);
        assert_eq!(snap.lag_events, 1);
        assert_eq!(snap.lagged_messages, 7);
        assert!(!snap.is_stale(Duration::from_secs(60)));

        health.mark_disconnected();
        assert!(health.snapshot().is_stale(Duration::from_secs(1)));
    }
}
