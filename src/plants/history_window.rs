//! Paginated time-bar windows with normalized bars and daily-date handling.
//!
//! [`crate::RithmicHistoryPlantHandle::load_time_bars_window`] pages through a
//! window using the newest bar marker of each page as the next page start,
//! deduplicates overlapping boundary bars, converts Unix bounds to `YYYYMMDD`
//! for daily/weekly bars, and exposes an idle timeout and page cap.

use std::{collections::BTreeMap, time::Duration};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::{
    error::RithmicError,
    plants::history_plant::RithmicHistoryPlantHandle,
    rti::{
        ResponseTimeBarReplay, messages::RithmicMessage,
        response_time_bar_replay::BarType as ResponseBarType,
    },
    types::{TimeBarReplayRequest, TimeBarType},
    util::{
        InstrumentInfo,
        date::{add_days, is_yyyymmdd, normalize_date_bound, unix_to_yyyymmdd, yyyymmdd_to_unix},
    },
};

/// A normalized time bar from a time-bar replay.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct NormalizedBar {
    /// Symbol the bar belongs to.
    pub symbol: String,
    /// Exchange code.
    pub exchange: String,
    /// Bar unit.
    #[cfg_attr(feature = "serde", serde(skip))]
    pub bar_type: Option<TimeBarType>,
    /// Bar period in units of `bar_type`.
    pub period: i32,
    /// Raw Rithmic marker (Unix seconds, or `YYYYMMDD` for daily/weekly).
    pub marker: i32,
    /// Marker as Unix seconds when it can be represented: for daily/weekly
    /// markers this is 00:00 UTC on that date.
    pub timestamp: Option<i64>,
    /// Open price.
    pub open: f64,
    /// High price.
    pub high: f64,
    /// Low price.
    pub low: f64,
    /// Close price.
    pub close: f64,
    /// Traded volume.
    pub volume: u64,
    /// Trade count.
    pub num_trades: u64,
    /// Bid volume.
    pub bid_volume: u64,
    /// Ask volume.
    pub ask_volume: u64,
    /// Settlement price when the server included one.
    pub settlement_price: Option<f64>,
}

impl NormalizedBar {
    /// Normalize one `ResponseTimeBarReplay` data frame. End markers (no
    /// marker) return `None`.
    pub fn from_replay(
        bar: &ResponseTimeBarReplay,
        requested_type: Option<TimeBarType>,
        requested_period: i32,
    ) -> Option<Self> {
        let marker = bar.marker?;

        let bar_type = bar
            .r#type
            .and_then(|raw| ResponseBarType::try_from(raw).ok())
            .map(|kind| match kind {
                ResponseBarType::SecondBar => TimeBarType::SecondBar,
                ResponseBarType::MinuteBar => TimeBarType::MinuteBar,
                ResponseBarType::DailyBar => TimeBarType::DailyBar,
                ResponseBarType::WeeklyBar => TimeBarType::WeeklyBar,
            })
            .or(requested_type);

        let period = bar
            .period
            .as_deref()
            .and_then(|value| value.trim().parse::<i32>().ok())
            .unwrap_or(requested_period);

        let is_date = matches!(
            bar_type,
            Some(TimeBarType::DailyBar | TimeBarType::WeeklyBar)
        ) || is_yyyymmdd(marker);

        let timestamp = if is_date {
            yyyymmdd_to_unix(marker).ok().map(i64::from)
        } else {
            Some(i64::from(marker))
        };

        Some(Self {
            symbol: bar.symbol.clone().unwrap_or_default(),
            exchange: bar.exchange.clone().unwrap_or_default(),
            bar_type,
            period,
            marker,
            timestamp,
            open: bar.open_price.unwrap_or(0.0),
            high: bar.high_price.unwrap_or(0.0),
            low: bar.low_price.unwrap_or(0.0),
            close: bar.close_price.unwrap_or(0.0),
            volume: bar.volume.unwrap_or(0),
            num_trades: bar.num_trades.unwrap_or(0),
            bid_volume: bar.bid_volume.unwrap_or(0),
            ask_volume: bar.ask_volume.unwrap_or(0),
            settlement_price: bar.settlement_price,
        })
    }

    /// True when `marker` is a `YYYYMMDD` calendar date.
    pub fn is_daily_date(&self) -> bool {
        is_yyyymmdd(self.marker)
    }
}

/// Options for [`RithmicHistoryPlantHandle::load_time_bars_window_with_options`].
#[derive(Debug, Clone, PartialEq)]
pub struct TimeBarsWindowOptions {
    /// Maximum number of page requests. Defaults to 64.
    pub max_pages: usize,
    /// Maximum time for one page request. Defaults to 30 seconds.
    pub idle_timeout: Duration,
    /// Actual instrument type, e.g. from [`InstrumentInfo::instrument_type`].
    pub instrument_type: Option<String>,
    /// Expected instrument type, e.g. `"Future"`. Checked case-insensitively
    /// against `instrument_type` when set.
    pub expected_instrument_type: Option<String>,
    /// Set Rithmic's `resume_bars` flag on each page. Defaults to `true`.
    pub resume_bars: bool,
    /// Keep partial bars when a page hits `idle_timeout` or `max_pages`.
    pub allow_partial: bool,
}

impl Default for TimeBarsWindowOptions {
    fn default() -> Self {
        Self {
            max_pages: 64,
            idle_timeout: Duration::from_secs(30),
            instrument_type: None,
            expected_instrument_type: None,
            resume_bars: true,
            allow_partial: false,
        }
    }
}

impl TimeBarsWindowOptions {
    /// Start from the defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the page cap.
    pub fn max_pages(mut self, max_pages: usize) -> Self {
        self.max_pages = max_pages.max(1);
        self
    }

    /// Set the per-page deadline / idle timeout.
    pub fn idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout.max(Duration::from_millis(1));
        self
    }

    /// Alias for [`Self::idle_timeout`].
    pub fn page_timeout(self, timeout: Duration) -> Self {
        self.idle_timeout(timeout)
    }

    /// Set the actual instrument type for validation.
    pub fn instrument_type(mut self, instrument_type: impl Into<String>) -> Self {
        self.instrument_type = Some(instrument_type.into());
        self
    }

    /// Set the expected instrument type for validation.
    pub fn expected_instrument_type(mut self, expected: impl Into<String>) -> Self {
        self.expected_instrument_type = Some(expected.into());
        self
    }

    /// Set both actual and expected types, e.g. from [`InstrumentInfo`].
    pub fn validate_instrument_info(mut self, info: &InstrumentInfo) -> Self {
        self.instrument_type = info.instrument_type.clone();
        self
    }

    /// Toggle Rithmic's `resume_bars` flag.
    pub fn resume_bars(mut self, resume_bars: bool) -> Self {
        self.resume_bars = resume_bars;
        self
    }

    /// Keep partial bars when a page times out or hits the page cap.
    pub fn allow_partial(mut self, allow_partial: bool) -> Self {
        self.allow_partial = allow_partial;
        self
    }

    fn validate_instrument(&self) -> Result<(), RithmicError> {
        match (&self.instrument_type, &self.expected_instrument_type) {
            (Some(actual), Some(expected)) => check_instrument_type(actual, expected),
            (None, Some(expected)) => Err(RithmicError::InvalidArgument(format!(
                "instrument type check requires the actual type to check against '{expected}'"
            ))),
            _ => Ok(()),
        }
    }
}

/// Check an actual instrument type against an expected type.
///
/// Case-insensitive, ignoring spaces and underscores. `expected` may be a
/// comma- or pipe-separated list of accepted names. `"future"` also accepts
/// `"continuous future"` and `"future spread"` but rejects options. An empty
/// expected string accepts anything.
pub fn check_instrument_type(actual: &str, expected: &str) -> Result<(), RithmicError> {
    let normalize = |s: &str| {
        s.trim()
            .to_ascii_lowercase()
            .replace(['_', '-'], " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };

    let want = normalize(expected);
    if want.is_empty() {
        return Ok(());
    }

    let got = normalize(actual);

    let matches_one = |candidate: &str| {
        let candidate = normalize(candidate);

        if candidate == got {
            return true;
        }

        if candidate == "future" {
            return matches!(
                got.as_str(),
                "future" | "continuous future" | "future spread"
            ) || (got.contains("future") && !got.contains("option"));
        }

        if candidate == "option" {
            return got.contains("option");
        }

        false
    };

    if want
        .split([',', '|'])
        .any(|candidate| !candidate.trim().is_empty() && matches_one(candidate))
    {
        return Ok(());
    }

    Err(RithmicError::InvalidArgument(format!(
        "instrument type '{actual}' is not accepted (expected '{expected}')"
    )))
}

/// Result of a paginated time-bar window load.
#[derive(Debug, Clone, PartialEq)]
pub struct TimeBarsWindow {
    /// Normalized bars, oldest first, deduplicated by marker.
    pub bars: Vec<NormalizedBar>,
    /// Number of page requests sent.
    pub pages: usize,
    /// True when the window reached its end or the server had no more bars.
    pub complete: bool,
    /// True when the page cap stopped the load before completion.
    pub truncated: bool,
    /// True when a page hit `idle_timeout`.
    pub timed_out: bool,
    /// Newest marker seen, if any.
    pub last_marker: Option<i32>,
}

fn bar_step(bar_type: TimeBarType, period: i32) -> Result<(StepUnit, i32), RithmicError> {
    let period = period.max(1);
    match bar_type {
        TimeBarType::SecondBar => Ok((StepUnit::Seconds, period)),
        TimeBarType::MinuteBar => Ok((StepUnit::Seconds, period.saturating_mul(60))),
        TimeBarType::DailyBar => Ok((StepUnit::Days, period)),
        TimeBarType::WeeklyBar => Ok((StepUnit::Days, period.saturating_mul(7))),
    }
}

#[derive(Debug, Clone, Copy)]
enum StepUnit {
    Seconds,
    Days,
}

fn normalize_window(
    bar_type: TimeBarType,
    start: i32,
    end: i32,
) -> Result<(i32, i32), RithmicError> {
    let (start, end) = match bar_type {
        TimeBarType::DailyBar | TimeBarType::WeeklyBar => {
            (normalize_date_bound(start)?, normalize_date_bound(end)?)
        }
        TimeBarType::SecondBar | TimeBarType::MinuteBar => {
            if start < 1 || end < 1 {
                return Err(RithmicError::InvalidArgument(
                    "time bar window requires positive Unix timestamps".to_string(),
                ));
            }
            (start, end)
        }
    };

    if end < start {
        return Err(RithmicError::InvalidArgument(
            "time bar window end must not precede start".to_string(),
        ));
    }

    Ok((start, end))
}

fn next_page_start(
    newest: i32,
    end: i32,
    bar_type: TimeBarType,
    period: i32,
) -> Result<(i32, bool), RithmicError> {
    let (unit, step) = bar_step(bar_type, period)?;

    match unit {
        StepUnit::Seconds => {
            let next = newest.saturating_add(step);

            Ok((newest, next > end))
        }
        StepUnit::Days => {
            let next = add_days(newest, step)?;

            Ok((newest, next > end))
        }
    }
}

/// Validate date bounds that may be Unix seconds for a daily/weekly window and
/// return the `YYYYMMDD` values. Public helper for callers that need the
/// conversion before building their own request.
pub fn daily_date_window(
    bar_type: TimeBarType,
    start: i32,
    end: i32,
) -> Result<(i32, i32), RithmicError> {
    normalize_window(bar_type, start, end)
}

/// Convert Unix seconds to a `YYYYMMDD` date, re-exported for convenience.
pub fn unix_seconds_to_yyyymmdd(seconds: i32) -> i32 {
    unix_to_yyyymmdd(seconds)
}

impl RithmicHistoryPlantHandle {
    /// Load a time-bar window with pagination and return normalized bars.
    ///
    /// Daily and weekly bounds may be `YYYYMMDD` or Unix seconds (converted to
    /// UTC dates). Throws [`RithmicError::Timeout`] when a page times out or
    /// the page cap is reached; use
    /// [`Self::load_time_bars_window_with_options`] with `allow_partial(true)`
    /// to inspect partial results.
    pub async fn load_time_bars_window(
        &self,
        symbol: impl Into<String>,
        exchange: impl Into<String>,
        bar_type: TimeBarType,
        bar_type_period: i32,
        start: i32,
        end: i32,
    ) -> Result<Vec<NormalizedBar>, RithmicError> {
        let result = self
            .load_time_bars_window_with_options(
                symbol,
                exchange,
                bar_type,
                bar_type_period,
                start,
                end,
                TimeBarsWindowOptions::default(),
            )
            .await?;

        if result.timed_out {
            return Err(RithmicError::Timeout(
                "time bar window timed out while waiting for a page".to_string(),
            ));
        }

        if result.truncated {
            return Err(RithmicError::Timeout(format!(
                "time bar window exceeded max_pages after {} page(s)",
                result.pages
            )));
        }

        Ok(result.bars)
    }

    /// Load a time-bar window with explicit pagination, timeout and
    /// instrument-type validation options.
    #[allow(clippy::too_many_arguments)]
    pub async fn load_time_bars_window_with_options(
        &self,
        symbol: impl Into<String>,
        exchange: impl Into<String>,
        bar_type: TimeBarType,
        bar_type_period: i32,
        start: i32,
        end: i32,
        options: TimeBarsWindowOptions,
    ) -> Result<TimeBarsWindow, RithmicError> {
        let symbol = symbol.into();
        let exchange = exchange.into();

        if symbol.trim().is_empty() || exchange.trim().is_empty() {
            return Err(RithmicError::InvalidArgument(
                "time bar window requires a symbol and exchange".to_string(),
            ));
        }

        if bar_type_period < 1 {
            return Err(RithmicError::InvalidArgument(
                "bar_type_period must be at least 1".to_string(),
            ));
        }

        options.validate_instrument()?;

        let (window_start, window_end) = normalize_window(bar_type, start, end)?;
        let mut page_start = window_start;
        let mut bars: BTreeMap<i32, NormalizedBar> = BTreeMap::new();
        let mut pages = 0usize;
        let mut complete = false;
        let mut truncated = false;
        let mut timed_out = false;

        while pages < options.max_pages {
            let request = TimeBarReplayRequest::new()
                .symbol(symbol.clone())
                .exchange(exchange.clone())
                .bar_type(bar_type)
                .bar_type_period(bar_type_period)
                .start_time_sec(page_start)
                .end_time_sec(window_end)
                .resume_bars(options.resume_bars);

            let responses = match tokio::time::timeout(
                options.idle_timeout,
                self.load_time_bar_replay(request),
            )
            .await
            {
                Err(_) => {
                    timed_out = true;
                    break;
                }
                Ok(Err(error)) => return Err(error),
                Ok(Ok(responses)) => responses,
            };

            pages += 1;

            let mut newest_on_page: Option<i32> = None;
            let previous_count = bars.len();

            for response in &responses {
                if let Some(error) = &response.error {
                    if error.is_connection_issue() {
                        return Err(error.clone());
                    }
                    return Err(error.clone());
                }

                if let RithmicMessage::ResponseTimeBarReplay(bar) = &response.message {
                    if let Some(normalized) =
                        NormalizedBar::from_replay(bar, Some(bar_type), bar_type_period)
                    {
                        newest_on_page = Some(
                            newest_on_page
                                .map(|current| current.max(normalized.marker))
                                .unwrap_or(normalized.marker),
                        );
                        bars.entry(normalized.marker).or_insert(normalized);
                    }
                }
            }

            let Some(newest) = newest_on_page else {
                complete = true;
                break;
            };

            let (next_start, reached_end) =
                next_page_start(newest, window_end, bar_type, bar_type_period)?;

            if reached_end {
                complete = true;
                break;
            }

            // A page that only repeated the boundary bar and added no new
            // marker means the server has no further history.
            if bars.len() == previous_count && next_start <= page_start {
                complete = true;
                break;
            }

            if next_start <= page_start && newest == page_start {
                complete = true;
                break;
            }

            page_start = next_start;
        }

        if pages >= options.max_pages && !complete && !timed_out {
            truncated = true;
        }

        let bars: Vec<NormalizedBar> = bars.into_values().collect();
        let last_marker = bars.last().map(|bar| bar.marker);

        Ok(TimeBarsWindow {
            bars,
            pages,
            complete,
            truncated,
            timed_out,
            last_marker,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_bar(marker: i32) -> ResponseTimeBarReplay {
        ResponseTimeBarReplay {
            template_id: 0,
            symbol: Some("ESZ6".into()),
            exchange: Some("CME".into()),
            r#type: Some(ResponseBarType::MinuteBar as i32),
            period: Some("1".into()),
            marker: Some(marker),
            open_price: Some(1.0),
            high_price: Some(2.0),
            low_price: Some(0.5),
            close_price: Some(1.5),
            volume: Some(10),
            num_trades: Some(3),
            bid_volume: Some(4),
            ask_volume: Some(6),
            ..Default::default()
        }
    }

    #[test]
    fn normalizes_intraday_bar() {
        let bar =
            NormalizedBar::from_replay(&sample_bar(1_750_000_060), Some(TimeBarType::MinuteBar), 1)
                .unwrap();
        assert_eq!(bar.marker, 1_750_000_060);
        assert_eq!(bar.timestamp, Some(1_750_000_060));
        assert_eq!(bar.open, 1.0);
        assert_eq!(bar.volume, 10);
        assert!(!bar.is_daily_date());
    }

    #[test]
    fn normalizes_daily_marker_as_date_timestamp() {
        let mut raw = sample_bar(20_260_914);
        raw.r#type = Some(ResponseBarType::DailyBar as i32);
        let bar = NormalizedBar::from_replay(&raw, Some(TimeBarType::DailyBar), 1).unwrap();
        assert!(bar.is_daily_date());
        assert_eq!(
            bar.timestamp,
            Some(i64::from(yyyymmdd_to_unix(20_260_914).unwrap()))
        );
    }

    #[test]
    fn end_marker_without_marker_is_skipped() {
        let mut raw = sample_bar(0);
        raw.marker = None;
        assert!(NormalizedBar::from_replay(&raw, Some(TimeBarType::MinuteBar), 1).is_none());
    }

    #[test]
    fn date_window_converts_unix_and_preserves_dates() {
        assert_eq!(
            daily_date_window(TimeBarType::DailyBar, 20_260_901, 20_260_914).unwrap(),
            (20_260_901, 20_260_914)
        );
        let start = 1_750_000_000;
        let end = 1_750_086_400;
        let (converted_start, converted_end) =
            daily_date_window(TimeBarType::DailyBar, start, end).unwrap();
        assert_eq!(converted_start, unix_to_yyyymmdd(start));
        assert_eq!(converted_end, unix_to_yyyymmdd(end));
    }

    #[test]
    fn page_advance_reaches_minute_end() {
        let (next, reached) =
            next_page_start(1_750_000_060, 1_750_000_120, TimeBarType::MinuteBar, 1).unwrap();
        assert_eq!(next, 1_750_000_060);
        assert!(!reached);
        let (_, reached) =
            next_page_start(1_750_000_060, 1_750_000_090, TimeBarType::MinuteBar, 1).unwrap();
        assert!(reached);
    }

    #[test]
    fn instrument_type_check_rejects_options_and_accepts_futures() {
        assert!(check_instrument_type("Future", "Future").is_ok());
        assert!(check_instrument_type("Continuous Future", "future").is_ok());
        assert!(check_instrument_type("Option", "Future").is_err());
        assert!(check_instrument_type("Future Option", "Future").is_err());
        assert!(check_instrument_type("Future", "Future|Option").is_ok());
        assert!(check_instrument_type("Anything", "").is_ok());

        let options = TimeBarsWindowOptions::new()
            .instrument_type("Option")
            .expected_instrument_type("Future");
        assert!(options.validate_instrument().is_err());
    }
}
