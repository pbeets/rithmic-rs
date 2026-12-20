//! Trading and agreement types with serde support and protobuf conversions.

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    ops::{BitOr, BitOrAssign},
    str::FromStr,
};

use crate::{
    error::RithmicError,
    rti::{
        request_account_rms_updates::UpdateBits as RmsUpdateBits, request_bracket_order,
        request_cancel_all_orders, request_cancel_order, request_exit_position,
        request_market_data_update::UpdateBits, request_modify_order, request_new_order,
        request_oco_order, request_time_bar_update,
    },
};

/// The unit a time bar covers: second, minute, day or week.
///
/// An alias for the generated `request_time_bar_replay::BarType`, under a name
/// that reads better on [`TimeBarReplayRequest`].
pub use crate::rti::request_time_bar_replay::BarType as TimeBarType;

/// Market data usage capacity reported when accepting or self-certifying an agreement.
/// Pick the one that applies to the user. There is no default.
///
/// Parses from `"professional"` or `"non-professional"`, in any case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum MarketDataUsageCapacity {
    /// Professional market data user.
    Professional,
    /// Non-professional market data user.
    NonProfessional,
}

impl MarketDataUsageCapacity {
    /// Exact spelling used by the generated agreement request's string field.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Professional => "Professional",
            Self::NonProfessional => "Non-Professional",
        }
    }
}

impl fmt::Display for MarketDataUsageCapacity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Error returned when parsing an invalid [`MarketDataUsageCapacity`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseMarketDataUsageCapacityError(String);

impl fmt::Display for ParseMarketDataUsageCapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid market data usage capacity: '{}'", self.0)
    }
}

impl std::error::Error for ParseMarketDataUsageCapacityError {}

impl FromStr for MarketDataUsageCapacity {
    type Err = ParseMarketDataUsageCapacityError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "professional" => Ok(Self::Professional),
            "non-professional" => Ok(Self::NonProfessional),
            _ => Err(ParseMarketDataUsageCapacityError(s.to_string())),
        }
    }
}

/// Buy or sell. Defaults to `Buy`.
///
/// Parses from `"BUY"`, `"B"`, `"SELL"` or `"S"`, in any case. Order notifications
/// can also report a short sell, which has no variant here: see `TransactionType::Ss` in
/// [`rithmic_order_notification`](crate::rti::rithmic_order_notification::TransactionType::Ss)
/// and [`exchange_order_notification`](crate::rti::exchange_order_notification::TransactionType::Ss).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum OrderSide {
    /// Buy side.
    #[default]
    Buy,
    /// Sell side.
    Sell,
}

impl OrderSide {
    /// The protobuf spelling, as `TransactionType::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

impl fmt::Display for OrderSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Error returned when parsing an invalid [`OrderSide`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseOrderSideError(String);

impl fmt::Display for ParseOrderSideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid order side: '{}'", self.0)
    }
}

impl std::error::Error for ParseOrderSideError {}

impl FromStr for OrderSide {
    type Err = ParseOrderSideError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "BUY" | "B" => Ok(Self::Buy),
            "SELL" | "S" => Ok(Self::Sell),
            _ => Err(ParseOrderSideError(s.to_string())),
        }
    }
}

impl From<OrderSide> for request_new_order::TransactionType {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

impl From<OrderSide> for request_bracket_order::TransactionType {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

impl From<OrderSide> for request_oco_order::TransactionType {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => Self::Buy,
            OrderSide::Sell => Self::Sell,
        }
    }
}

/// Order price type. Defaults to `Limit`.
///
/// Parses from the protobuf spelling (`"STOP_LIMIT"`), the same with dashes or
/// no separator, or a short form (`"MKT"`, `"LMT"`, `"STPMKT"`, `"STPLMT"`,
/// `"MIT"`, `"LIT"`), in any case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum OrderType {
    /// Market order: executes immediately at the best available price.
    Market,
    /// Limit order: executes at the specified price or better.
    #[default]
    Limit,
    /// Stop market order: becomes a market order when the stop price is reached.
    StopMarket,
    /// Stop limit order: becomes a limit order when the stop price is reached.
    StopLimit,
    /// Market order released when the trigger price is touched.
    MarketIfTouched,
    /// Limit order released when the trigger price is touched.
    LimitIfTouched,
}

impl OrderType {
    /// The protobuf spelling, as `PriceType::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Market => "MARKET",
            Self::Limit => "LIMIT",
            Self::StopMarket => "STOP_MARKET",
            Self::StopLimit => "STOP_LIMIT",
            Self::MarketIfTouched => "MARKET_IF_TOUCHED",
            Self::LimitIfTouched => "LIMIT_IF_TOUCHED",
        }
    }
}

impl fmt::Display for OrderType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Error returned when parsing an invalid [`OrderType`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseOrderTypeError(String);

impl fmt::Display for ParseOrderTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid order type: '{}'", self.0)
    }
}

impl std::error::Error for ParseOrderTypeError {}

impl FromStr for OrderType {
    type Err = ParseOrderTypeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "MARKET" | "MKT" => Ok(Self::Market),
            "LIMIT" | "LMT" => Ok(Self::Limit),
            "STOPMARKET" | "STPMKT" | "STOP_MARKET" | "STOP-MARKET" => Ok(Self::StopMarket),
            "STOPLIMIT" | "STPLMT" | "STOP_LIMIT" | "STOP-LIMIT" => Ok(Self::StopLimit),

            "MARKETIFTOUCHED" | "MIT" | "MARKET_IF_TOUCHED" | "MARKET-IF-TOUCHED" => {
                Ok(Self::MarketIfTouched)
            }

            "LIMITIFTOUCHED" | "LIT" | "LIMIT_IF_TOUCHED" | "LIMIT-IF-TOUCHED" => {
                Ok(Self::LimitIfTouched)
            }

            _ => Err(ParseOrderTypeError(s.to_string())),
        }
    }
}

impl From<OrderType> for request_new_order::PriceType {
    fn from(order_type: OrderType) -> Self {
        match order_type {
            OrderType::Market => Self::Market,
            OrderType::Limit => Self::Limit,
            OrderType::StopMarket => Self::StopMarket,
            OrderType::StopLimit => Self::StopLimit,
            OrderType::MarketIfTouched => Self::MarketIfTouched,
            OrderType::LimitIfTouched => Self::LimitIfTouched,
        }
    }
}

impl From<OrderType> for request_modify_order::PriceType {
    fn from(order_type: OrderType) -> Self {
        match order_type {
            OrderType::Market => Self::Market,
            OrderType::Limit => Self::Limit,
            OrderType::StopMarket => Self::StopMarket,
            OrderType::StopLimit => Self::StopLimit,
            OrderType::MarketIfTouched => Self::MarketIfTouched,
            OrderType::LimitIfTouched => Self::LimitIfTouched,
        }
    }
}

impl From<OrderType> for request_bracket_order::PriceType {
    fn from(order_type: OrderType) -> Self {
        match order_type {
            OrderType::Market => Self::Market,
            OrderType::Limit => Self::Limit,
            OrderType::StopMarket => Self::StopMarket,
            OrderType::StopLimit => Self::StopLimit,
            OrderType::MarketIfTouched => Self::MarketIfTouched,
            OrderType::LimitIfTouched => Self::LimitIfTouched,
        }
    }
}

/// An OCO leg cannot be if-touched: template 328 has no such price type, so
/// [`OrderType::MarketIfTouched`] and [`OrderType::LimitIfTouched`] are rejected.
impl TryFrom<OrderType> for request_oco_order::PriceType {
    type Error = RithmicError;

    fn try_from(order_type: OrderType) -> Result<Self, Self::Error> {
        match order_type {
            OrderType::Market => Ok(Self::Market),
            OrderType::Limit => Ok(Self::Limit),
            OrderType::StopMarket => Ok(Self::StopMarket),
            OrderType::StopLimit => Ok(Self::StopLimit),

            OrderType::MarketIfTouched | OrderType::LimitIfTouched => {
                Err(RithmicError::InvalidArgument(format!(
                    "price_type {} is not available on an OCO leg",
                    order_type.as_str_name()
                )))
            }
        }
    }
}

/// How long an order stays working. Defaults to `Day`.
///
/// Parses from `"DAY"`, `"GTC"`, `"IOC"`, `"FOK"` or the spelled-out names
/// (`"GOOD_TILL_CANCELLED"`, `"FILL-OR-KILL"`, ...), in any case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum TimeInForce {
    /// Good for the current trading day only.
    #[default]
    Day,
    /// Good till cancelled.
    Gtc,
    /// Immediate or cancel: fill what you can, cancel the rest.
    Ioc,
    /// Fill or kill: fill the entire order or cancel it.
    Fok,
}

impl TimeInForce {
    /// The protobuf spelling, as `Duration::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Day => "DAY",
            Self::Gtc => "GTC",
            Self::Ioc => "IOC",
            Self::Fok => "FOK",
        }
    }
}

impl fmt::Display for TimeInForce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Error returned when parsing an invalid [`TimeInForce`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseTimeInForceError(String);

impl fmt::Display for ParseTimeInForceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid time-in-force: '{}'", self.0)
    }
}

impl std::error::Error for ParseTimeInForceError {}

impl FromStr for TimeInForce {
    type Err = ParseTimeInForceError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "DAY" => Ok(Self::Day),

            "GTC" | "GOODTILLCANCELLED" | "GOOD_TILL_CANCELLED" | "GOOD-TILL-CANCELLED" => {
                Ok(Self::Gtc)
            }

            "IOC" | "IMMEDIATEORCANCEL" | "IMMEDIATE_OR_CANCEL" | "IMMEDIATE-OR-CANCEL" => {
                Ok(Self::Ioc)
            }

            "FOK" | "FILLORKILL" | "FILL_OR_KILL" | "FILL-OR-KILL" => Ok(Self::Fok),
            _ => Err(ParseTimeInForceError(s.to_string())),
        }
    }
}

impl From<TimeInForce> for request_new_order::Duration {
    fn from(tif: TimeInForce) -> Self {
        match tif {
            TimeInForce::Day => Self::Day,
            TimeInForce::Gtc => Self::Gtc,
            TimeInForce::Ioc => Self::Ioc,
            TimeInForce::Fok => Self::Fok,
        }
    }
}

impl From<TimeInForce> for request_bracket_order::Duration {
    fn from(tif: TimeInForce) -> Self {
        match tif {
            TimeInForce::Day => Self::Day,
            TimeInForce::Gtc => Self::Gtc,
            TimeInForce::Ioc => Self::Ioc,
            TimeInForce::Fok => Self::Fok,
        }
    }
}

impl From<TimeInForce> for request_oco_order::Duration {
    fn from(tif: TimeInForce) -> Self {
        match tif {
            TimeInForce::Day => Self::Day,
            TimeInForce::Gtc => Self::Gtc,
            TimeInForce::Ioc => Self::Ioc,
            TimeInForce::Fok => Self::Fok,
        }
    }
}

/// Whether an order was placed by a human or automatically. Defaults to `Auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum ManualOrAutoEntry {
    /// A person placed this.
    Manual,
    /// An algorithm placed this.
    #[default]
    Auto,
}

impl ManualOrAutoEntry {
    /// The protobuf spelling, as `OrderPlacement::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Manual => "MANUAL",
            Self::Auto => "AUTO",
        }
    }
}

impl fmt::Display for ManualOrAutoEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

impl From<ManualOrAutoEntry> for request_new_order::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_bracket_order::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_oco_order::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_modify_order::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_cancel_order::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_cancel_all_orders::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

impl From<ManualOrAutoEntry> for request_exit_position::OrderPlacement {
    fn from(entry: ManualOrAutoEntry) -> Self {
        match entry {
            ManualOrAutoEntry::Manual => Self::Manual,
            ManualOrAutoEntry::Auto => Self::Auto,
        }
    }
}

/// The shape of a bracket order's exit legs.
///
/// Rithmic does not document the difference between the plain and `Static`
/// variants. Our reading is that the `Static` variants hold their tick distances
/// fixed relative to the entry, while the others let Rithmic manage them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum BracketType {
    /// Stop legs only.
    StopOnly,
    /// Target legs only.
    TargetOnly,
    /// Both target and stop legs.
    TargetAndStop,
    /// Stop legs only, at fixed tick distances.
    StopOnlyStatic,
    /// Target legs only, at fixed tick distances.
    TargetOnlyStatic,
    /// Both target and stop legs, at fixed tick distances.
    TargetAndStopStatic,
}

impl BracketType {
    /// The protobuf spelling, as `BracketType::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::StopOnly => "STOP_ONLY",
            Self::TargetOnly => "TARGET_ONLY",
            Self::TargetAndStop => "TARGET_AND_STOP",
            Self::StopOnlyStatic => "STOP_ONLY_STATIC",
            Self::TargetOnlyStatic => "TARGET_ONLY_STATIC",
            Self::TargetAndStopStatic => "TARGET_AND_STOP_STATIC",
        }
    }
}

impl fmt::Display for BracketType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

impl From<BracketType> for request_bracket_order::BracketType {
    fn from(bracket_type: BracketType) -> Self {
        match bracket_type {
            BracketType::StopOnly => Self::StopOnly,
            BracketType::TargetOnly => Self::TargetOnly,
            BracketType::TargetAndStop => Self::TargetAndStop,
            BracketType::StopOnlyStatic => Self::StopOnlyStatic,
            BracketType::TargetOnlyStatic => Self::TargetOnlyStatic,
            BracketType::TargetAndStopStatic => Self::TargetAndStopStatic,
        }
    }
}

/// The `order_operation_type` of a bracket order, added in template
/// version 5.37: which event on one order of the bracket cancels the rest.
///
/// Rithmic documents only the wire spellings. The reading on each variant is
/// async_rithmic's annotation of the same field, not Rithmic's own words.
///
/// Leave [`RithmicBracketOrder::operation_type`] unset for the server default.
///
/// [`RithmicBracketOrder::operation_type`]: crate::RithmicBracketOrder::operation_type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum BracketOperationType {
    /// Sent as `AFOCCA`, read as "all fill or cancel cancels all".
    Afocca,
    /// Sent as `FOCCA`, read as "fill or cancel cancels all".
    Focca,
    /// Sent as `CCA`, read as "cancel cancels all".
    Cca,
    /// Sent as `FCA`, read as "fill cancels all".
    Fca,
}

impl BracketOperationType {
    /// The spelling sent on the wire.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Afocca => "AFOCCA",
            Self::Focca => "FOCCA",
            Self::Cca => "CCA",
            Self::Fca => "FCA",
        }
    }
}

impl fmt::Display for BracketOperationType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// The window of a fill-history request, in the two index formats
/// template 3512 accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum FillHistoryRange {
    /// Bounds are seconds since the beginning of the epoch.
    #[non_exhaustive]
    Ssboe {
        /// Start of the window, in seconds since the beginning of the epoch.
        start: i32,
        /// End of the window, in seconds since the beginning of the epoch.
        finish: i32,
    },
    /// Bounds are trade dates written as CCYYMMDD, e.g. `20260804`.
    #[non_exhaustive]
    TradeDate {
        /// First trade date of the window, as CCYYMMDD.
        start: i32,
        /// Last trade date of the window, as CCYYMMDD.
        finish: i32,
    },
}

impl FillHistoryRange {
    /// A window bounded in seconds since the beginning of the epoch.
    pub fn ssboe(start: i32, finish: i32) -> Self {
        Self::Ssboe { start, finish }
    }

    /// A window bounded by trade dates written as CCYYMMDD, e.g. `20260804`.
    pub fn trade_date(start: i32, finish: i32) -> Self {
        Self::TradeDate { start, finish }
    }

    /// The `index_format` spelling sent on the wire.
    pub fn index_format(&self) -> &'static str {
        match self {
            Self::Ssboe { .. } => "ssboe",
            Self::TradeDate { .. } => "trade_date",
        }
    }

    /// The start of the window, in this range's index format.
    pub fn start(&self) -> i32 {
        match self {
            Self::Ssboe { start, .. } | Self::TradeDate { start, .. } => *start,
        }
    }

    /// The end of the window, in this range's index format.
    pub fn finish(&self) -> i32 {
        match self {
            Self::Ssboe { finish, .. } | Self::TradeDate { finish, .. } => *finish,
        }
    }
}

/// Which entitlements a user-entitlements request (template 3516) reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum EntitlementKind {
    /// Market data entitlements, one response per exchange.
    Exchange,
    /// Application entitlements.
    Application,
    /// Both.
    All,
}

impl EntitlementKind {
    /// The spelling sent on the wire.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Exchange => "exchange",
            Self::Application => "application",
            Self::All => "all",
        }
    }
}

impl fmt::Display for EntitlementKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Which changes a playback request (template 3518) replays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum PlaybackKind {
    /// Changes to accounts.
    Accounts,
    /// Changes to users.
    Users,
    /// Both.
    All,
}

impl PlaybackKind {
    /// The spelling sent on the wire.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::Accounts => "accounts",
            Self::Users => "users",
            Self::All => "all",
        }
    }
}

impl fmt::Display for PlaybackKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

/// Settings for a session config request (template 24); unset fields are left
/// off. Every field but `should_defer_request` needs a `user_type` `Fcm` or
/// `Ib` login. A trader login is refused with error 13.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
#[must_use = "a session config does nothing until passed to a plant handle"]
pub struct SessionConfig {
    /// Stamp updates with the server's receive time (`proto_srvr_rcvd_*`).
    pub add_proto_srvr_timestamp: Option<bool>,
    /// Defer requests while the server loads reference data it lacks.
    pub should_defer_request: Option<bool>,
    /// Have the server push user changes to this session.
    pub push_user_updates: Option<bool>,
    /// Have the server push account changes to this session.
    pub push_account_updates: Option<bool>,
}

impl SessionConfig {
    /// Start a config with every field unset.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stamp updates with the server's receive time (`proto_srvr_rcvd_*`).
    pub fn add_proto_srvr_timestamp(mut self, enabled: bool) -> Self {
        self.add_proto_srvr_timestamp = Some(enabled);
        self
    }

    /// Defer requests while the server loads reference data it lacks.
    pub fn should_defer_request(mut self, defer: bool) -> Self {
        self.should_defer_request = Some(defer);
        self
    }

    /// Have the server push user changes to this session.
    pub fn push_user_updates(mut self, enabled: bool) -> Self {
        self.push_user_updates = Some(enabled);
        self
    }

    /// Have the server push account changes to this session.
    pub fn push_account_updates(mut self, enabled: bool) -> Self {
        self.push_account_updates = Some(enabled);
        self
    }
}

/// The account RMS fields to stream, passed to
/// [`subscribe_account_rms_updates`](crate::RithmicOrderPlantHandle::subscribe_account_rms_updates).
///
/// Combine fields with `|`. They go out as the `update_bits` mask of the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RmsUpdates(i32);

impl RmsUpdates {
    /// `auto_liq_threshold_current_value` on
    /// [`AccountRmsUpdates`](crate::rti::AccountRmsUpdates).
    pub const AUTO_LIQ_THRESHOLD_CURRENT_VALUE: Self =
        Self(RmsUpdateBits::AutoLiqThresholdCurrentValue as i32);

    pub(crate) fn bits(self) -> i32 {
        self.0
    }
}

impl BitOr for RmsUpdates {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for RmsUpdates {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// The market data feeds a ticker subscription turns on or off, passed to
/// [`subscribe`](crate::RithmicTickerPlantHandle::subscribe).
///
/// Combine feeds with `|`, as in `MarketData::LAST_TRADE | MarketData::BBO`.
/// They go out as the `update_bits` mask of one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MarketData(u32);

impl MarketData {
    /// Trades, as [`RithmicMessage::LastTrade`](crate::rti::messages::RithmicMessage::LastTrade).
    pub const LAST_TRADE: Self = Self(UpdateBits::LastTrade as u32);
    /// Best bid and offer, as [`RithmicMessage::BestBidOffer`](crate::rti::messages::RithmicMessage::BestBidOffer).
    pub const BBO: Self = Self(UpdateBits::Bbo as u32);
    /// Aggregated bid and ask levels, as [`RithmicMessage::OrderBook`](crate::rti::messages::RithmicMessage::OrderBook).
    /// For depth by order, use
    /// [`subscribe_depth_by_order_update`](crate::RithmicTickerPlantHandle::subscribe_depth_by_order_update).
    pub const ORDER_BOOK: Self = Self(UpdateBits::OrderBook as u32);
    /// The session open, as [`RithmicMessage::TradeStatistics`](crate::rti::messages::RithmicMessage::TradeStatistics).
    pub const OPEN: Self = Self(UpdateBits::Open as u32);
    /// The opening indicator, as [`RithmicMessage::IndicatorPrices`](crate::rti::messages::RithmicMessage::IndicatorPrices).
    pub const OPENING_INDICATOR: Self = Self(UpdateBits::OpeningIndicator as u32);
    /// The session high and low, as [`RithmicMessage::TradeStatistics`](crate::rti::messages::RithmicMessage::TradeStatistics).
    pub const HIGH_LOW: Self = Self(UpdateBits::HighLow as u32);
    /// The highest bid and lowest ask, as [`RithmicMessage::QuoteStatistics`](crate::rti::messages::RithmicMessage::QuoteStatistics).
    pub const HIGH_BID_LOW_ASK: Self = Self(UpdateBits::HighBidLowAsk as u32);
    /// The close, as [`RithmicMessage::EndOfDayPrices`](crate::rti::messages::RithmicMessage::EndOfDayPrices).
    pub const CLOSE: Self = Self(UpdateBits::Close as u32);
    /// The closing indicator, as [`RithmicMessage::IndicatorPrices`](crate::rti::messages::RithmicMessage::IndicatorPrices).
    pub const CLOSING_INDICATOR: Self = Self(UpdateBits::ClosingIndicator as u32);
    /// The settlement price, as [`RithmicMessage::EndOfDayPrices`](crate::rti::messages::RithmicMessage::EndOfDayPrices).
    pub const SETTLEMENT: Self = Self(UpdateBits::Settlement as u32);
    /// The market mode, as [`RithmicMessage::MarketMode`](crate::rti::messages::RithmicMessage::MarketMode).
    pub const MARKET_MODE: Self = Self(UpdateBits::MarketMode as u32);
    /// Open interest, as [`RithmicMessage::OpenInterest`](crate::rti::messages::RithmicMessage::OpenInterest).
    pub const OPEN_INTEREST: Self = Self(UpdateBits::OpenInterest as u32);
    /// The margin rate, as [`RithmicMessage::SymbolMarginRate`](crate::rti::messages::RithmicMessage::SymbolMarginRate).
    pub const MARGIN_RATE: Self = Self(UpdateBits::MarginRate as u32);
    /// The high price limit, as [`RithmicMessage::OrderPriceLimits`](crate::rti::messages::RithmicMessage::OrderPriceLimits).
    pub const HIGH_PRICE_LIMIT: Self = Self(UpdateBits::HighPriceLimit as u32);
    /// The low price limit, as [`RithmicMessage::OrderPriceLimits`](crate::rti::messages::RithmicMessage::OrderPriceLimits).
    pub const LOW_PRICE_LIMIT: Self = Self(UpdateBits::LowPriceLimit as u32);
    /// The projected settlement, as [`RithmicMessage::EndOfDayPrices`](crate::rti::messages::RithmicMessage::EndOfDayPrices).
    pub const PROJECTED_SETTLEMENT: Self = Self(UpdateBits::ProjectedSettlement as u32);
    /// The adjusted close, as [`RithmicMessage::EndOfDayPrices`](crate::rti::messages::RithmicMessage::EndOfDayPrices).
    /// Rithmic added it to template 100 only. See
    /// [`subscribe_by_underlying`](crate::RithmicTickerPlantHandle::subscribe_by_underlying).
    pub const ADJUSTED_CLOSE: Self = Self(UpdateBits::AdjustedClose as u32);

    pub(crate) fn bits(self) -> u32 {
        self.0
    }

    pub(crate) fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }
}

impl BitOr for MarketData {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for MarketData {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// A volume-profile minute-bars request, passed to
/// [`load_volume_profile_minute_bars`].
///
/// Call [`build`](Self::build) before sending it. Unlike the tick and time bar
/// replays, the handle does not validate this request itself.
///
/// # Example
///
/// ```
/// use rithmic_rs::VolumeProfileMinuteBarsRequest;
///
/// # fn main() -> Result<(), rithmic_rs::RithmicError> {
/// let request = VolumeProfileMinuteBarsRequest::new()
///     .symbol("ESZ6")
///     .exchange("CME")
///     .bar_type_period(5)
///     .start_time_sec(1_750_000_000)
///     .end_time_sec(1_750_003_600)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// [`load_volume_profile_minute_bars`]: crate::RithmicHistoryPlantHandle::load_volume_profile_minute_bars
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
#[must_use = "a request does nothing until passed to the history handle"]
pub struct VolumeProfileMinuteBarsRequest {
    /// The trading symbol, e.g. `"ESZ6"`.
    pub symbol: String,
    /// The exchange code, e.g. `"CME"`.
    pub exchange: String,
    /// Number of minutes each bar aggregates. Must be at least 1.
    pub bar_type_period: i32,
    /// Start of the window as a Unix timestamp in seconds.
    pub start_time_sec: i32,
    /// End of the window as a Unix timestamp in seconds.
    pub end_time_sec: i32,
    /// Maximum number of bars to return. Left off the request when unset, so
    /// the server applies its own default.
    pub user_max_count: Option<i32>,
    /// Rithmic's `resume_bars` flag, sent as given and left off when unset. On
    /// tick and time bar replays `Some(true)` lifts the 10,000 record cap.
    pub resume_bars: Option<bool>,
}

impl VolumeProfileMinuteBarsRequest {
    /// Start an empty request.
    pub fn new() -> Self {
        Self::default()
    }

    /// The trading symbol, e.g. `"ESZ6"`.
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = symbol.into();
        self
    }

    /// The exchange code, e.g. `"CME"`.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.exchange = exchange.into();
        self
    }

    /// Number of minutes each bar aggregates.
    pub fn bar_type_period(mut self, bar_type_period: i32) -> Self {
        self.bar_type_period = bar_type_period;
        self
    }

    /// Start of the window as a Unix timestamp in seconds.
    pub fn start_time_sec(mut self, start_time_sec: i32) -> Self {
        self.start_time_sec = start_time_sec;
        self
    }

    /// End of the window as a Unix timestamp in seconds.
    pub fn end_time_sec(mut self, end_time_sec: i32) -> Self {
        self.end_time_sec = end_time_sec;
        self
    }

    /// Maximum number of bars to return.
    pub fn user_max_count(mut self, user_max_count: i32) -> Self {
        self.user_max_count = Some(user_max_count);
        self
    }

    /// Set Rithmic's `resume_bars` flag. See the field of the same name.
    pub fn resume_bars(mut self, resume_bars: bool) -> Self {
        self.resume_bars = Some(resume_bars);
        self
    }

    /// Requires a symbol, an exchange, a bar period of at least 1, and two
    /// positive timestamps with the end not before the start.
    pub fn validate(&self) -> Result<(), RithmicError> {
        validate_replay_window(
            "volume-profile",
            &self.symbol,
            &self.exchange,
            self.start_time_sec,
            self.end_time_sec,
        )?;

        if self.bar_type_period < 1 {
            return Err(RithmicError::InvalidArgument(
                "bar_type_period must be at least 1".to_string(),
            ));
        }

        Ok(())
    }

    /// Requires a symbol, an exchange, a bar period, and an ordered time
    /// window.
    pub fn build(self) -> Result<Self, RithmicError> {
        self.validate()?;
        Ok(self)
    }
}

/// The instrument and time window every replay request needs. `kind` names the
/// request in the error message.
fn validate_replay_window(
    kind: &str,
    symbol: &str,
    exchange: &str,
    start_time_sec: i32,
    end_time_sec: i32,
) -> Result<(), RithmicError> {
    if symbol.is_empty() {
        return Err(RithmicError::InvalidArgument(format!(
            "a {kind} request requires a symbol"
        )));
    }

    if exchange.is_empty() {
        return Err(RithmicError::InvalidArgument(format!(
            "a {kind} request requires an exchange"
        )));
    }

    if start_time_sec < 1 || end_time_sec < 1 {
        return Err(RithmicError::InvalidArgument(
            "start_time_sec and end_time_sec are both required, as positive Unix timestamps"
                .to_string(),
        ));
    }

    if end_time_sec < start_time_sec {
        return Err(RithmicError::InvalidArgument(
            "end_time_sec must not precede start_time_sec".to_string(),
        ));
    }

    Ok(())
}

/// Requires a `complete_past` marker, when set, to lie inside the window, which
/// catches a marker in the wrong unit.
fn validate_complete_past(
    complete_past: Option<i32>,
    start_time_sec: i32,
    end_time_sec: i32,
) -> Result<(), RithmicError> {
    if complete_past.is_some_and(|marker| !(start_time_sec..end_time_sec).contains(&marker)) {
        return Err(RithmicError::InvalidArgument(
            "complete_past must be at or after start_time_sec and before end_time_sec".to_string(),
        ));
    }

    Ok(())
}

/// A tick bar replay request, passed to [`load_tick_bar_replay`].
///
/// A tick bar groups a fixed number of trades. [`bar_length`](Self::bar_length)
/// of 1 gives one bar per trade (the raw tape).
///
/// # Example
///
/// ```
/// use rithmic_rs::TickBarReplayRequest;
///
/// # fn main() -> Result<(), rithmic_rs::RithmicError> {
/// let request = TickBarReplayRequest::new()
///     .symbol("ESZ6")
///     .exchange("CME")
///     .bar_length(1)
///     .start_time_sec(1_750_000_000)
///     .end_time_sec(1_750_003_600)
///     .resume_bars(true)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// [`load_tick_bar_replay`]: crate::RithmicHistoryPlantHandle::load_tick_bar_replay
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
#[must_use = "a request does nothing until passed to the history handle"]
pub struct TickBarReplayRequest {
    /// The trading symbol, e.g. `"ESZ6"`.
    pub symbol: String,
    /// The exchange code, e.g. `"CME"`.
    pub exchange: String,
    /// Trades per bar, as the string Rithmic expects. Set it with
    /// [`bar_length`](Self::bar_length) unless you need the raw form.
    pub bar_type_specifier: String,
    /// Start of the window as a Unix timestamp in seconds.
    pub start_time_sec: i32,
    /// End of the window as a Unix timestamp in seconds.
    pub end_time_sec: i32,
    /// Cap on records returned. Leaving this unset lets the server apply its
    /// own cap of 10,000, silently.
    pub user_max_count: Option<i32>,
    /// `Some(true)` lifts the server's 10,000 record cap, so the whole window
    /// replays on this one request.
    pub resume_bars: Option<bool>,
    /// Return the reply at its first bar starting after this second instead of
    /// waiting for the end marker. Client-side only.
    pub complete_past: Option<i32>,
}

impl TickBarReplayRequest {
    /// Start an empty request.
    pub fn new() -> Self {
        Self::default()
    }

    /// The trading symbol, e.g. `"ESZ6"`.
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = symbol.into();
        self
    }

    /// The exchange code, e.g. `"CME"`.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.exchange = exchange.into();
        self
    }

    /// How many trades go into each bar. 1 gives one bar per trade.
    pub fn bar_length(mut self, bar_length: u32) -> Self {
        self.bar_type_specifier = bar_length.to_string();
        self
    }

    /// The raw `bar_type_specifier` Rithmic expects, for a value
    /// [`bar_length`](Self::bar_length) cannot express.
    pub fn bar_type_specifier(mut self, bar_type_specifier: impl Into<String>) -> Self {
        self.bar_type_specifier = bar_type_specifier.into();
        self
    }

    /// Start of the window as a Unix timestamp in seconds.
    pub fn start_time_sec(mut self, start_time_sec: i32) -> Self {
        self.start_time_sec = start_time_sec;
        self
    }

    /// End of the window as a Unix timestamp in seconds.
    pub fn end_time_sec(mut self, end_time_sec: i32) -> Self {
        self.end_time_sec = end_time_sec;
        self
    }

    /// Cap the records returned.
    pub fn user_max_count(mut self, user_max_count: i32) -> Self {
        self.user_max_count = Some(user_max_count);
        self
    }

    /// Lift the server's 10,000 record cap so the whole window replays at once.
    pub fn resume_bars(mut self, resume_bars: bool) -> Self {
        self.resume_bars = Some(resume_bars);
        self
    }

    /// End the reply at its first bar starting after `second`; see
    /// [`complete_past`](Self::complete_past). The `_all` loaders do not
    /// take it: build the request and call `load_tick_bar_replay`.
    pub fn complete_past(mut self, second: i32) -> Self {
        self.complete_past = Some(second);
        self
    }

    /// Requires a symbol, an exchange, a bar length of at least 1, an ordered
    /// time window, and any `complete_past` second inside that window.
    pub fn validate(&self) -> Result<(), RithmicError> {
        validate_replay_window(
            "tick bar replay",
            &self.symbol,
            &self.exchange,
            self.start_time_sec,
            self.end_time_sec,
        )?;

        if !matches!(self.bar_type_specifier.parse::<u32>(), Ok(length) if length >= 1) {
            return Err(RithmicError::InvalidArgument(
                "bar_length must be at least 1".to_string(),
            ));
        }

        validate_complete_past(self.complete_past, self.start_time_sec, self.end_time_sec)
    }

    /// Requires a symbol, an exchange, a bar length of at least 1, an ordered
    /// time window, and any `complete_past` second inside that window.
    pub fn build(self) -> Result<Self, RithmicError> {
        self.validate()?;
        Ok(self)
    }
}

/// A range or volume bar replay request, passed to [`load_range_bar_replay`] or
/// [`load_volume_bar_replay`]. The method you call picks the bar type.
///
/// # Example
///
/// ```
/// use rithmic_rs::BarReplayRequest;
///
/// # fn main() -> Result<(), rithmic_rs::RithmicError> {
/// let request = BarReplayRequest::new()
///     .symbol("ESZ6")
///     .exchange("CME")
///     .bar_type_specifier("500")
///     .start_time_sec(1_750_000_000)
///     .end_time_sec(1_750_003_600)
///     .resume_bars(true)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// [`load_range_bar_replay`]: crate::RithmicHistoryPlantHandle::load_range_bar_replay
/// [`load_volume_bar_replay`]: crate::RithmicHistoryPlantHandle::load_volume_bar_replay
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
#[must_use = "a request does nothing until passed to the history handle"]
pub struct BarReplayRequest {
    /// The trading symbol, e.g. `"ESZ6"`.
    pub symbol: String,
    /// The exchange code, e.g. `"CME"`.
    pub exchange: String,
    /// The bar size as a string, e.g. `"500"`. Spaces at either end are removed
    /// before sending. The unit for range bars is unconfirmed, so check a replay.
    pub bar_type_specifier: String,
    /// Start of the window as a Unix timestamp in seconds.
    pub start_time_sec: i32,
    /// End of the window as a Unix timestamp in seconds.
    pub end_time_sec: i32,
    /// Cap on records returned. Leaving this unset lets the server apply its
    /// own cap of 10,000, silently.
    pub user_max_count: Option<i32>,
    /// `Some(true)` lifts the server's 10,000 record cap, so the whole window
    /// replays on this one request.
    pub resume_bars: Option<bool>,
}

impl BarReplayRequest {
    /// Start an empty request.
    pub fn new() -> Self {
        Self::default()
    }

    /// The trading symbol, e.g. `"ESZ6"`.
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = symbol.into();
        self
    }

    /// The exchange code, e.g. `"CME"`.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.exchange = exchange.into();
        self
    }

    /// The bar size as a string. See the field of the same name.
    pub fn bar_type_specifier(mut self, bar_type_specifier: impl Into<String>) -> Self {
        self.bar_type_specifier = bar_type_specifier.into();
        self
    }

    /// Start of the window as a Unix timestamp in seconds.
    pub fn start_time_sec(mut self, start_time_sec: i32) -> Self {
        self.start_time_sec = start_time_sec;
        self
    }

    /// End of the window as a Unix timestamp in seconds.
    pub fn end_time_sec(mut self, end_time_sec: i32) -> Self {
        self.end_time_sec = end_time_sec;
        self
    }

    /// Cap the records returned.
    pub fn user_max_count(mut self, user_max_count: i32) -> Self {
        self.user_max_count = Some(user_max_count);
        self
    }

    /// Lift the server's 10,000 record cap so the whole window replays at once.
    pub fn resume_bars(mut self, resume_bars: bool) -> Self {
        self.resume_bars = Some(resume_bars);
        self
    }

    /// Requires a symbol, an exchange, a bar size that is not blank, and an
    /// ordered time window.
    pub fn validate(&self) -> Result<(), RithmicError> {
        validate_replay_window(
            "bar replay",
            &self.symbol,
            &self.exchange,
            self.start_time_sec,
            self.end_time_sec,
        )?;

        if self.bar_type_specifier.trim().is_empty() {
            return Err(RithmicError::InvalidArgument(
                "bar_type_specifier must not be blank".to_string(),
            ));
        }

        Ok(())
    }

    /// Requires a symbol, an exchange, a bar size that is not blank, and an
    /// ordered time window.
    pub fn build(self) -> Result<Self, RithmicError> {
        self.validate()?;
        Ok(self)
    }
}

/// A time bar replay request, passed to [`load_time_bar_replay`].
///
/// A time bar covers a fixed span: [`bar_type`](Self::bar_type) picks the unit
/// and [`bar_type_period`](Self::bar_type_period) how many of them per bar.
///
/// # Window
///
/// `SecondBar` and `MinuteBar` take Unix seconds. `DailyBar` and `WeeklyBar`
/// take `YYYYMMDD` dates (e.g. `20260914`), and their bars' `marker` is a date
/// too. Values are sent as given; Unix seconds on a daily or weekly replay
/// return an empty reply, not an error.
///
/// # Example
///
/// ```
/// use rithmic_rs::{TimeBarReplayRequest, rti::request_time_bar_replay::BarType};
///
/// # fn main() -> Result<(), rithmic_rs::RithmicError> {
/// let request = TimeBarReplayRequest::new()
///     .symbol("ESZ6")
///     .exchange("CME")
///     .bar_type(BarType::MinuteBar)
///     .bar_type_period(5)
///     .start_time_sec(1_750_000_000)
///     .end_time_sec(1_750_003_600)
///     .build()?;
/// # Ok(())
/// # }
/// ```
///
/// [`load_time_bar_replay`]: crate::RithmicHistoryPlantHandle::load_time_bar_replay
//
// No serde derive: `bar_type` is a generated protobuf enum, which does not
// implement `Serialize`.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
#[must_use = "a request does nothing until passed to the history handle"]
pub struct TimeBarReplayRequest {
    /// The trading symbol, e.g. `"ESZ6"`.
    pub symbol: String,
    /// The exchange code, e.g. `"CME"`.
    pub exchange: String,
    /// Second, minute, day or week. Required.
    pub bar_type: Option<TimeBarType>,
    /// How many of those units each bar covers. Must be at least 1.
    pub bar_type_period: i32,
    /// Window start: Unix seconds, or `YYYYMMDD` for daily and weekly bars.
    pub start_time_sec: i32,
    /// Window end, in the same form as the start.
    pub end_time_sec: i32,
    /// Cap on records returned. Leaving this unset lets the server apply its
    /// own cap of 10,000, silently.
    pub user_max_count: Option<i32>,
    /// `Some(true)` lifts the server's 10,000 record cap, so the whole window
    /// replays on this one request.
    pub resume_bars: Option<bool>,
    /// Return the reply at its first bar closing after this marker instead of
    /// waiting for the end marker. Client-side only.
    pub complete_past: Option<i32>,
}

impl TimeBarReplayRequest {
    /// Start an empty request.
    pub fn new() -> Self {
        Self::default()
    }

    /// The trading symbol, e.g. `"ESZ6"`.
    pub fn symbol(mut self, symbol: impl Into<String>) -> Self {
        self.symbol = symbol.into();
        self
    }

    /// The exchange code, e.g. `"CME"`.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.exchange = exchange.into();
        self
    }

    /// Second, minute, day or week.
    pub fn bar_type(mut self, bar_type: TimeBarType) -> Self {
        self.bar_type = Some(bar_type);
        self
    }

    /// How many of those units each bar covers.
    pub fn bar_type_period(mut self, bar_type_period: i32) -> Self {
        self.bar_type_period = bar_type_period;
        self
    }

    /// Window start: Unix seconds, or `YYYYMMDD` for daily and weekly bars.
    pub fn start_time_sec(mut self, start_time_sec: i32) -> Self {
        self.start_time_sec = start_time_sec;
        self
    }

    /// Window end, in the same form as the start.
    pub fn end_time_sec(mut self, end_time_sec: i32) -> Self {
        self.end_time_sec = end_time_sec;
        self
    }

    /// Cap the records returned.
    pub fn user_max_count(mut self, user_max_count: i32) -> Self {
        self.user_max_count = Some(user_max_count);
        self
    }

    /// Lift the server's 10,000 record cap so the whole window replays at once.
    pub fn resume_bars(mut self, resume_bars: bool) -> Self {
        self.resume_bars = Some(resume_bars);
        self
    }

    /// End the reply at its first bar past `marker`; see
    /// [`complete_past`](Self::complete_past). The `_all` loaders do not
    /// take it: build the request and call `load_time_bar_replay`.
    pub fn complete_past(mut self, marker: i32) -> Self {
        self.complete_past = Some(marker);
        self
    }

    /// Requires a symbol, an exchange, a bar type, a bar period, a positive,
    /// ordered window, and any `complete_past` marker inside that window.
    pub fn validate(&self) -> Result<(), RithmicError> {
        validate_replay_window(
            "time bar replay",
            &self.symbol,
            &self.exchange,
            self.start_time_sec,
            self.end_time_sec,
        )?;

        if self.bar_type.is_none() {
            return Err(RithmicError::InvalidArgument(
                "a time bar replay request requires a bar_type".to_string(),
            ));
        }

        if self.bar_type_period < 1 {
            return Err(RithmicError::InvalidArgument(
                "bar_type_period must be at least 1".to_string(),
            ));
        }

        validate_complete_past(self.complete_past, self.start_time_sec, self.end_time_sec)
    }

    /// Requires a symbol, an exchange, a bar type, a bar period, a positive,
    /// ordered window, and any `complete_past` marker inside that window.
    pub fn build(self) -> Result<Self, RithmicError> {
        self.validate()?;
        Ok(self)
    }
}

/// Comparison operator for an if-touched trigger. Defaults to
/// `GreaterThanEqualTo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum OrderCondition {
    /// Fires when the price field equals the threshold.
    EqualTo,
    /// Fires when the price field differs from the threshold.
    NotEqualTo,
    /// Fires when the price field is above the threshold.
    GreaterThan,
    /// Fires when the price field is at or above the threshold.
    #[default]
    GreaterThanEqualTo,
    /// Fires when the price field is below the threshold.
    LesserThan,
    /// Fires when the price field is at or below the threshold.
    LesserThanEqualTo,
}

impl OrderCondition {
    /// The protobuf spelling, as `Condition::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::EqualTo => "EQUAL_TO",
            Self::NotEqualTo => "NOT_EQUAL_TO",
            Self::GreaterThan => "GREATER_THAN",
            Self::GreaterThanEqualTo => "GREATER_THAN_EQUAL_TO",
            Self::LesserThan => "LESSER_THAN",
            Self::LesserThanEqualTo => "LESSER_THAN_EQUAL_TO",
        }
    }
}

impl fmt::Display for OrderCondition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

impl From<OrderCondition> for request_new_order::Condition {
    fn from(condition: OrderCondition) -> Self {
        match condition {
            OrderCondition::EqualTo => Self::EqualTo,
            OrderCondition::NotEqualTo => Self::NotEqualTo,
            OrderCondition::GreaterThan => Self::GreaterThan,
            OrderCondition::GreaterThanEqualTo => Self::GreaterThanEqualTo,
            OrderCondition::LesserThan => Self::LesserThan,
            OrderCondition::LesserThanEqualTo => Self::LesserThanEqualTo,
        }
    }
}

impl From<OrderCondition> for request_bracket_order::Condition {
    fn from(condition: OrderCondition) -> Self {
        match condition {
            OrderCondition::EqualTo => Self::EqualTo,
            OrderCondition::NotEqualTo => Self::NotEqualTo,
            OrderCondition::GreaterThan => Self::GreaterThan,
            OrderCondition::GreaterThanEqualTo => Self::GreaterThanEqualTo,
            OrderCondition::LesserThan => Self::LesserThan,
            OrderCondition::LesserThanEqualTo => Self::LesserThanEqualTo,
        }
    }
}

impl From<OrderCondition> for request_modify_order::Condition {
    fn from(condition: OrderCondition) -> Self {
        match condition {
            OrderCondition::EqualTo => Self::EqualTo,
            OrderCondition::NotEqualTo => Self::NotEqualTo,
            OrderCondition::GreaterThan => Self::GreaterThan,
            OrderCondition::GreaterThanEqualTo => Self::GreaterThanEqualTo,
            OrderCondition::LesserThan => Self::LesserThan,
            OrderCondition::LesserThanEqualTo => Self::LesserThanEqualTo,
        }
    }
}

/// Which price an if-touched trigger watches. Defaults to `TradePrice`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum OrderPriceField {
    /// The best bid.
    BidPrice,
    /// The best offer.
    OfferPrice,
    /// The last trade price.
    #[default]
    TradePrice,
    /// The lean price.
    LeanPrice,
}

impl OrderPriceField {
    /// The protobuf spelling, as `PriceField::as_str_name` writes it.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            Self::BidPrice => "BID_PRICE",
            Self::OfferPrice => "OFFER_PRICE",
            Self::TradePrice => "TRADE_PRICE",
            Self::LeanPrice => "LEAN_PRICE",
        }
    }
}

impl fmt::Display for OrderPriceField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str_name())
    }
}

impl From<OrderPriceField> for request_new_order::PriceField {
    fn from(price_field: OrderPriceField) -> Self {
        match price_field {
            OrderPriceField::BidPrice => Self::BidPrice,
            OrderPriceField::OfferPrice => Self::OfferPrice,
            OrderPriceField::TradePrice => Self::TradePrice,
            OrderPriceField::LeanPrice => Self::LeanPrice,
        }
    }
}

impl From<OrderPriceField> for request_bracket_order::PriceField {
    fn from(price_field: OrderPriceField) -> Self {
        match price_field {
            OrderPriceField::BidPrice => Self::BidPrice,
            OrderPriceField::OfferPrice => Self::OfferPrice,
            OrderPriceField::TradePrice => Self::TradePrice,
            OrderPriceField::LeanPrice => Self::LeanPrice,
        }
    }
}

impl From<OrderPriceField> for request_modify_order::PriceField {
    fn from(price_field: OrderPriceField) -> Self {
        match price_field {
            OrderPriceField::BidPrice => Self::BidPrice,
            OrderPriceField::OfferPrice => Self::OfferPrice,
            OrderPriceField::TradePrice => Self::TradePrice,
            OrderPriceField::LeanPrice => Self::LeanPrice,
        }
    }
}

impl From<TimeBarType> for request_time_bar_update::BarType {
    fn from(bar_type: TimeBarType) -> Self {
        match bar_type {
            TimeBarType::SecondBar => Self::SecondBar,
            TimeBarType::MinuteBar => Self::MinuteBar,
            TimeBarType::DailyBar => Self::DailyBar,
            TimeBarType::WeeklyBar => Self::WeeklyBar,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `subscribe_by_underlying` sends `MarketData` bits on template 105, which
    /// keeps its own copy of template 100's enum.
    #[test]
    fn every_by_underlying_bit_matches_template_100() {
        use crate::rti::request_market_data_update_by_underlying::UpdateBits as UnderlyingBits;

        for bit in (0..32).map(|n| 1i32 << n) {
            if let Ok(underlying) = UnderlyingBits::try_from(bit) {
                let bits = UpdateBits::try_from(bit).expect("template 100 lacks a 105 bit");
                assert_eq!(underlying.as_str_name(), bits.as_str_name());
            }
        }
    }

    /// Time bar updates (template 200) take the replay's `TimeBarType`, so each
    /// one must land on the update variant with the same name and wire value.
    #[test]
    fn every_time_bar_type_maps_to_the_same_update_bar_type() {
        for bar_type in (1..).map_while(|value| TimeBarType::try_from(value).ok()) {
            let update = request_time_bar_update::BarType::from(bar_type);
            assert_eq!(update as i32, bar_type as i32);
            assert_eq!(update.as_str_name(), bar_type.as_str_name());
        }
    }

    /// `RequestOcoOrder` stops at four price types; the if-touched pair has to be
    /// rejected rather than remapped onto something the caller did not ask for.
    #[test]
    fn the_oco_price_type_rejects_the_if_touched_pair() {
        for order_type in [
            OrderType::Market,
            OrderType::Limit,
            OrderType::StopMarket,
            OrderType::StopLimit,
        ] {
            let converted = request_oco_order::PriceType::try_from(order_type).unwrap();
            assert_eq!(converted.as_str_name(), order_type.as_str_name());
        }

        for order_type in [OrderType::MarketIfTouched, OrderType::LimitIfTouched] {
            let err = request_oco_order::PriceType::try_from(order_type)
                .unwrap_err()
                .to_string();
            assert!(err.contains("is not available on an OCO leg"), "{err}");
            assert!(err.contains(order_type.as_str_name()), "{err}");
        }
    }

    #[test]
    fn volume_profile_request_rejects_a_missing_or_reversed_window() {
        let request = VolumeProfileMinuteBarsRequest::new()
            .symbol("ESZ6")
            .exchange("CME")
            .bar_type_period(5);

        let err = request
            .clone()
            .start_time_sec(-10)
            .end_time_sec(1_750_003_600)
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("both required"), "{err}");

        let err = request
            .clone()
            .start_time_sec(1_750_003_600)
            .end_time_sec(1_750_000_000)
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("must not precede"), "{err}");

        assert!(
            request
                .start_time_sec(1_750_000_000)
                .end_time_sec(1_750_000_000)
                .build()
                .is_ok()
        );
    }

    #[test]
    fn order_type_round_trips_through_its_string_forms() {
        for order_type in [
            OrderType::Market,
            OrderType::Limit,
            OrderType::StopMarket,
            OrderType::StopLimit,
            OrderType::MarketIfTouched,
            OrderType::LimitIfTouched,
        ] {
            assert_eq!(order_type.to_string(), order_type.as_str_name());
            assert_eq!(
                order_type.to_string().parse::<OrderType>().unwrap(),
                order_type
            );
        }

        assert_eq!(
            "mit".parse::<OrderType>().unwrap(),
            OrderType::MarketIfTouched
        );
        assert_eq!(
            "lit".parse::<OrderType>().unwrap(),
            OrderType::LimitIfTouched
        );
        assert_eq!(
            "market-if-touched".parse::<OrderType>().unwrap(),
            OrderType::MarketIfTouched
        );
        assert_eq!(
            "limit-if-touched".parse::<OrderType>().unwrap(),
            OrderType::LimitIfTouched
        );
    }

    fn tick_replay() -> TickBarReplayRequest {
        TickBarReplayRequest::new()
            .symbol("ESZ6")
            .exchange("CME")
            .bar_length(1)
            .start_time_sec(1_750_000_000)
            .end_time_sec(1_750_003_600)
    }

    fn time_replay() -> TimeBarReplayRequest {
        TimeBarReplayRequest::new()
            .symbol("ESZ6")
            .exchange("CME")
            .bar_type(TimeBarType::MinuteBar)
            .bar_type_period(5)
            .start_time_sec(1_750_000_000)
            .end_time_sec(1_750_003_600)
    }

    #[test]
    fn a_tick_replay_request_needs_an_instrument_and_an_ordered_window() {
        assert!(tick_replay().validate().is_ok());

        let err = TickBarReplayRequest {
            symbol: String::new(),
            ..tick_replay()
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("tick bar replay request requires a symbol"),
            "{err}"
        );

        let err = TickBarReplayRequest {
            exchange: String::new(),
            ..tick_replay()
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("tick bar replay request requires an exchange"),
            "{err}"
        );

        let err = tick_replay()
            .end_time_sec(1_749_999_999)
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("must not precede"), "{err}");
    }

    /// `bar_length` reaches the wire as a string, so a zero or an unparseable
    /// specifier both have to be caught before the request is sent.
    #[test]
    fn a_tick_replay_request_needs_a_bar_length_of_at_least_one() {
        for specifier in ["0", "", "lots"] {
            let err = tick_replay()
                .bar_type_specifier(specifier)
                .build()
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("bar_length must be at least 1"),
                "{specifier}: {err}"
            );
        }

        assert_eq!(tick_replay().bar_length(5).bar_type_specifier, "5");
    }

    #[test]
    fn a_time_replay_request_needs_a_bar_type_and_period() {
        assert!(time_replay().validate().is_ok());

        let err = TimeBarReplayRequest {
            bar_type: None,
            ..time_replay()
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(err.contains("requires a bar_type"), "{err}");

        let err = time_replay()
            .bar_type_period(0)
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("bar_type_period must be at least 1"), "{err}");
    }

    #[test]
    fn a_replay_completes_past_a_marker_only_inside_its_window() {
        for (marker, ok) in [
            (1_749_999_999, false),
            (1_750_000_000, true),
            (1_750_003_599, true),
            (1_750_003_600, false),
        ] {
            let tick = tick_replay().complete_past(marker).validate();
            let time = time_replay().complete_past(marker).validate();

            for result in [tick, time] {
                assert_eq!(result.is_ok(), ok, "{marker}: {result:?}");
            }
        }
    }
}
