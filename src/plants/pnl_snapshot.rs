//! Typed rows for the PnL snapshot stream.
//!
//! Rithmic answers `RequestPnLPositionSnapshot` with an acknowledgement and
//! then streams `AccountPnLPositionUpdate` / `InstrumentPnLPositionUpdate`
//! frames marked `is_snapshot = true`. There is no end marker, so the helpers
//! collect until the snapshot stream goes quiet for [`crate::SnapshotOptions::idle_timeout`].
//! An account with an account-summary snapshot and no open positions returns
//! `Ok(vec![])`, which is distinct from a request that timed out with no
//! snapshot frames at all (`Err(RithmicError::Timeout)`).

use std::time::Duration;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::rti::{AccountPnLPositionUpdate, InstrumentPnLPositionUpdate};

fn parse_opt_f64(value: Option<&str>) -> Option<f64> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite())
}

/// One account-level row from an `AccountPnLPositionUpdate` snapshot frame.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct AccountSummaryRow {
    /// Whether the server marked this row as part of a snapshot.
    pub is_snapshot: bool,
    /// Trading account identifier.
    pub account_id: Option<String>,
    /// Futures Commission Merchant identifier.
    pub fcm_id: Option<String>,
    /// Introducing Broker identifier.
    pub ib_id: Option<String>,
    /// Filled buy quantity.
    pub fill_buy_qty: Option<i32>,
    /// Filled sell quantity.
    pub fill_sell_qty: Option<i32>,
    /// Working buy order quantity.
    pub order_buy_qty: Option<i32>,
    /// Working sell order quantity.
    pub order_sell_qty: Option<i32>,
    /// Total buy quantity.
    pub buy_qty: Option<i32>,
    /// Total sell quantity.
    pub sell_qty: Option<i32>,
    /// Open position P&L, parsed from Rithmic's decimal string.
    pub open_position_pnl: Option<f64>,
    /// Open position quantity.
    pub open_position_quantity: Option<i32>,
    /// Closed position P&L.
    pub closed_position_pnl: Option<f64>,
    /// Closed position quantity.
    pub closed_position_quantity: Option<i32>,
    /// Net account position quantity.
    pub net_quantity: Option<i32>,
    /// Excess buy margin.
    pub excess_buy_margin: Option<f64>,
    /// Margin balance.
    pub margin_balance: Option<f64>,
    /// Minimum margin balance.
    pub min_margin_balance: Option<f64>,
    /// Minimum account balance.
    pub min_account_balance: Option<f64>,
    /// Account balance.
    pub account_balance: Option<f64>,
    /// Cash on hand.
    pub cash_on_hand: Option<f64>,
    /// Option closed P&L.
    pub option_closed_pnl: Option<f64>,
    /// Percent of maximum allowable loss.
    pub percent_maximum_allowable_loss: Option<f64>,
    /// Option open P&L.
    pub option_open_pnl: Option<f64>,
    /// Mark-to-market account identifier/string from the server.
    pub mtm_account: Option<String>,
    /// Available buying power.
    pub available_buying_power: Option<f64>,
    /// Used buying power.
    pub used_buying_power: Option<f64>,
    /// Reserved buying power.
    pub reserved_buying_power: Option<f64>,
    /// Excess sell margin.
    pub excess_sell_margin: Option<f64>,
    /// Day open P&L.
    pub day_open_pnl: Option<f64>,
    /// Day closed P&L.
    pub day_closed_pnl: Option<f64>,
    /// Day P&L.
    pub day_pnl: Option<f64>,
    /// Day open P&L offset.
    pub day_open_pnl_offset: Option<f64>,
    /// Day closed P&L offset.
    pub day_closed_pnl_offset: Option<f64>,
    /// Open long options value.
    pub open_long_options_value: Option<f64>,
    /// Open short options value.
    pub open_short_options_value: Option<f64>,
    /// Closed options value.
    pub closed_options_value: Option<f64>,
    /// Option cash reserved.
    pub option_cash_reserved: Option<f64>,
    /// RMS account commission.
    pub rms_account_commission: Option<f64>,
    /// Seconds since beginning of epoch of the update.
    pub ssboe: Option<i32>,
    /// Microseconds component of `ssboe`.
    pub usecs: Option<i32>,
    /// Server receive timestamp seconds, when session timestamps are enabled.
    pub proto_srvr_rcvd_ssboe: Option<i32>,
    /// Server receive timestamp microseconds.
    pub proto_srvr_rcvd_usecs: Option<i32>,
}

impl From<&AccountPnLPositionUpdate> for AccountSummaryRow {
    fn from(p: &AccountPnLPositionUpdate) -> Self {
        Self {
            is_snapshot: p.is_snapshot.unwrap_or(false),
            account_id: p.account_id.clone(),
            fcm_id: p.fcm_id.clone(),
            ib_id: p.ib_id.clone(),
            fill_buy_qty: p.fill_buy_qty,
            fill_sell_qty: p.fill_sell_qty,
            order_buy_qty: p.order_buy_qty,
            order_sell_qty: p.order_sell_qty,
            buy_qty: p.buy_qty,
            sell_qty: p.sell_qty,
            open_position_pnl: parse_opt_f64(p.open_position_pnl.as_deref()),
            open_position_quantity: p.open_position_quantity,
            closed_position_pnl: parse_opt_f64(p.closed_position_pnl.as_deref()),
            closed_position_quantity: p.closed_position_quantity,
            net_quantity: p.net_quantity,
            excess_buy_margin: parse_opt_f64(p.excess_buy_margin.as_deref()),
            margin_balance: parse_opt_f64(p.margin_balance.as_deref()),
            min_margin_balance: parse_opt_f64(p.min_margin_balance.as_deref()),
            min_account_balance: parse_opt_f64(p.min_account_balance.as_deref()),
            account_balance: parse_opt_f64(p.account_balance.as_deref()),
            cash_on_hand: parse_opt_f64(p.cash_on_hand.as_deref()),
            option_closed_pnl: parse_opt_f64(p.option_closed_pnl.as_deref()),
            percent_maximum_allowable_loss: parse_opt_f64(
                p.percent_maximum_allowable_loss.as_deref(),
            ),
            option_open_pnl: parse_opt_f64(p.option_open_pnl.as_deref()),
            mtm_account: p.mtm_account.clone(),
            available_buying_power: parse_opt_f64(p.available_buying_power.as_deref()),
            used_buying_power: parse_opt_f64(p.used_buying_power.as_deref()),
            reserved_buying_power: parse_opt_f64(p.reserved_buying_power.as_deref()),
            excess_sell_margin: parse_opt_f64(p.excess_sell_margin.as_deref()),
            day_open_pnl: parse_opt_f64(p.day_open_pnl.as_deref()),
            day_closed_pnl: parse_opt_f64(p.day_closed_pnl.as_deref()),
            day_pnl: parse_opt_f64(p.day_pnl.as_deref()),
            day_open_pnl_offset: parse_opt_f64(p.day_open_pnl_offset.as_deref()),
            day_closed_pnl_offset: parse_opt_f64(p.day_closed_pnl_offset.as_deref()),
            open_long_options_value: parse_opt_f64(p.open_long_options_value.as_deref()),
            open_short_options_value: parse_opt_f64(p.open_short_options_value.as_deref()),
            closed_options_value: parse_opt_f64(p.closed_options_value.as_deref()),
            option_cash_reserved: parse_opt_f64(p.option_cash_reserved.as_deref()),
            rms_account_commission: parse_opt_f64(p.rms_account_commission.as_deref()),
            ssboe: p.ssboe,
            usecs: p.usecs,
            proto_srvr_rcvd_ssboe: p.proto_srvr_rcvd_ssboe,
            proto_srvr_rcvd_usecs: p.proto_srvr_rcvd_usecs,
        }
    }
}

/// One instrument-level position row from an `InstrumentPnLPositionUpdate`
/// snapshot frame.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct PositionRow {
    /// Whether the server marked this row as part of a snapshot.
    pub is_snapshot: bool,
    /// Trading account identifier.
    pub account_id: Option<String>,
    /// Futures Commission Merchant identifier.
    pub fcm_id: Option<String>,
    /// Introducing Broker identifier.
    pub ib_id: Option<String>,
    /// Instrument symbol, e.g. `"ESZ6"`.
    pub symbol: Option<String>,
    /// Exchange, e.g. `"CME"`.
    pub exchange: Option<String>,
    /// Product code, e.g. `"ES"`.
    pub product_code: Option<String>,
    /// Instrument type, e.g. `"Future"`.
    pub instrument_type: Option<String>,
    /// Filled buy quantity.
    pub fill_buy_qty: Option<i32>,
    /// Filled sell quantity.
    pub fill_sell_qty: Option<i32>,
    /// Working buy quantity.
    pub order_buy_qty: Option<i32>,
    /// Working sell quantity.
    pub order_sell_qty: Option<i32>,
    /// Total buy quantity.
    pub buy_qty: Option<i32>,
    /// Total sell quantity.
    pub sell_qty: Option<i32>,
    /// Average open fill price.
    pub avg_open_fill_price: Option<f64>,
    /// Day open P&L.
    pub day_open_pnl: Option<f64>,
    /// Day closed P&L.
    pub day_closed_pnl: Option<f64>,
    /// Day P&L.
    pub day_pnl: Option<f64>,
    /// Day open P&L offset.
    pub day_open_pnl_offset: Option<f64>,
    /// Day closed P&L offset.
    pub day_closed_pnl_offset: Option<f64>,
    /// Mark-to-market security string from the server.
    pub mtm_security: Option<String>,
    /// Open position P&L.
    pub open_position_pnl: Option<f64>,
    /// Open position quantity.
    pub open_position_quantity: Option<i32>,
    /// Closed position P&L.
    pub closed_position_pnl: Option<f64>,
    /// Closed position quantity.
    pub closed_position_quantity: Option<i32>,
    /// Net position quantity.
    pub net_quantity: Option<i32>,
    /// Open long options value.
    pub open_long_options_value: Option<f64>,
    /// Open short options value.
    pub open_short_options_value: Option<f64>,
    /// Closed options value.
    pub closed_options_value: Option<f64>,
    /// Option cash reserved.
    pub option_cash_reserved: Option<f64>,
    /// Seconds since beginning of epoch of the update.
    pub ssboe: Option<i32>,
    /// Microseconds component of `ssboe`.
    pub usecs: Option<i32>,
    /// Server receive timestamp seconds, when session timestamps are enabled.
    pub proto_srvr_rcvd_ssboe: Option<i32>,
    /// Server receive timestamp microseconds.
    pub proto_srvr_rcvd_usecs: Option<i32>,
}

impl From<&InstrumentPnLPositionUpdate> for PositionRow {
    fn from(p: &InstrumentPnLPositionUpdate) -> Self {
        Self {
            is_snapshot: p.is_snapshot.unwrap_or(false),
            account_id: p.account_id.clone(),
            fcm_id: p.fcm_id.clone(),
            ib_id: p.ib_id.clone(),
            symbol: p.symbol.clone(),
            exchange: p.exchange.clone(),
            product_code: p.product_code.clone(),
            instrument_type: p.instrument_type.clone(),
            fill_buy_qty: p.fill_buy_qty,
            fill_sell_qty: p.fill_sell_qty,
            order_buy_qty: p.order_buy_qty,
            order_sell_qty: p.order_sell_qty,
            buy_qty: p.buy_qty,
            sell_qty: p.sell_qty,
            avg_open_fill_price: p.avg_open_fill_price,
            day_open_pnl: p.day_open_pnl,
            day_closed_pnl: p.day_closed_pnl,
            day_pnl: p.day_pnl,
            day_open_pnl_offset: p.day_open_pnl_offset,
            day_closed_pnl_offset: p.day_closed_pnl_offset,
            mtm_security: p.mtm_security.clone(),
            open_position_pnl: parse_opt_f64(p.open_position_pnl.as_deref()),
            open_position_quantity: p.open_position_quantity,
            closed_position_pnl: parse_opt_f64(p.closed_position_pnl.as_deref()),
            closed_position_quantity: p.closed_position_quantity,
            net_quantity: p.net_quantity,
            open_long_options_value: parse_opt_f64(p.open_long_options_value.as_deref()),
            open_short_options_value: parse_opt_f64(p.open_short_options_value.as_deref()),
            closed_options_value: parse_opt_f64(p.closed_options_value.as_deref()),
            option_cash_reserved: parse_opt_f64(p.option_cash_reserved.as_deref()),
            ssboe: p.ssboe,
            usecs: p.usecs,
            proto_srvr_rcvd_ssboe: p.proto_srvr_rcvd_ssboe,
            proto_srvr_rcvd_usecs: p.proto_srvr_rcvd_usecs,
        }
    }
}

/// Deadline and quiet-period options for snapshot helpers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotOptions {
    /// Total time the call may take, including the acknowledgement and
    /// collection. Defaults to 10 seconds.
    pub timeout: Duration,
    /// How long the snapshot stream must stay quiet after the last snapshot
    /// frame before collection finishes. Defaults to 250 ms.
    pub idle_timeout: Duration,
    /// Also accept frames where `is_snapshot` is absent/`None`. Off by
    /// default so live streaming updates are not mixed into a snapshot.
    pub accept_unspecified_snapshot: bool,
}

impl Default for SnapshotOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_millis(250),
            accept_unspecified_snapshot: false,
        }
    }
}

impl SnapshotOptions {
    /// Start from the defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the total timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Set the quiet period after the last snapshot frame.
    pub fn idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }

    /// Accept frames whose `is_snapshot` field is absent.
    pub fn accept_unspecified_snapshot(mut self, accept: bool) -> Self {
        self.accept_unspecified_snapshot = accept;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_row_parses_decimal_strings_and_keeps_missing_values() {
        let update = AccountPnLPositionUpdate {
            template_id: 0,
            is_snapshot: Some(true),
            account_id: Some("ACC".into()),
            account_balance: Some("1234.50".into()),
            open_position_pnl: Some("-12.25".into()),
            net_quantity: Some(-2),
            mtm_account: Some("M2".into()),
            ..Default::default()
        };

        let row = AccountSummaryRow::from(&update);
        assert!(row.is_snapshot);
        assert_eq!(row.account_id.as_deref(), Some("ACC"));
        assert_eq!(row.account_balance, Some(1234.5));
        assert_eq!(row.open_position_pnl, Some(-12.25));
        assert_eq!(row.net_quantity, Some(-2));
        assert_eq!(row.mtm_account.as_deref(), Some("M2"));
        assert_eq!(row.day_pnl, None);
    }

    #[test]
    fn position_row_maps_fields_and_rejects_bad_strings() {
        let update = InstrumentPnLPositionUpdate {
            template_id: 0,
            is_snapshot: Some(true),
            account_id: Some("ACC".into()),
            symbol: Some("ESZ6".into()),
            exchange: Some("CME".into()),
            net_quantity: Some(1),
            avg_open_fill_price: Some(5000.25),
            day_pnl: Some(100.0),
            open_position_pnl: Some("not-a-number".into()),
            ..Default::default()
        };

        let row = PositionRow::from(&update);
        assert_eq!(row.symbol.as_deref(), Some("ESZ6"));
        assert_eq!(row.net_quantity, Some(1));
        assert_eq!(row.open_position_pnl, None);
        assert_eq!(row.day_pnl, Some(100.0));
    }
}
