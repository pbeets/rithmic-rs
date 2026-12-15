//! Order state tracking and fill confirmation from order notifications.
//!
//! Rithmic reports order state on two message types: `RithmicOrderNotification`
//! (client-side lifecycle) and `ExchangeOrderNotification` (gateway/exchange
//! lifecycle). Each carries a partial view, so [`crate::OrderStateTracker`] merges
//! them by `basket_id` / `exchange_order_id` into one [`crate::OrderState`].
//!
//! A `status = "complete"` notification does not mean the order filled. A
//! cancelled order is also reported as complete with zero filled quantity;
//! [`crate::classify_fill`] and [`crate::FillConfirmation`] make that trap explicit.

use std::time::Duration;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::{
    api::receiver_api::RithmicResponse,
    rti::{
        ExchangeOrderNotification, ResponseLoginInfo, RithmicOrderNotification,
        exchange_order_notification, messages::RithmicMessage, rithmic_order_notification,
    },
    types::{OrderSide, OrderType},
    util::OrderStatus,
};

/// The merged state of one order from order notifications.
#[derive(Debug, Clone, Default, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct OrderState {
    /// Rithmic basket identifier.
    pub basket_id: Option<String>,
    /// Exchange order identifier.
    pub exchange_order_id: Option<String>,
    /// Original basket identifier for modified/linked orders.
    pub original_basket_id: Option<String>,
    /// Trading account identifier.
    pub account_id: Option<String>,
    /// Futures Commission Merchant identifier.
    pub fcm_id: Option<String>,
    /// Introducing Broker identifier.
    pub ib_id: Option<String>,
    /// Caller-supplied user tag.
    pub user_tag: Option<String>,
    /// Instrument symbol.
    pub symbol: Option<String>,
    /// Exchange code.
    pub exchange: Option<String>,
    /// Trade route used for the order.
    pub trade_route: Option<String>,
    /// Raw Rithmic transaction type (`1` buy, `2` sell, `3` short sell).
    pub transaction_type: Option<i32>,
    /// Normalized buy/sell side when known.
    pub side: Option<OrderSide>,
    /// Raw Rithmic price type.
    pub price_type: Option<i32>,
    /// Parsed side-independent order type when known.
    pub order_type: Option<OrderType>,
    /// Requested quantity.
    pub quantity: u64,
    /// Cumulative filled quantity.
    pub filled_quantity: u64,
    /// Remaining quantity (`quantity - filled_quantity`, saturating).
    pub remaining_quantity: u64,
    /// Cancelled quantity.
    pub cancelled_quantity: u64,
    /// Average fill price.
    pub avg_fill_price: Option<f64>,
    /// Last fill price.
    pub last_fill_price: Option<f64>,
    /// Limit/order price.
    pub price: Option<f64>,
    /// Stop/trigger price.
    pub trigger_price: Option<f64>,
    /// Parsed [`OrderStatus`].
    pub status: OrderStatus,
    /// Raw status string from the notification.
    pub raw_status: Option<String>,
    /// Raw notify type value (`rithmic_order_notification::NotifyType` or
    /// `exchange_order_notification::NotifyType`).
    pub notify_type: Option<i32>,
    /// Rithmic completion reason (`"F"` filled, `"C"` cancelled, ...).
    pub completion_reason: Option<String>,
    /// Rejection text, when the exchange/Rithmic rejected the order.
    pub reject_reason: Option<String>,
    /// Whether the latest notification was marked as a snapshot.
    pub is_snapshot: bool,
    /// Seconds since epoch from the latest notification.
    pub ssboe: Option<i32>,
    /// Microseconds component.
    pub usecs: Option<i32>,
    /// Sequence number string from the latest notification.
    pub sequence_number: Option<String>,
    /// Number of notification frames merged into this state.
    pub update_count: u64,
    /// Whether this order came from an exchange notification at least once.
    pub exchange_seen: bool,
    /// Whether this order came from a Rithmic notification at least once.
    pub rithmic_seen: bool,
}

impl OrderState {
    /// Build an initial state from a submitted [`RithmicOrder`](crate::RithmicOrder).
    pub fn from_order(order: &crate::RithmicOrder) -> Self {
        let transaction_type = match order.transaction_type {
            OrderSide::Buy => Some(1),
            OrderSide::Sell => Some(2),
        };

        Self {
            account_id: None,
            fcm_id: None,
            ib_id: None,
            basket_id: None,
            exchange_order_id: None,
            original_basket_id: None,
            user_tag: (!order.user_tag.is_empty()).then(|| order.user_tag.clone()),
            symbol: Some(order.symbol.clone()),
            exchange: Some(order.exchange.clone()),
            trade_route: order.trade_route.clone(),
            transaction_type,
            side: Some(order.transaction_type),
            price_type: order_type_to_raw(order.price_type),
            order_type: Some(order.price_type),
            quantity: order.quantity,
            filled_quantity: 0,
            remaining_quantity: order.quantity,
            cancelled_quantity: 0,
            avg_fill_price: None,
            last_fill_price: None,
            price: order.price,
            trigger_price: order.trigger_price,
            status: OrderStatus::Pending,
            raw_status: None,
            notify_type: None,
            completion_reason: None,
            reject_reason: None,
            is_snapshot: false,
            ssboe: None,
            usecs: None,
            sequence_number: None,
            update_count: 0,
            exchange_seen: false,
            rithmic_seen: false,
        }
    }

    /// True when the state is terminal (complete, cancelled, rejected, expired).
    pub fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }

    /// True when the order has a non-zero reported fill.
    pub fn has_fill(&self) -> bool {
        self.filled_quantity > 0
    }

    /// True when the order appears fully filled for its requested quantity.
    pub fn is_fully_filled(&self) -> bool {
        self.quantity > 0 && self.filled_quantity >= self.quantity
    }

    /// True when a status of `complete` actually has no fill.
    pub fn is_zero_fill_complete(&self) -> bool {
        self.status == OrderStatus::Complete && self.filled_quantity == 0
    }

    fn merge_notification(&mut self, n: &RithmicOrderNotification) {
        self.rithmic_seen = true;
        self.update_count += 1;
        merge_basic(
            self,
            n.basket_id.as_deref(),
            n.exchange_order_id.as_deref(),
            n.original_basket_id.as_deref(),
            n.account_id.as_deref(),
            n.fcm_id.as_deref(),
            n.ib_id.as_deref(),
            n.user_tag.as_deref(),
            n.symbol.as_deref(),
            n.exchange.as_deref(),
            n.trade_route.as_deref(),
            n.transaction_type,
            n.quantity_64,
            n.price,
            n.trigger_price,
            n.status.as_deref(),
            n.notify_type,
            n.is_snapshot,
            n.ssboe,
            n.usecs,
            n.sequence_number.as_deref(),
        );

        if let Some(reason) = n.completion_reason.as_ref().filter(|s| !s.is_empty()) {
            self.completion_reason = Some(reason.clone());
        }

        if let Some(filled) = n.total_fill_size_64 {
            self.filled_quantity = self.filled_quantity.max(filled);
        }

        if let Some(unfilled) = n.total_unfilled_size_64 {
            if self.quantity == 0 {
                self.quantity = self.filled_quantity.saturating_add(unfilled);
            }
        }

        if let Some(avg) = n.avg_fill_price {
            self.avg_fill_price = Some(avg);
        }

        if is_rithmic_reject(n.notify_type, n.status.as_deref()) {
            self.status = OrderStatus::Rejected;
            self.reject_reason = reject_text(
                n.text.as_deref(),
                n.report_text.as_deref(),
                n.remarks.as_deref(),
            )
            .or_else(|| self.reject_reason.clone());
        }

        self.remaining_quantity = self.quantity.saturating_sub(self.filled_quantity);
    }

    fn merge_exchange(&mut self, n: &ExchangeOrderNotification) {
        self.exchange_seen = true;
        self.update_count += 1;
        merge_basic(
            self,
            n.basket_id.as_deref(),
            n.exchange_order_id.as_deref(),
            n.original_basket_id.as_deref(),
            n.account_id.as_deref(),
            n.fcm_id.as_deref(),
            n.ib_id.as_deref(),
            n.user_tag.as_deref(),
            n.symbol.as_deref(),
            n.exchange.as_deref(),
            n.trade_route.as_deref(),
            n.transaction_type,
            n.quantity_64,
            n.price,
            n.trigger_price,
            n.status.as_deref(),
            n.notify_type,
            n.is_snapshot,
            n.ssboe,
            n.usecs,
            n.sequence_number.as_deref(),
        );

        if let Some(filled) = n.total_fill_size_64 {
            self.filled_quantity = self.filled_quantity.max(filled);
        } else if let Some(fill) = n.fill_size_64 {
            if fill > 0 {
                self.filled_quantity = self.filled_quantity.saturating_add(fill);
            }
        }

        if let Some(size) = n.cancelled_size_64 {
            self.cancelled_quantity = self.cancelled_quantity.max(size);
        }

        if let Some(avg) = n.avg_fill_price {
            self.avg_fill_price = Some(avg);
        }

        if let Some(fill_price) = n.fill_price {
            self.last_fill_price = Some(fill_price);

            if self.avg_fill_price.is_none() {
                self.avg_fill_price = Some(fill_price);
            }
        }

        if is_exchange_reject(n.notify_type, n.status.as_deref()) {
            self.status = OrderStatus::Rejected;
            self.reject_reason = reject_text(
                n.text.as_deref(),
                n.report_text.as_deref(),
                n.remarks.as_deref(),
            )
            .or_else(|| self.reject_reason.clone());
        }

        if let Some(transaction_type) = n.transaction_type {
            self.side = side_from_raw(transaction_type);
        }

        self.remaining_quantity = self.quantity.saturating_sub(self.filled_quantity);
    }
}

fn order_type_to_raw(order_type: OrderType) -> Option<i32> {
    match order_type {
        OrderType::Limit => Some(1),
        OrderType::Market => Some(2),
        OrderType::StopLimit => Some(3),
        OrderType::StopMarket => Some(4),
        OrderType::MarketIfTouched | OrderType::LimitIfTouched => None,
    }
}

fn side_from_raw(raw: i32) -> Option<OrderSide> {
    match raw {
        1 => Some(OrderSide::Buy),
        2 | 3 => Some(OrderSide::Sell),
        _ => None,
    }
}

fn is_rithmic_reject(notify_type: Option<i32>, status: Option<&str>) -> bool {
    matches!(
        notify_type.and_then(|n| rithmic_order_notification::NotifyType::try_from(n).ok()),
        Some(rithmic_order_notification::NotifyType::Generic)
            if status.is_some_and(|s| s.eq_ignore_ascii_case("rejected"))
    ) || status.is_some_and(|s| s.eq_ignore_ascii_case("rejected"))
        || matches!(
            notify_type.and_then(|n| rithmic_order_notification::NotifyType::try_from(n).ok()),
            Some(rithmic_order_notification::NotifyType::LinkOrdersFailed)
        )
}

fn is_exchange_reject(notify_type: Option<i32>, status: Option<&str>) -> bool {
    matches!(
        notify_type.and_then(|n| exchange_order_notification::NotifyType::try_from(n).ok()),
        Some(exchange_order_notification::NotifyType::Reject)
    ) || status.is_some_and(|s| s.eq_ignore_ascii_case("rejected"))
}

fn reject_text(
    text: Option<&str>,
    report_text: Option<&str>,
    remarks: Option<&str>,
) -> Option<String> {
    [text, report_text, remarks]
        .into_iter()
        .flatten()
        .find(|s| !s.is_empty())
        .map(str::to_string)
}

#[allow(clippy::too_many_arguments)]
fn merge_basic(
    state: &mut OrderState,
    basket_id: Option<&str>,
    exchange_order_id: Option<&str>,
    original_basket_id: Option<&str>,
    account_id: Option<&str>,
    fcm_id: Option<&str>,
    ib_id: Option<&str>,
    user_tag: Option<&str>,
    symbol: Option<&str>,
    exchange: Option<&str>,
    trade_route: Option<&str>,
    transaction_type: Option<i32>,
    quantity: Option<u64>,
    price: Option<f64>,
    trigger_price: Option<f64>,
    status: Option<&str>,
    notify_type: Option<i32>,
    is_snapshot: Option<bool>,
    ssboe: Option<i32>,
    usecs: Option<i32>,
    sequence_number: Option<&str>,
) {
    if let Some(value) = nonempty(basket_id) {
        state.basket_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(exchange_order_id) {
        state.exchange_order_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(original_basket_id) {
        state.original_basket_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(account_id) {
        state.account_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(fcm_id) {
        state.fcm_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(ib_id) {
        state.ib_id = Some(value.to_string());
    }
    if let Some(value) = nonempty(user_tag) {
        state.user_tag = Some(value.to_string());
    }
    if let Some(value) = nonempty(symbol) {
        state.symbol = Some(value.to_string());
    }
    if let Some(value) = nonempty(exchange) {
        state.exchange = Some(value.to_string());
    }
    if let Some(value) = nonempty(trade_route) {
        state.trade_route = Some(value.to_string());
    }
    if let Some(value) = transaction_type {
        state.transaction_type = Some(value);
        if let Some(side) = side_from_raw(value) {
            state.side = Some(side);
        }
    }
    if let Some(value) = quantity {
        state.quantity = value;
    }
    if let Some(value) = price {
        state.price = Some(value);
    }
    if let Some(value) = trigger_price {
        state.trigger_price = Some(value);
    }
    if let Some(value) = status.filter(|s| !s.is_empty()) {
        state.raw_status = Some(value.to_string());
        let parsed: OrderStatus = value.parse().unwrap_or_default();

        // Rejection is handled by the callers with type-specific fields.
        if state.status != OrderStatus::Rejected || parsed != OrderStatus::Unknown {
            state.status = parsed;
        }
    }
    if let Some(value) = notify_type {
        state.notify_type = Some(value);
    }
    if let Some(value) = is_snapshot {
        state.is_snapshot = value;
    }
    if let Some(value) = ssboe {
        state.ssboe = Some(value);
    }
    if let Some(value) = usecs {
        state.usecs = Some(value);
    }
    if let Some(value) = nonempty(sequence_number) {
        state.sequence_number = Some(value.to_string());
    }
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.filter(|s| !s.is_empty())
}

/// Keeps an in-memory map of order states merged from notifications.
#[derive(Debug, Default, Clone)]
pub struct OrderStateTracker {
    orders: Vec<OrderState>,
}

impl OrderStateTracker {
    /// Create an empty tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of tracked orders.
    pub fn len(&self) -> usize {
        self.orders.len()
    }

    /// True when no order is tracked.
    pub fn is_empty(&self) -> bool {
        self.orders.is_empty()
    }

    /// Every tracked order, in first-seen order.
    pub fn orders(&self) -> &[OrderState] {
        &self.orders
    }

    /// Iterate over tracked orders.
    pub fn iter(&self) -> std::slice::Iter<'_, OrderState> {
        self.orders.iter()
    }

    /// Query an order by `basket_id`, `exchange_order_id`, or
    /// `original_basket_id`.
    pub fn get_order(&self, order_id: &str) -> Option<&OrderState> {
        if order_id.is_empty() {
            return None;
        }

        self.orders.iter().find(|order| {
            order.basket_id.as_deref() == Some(order_id)
                || order.exchange_order_id.as_deref() == Some(order_id)
                || order.original_basket_id.as_deref() == Some(order_id)
        })
    }

    /// Apply one protocol message. Returns true when it was an order
    /// notification.
    pub fn apply_message(&mut self, message: &RithmicMessage) -> bool {
        match message {
            RithmicMessage::RithmicOrderNotification(notification) => {
                self.apply_rithmic_notification(notification);
                true
            }
            RithmicMessage::ExchangeOrderNotification(notification) => {
                self.apply_exchange_notification(notification);
                true
            }
            _ => false,
        }
    }

    /// Apply a response frame. Returns true when it was an order notification.
    pub fn apply_response(&mut self, response: &RithmicResponse) -> bool {
        if response.error.is_some() {
            return false;
        }

        self.apply_message(&response.message)
    }

    /// Apply a Rithmic-side order notification.
    pub fn apply_rithmic_notification(&mut self, notification: &RithmicOrderNotification) {
        let basket_id = notification.basket_id.as_deref().filter(|s| !s.is_empty());
        let exchange_order_id = notification
            .exchange_order_id
            .as_deref()
            .filter(|s| !s.is_empty());
        let user_tag = notification.user_tag.as_deref().filter(|s| !s.is_empty());
        let index = match self.find_index(basket_id, exchange_order_id, user_tag, true) {
            Some(index) => index,
            None => {
                self.orders.push(OrderState::default());
                self.orders.len() - 1
            }
        };
        self.orders[index].merge_notification(notification);
    }

    /// Apply an exchange-side order notification.
    pub fn apply_exchange_notification(&mut self, notification: &ExchangeOrderNotification) {
        let basket_id = notification.basket_id.as_deref().filter(|s| !s.is_empty());
        let exchange_order_id = notification
            .exchange_order_id
            .as_deref()
            .filter(|s| !s.is_empty());
        let user_tag = notification.user_tag.as_deref().filter(|s| !s.is_empty());
        let index = match self.find_index(basket_id, exchange_order_id, user_tag, false) {
            Some(index) => index,
            None => {
                self.orders.push(OrderState::default());
                self.orders.len() - 1
            }
        };
        self.orders[index].merge_exchange(notification);
    }

    /// Register a submitted order so later notifications merge with it.
    /// Returns the index of the order.
    pub fn register_order(&mut self, order: &OrderState) -> usize {
        if let Some(index) = self.find_index(
            order.basket_id.as_deref(),
            order.exchange_order_id.as_deref(),
            order.user_tag.as_deref(),
            true,
        ) {
            self.orders[index] = order.clone();
            return index;
        }

        self.orders.push(order.clone());
        self.orders.len() - 1
    }

    /// Attach a basket id to a registered user-tag order.
    pub fn set_basket_id(&mut self, user_tag: &str, basket_id: &str) -> Option<usize> {
        let index = self.orders.iter().position(|order| {
            order.user_tag.as_deref() == Some(user_tag)
                && (order.basket_id.is_none() || order.basket_id.as_deref() == Some(basket_id))
        })?;

        self.orders[index].basket_id = Some(basket_id.to_string());

        Some(index)
    }

    /// Find an order by basket id, exchange id or user tag.
    pub fn find_by_user_tag(&self, user_tag: &str) -> Option<&OrderState> {
        self.orders
            .iter()
            .find(|order| order.user_tag.as_deref() == Some(user_tag))
    }

    fn find_index(
        &self,
        basket_id: Option<&str>,
        exchange_order_id: Option<&str>,
        user_tag: Option<&str>,
        incoming_rithmic: bool,
    ) -> Option<usize> {
        if basket_id.is_none() && exchange_order_id.is_none() {
            return None;
        }

        let by_id = self.orders.iter().position(|order| {
            basket_id.is_some_and(|id| {
                order.basket_id.as_deref() == Some(id)
                    || order.original_basket_id.as_deref() == Some(id)
            }) || exchange_order_id.is_some_and(|id| order.exchange_order_id.as_deref() == Some(id))
        });

        if by_id.is_some() {
            return by_id;
        }

        // A notification for an order we registered from the order request
        // with only a user_tag. Only merge when the id fields do not conflict.
        let _ = incoming_rithmic;
        user_tag.and_then(|tag| {
            let candidates: Vec<usize> = self
                .orders
                .iter()
                .enumerate()
                .filter(|(_, order)| {
                    order.user_tag.as_deref() == Some(tag)
                        && (order.basket_id.is_none()
                            || basket_id.is_none()
                            || order.basket_id.as_deref() == basket_id)
                        && (order.exchange_order_id.is_none()
                            || exchange_order_id.is_none()
                            || order.exchange_order_id.as_deref() == exchange_order_id)
                })
                .map(|(index, _)| index)
                .collect();

            if candidates.len() == 1 {
                Some(candidates[0])
            } else {
                None
            }
        })
    }
}

/// How a confirmed order ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub enum FillOutcome {
    /// The full requested quantity filled.
    Full,
    /// Some quantity filled (possibly followed by a cancel/timeout).
    Partial,
    /// The server or exchange rejected the order.
    Rejected,
    /// The order was cancelled (including a zero-fill `complete` trap).
    Cancelled,
    /// No terminal outcome arrived before the deadline.
    Timeout,
}

impl FillOutcome {
    /// True for [`Self::Full`].
    pub fn is_full(self) -> bool {
        matches!(self, Self::Full)
    }

    /// True for [`Self::Partial`].
    pub fn is_partial(self) -> bool {
        matches!(self, Self::Partial)
    }

    /// True for [`Self::Rejected`].
    pub fn is_rejected(self) -> bool {
        matches!(self, Self::Rejected)
    }

    /// True for [`Self::Cancelled`].
    pub fn is_cancelled(self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// True for [`Self::Timeout`].
    pub fn is_timeout(self) -> bool {
        matches!(self, Self::Timeout)
    }
}

/// The result of [`submit_market_and_confirm`](crate::RithmicOrderPlantHandle::submit_market_and_confirm).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct FillConfirmation {
    /// Classification of the order's outcome.
    pub outcome: FillOutcome,
    /// The last observed order state.
    pub order: OrderState,
    /// Requested quantity.
    pub requested_quantity: u64,
    /// Filled quantity.
    pub filled_quantity: u64,
    /// Remaining quantity.
    pub remaining_quantity: u64,
    /// Average fill price, when any fill happened.
    pub avg_fill_price: Option<f64>,
    /// Basket id, when the server assigned one.
    pub order_id: Option<String>,
    /// Exchange order id, when observed.
    pub exchange_order_id: Option<String>,
    /// Rejection reason when rejected.
    pub reject_reason: Option<String>,
    /// Completion reason when the server sent one.
    pub completion_reason: Option<String>,
    /// True when the deadline elapsed before a terminal outcome.
    pub timed_out: bool,
    /// True when a cancel request was sent after the deadline.
    pub cancel_requested: bool,
}

impl FillConfirmation {
    /// True when the requested quantity fully filled.
    pub fn is_full(&self) -> bool {
        self.outcome == FillOutcome::Full
    }

    /// True when the order partially filled.
    pub fn is_partial(&self) -> bool {
        self.outcome == FillOutcome::Partial
    }

    /// True when rejected.
    pub fn is_rejected(&self) -> bool {
        self.outcome == FillOutcome::Rejected
    }

    /// True when cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.outcome == FillOutcome::Cancelled
    }

    /// True when the deadline elapsed without a terminal outcome.
    pub fn is_timeout(&self) -> bool {
        self.outcome == FillOutcome::Timeout
    }

    /// Alias for [`Self::is_timeout`].
    pub fn timed_out(&self) -> bool {
        self.timed_out
    }

    /// True when the order is known to have zero fill, even if its raw status
    /// was `complete`.
    pub fn is_zero_fill(&self) -> bool {
        self.filled_quantity == 0
    }
}

/// Options for market-order submission and confirmation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfirmOptions {
    /// How long to wait for a fill/reject/cancel terminal outcome.
    pub timeout: Duration,
    /// How long to wait for a cancel acknowledgement after the timeout.
    pub cancel_grace: Duration,
    /// Send a cancel for a still-working order after the timeout.
    pub cancel_on_timeout: bool,
    /// Subscribe to order updates before placing the order.
    pub ensure_subscribed: bool,
    /// Call `show_orders` after the timeout to reconcile missed notifications.
    pub reconcile_show_orders: bool,
    /// How long to collect replayed `show_orders` notifications.
    pub reconcile_grace: Duration,
}

impl Default for ConfirmOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            cancel_grace: Duration::from_secs(2),
            cancel_on_timeout: false,
            ensure_subscribed: true,
            reconcile_show_orders: true,
            reconcile_grace: Duration::from_millis(500),
        }
    }
}

impl ConfirmOptions {
    /// Start from the defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the fill confirmation deadline.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Set the cancel acknowledgement deadline.
    pub fn cancel_grace(mut self, grace: Duration) -> Self {
        self.cancel_grace = grace;
        self
    }

    /// Cancel a still-working order after the deadline.
    pub fn cancel_on_timeout(mut self, cancel: bool) -> Self {
        self.cancel_on_timeout = cancel;
        self
    }

    /// Subscribe to order updates before placing the order.
    pub fn ensure_subscribed(mut self, ensure: bool) -> Self {
        self.ensure_subscribed = ensure;
        self
    }

    /// Reconcile with `show_orders` after a timeout.
    pub fn reconcile_show_orders(mut self, reconcile: bool) -> Self {
        self.reconcile_show_orders = reconcile;
        self
    }

    /// Set the `show_orders` collection grace.
    pub fn reconcile_grace(mut self, grace: Duration) -> Self {
        self.reconcile_grace = grace;
        self
    }
}

/// Classify an order state into a [`FillOutcome`].
///
/// `timed_out` distinguishes a working order at the deadline from a terminal
/// cancel. A `complete` status with zero fill is never treated as a fill.
pub fn classify_fill(
    order: &OrderState,
    requested_quantity: u64,
    timed_out: bool,
    cancel_requested: bool,
) -> FillOutcome {
    if order.status == OrderStatus::Rejected || order.reject_reason.is_some() {
        return FillOutcome::Rejected;
    }

    let requested = if order.quantity > 0 {
        order.quantity
    } else {
        requested_quantity
    };
    let filled = order.filled_quantity;

    if requested > 0 && filled >= requested {
        return FillOutcome::Full;
    }

    if filled > 0 {
        if order.is_terminal() || timed_out {
            return FillOutcome::Partial;
        }

        return FillOutcome::Partial;
    }

    if order.status == OrderStatus::Cancelled
        || order.completion_reason.as_deref() == Some("C")
        || order.is_zero_fill_complete()
        || cancel_requested && order.is_terminal()
    {
        return FillOutcome::Cancelled;
    }

    if order.is_terminal() {
        return FillOutcome::Cancelled;
    }

    FillOutcome::Timeout
}

/// Build a confirmation from a state and options.
pub(crate) fn build_confirmation(
    order: &OrderState,
    requested_quantity: u64,
    outcome: FillOutcome,
    timed_out: bool,
    cancel_requested: bool,
) -> FillConfirmation {
    let requested = if order.quantity > 0 {
        order.quantity
    } else {
        requested_quantity
    };

    FillConfirmation {
        outcome,
        order: order.clone(),
        requested_quantity: requested,
        filled_quantity: order.filled_quantity,
        remaining_quantity: requested.saturating_sub(order.filled_quantity),
        avg_fill_price: order.avg_fill_price,
        order_id: order.basket_id.clone(),
        exchange_order_id: order.exchange_order_id.clone(),
        reject_reason: order.reject_reason.clone(),
        completion_reason: order.completion_reason.clone(),
        timed_out,
        cancel_requested,
    }
}

/// Typed account/login information from a `ResponseLoginInfo` frame.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[non_exhaustive]
pub struct AccountLoginInfo {
    /// Login user name.
    pub user: Option<String>,
    /// Futures Commission Merchant identifier.
    pub fcm_id: Option<String>,
    /// Introducing Broker identifier.
    pub ib_id: Option<String>,
    /// First name.
    pub first_name: Option<String>,
    /// Last name.
    pub last_name: Option<String>,
    /// Email address.
    pub email_address: Option<String>,
    /// Raw user type value (`response_login_info::UserType`).
    pub user_type: Option<i32>,
    /// Human-readable user type (`ADMIN`, `FCM`, `IB`, `TRADER`).
    pub user_type_name: Option<String>,
    /// Order copy status string (`enabled`/`disabled`).
    pub order_copy_status: Option<String>,
    /// Country code.
    pub country_code: Option<String>,
    /// State code.
    pub state_code: Option<String>,
    /// Ticker plant max session count.
    pub tp_max_session_count: Option<i32>,
    /// Order plant max session count.
    pub op_max_session_count: Option<i32>,
}

impl From<&ResponseLoginInfo> for AccountLoginInfo {
    fn from(info: &ResponseLoginInfo) -> Self {
        let user_type_name = info
            .user_type
            .and_then(|value| crate::rti::response_login_info::UserType::try_from(value).ok())
            .map(|user_type| user_type.as_str_name().to_string());

        Self {
            user: info.user.clone(),
            fcm_id: info.fcm_id.clone(),
            ib_id: info.ib_id.clone(),
            first_name: info.first_name.clone(),
            last_name: info.last_name.clone(),
            email_address: info.email_address.clone(),
            user_type: info.user_type,
            user_type_name,
            order_copy_status: info.order_copy_status.clone(),
            country_code: info.country_code.clone(),
            state_code: info.state_code.clone(),
            tp_max_session_count: info.tp_max_session_count,
            op_max_session_count: info.op_max_session_count,
        }
    }
}

/// Options for looking an order up from the live stream + `show_orders`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderQueryOptions {
    /// Total lookup deadline.
    pub timeout: Duration,
    /// Quiet period after the last notification.
    pub idle_timeout: Duration,
    /// Ask the server to replay open orders with `show_orders`.
    pub refresh: bool,
}

impl Default for OrderQueryOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_millis(300),
            refresh: true,
        }
    }
}

impl OrderQueryOptions {
    /// Start from the defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the total timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Set the quiet period after notifications.
    pub fn idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }

    /// Enable or disable the `show_orders` replay.
    pub fn refresh(mut self, refresh: bool) -> Self {
        self.refresh = refresh;
        self
    }
}

/// Lookup result and helper for merging order history/current order frames.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OrderLookup {
    /// The matching order, if seen.
    pub order: Option<OrderState>,
    /// All orders collected during the lookup.
    pub seen: Vec<OrderState>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rti::{ExchangeOrderNotification, RithmicOrderNotification};
    use crate::types::OrderSide;

    fn rithmic(
        basket: &str,
        status: &str,
        filled: u64,
        reason: Option<&str>,
    ) -> RithmicOrderNotification {
        RithmicOrderNotification {
            template_id: 0,
            basket_id: Some(basket.to_string()),
            status: Some(status.to_string()),
            quantity_64: Some(2),
            total_fill_size_64: Some(filled),
            completion_reason: reason.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn merges_rithmic_and_exchange_notifications_by_id() {
        let mut tracker = OrderStateTracker::new();
        tracker.apply_rithmic_notification(&rithmic("B1", "open", 0, None));

        tracker.apply_exchange_notification(&ExchangeOrderNotification {
            template_id: 0,
            basket_id: Some("B1".into()),
            exchange_order_id: Some("E1".into()),
            status: Some("partial".into()),
            total_fill_size_64: Some(1),
            avg_fill_price: Some(5000.25),
            notify_type: Some(exchange_order_notification::NotifyType::Fill as i32),
            ..Default::default()
        });

        let order = tracker.get_order("B1").unwrap();
        assert_eq!(order.exchange_order_id.as_deref(), Some("E1"));
        assert_eq!(order.filled_quantity, 1);
        assert_eq!(order.remaining_quantity, 1);
        assert_eq!(order.avg_fill_price, Some(5000.25));
        assert_eq!(order.status, OrderStatus::Partial);
        assert!(order.rithmic_seen && order.exchange_seen);
        assert!(tracker.get_order("E1").is_some());
    }

    #[test]
    fn zero_fill_complete_is_cancelled_not_filled() {
        let mut order = OrderState::from_order(
            &crate::RithmicOrder::new()
                .symbol("ESZ6")
                .exchange("CME")
                .quantity(2)
                .transaction_type(OrderSide::Buy)
                .price_type(crate::OrderType::Market)
                .build()
                .unwrap(),
        );
        order.basket_id = Some("B1".into());
        order.status = OrderStatus::Complete;
        order.raw_status = Some("complete".into());
        order.completion_reason = Some("C".into());
        order.filled_quantity = 0;
        order.remaining_quantity = 2;

        let outcome = classify_fill(&order, 2, false, false);
        assert_eq!(outcome, FillOutcome::Cancelled);
        assert!(order.is_zero_fill_complete());
        assert!(!order.is_fully_filled());
    }

    #[test]
    fn fill_classification_covers_partial_and_full() {
        let mut order = OrderState {
            quantity: 3,
            filled_quantity: 2,
            remaining_quantity: 1,
            status: OrderStatus::Partial,
            ..OrderState::default()
        };
        assert_eq!(classify_fill(&order, 3, false, false), FillOutcome::Partial);

        order.filled_quantity = 3;
        order.remaining_quantity = 0;
        order.status = OrderStatus::Complete;
        order.completion_reason = Some("F".into());
        assert_eq!(classify_fill(&order, 3, false, false), FillOutcome::Full);
    }

    #[test]
    fn rejection_and_timeout_are_distinct() {
        let order = OrderState {
            quantity: 1,
            status: OrderStatus::Rejected,
            reject_reason: Some("risk".into()),
            ..OrderState::default()
        };
        assert_eq!(
            classify_fill(&order, 1, false, false),
            FillOutcome::Rejected
        );

        let mut working = OrderState {
            quantity: 1,
            status: OrderStatus::Open,
            ..OrderState::default()
        };
        assert_eq!(
            classify_fill(&working, 1, true, false),
            FillOutcome::Timeout
        );
        assert_eq!(classify_fill(&working, 1, true, true), FillOutcome::Timeout);

        working.status = OrderStatus::Cancelled;
        assert_eq!(
            classify_fill(&working, 1, true, true),
            FillOutcome::Cancelled
        );
    }

    #[test]
    fn exchange_notification_reject_sets_reason_and_status() {
        let mut tracker = OrderStateTracker::new();
        tracker.apply_exchange_notification(&ExchangeOrderNotification {
            template_id: 0,
            basket_id: Some("B2".into()),
            notify_type: Some(exchange_order_notification::NotifyType::Reject as i32),
            text: Some("price band".into()),
            quantity_64: Some(1),
            ..Default::default()
        });

        let order = tracker.get_order("B2").unwrap();
        assert_eq!(order.status, OrderStatus::Rejected);
        assert_eq!(order.reject_reason.as_deref(), Some("price band"));
        assert_eq!(classify_fill(order, 1, false, false), FillOutcome::Rejected);
    }

    #[test]
    fn login_info_maps_user_type() {
        let info = ResponseLoginInfo {
            template_id: 0,
            user: Some("u".into()),
            fcm_id: Some("F".into()),
            ib_id: Some("I".into()),
            user_type: Some(crate::rti::response_login_info::UserType::Trader as i32),
            ..Default::default()
        };
        let mapped = AccountLoginInfo::from(&info);
        assert_eq!(mapped.user_type_name.as_deref(), Some("USER_TYPE_TRADER"));
        assert_eq!(mapped.fcm_id.as_deref(), Some("F"));
    }
}
