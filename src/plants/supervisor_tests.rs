//! Loopback tests for the opt-in supervisor and PnL snapshot helpers. Every
//! test runs against a local fake WebSocket server; nothing reaches Rithmic.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::{
    AccountSummaryRow, ConfirmOptions, ConnectStrategy, FillOutcome, MarketData, OrderSide,
    OrderType, ReconnectPolicy, RithmicAccount, RithmicConfig, RithmicEnv, RithmicError,
    RithmicOrder, RithmicOrderPlant, RithmicPnlPlant, RithmicTickerPlant, SnapshotOptions,
    SupervisorEvent,
    rti::{
        AccountPnLPositionUpdate, ExchangeOrderNotification, ForcedLogout,
        InstrumentPnLPositionUpdate, ResponseLogin, ResponseLoginInfo, ResponseLogout,
        ResponseMarketDataUpdate, ResponseNewOrder, ResponsePnLPositionSnapshot,
        ResponseSubscribeForOrderUpdates, ResponseTradeRoutes, RithmicOrderNotification,
        exchange_order_notification, response_login_info,
    },
};
use futures_util::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

fn varint(buf: &[u8], i: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    let mut shift = 0;
    while *i < buf.len() && shift < 64 {
        let byte = buf[*i];
        *i += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

fn scan_request(payload: &[u8]) -> (i32, Vec<String>) {
    let mut i = 0;
    let mut template = 0;
    let mut user_msg = Vec::new();
    while i < payload.len() {
        let Some(key) = varint(payload, &mut i) else {
            break;
        };
        let field = key >> 3;
        let wire = key & 7;
        match wire {
            0 => {
                let Some(value) = varint(payload, &mut i) else {
                    break;
                };
                if field == 154_467 {
                    template = value as i32;
                }
            }
            2 => {
                let Some(len) = varint(payload, &mut i) else {
                    break;
                };
                let len = len as usize;
                if i + len > payload.len() {
                    break;
                }
                if field == 132_760 {
                    user_msg.push(String::from_utf8_lossy(&payload[i..i + len]).to_string());
                }
                i += len;
            }
            1 => i += 8,
            5 => i += 4,
            _ => break,
        }
    }
    (template, user_msg)
}

async fn recv_request(ws: &mut WebSocketStream<TcpStream>) -> Option<(i32, Vec<String>)> {
    loop {
        match ws.next().await {
            Some(Ok(Message::Binary(data))) => {
                if data.len() < 4 {
                    continue;
                }
                return Some(scan_request(&data[4..]));
            }
            Some(Ok(Message::Close(_))) | None => return None,
            Some(Ok(_)) => continue,
            Some(Err(_)) => return None,
        }
    }
}

async fn send_message(ws: &mut WebSocketStream<TcpStream>, message: &impl crate::prost::Message) {
    let payload = message.encode_to_vec();
    let mut framed = (payload.len() as u32).to_be_bytes().to_vec();
    framed.extend(payload);
    let _ = ws.send(Message::Binary(framed.into())).await;
}

async fn send_login_reply(ws: &mut WebSocketStream<TcpStream>, id: String, rp_code: &[&str]) {
    let reply = ResponseLogin {
        template_id: 11,
        template_version: Some("5.55".into()),
        user_msg: vec![id],
        rp_code: rp_code.iter().map(|code| code.to_string()).collect(),
        heartbeat_interval: Some(30.0),
        ..Default::default()
    };
    send_message(ws, &reply).await;
}

fn local_config(port: u16) -> RithmicConfig {
    let url = format!("ws://127.0.0.1:{port}");
    RithmicConfig::builder(RithmicEnv::Demo)
        .url(url.clone())
        .beta_url(url)
        .user("test_user")
        .password("test_password")
        .app_name("test_app")
        .app_version("1")
        .build()
        .unwrap()
}

fn local_account() -> RithmicAccount {
    RithmicAccount::new("FCM", "IB", "ACC")
}

#[tokio::test]
async fn supervised_ticker_reconnects_replays_subscriptions_and_logs_out_old_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_server = Arc::clone(&observed);

    let server = tokio::spawn(async move {
        // First connection: login, accept subscription, force logout.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = recv_request(&mut ws).await.expect("login request");
        assert_eq!(template, 10);
        observed_server.lock().unwrap().push("conn1:login".into());
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        let (template, ids) = recv_request(&mut ws).await.expect("subscription request");
        assert_eq!(template, 100);
        observed_server
            .lock()
            .unwrap()
            .push("conn1:subscribe".into());
        let ack = ResponseMarketDataUpdate {
            template_id: 101,
            user_msg: vec![ids[0].clone()],
            rp_code: vec!["0".into()],
            ..Default::default()
        };
        send_message(&mut ws, &ack).await;

        send_message(&mut ws, &ForcedLogout { template_id: 77 }).await;

        // The supervisor must logout the old socket before opening the next.
        let (template, ids) = timeout(Duration::from_secs(3), recv_request(&mut ws))
            .await
            .expect("logout frame must arrive before reconnect")
            .expect("connection still open");
        assert_eq!(template, 12, "old socket logout");
        observed_server.lock().unwrap().push("conn1:logout".into());
        let logout_ack = ResponseLogout {
            template_id: 13,
            user_msg: vec![ids[0].clone()],
            rp_code: vec!["0".into()],
            ..Default::default()
        };
        send_message(&mut ws, &logout_ack).await;

        // Drain until the client closes or drops the old connection.
        let _ = timeout(Duration::from_secs(2), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
        drop(ws);

        // Second connection: automatic login, then replayed subscription.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = timeout(Duration::from_secs(5), recv_request(&mut ws))
            .await
            .expect("second login must arrive")
            .expect("second connection open");
        assert_eq!(template, 10);
        observed_server.lock().unwrap().push("conn2:login".into());
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        let (template, ids) = timeout(Duration::from_secs(5), recv_request(&mut ws))
            .await
            .expect("replayed subscription must arrive")
            .expect("second connection open");
        assert_eq!(template, 100, "replayed market-data subscription");
        observed_server
            .lock()
            .unwrap()
            .push("conn2:subscribe".into());
        let ack = ResponseMarketDataUpdate {
            template_id: 101,
            user_msg: vec![ids[0].clone()],
            rp_code: vec!["0".into()],
            ..Default::default()
        };
        send_message(&mut ws, &ack).await;

        // Hold the socket open until the test aborts the plant.
        let _ = timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    let config = local_config(port);
    let policy = ReconnectPolicy::new()
        .initial_backoff(Duration::from_millis(10))
        .max_backoff(Duration::from_millis(50))
        .jitter(0.0)
        .logout_timeout(Duration::from_millis(500))
        .login_timeout(Some(Duration::from_secs(2)))
        .max_attempts(5);

    let plant =
        RithmicTickerPlant::connect_with_supervisor(&config, ConnectStrategy::Simple, policy)
            .await
            .unwrap();
    let handle = plant.get_handle();
    let mut events = handle.subscribe_events();

    let login = handle.login().await.unwrap();
    assert!(login.error.is_none());
    assert!(handle.is_connected(), "login marks connected before waking");

    let subscribe_ack = handle
        .subscribe("ESZ6", "CME", MarketData::LAST_TRADE | MarketData::BBO)
        .await
        .unwrap();
    assert!(subscribe_ack.error.is_none());

    // Wait for the reconnect and replay to complete.
    let reconnect_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let stats = handle.supervisor_stats();
        if stats.is_connected && stats.reconnects_total >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= reconnect_deadline {
            panic!("timed out waiting for reconnect; stats={stats:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Drain events and inspect the lifecycle sequence.
    let mut lifecycle = Vec::new();
    let event_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < event_deadline {
        match events.try_recv() {
            Ok(event) => lifecycle.push(event),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                if lifecycle.iter().any(|event| matches!(event, SupervisorEvent::Connected { attempt, .. } if *attempt >= 1)) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Closed) => break,
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
        }
    }

    assert!(
        lifecycle
            .iter()
            .any(|event| matches!(event, SupervisorEvent::Connected { attempt: 0, .. }))
    );
    assert!(
        lifecycle
            .iter()
            .any(|event| matches!(event, SupervisorEvent::Disconnected { .. }))
    );
    assert!(
        lifecycle
            .iter()
            .any(|event| matches!(event, SupervisorEvent::Reconnecting { attempt: 1, .. }))
    );
    assert!(
        lifecycle
            .iter()
            .any(|event| matches!(event, SupervisorEvent::Connected { attempt: 1, .. }))
    );

    let stats = handle.supervisor_stats();
    assert!(stats.is_connected);
    assert_eq!(stats.connects_total, 2);
    assert_eq!(stats.reconnects_total, 1);
    assert_eq!(stats.disconnect_count, 1);
    assert!(stats.forced_logouts >= 1);
    assert!(stats.last_connected_at.is_some());
    assert!(stats.last_disconnected_at.is_some());

    let health = handle.health();
    assert!(health.connected);
    assert!(health.last_message_at.is_some());
    assert!(health.last_connected_at.is_some());

    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let observed = observed.lock().unwrap().clone();
    assert_eq!(
        observed,
        vec![
            "conn1:login",
            "conn1:subscribe",
            "conn1:logout",
            "conn2:login",
            "conn2:subscribe",
        ]
    );
    let _ = timeout(Duration::from_secs(2), server).await;
}

async fn run_pnl_scenario(
    send_account_row: bool,
    send_position_row: bool,
    drop_before_frames: bool,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let handle_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = recv_request(&mut ws).await.expect("login request");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        let (template, ids) = recv_request(&mut ws).await.expect("snapshot request");
        assert_eq!(template, 402);
        let ack = ResponsePnLPositionSnapshot {
            template_id: 403,
            user_msg: vec![ids[0].clone()],
            rp_code: vec!["0".into()],
            ..Default::default()
        };
        send_message(&mut ws, &ack).await;

        if drop_before_frames {
            drop(ws);
            return;
        }

        if send_account_row {
            let row = AccountPnLPositionUpdate {
                template_id: 451,
                is_snapshot: Some(true),
                account_id: Some("ACC".into()),
                account_balance: Some("10000.50".into()),
                open_position_pnl: Some("25.25".into()),
                net_quantity: Some(2),
                ..Default::default()
            };
            send_message(&mut ws, &row).await;
        }

        if send_position_row {
            let row = InstrumentPnLPositionUpdate {
                template_id: 450,
                is_snapshot: Some(true),
                account_id: Some("ACC".into()),
                symbol: Some("ESZ6".into()),
                exchange: Some("CME".into()),
                net_quantity: Some(2),
                day_pnl: Some(40.0),
                open_position_pnl: Some("15.50".into()),
                avg_open_fill_price: Some(5000.0),
                ..Default::default()
            };
            send_message(&mut ws, &row).await;
        }

        let _ = timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    (port, handle_task)
}

async fn connect_pnl(port: u16) -> (RithmicPnlPlant, crate::RithmicPnlPlantHandle) {
    let config = local_config(port);
    let plant = RithmicPnlPlant::connect(&config, ConnectStrategy::Simple)
        .await
        .unwrap();
    let handle = plant.get_handle(&local_account());
    handle.login().await.unwrap();
    (plant, handle)
}

#[tokio::test]
async fn pnl_snapshot_helpers_return_typed_rows_and_empty_positions_distinct_from_timeout() {
    // Normal snapshot: account + position.
    let (port, server) = run_pnl_scenario(true, true, false).await;
    let (plant, handle) = connect_pnl(port).await;

    let summary: Vec<AccountSummaryRow> = handle
        .list_account_summary_with_options(
            SnapshotOptions::new()
                .timeout(Duration::from_secs(1))
                .idle_timeout(Duration::from_millis(30)),
        )
        .await
        .unwrap();
    assert_eq!(summary.len(), 1);
    let row = &summary[0];
    assert_eq!(row.account_id.as_deref(), Some("ACC"));
    assert_eq!(row.account_balance, Some(10000.5));
    assert_eq!(row.open_position_pnl, Some(25.25));
    assert_eq!(row.net_quantity, Some(2));

    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;

    let (port, server) = run_pnl_scenario(true, true, false).await;
    let (plant, handle) = connect_pnl(port).await;
    let positions = handle
        .list_positions_with_options(
            SnapshotOptions::new()
                .timeout(Duration::from_secs(1))
                .idle_timeout(Duration::from_millis(30)),
        )
        .await
        .unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].symbol.as_deref(), Some("ESZ6"));
    assert_eq!(positions[0].net_quantity, Some(2));
    assert_eq!(positions[0].day_pnl, Some(40.0));
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;

    // Empty account: account-summary snapshot arrives, no positions -> Ok(vec![]).
    let (port, server) = run_pnl_scenario(true, false, false).await;
    let (plant, handle) = connect_pnl(port).await;
    let positions = handle
        .list_positions_with_options(
            SnapshotOptions::new()
                .timeout(Duration::from_millis(500))
                .idle_timeout(Duration::from_millis(30)),
        )
        .await
        .unwrap();
    assert!(positions.is_empty());
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;

    // No snapshot frames at all before the deadline -> explicit Timeout.
    let (port, server) = run_pnl_scenario(false, false, false).await;
    let (plant, handle) = connect_pnl(port).await;
    let error = handle
        .list_account_summary_with_options(
            SnapshotOptions::new()
                .timeout(Duration::from_millis(100))
                .idle_timeout(Duration::from_millis(20)),
        )
        .await
        .expect_err("no frames must time out, not look empty");
    assert!(matches!(error, RithmicError::Timeout(_)), "got {error:?}");
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn pnl_snapshot_fails_cleanly_when_connection_drops_mid_request() {
    let (port, server) = run_pnl_scenario(false, false, true).await;
    let (plant, handle) = connect_pnl(port).await;

    let started = std::time::Instant::now();
    let result = handle
        .list_positions_with_options(
            SnapshotOptions::new()
                .timeout(Duration::from_secs(5))
                .idle_timeout(Duration::from_millis(50)),
        )
        .await;
    assert!(
        matches!(result, Err(RithmicError::ConnectionClosed)),
        "got {result:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "must fail on disconnect, not wait out the timeout"
    );

    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}

async fn run_order_confirm_scenario(fill: bool) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = recv_request(&mut ws).await.expect("login request");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        // after_login loads login info and trade routes.
        let (template, ids) = recv_request(&mut ws).await.expect("login info request");
        assert_eq!(template, 300);
        send_message(
            &mut ws,
            &ResponseLoginInfo {
                template_id: 301,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                user: Some("test_user".into()),
                user_type: Some(response_login_info::UserType::Trader as i32),
                ..Default::default()
            },
        )
        .await;

        let (template, ids) = recv_request(&mut ws).await.expect("trade routes request");
        assert_eq!(template, 310);
        send_message(
            &mut ws,
            &ResponseTradeRoutes {
                template_id: 311,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                exchange: Some("CME".into()),
                trade_route: Some("route".into()),
                is_default: Some(true),
                ..Default::default()
            },
        )
        .await;

        // submit_market_and_confirm subscribes before placing.
        let (template, ids) = recv_request(&mut ws).await.expect("subscribe request");
        assert_eq!(template, 308);
        send_message(
            &mut ws,
            &ResponseSubscribeForOrderUpdates {
                template_id: 309,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        )
        .await;

        let (template, ids) = recv_request(&mut ws).await.expect("place order request");
        assert_eq!(template, 312);
        send_message(
            &mut ws,
            &ResponseNewOrder {
                template_id: 313,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                basket_id: Some("B1".into()),
                ..Default::default()
            },
        )
        .await;

        if fill {
            send_message(
                &mut ws,
                &ExchangeOrderNotification {
                    template_id: 352,
                    basket_id: Some("B1".into()),
                    exchange_order_id: Some("E1".into()),
                    status: Some("complete".into()),
                    notify_type: Some(exchange_order_notification::NotifyType::Fill as i32),
                    total_fill_size_64: Some(1),
                    avg_fill_price: Some(5000.25),
                    quantity_64: Some(1),
                    ..Default::default()
                },
            )
            .await;
        } else {
            // The zero-fill "complete" trap: status complete, completion_reason C.
            send_message(
                &mut ws,
                &RithmicOrderNotification {
                    template_id: 351,
                    basket_id: Some("B1".into()),
                    status: Some("complete".into()),
                    completion_reason: Some("C".into()),
                    total_fill_size_64: Some(0),
                    quantity_64: Some(1),
                    ..Default::default()
                },
            )
            .await;
        }

        let _ = timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    (port, server)
}

#[tokio::test]
async fn submit_market_and_confirm_classifies_full_fill_and_zero_fill_cancel() {
    async fn connect_order(port: u16) -> (RithmicOrderPlant, crate::RithmicOrderPlantHandle) {
        let plant = RithmicOrderPlant::connect(&local_config(port), ConnectStrategy::Simple)
            .await
            .unwrap();
        let handle = plant.get_handle(&local_account());
        handle.login().await.unwrap();
        (plant, handle)
    }

    fn market_order() -> RithmicOrder {
        RithmicOrder::new()
            .symbol("ESZ6")
            .exchange("CME")
            .quantity(1)
            .transaction_type(OrderSide::Buy)
            .price_type(OrderType::Market)
            .user_tag("confirm-1")
            .build()
            .unwrap()
    }

    let (port, server) = run_order_confirm_scenario(true).await;
    let (plant, handle) = connect_order(port).await;
    let confirmation = handle
        .submit_market_and_confirm_with_options(
            market_order(),
            ConfirmOptions::default().timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(confirmation.outcome, FillOutcome::Full);
    assert!(confirmation.is_full());
    assert_eq!(confirmation.filled_quantity, 1);
    assert_eq!(confirmation.order_id.as_deref(), Some("B1"));
    assert_eq!(confirmation.avg_fill_price, Some(5000.25));
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;

    let (port, server) = run_order_confirm_scenario(false).await;
    let (plant, handle) = connect_order(port).await;
    let confirmation = handle
        .submit_market_and_confirm_with_options(
            market_order(),
            ConfirmOptions::default()
                .timeout(Duration::from_secs(2))
                .reconcile_show_orders(false),
        )
        .await
        .unwrap();
    assert_eq!(confirmation.outcome, FillOutcome::Cancelled);
    assert!(confirmation.is_cancelled());
    assert_eq!(confirmation.filled_quantity, 0);
    assert_eq!(confirmation.completion_reason.as_deref(), Some("C"));
    assert!(!confirmation.is_full());
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;

    // Account login-info helper.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = recv_request(&mut ws).await.expect("login request");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        for expected in [300, 310] {
            let (template, ids) = recv_request(&mut ws).await.expect("after-login request");
            assert_eq!(template, expected);

            if expected == 300 {
                send_message(
                    &mut ws,
                    &ResponseLoginInfo {
                        template_id: 301,
                        user_msg: vec![ids[0].clone()],
                        rp_code: vec!["0".into()],
                        fcm_id: Some("FCM".into()),
                        ib_id: Some("IB".into()),
                        user: Some("test_user".into()),
                        user_type: Some(response_login_info::UserType::Trader as i32),
                        ..Default::default()
                    },
                )
                .await;
            } else {
                send_message(
                    &mut ws,
                    &ResponseTradeRoutes {
                        template_id: 311,
                        user_msg: vec![ids[0].clone()],
                        rp_code: vec!["0".into()],
                        exchange: Some("CME".into()),
                        trade_route: Some("route".into()),
                        is_default: Some(true),
                        ..Default::default()
                    },
                )
                .await;
            }
        }

        let (template, ids) = recv_request(&mut ws).await.expect("login info query");
        assert_eq!(template, 300);
        send_message(
            &mut ws,
            &ResponseLoginInfo {
                template_id: 301,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                user: Some("test_user".into()),
                user_type: Some(response_login_info::UserType::Trader as i32),
                ..Default::default()
            },
        )
        .await;

        let _ = timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    let (plant, handle) = connect_order(port).await;
    let info = handle.get_account_login_info().await.unwrap();
    assert_eq!(info.user.as_deref(), Some("test_user"));
    assert_eq!(info.fcm_id.as_deref(), Some("FCM"));
    assert_eq!(info.user_type_name.as_deref(), Some("USER_TYPE_TRADER"));
    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn pnl_snapshot_helpers_are_serialized_across_cloned_handles() {
    let (port, server) = run_pnl_scenario(true, true, false).await;
    let (plant, handle) = connect_pnl(port).await;
    let second = handle.clone();

    let options = SnapshotOptions::new()
        .timeout(Duration::from_millis(200))
        .idle_timeout(Duration::from_millis(30));

    let first_call = tokio::spawn({
        let handle = handle.clone();
        async move { handle.list_account_summary_with_options(options).await }
    });
    let second_call =
        tokio::spawn(async move { second.list_account_summary_with_options(options).await });

    let first = first_call.await.unwrap();
    let second = second_call.await.unwrap();
    // The fake server only answers one snapshot request; the first succeeds
    // and the second is either served by the same logic or times out cleanly,
    // never interleaving rows.
    assert!(first.is_ok());
    if let Ok(rows) = second {
        assert!(rows.len() <= 1);
    }

    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn supervised_pnl_replays_subscription_after_reconnect() {
    use crate::rti::ResponsePnLPositionUpdates;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_server = Arc::clone(&observed);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let (template, ids) = recv_request(&mut ws).await.expect("login");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        let (template, ids) = recv_request(&mut ws).await.expect("sub");
        assert_eq!(template, 400);
        observed_server
            .lock()
            .unwrap()
            .push("conn1:subscribe".into());
        send_message(
            &mut ws,
            &ResponsePnLPositionUpdates {
                template_id: 401,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        )
        .await;

        send_message(&mut ws, &ForcedLogout { template_id: 77 }).await;

        let (template, ids) = timeout(Duration::from_secs(3), recv_request(&mut ws))
            .await
            .expect("logout")
            .unwrap();
        assert_eq!(template, 12);
        observed_server.lock().unwrap().push("conn1:logout".into());
        send_message(
            &mut ws,
            &ResponseLogout {
                template_id: 13,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        )
        .await;
        drop(ws);

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let (template, ids) = timeout(Duration::from_secs(5), recv_request(&mut ws))
            .await
            .expect("relogin")
            .unwrap();
        assert_eq!(template, 10);
        observed_server.lock().unwrap().push("conn2:login".into());
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;

        let (template, ids) = timeout(Duration::from_secs(5), recv_request(&mut ws))
            .await
            .expect("replayed pnl subscription")
            .unwrap();
        assert_eq!(template, 400);
        observed_server
            .lock()
            .unwrap()
            .push("conn2:subscribe".into());
        send_message(
            &mut ws,
            &ResponsePnLPositionUpdates {
                template_id: 401,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        )
        .await;

        let _ = timeout(Duration::from_secs(5), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    let policy = ReconnectPolicy::new()
        .initial_backoff(Duration::from_millis(10))
        .max_backoff(Duration::from_millis(50))
        .jitter(0.0)
        .logout_timeout(Duration::from_millis(500))
        .login_timeout(Some(Duration::from_secs(2)))
        .max_attempts(5);

    let plant = RithmicPnlPlant::connect_with_supervisor(
        &local_config(port),
        ConnectStrategy::Simple,
        policy,
    )
    .await
    .unwrap();
    let handle = plant.get_handle(&local_account());
    handle.login().await.unwrap();
    handle.subscribe_pnl_updates().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let stats = handle.supervisor_stats();
        if stats.is_connected && stats.reconnects_total >= 1 {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for pnl reconnect; stats={stats:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    handle.abort();
    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    assert_eq!(
        observed.lock().unwrap().clone(),
        vec![
            "conn1:subscribe",
            "conn1:logout",
            "conn2:login",
            "conn2:subscribe",
        ]
    );
    let _ = timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn supervised_relogin_rejection_is_fatal_and_emits_fatal_event() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let (template, ids) = recv_request(&mut ws).await.expect("login");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;
        send_message(&mut ws, &ForcedLogout { template_id: 77 }).await;

        let (template, ids) = timeout(Duration::from_secs(3), recv_request(&mut ws))
            .await
            .expect("logout")
            .unwrap();
        assert_eq!(template, 12);
        send_message(
            &mut ws,
            &ResponseLogout {
                template_id: 13,
                user_msg: vec![ids[0].clone()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        )
        .await;
        drop(ws);

        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let (template, ids) = timeout(Duration::from_secs(5), recv_request(&mut ws))
            .await
            .expect("relogin")
            .unwrap();
        assert_eq!(template, 10);
        // Refused login: a rejection is fatal by default.
        send_login_reply(&mut ws, ids[0].clone(), &["7", "bad credentials"]).await;
        let _ = timeout(Duration::from_secs(2), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    let policy = ReconnectPolicy::new()
        .initial_backoff(Duration::from_millis(10))
        .max_backoff(Duration::from_millis(50))
        .jitter(0.0)
        .logout_timeout(Duration::from_millis(200))
        .login_timeout(Some(Duration::from_secs(2)))
        .max_attempts(5);

    let plant = RithmicTickerPlant::connect_with_supervisor(
        &local_config(port),
        ConnectStrategy::Simple,
        policy,
    )
    .await
    .unwrap();
    let handle = plant.get_handle();
    let mut events = handle.subscribe_events();
    handle.login().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut fatal_seen = false;
    while tokio::time::Instant::now() < deadline {
        match events.try_recv() {
            Ok(SupervisorEvent::Fatal { .. }) => {
                fatal_seen = true;
                break;
            }
            Ok(_) => continue,
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => break,
        }
    }
    assert!(fatal_seen, "fatal login rejection must emit Fatal event");

    let stats = handle.supervisor_stats();
    assert!(!stats.is_connected);
    assert!(stats.fatal_errors >= 1);
    assert!(stats.login_failures >= 1);
    assert!(stats.last_error.is_some());
    assert_eq!(stats.reconnects_total, 0);

    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn forced_logout_storm_stops_with_reconnect_exhausted_without_retrying() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let (template, ids) = recv_request(&mut ws).await.expect("login");
        assert_eq!(template, 10);
        send_login_reply(&mut ws, ids[0].clone(), &["0"]).await;
        send_message(&mut ws, &ForcedLogout { template_id: 77 }).await;

        if let Ok(Some((template, ids))) =
            timeout(Duration::from_secs(2), recv_request(&mut ws)).await
        {
            assert_eq!(template, 12);
            send_message(
                &mut ws,
                &ResponseLogout {
                    template_id: 13,
                    user_msg: vec![ids[0].clone()],
                    rp_code: vec!["0".into()],
                    ..Default::default()
                },
            )
            .await;
        }

        let _ = timeout(Duration::from_secs(2), async {
            while let Some(frame) = ws.next().await {
                if matches!(frame, Ok(Message::Close(_)) | Err(_)) {
                    break;
                }
            }
        })
        .await;
    });

    let policy = ReconnectPolicy::new()
        .initial_backoff(Duration::from_millis(10))
        .jitter(0.0)
        .forced_logout_storm_threshold(1)
        .forced_logout_storm_window(Duration::from_secs(60))
        .logout_timeout(Duration::from_millis(200));

    let plant = RithmicTickerPlant::connect_with_supervisor(
        &local_config(port),
        ConnectStrategy::Simple,
        policy,
    )
    .await
    .unwrap();
    let handle = plant.get_handle();
    let mut events = handle.subscribe_events();
    handle.login().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut fatal = None;
    while tokio::time::Instant::now() < deadline {
        match events.try_recv() {
            Ok(SupervisorEvent::Fatal { error, .. }) => {
                fatal = Some(error);
                break;
            }
            Ok(_) => continue,
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => break,
        }
    }
    let error = fatal.expect("storm must emit Fatal");
    assert!(matches!(error, RithmicError::ReconnectExhausted(_)));

    let stats = handle.supervisor_stats();
    assert!(!stats.is_connected);
    assert_eq!(
        stats.reconnect_attempts, 0,
        "storm must not try a reconnect"
    );
    assert_eq!(stats.fatal_errors, 1);
    assert!(stats.forced_logouts >= 1);

    let _ = timeout(Duration::from_secs(2), plant.await_shutdown()).await;
    let _ = timeout(Duration::from_secs(2), server).await;
}
