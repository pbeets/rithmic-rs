//! Read-only protocol probe for the R | Protocol API 0.90.0.0 / template 5.55.
//!
//! Connects to the configured gateway (for example Lucid's endpoint via the
//! RITHMIC_* variables or `.env`), logs in, checks the `template_version`
//! echoed on `ResponseLogin`, asks for system/reference data and disconnects.
//! It places no orders, accepts no agreements and changes no account state.
//!
//! Run with: cargo run --example protocol_probe
//! Env: see examples/.env.blank; optional PROBE_SYMBOL, PROBE_EXCHANGE,
//!      PROBE_TEMPLATE_VERSION (defaults to "5.55").

use rithmic_rs::{
    ConnectStrategy, RithmicConfig, RithmicEnv, RithmicError, RithmicTickerPlant,
    rti::messages::RithmicMessage,
};

const PROTOCOL_VERSION: &str = "0.90.0.0";
const DEFAULT_TEMPLATE_VERSION: &str = "5.55";

fn selected_env() -> Result<RithmicEnv, Box<dyn std::error::Error>> {
    match std::env::var("RITHMIC_ENV")
        .or_else(|_| std::env::var("PROBE_ENV"))
        .unwrap_or_else(|_| "demo".to_string())
        .to_ascii_lowercase()
        .as_str()
    {
        "demo" | "development" => Ok(RithmicEnv::Demo),
        "live" | "production" => Ok(RithmicEnv::Live),
        "test" => Ok(RithmicEnv::Test),
        other => Err(format!("unknown RITHMIC_ENV/PROBE_ENV value: {other}").into()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt().init();

    let env = selected_env()?;
    let config = RithmicConfig::from_env(env)?;
    let expected_template = std::env::var("PROBE_TEMPLATE_VERSION")
        .unwrap_or_else(|_| DEFAULT_TEMPLATE_VERSION.to_string());
    let symbol = std::env::var("PROBE_SYMBOL")
        .or_else(|_| std::env::var("SYMBOL"))
        .unwrap_or_else(|_| "ESZ6".to_string());
    let exchange = std::env::var("PROBE_EXCHANGE")
        .or_else(|_| std::env::var("EXCHANGE"))
        .unwrap_or_else(|_| "CME".to_string());

    // Debug output of RithmicConfig redacts the password; we never print the
    // config directly anyway, only the non-secret endpoint identity.
    println!(
        "probe: env={env} system={:?} protocol_target={PROTOCOL_VERSION} template_target={expected_template}",
        config.system_name
    );

    let plant = RithmicTickerPlant::connect(&config, ConnectStrategy::Simple).await?;
    let handle = plant.get_handle();

    let login = match handle.login().await {
        Ok(response) => response,
        Err(RithmicError::RequestRejected(err)) => {
            eprintln!(
                "probe: login rejected code={} message={}",
                err.code.as_deref().unwrap_or("?"),
                err.message.as_deref().unwrap_or("")
            );
            handle.abort();
            let _ = plant.await_shutdown().await;
            return Err("login rejected".into());
        }
        Err(error) => {
            eprintln!("probe: login failed: {error}");
            handle.abort();
            let _ = plant.await_shutdown().await;
            return Err(error.into());
        }
    };

    let mut template_matches = false;

    if let RithmicMessage::ResponseLogin(response) = &login.message {
        let template = response.template_version.as_deref();
        template_matches = template == Some(expected_template.as_str());
        println!(
            "probe: login ok template_version={:?} heartbeat_interval={:?} unique_user_id_present={}",
            template,
            response.heartbeat_interval,
            response.unique_user_id.is_some()
        );

        if !template_matches {
            eprintln!(
                "probe: template version mismatch: expected {expected_template:?}, server echoed {:?}",
                template
            );
        }
    } else {
        eprintln!("probe: unexpected login reply: {:?}", login.message);
    }

    // Read-only discovery calls: none of these mutate account state.
    match handle.get_system_info().await {
        Ok(response) => match &response.message {
            RithmicMessage::ResponseRithmicSystemInfo(info) => {
                println!(
                    "probe: system_info systems={} (read-only)",
                    info.system_name.len()
                );
            }
            other => println!("probe: system_info unexpected message: {other:?}"),
        },
        Err(error) => println!("probe: system_info unavailable: {error}"),
    }

    match handle.get_reference_data(&symbol, &exchange).await {
        Ok(response) if response.error.is_none() => match &response.message {
            RithmicMessage::ResponseReferenceData(data) => println!(
                "probe: reference_data symbol={:?} exchange={:?} instrument_type={:?}",
                data.symbol, data.exchange, data.instrument_type
            ),
            _ => println!("probe: reference_data unexpected message"),
        },
        Ok(response) => println!("probe: reference_data rejected: {:?}", response.error),
        Err(error) => println!("probe: reference_data unavailable: {error}"),
    }

    let health = handle.health();
    println!(
        "probe: health messages_received={} heartbeats_sent={} heartbeats_received={} connected={}",
        health.messages_received,
        health.heartbeats_sent,
        health.heartbeats_received,
        health.connected
    );

    if let Err(error) = handle.disconnect().await {
        eprintln!("probe: disconnect failed: {error}");
    }
    let _ = plant.await_shutdown().await;

    if !template_matches {
        return Err(format!(
            "protocol template version check failed (expected {expected_template}, protocol {PROTOCOL_VERSION})"
        )
        .into());
    }

    println!(
        "probe: protocol {PROTOCOL_VERSION} / template {expected_template} verified read-only"
    );
    Ok(())
}
