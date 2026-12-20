//! Synthetic multi-bot market simulator using the public OAuth and gateway APIs.

mod bots;
mod client;
pub mod config;
mod decimal;
mod feeds;
mod market;
mod rng;

use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use bots::{
    ActiveOrders, run_flow_bot, run_private_ws_listener, run_spread_bot, run_synthetic_reference,
    run_venue_bot,
};
use client::{ApiClient, Stats};
use config::{ClientCredentials, random_seed};
pub use config::{FeedMode, MarketConfig, SimulatorConfig};
use feeds::{run_binance_feed, run_coinbase_feed};
use market::{QuoteBook, Venue};
use rng::Rng;

/// Runs the simulator until Ctrl-C or SIGTERM, then cancels bot tasks and
/// attempts to cancel resting orders before exiting.
pub async fn run(config: SimulatorConfig) -> Result<(), String> {
    let config = Arc::new(config);
    let stats = Arc::new(Stats::default());
    let quotes = Arc::new(QuoteBook::new());
    let cancel = CancellationToken::new();
    let seed = config.seed.unwrap_or(random_seed()?);
    let mut tasks: Vec<JoinHandle<()>> = Vec::new();

    tasks.push(tokio::spawn(run_synthetic_reference(
        config.clone(),
        quotes.clone(),
        cancel.clone(),
        seed,
    )));

    if config.feed_mode.uses_external() {
        tasks.push(tokio::spawn(run_binance_feed(
            config.clone(),
            quotes.clone(),
            cancel.clone(),
            stats.clone(),
        )));
        tasks.push(tokio::spawn(run_coinbase_feed(
            config.clone(),
            quotes.clone(),
            cancel.clone(),
            stats.clone(),
        )));
        for (venue, credentials) in [
            (Venue::Binance, config.binance_client.clone()),
            (Venue::Coinbase, config.coinbase_client.clone()),
        ] {
            if let Some(credentials) = credentials {
                let api = Arc::new(ApiClient::new(
                    &config,
                    credentials,
                    venue.as_str(),
                    stats.clone(),
                )?);
                let active = Arc::new(ActiveOrders::new());
                if let Some(url) = &config.private_ws_url {
                    tasks.push(tokio::spawn(run_private_ws_listener(
                        api.clone(),
                        url.clone(),
                        active.clone(),
                        cancel.clone(),
                    )));
                }
                tasks.push(tokio::spawn(run_venue_bot(
                    config.clone(),
                    venue,
                    api,
                    active,
                    quotes.clone(),
                    cancel.clone(),
                )));
            }
        }
    }

    for (index, credentials) in config.spread_clients.iter().enumerate() {
        let role = format!("spread{}", index + 1);
        let api = Arc::new(ApiClient::new(
            &config,
            credentials.clone(),
            &role,
            stats.clone(),
        )?);
        let active = Arc::new(ActiveOrders::new());
        if let Some(url) = &config.private_ws_url {
            tasks.push(tokio::spawn(run_private_ws_listener(
                api.clone(),
                url.clone(),
                active.clone(),
                cancel.clone(),
            )));
        }
        tasks.push(tokio::spawn(run_spread_bot(
            config.clone(),
            api,
            active,
            quotes.clone(),
            cancel.clone(),
            index,
        )));
    }

    for (index, credentials) in config.flow_clients.iter().enumerate() {
        let role = format!("flow{}", index + 1);
        let api = Arc::new(ApiClient::new(
            &config,
            credentials.clone(),
            &role,
            stats.clone(),
        )?);
        let bot_seed = seed.wrapping_add((index as u64 + 1).wrapping_mul(0x517c_c1b7_2722_0a95));
        tasks.push(tokio::spawn(run_flow_bot(
            config.clone(),
            api,
            quotes.clone(),
            cancel.clone(),
            Rng::new(bot_seed),
        )));
    }

    let stats_task = stats.clone();
    let stats_cancel = cancel.clone();
    tasks.push(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = stats_cancel.cancelled() => break,
                _ = ticker.tick() => {
                    tracing::info!(
                        tokens_ok = stats_task.tokens_ok.load(std::sync::atomic::Ordering::Relaxed),
                        tokens_err = stats_task.tokens_err.load(std::sync::atomic::Ordering::Relaxed),
                        submits_ok = stats_task.submits_ok.load(std::sync::atomic::Ordering::Relaxed),
                        submits_err = stats_task.submits_err.load(std::sync::atomic::Ordering::Relaxed),
                        cancels_ok = stats_task.cancels_ok.load(std::sync::atomic::Ordering::Relaxed),
                        cancels_err = stats_task.cancels_err.load(std::sync::atomic::Ordering::Relaxed),
                        feed_updates = stats_task.feed_updates.load(std::sync::atomic::Ordering::Relaxed),
                        "market-simulator stats"
                    );
                }
            }
        }
    }));

    let venue_bots = if config.feed_mode.uses_external() {
        usize::from(config.binance_client.is_some()) + usize::from(config.coinbase_client.is_some())
    } else {
        0
    };
    tracing::info!(
        feed_mode = ?config.feed_mode,
        venues = venue_bots,
        spread_bots = config.spread_clients.len(),
        flow_bots = config.flow_clients.len(),
        markets = config.markets.len(),
        identity_url = %config.identity_url,
        gateway_url = %config.gateway_url,
        "market-simulator started"
    );

    wait_for_shutdown_signal().await?;
    tracing::info!("market-simulator shutting down; cancelling resting orders");
    cancel.cancel();
    for task in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    }
    Ok(())
}

/// Creates a client credential pair from raw `id:secret` (helper for tests/tools).
pub fn parse_client_credentials(raw: &str) -> Result<ClientCredentials, String> {
    ClientCredentials::parse(raw)
}

async fn wait_for_shutdown_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .map_err(|error| format!("install SIGTERM handler: {error}"))?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result.map_err(|error| format!("listen for Ctrl-C: {error}"))?;
            }
            _ = terminate.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|error| format!("listen for Ctrl-C: {error}"))
    }
}
