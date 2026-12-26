#![allow(missing_docs)]
use std::time::Duration;

use apalis::prelude::*;
use futures::{SinkExt, channel::mpsc};
use tracing::Instrument;
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

use crate::backend::MemStorage;

pub mod backend;

async fn handle(n: u32) -> Result<(), BoxDynError> {
    println!("handled job {n}");
    Ok(())
}

#[tokio::main]
async fn main() {
    let fmt_layer = tracing_subscriber::fmt::layer().with_target(false);
    let filter_layer = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new("trace"))
        .unwrap();
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(fmt_layer)
        .init();

    let interval_worker = tokio::spawn(
        WorkerBuilder::new("basic-interval")
            .backend(
                MemStorage::default()
                    .instrumented(tracing::span!(tracing::Level::TRACE, "interval-store"))
                    .poll_with_interval(Duration::from_millis(500)),
            )
            .enable_tracing()
            .build(handle)
            .run()
            .instrument(tracing::span!(tracing::Level::TRACE, "basic-interval")),
    );

    let backoff_worker = tokio::spawn(
        WorkerBuilder::new("backoff-interval")
            .backend(
                MemStorage::default()
                    .instrumented(tracing::span!(tracing::Level::TRACE, "backoff-store"))
                    .poll_with_backoff(Duration::from_millis(500), Default::default()),
            )
            .enable_tracing()
            .build(handle)
            .run(),
    );

    let (mut tx, rx) = mpsc::channel(1);
    let custom_worker = tokio::spawn(
        WorkerBuilder::new("custom-poller")
            .backend(
                MemStorage::default()
                    .instrumented(tracing::span!(tracing::Level::TRACE, "custom-store"))
                    .poll_with_stream(rx),
            )
            .enable_tracing()
            .build(handle)
            .run(),
    );

    tokio::time::sleep(Duration::from_secs(1)).await;
    tx.send(()).await.unwrap();

    tokio::time::sleep(Duration::from_secs(3)).await;

    interval_worker.abort();
    backoff_worker.abort();
    custom_worker.abort();
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use rstest::*;

    #[rstest]
    #[case(100, 2000, 20)]
    #[case(200, 2000, 10)]
    //TODO:@geofmureithi #[case(1000, 2000, 2)] //On linux this is 3, why?
    #[case(200, 5000, 25)]
    // #[case(1000, 5000, 5)] // On linux this is 6, why?
    #[case(500, 10000, 20)]
    #[case(1000, 10000, 10)]
    #[tokio::test]
    async fn basic_interval(
        #[case] interval: usize,
        #[case] delay: usize,
        #[case] expected_fetches: usize,
    ) {
        let storage = MemStorage::default();

        let fetches = storage.persistence.fetches.clone();
        let worker = tokio::spawn(
            WorkerBuilder::new("basic-interval")
                .backend(storage.poll_with_interval(Duration::from_millis(interval as u64)))
                .build(handle)
                .run(),
        );

        tokio::time::sleep(Duration::from_millis(delay as u64)).await;

        worker.abort();

        let fetches = fetches.load(Ordering::SeqCst);

        assert_eq!(fetches, expected_fetches);
    }

    // Example
    //
    // Poll  Base Delay  Delay with Jitter  Cumulative Time
    // ----  ----------  -----------------  ---------------
    // 1     50ms        50ms               50ms
    // 2     100ms       90-110ms            140-160ms
    // 3     200ms       180-220ms           320-380ms
    // 4     400ms       360-440ms           680-820ms
    // 5     800ms       720-880ms           1,400-1,700ms
    // 6     1,600ms     1,440-1,760ms       2,840-3,460ms

    #[rstest]
    #[case(50, 2000, 6)]
    #[case(100, 2000, 5)]
    #[case(200, 2000, 4)]
    #[case(1000, 2000, 2)]
    #[case(200, 5000, 5)]
    #[case(1000, 5000, 3)]
    #[case(500, 10000, 5)]
    #[case(1000, 10000, 4)]
    #[tokio::test]
    async fn backoff_interval(
        #[case] interval: usize,
        #[case] delay: usize,
        #[case] expected_fetches: usize,
    ) {
        let storage = MemStorage::default();

        let fetches = storage.persistence.fetches.clone();

        let worker = tokio::spawn(
            WorkerBuilder::new("backoff-interval")
                .backend(storage.poll_with_backoff(
                    Duration::from_millis(interval as u64),
                    BackoffConfig::default(),
                ))
                .build(handle)
                .run(),
        );

        tokio::time::sleep(Duration::from_millis(delay as u64)).await;

        worker.abort();

        let fetches = fetches.load(Ordering::SeqCst);

        assert_eq!(fetches, expected_fetches);
    }
}
