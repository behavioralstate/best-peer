#![cfg(target_os = "linux")]

pub mod busy;
pub mod cards;
pub mod cli;
pub mod disk;
pub mod facts;
pub mod image;
pub mod landing;
pub mod logs;
pub mod node;
pub mod node_logs;
pub mod onboarding;
pub mod own_store;
pub mod platform;
pub mod proxy;
pub mod readings;
pub mod recent;
pub mod records;
pub mod releases;
pub mod settable;
pub mod settings;
pub mod speed;
pub mod storage;
pub mod stream;
pub mod tunnel;
pub mod upgrade;

pub use node::{Ended, Node, Tuning};
pub use settings::Settings;

pub fn build() -> Option<&'static str> {
    Some(env!("WINDLET_NODE_MEMBER_NODE_COMMIT")).filter(|c| !c.is_empty())
}

pub fn now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

pub fn stopped_by_owner() -> Result<impl std::future::Future<Output = ()>, String> {
    use tokio::signal::unix::{signal, SignalKind};
    let listen =
        |kind: SignalKind, name: &str| signal(kind).map_err(|e| format!("the node cannot listen for {name}: {e}"));
    let mut interrupt = listen(SignalKind::interrupt(), "SIGINT")?;
    let mut terminate = listen(SignalKind::terminate(), "SIGTERM")?;
    let mut hangup = listen(SignalKind::hangup(), "SIGHUP")?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
            _ = hangup.recv() => {}
        }
    })
}

pub fn run_to_end<T>(work: impl std::future::Future<Output = T>, grace: std::time::Duration) -> Result<T, String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("the async runtime could not be made: {e}"))?;
    let done = runtime.block_on(work);
    runtime.shutdown_timeout(grace);
    Ok(done)
}
