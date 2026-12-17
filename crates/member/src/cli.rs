use std::sync::Arc;

use windlet_node_amdgpu::AmdGpu;
use windlet_node_docker::DockerRuntime;
use windlet_node_gpu::Gpu;
use windlet_node_nvml::NvmlGpu;

use crate::node::{KEY_REFUSED_EXIT, SETTINGS_CHANGED_EXIT};
use crate::onboarding::{claim, Unclaimed, TOKEN_REFUSED};
use crate::platform::Platform;
use crate::{Ended, Node, Settings, Tuning};

fn fail(why: &str) -> ! {
    eprintln!("windlet-node member cannot start: {why}");
    std::process::exit(2)
}

const RUNTIME_GRACE: std::time::Duration = std::time::Duration::from_secs(3);

pub const COMMAND: &str = "member";

pub const HELP: &str = "\
windlet-node member: joins a door that places work on this machine, by dialling out, with no inbound port.

usage:
  windlet-node member             join the door, with the settings below
  windlet-node member --help      this

settings, as environment variables:
  WINDLET_NODE_MEMBER_DOOR        the door's address, https:// (required)
  WINDLET_NODE_MEMBER_ACCOUNT     the account the machine was registered on (required)
  WINDLET_NODE_MEMBER_NODE        the machine's name as registered (required)
  WINDLET_NODE_MEMBER_NODE_KEY    the key the door showed once (or WINDLET_NODE_MEMBER_ONBOARDING_TOKEN)
  WINDLET_NODE_MEMBER_DATA        the folder for the node's records (default ~/.windlet-node-member)

Every setting, and what the member tells the door: https://github.com/windlet-io/Windlet.Node/blob/main/crates/member/README.md";

pub fn run(args: &[String]) {
    match args.first().map(String::as_str) {
        None => {}
        Some(proxy) if proxy == crate::proxy::COMMAND => {
            let sites = std::env::var(crate::proxy::SITES_VARIABLE).ok();
            let job_port = std::env::var(crate::proxy::JOB_PORT_VARIABLE).ok();
            if let Err(why) = crate::proxy::run(sites, job_port) {
                fail(&why);
            }
            return;
        }
        Some("-h" | "--help") => return println!("{HELP}"),
        Some(other) => fail(&format!(
            "{other:?} is not something windlet-node member takes: run it with no argument, or windlet-node member --help"
        )),
    }
    match crate::run_to_end(serve(), RUNTIME_GRACE) {
        Ok(Ended::Asked) => {}
        Ok(Ended::KeyRefused) => std::process::exit(KEY_REFUSED_EXIT),
        Ok(Ended::SettingsChanged) => std::process::exit(SETTINGS_CHANGED_EXIT),
        Err(why) => fail(&why),
    }
}

async fn serve() -> Ended {
    use tracing_subscriber::prelude::*;
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())),
        )
        .with(crate::node_logs::shipped(crate::node_logs::Lines::shared()))
        .init();
    let settings = Settings::from_env().unwrap_or_else(|why| fail(&why));
    let cards = crate::cards::chosen(
        NvmlGpu::init().map(|g| Box::new(g) as Box<dyn Gpu>),
        AmdGpu::init().map(|g| Box::new(g) as Box<dyn Gpu>),
    )
    .unwrap_or_else(|why| fail(&why));
    if let Some(unread) = &cards.unread {
        tracing::info!("{unread}");
    }
    let gpu = cards.gpu;
    let runtime = DockerRuntime::connect(&crate::proxy::RELAY_HOST.to_string())
        .await
        .unwrap_or_else(|e| {
            fail(&format!(
                "{e}: the node runs each order in a Docker container, so the Docker engine must answer on this host"
            ))
        })
        .with_disk_helper(settings.disk_helper.clone())
        .letting_go_only_when_asked()
        .with_doors_network(crate::proxy::DOORS_NETWORK, crate::proxy::DOORS_BRIDGE);
    let mut stopped = Box::pin(crate::stopped_by_owner().unwrap_or_else(|why| fail(&why)));
    let tuning = Tuning::default();
    if let Some(token) = settings.onboarding.clone() {
        let platform = Platform::new(&settings, tuning.call_bound).unwrap_or_else(|why| fail(&why));
        tokio::select! {
            claimed = claim(&platform, &token, tuning.retry_after) => match claimed {
                Ok(()) => tracing::info!("the node claimed its onboarding: the key it made opens its surface"),
                Err(Unclaimed::TokenRefused) => {
                    tracing::error!("{TOKEN_REFUSED}");
                    return Ended::KeyRefused;
                }
                Err(Unclaimed::Refused(why)) => fail(&format!("the platform refused the onboarding claim: {why}")),
            },
            _ = &mut stopped => return Ended::Asked,
        }
    }
    let node = Node::new(settings, gpu, Arc::new(runtime), tuning)
        .await
        .unwrap_or_else(|why| fail(&why));
    let host = node
        .look()
        .unwrap_or_else(|why| fail(&format!("the card could not be read: {}", crate::cards::unread(&why))));
    node.announce(&host);
    node.announce_room().await;
    node.run(stopped).await
}
