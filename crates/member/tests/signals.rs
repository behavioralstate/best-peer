#![cfg(target_os = "linux")]

use std::time::Duration;

use rustix::process::{getpid, kill_process, Signal};

#[tokio::test]
async fn a_hangup_stops_the_node_as_an_interrupt_or_a_terminate_does() {
    for signal in [Signal::HUP, Signal::TERM, Signal::INT] {
        let stopped = windlet_node_member::stopped_by_owner().unwrap();
        kill_process(getpid(), signal).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), stopped).await.is_ok(),
            "{signal:?}"
        );
    }
}
