#![cfg(target_os = "linux")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use windlet_node_member::settings::{Cleartext, Key};
use windlet_node_member::storage::Storage;
use windlet_node_member::tunnel::{Doors, Holding};

#[tokio::test]
async fn a_proxy_in_the_nodes_environment_never_carries_a_door_url_past_the_public_address_check() {
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", proxy.local_addr().unwrap());
    let reached = Arc::new(AtomicUsize::new(0));
    let counted = reached.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = proxy.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        std::env::set_var(name, &address);
    }
    std::env::remove_var("NO_PROXY");
    std::env::remove_var("no_proxy");

    let storage = Storage::new(
        Cleartext::Loopback,
        false,
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    for url in ["https://localhost/runs/a", "https://localhost.:8443/runs/a"] {
        let answer = storage.call(reqwest::Method::GET, url, None, None).await;
        assert!(answer.is_err(), "{url}: {answer:?}");
    }

    let tunnel = Holding::start(
        "https://localhost/tunnel",
        Key::new("a-key-for-the-tests"),
        Doors::default(),
        true,
    )
    .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!tunnel.is_up());
    drop(tunnel);

    assert_eq!(
        reached.load(Ordering::SeqCst),
        0,
        "the proxy in the environment was reached"
    );
}
