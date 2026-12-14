#![cfg(target_os = "linux")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use best_peer_member::releases::latest;
use best_peer_member::settings::Cleartext;
use best_peer_member::Node;
use support::*;
use tokio::sync::oneshot;

const MINE: &str = "1111111111111111111111111111111111111111";
const NEXT: &str = "2222222222222222222222222222222222222222";
const AFTER: &str = "3333333333333333333333333333333333333333";
const TOLD: &str = "is the latest released";

async fn node_of(fake: &FakePlatform, extra: &[(&str, &str)], build: Option<&str>) -> Arc<Node> {
    let mut settings = settings(&fake.url, extra);
    settings.build = build.map(str::to_string);
    let tuning = best_peer_member::Tuning {
        update_after: Duration::ZERO,
        update_every: Duration::from_millis(50),
        ..quick()
    };
    Node::new(settings, Arc::new(card()), Arc::new(engine()), tuning)
        .await
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_with_no_releases_named_checks_for_no_newer_build_and_says_so() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.release(200, &format!("{NEXT}\n"));
    let mut settings = settings(&fake.url, &[]);
    settings.build = Some(MINE.into());
    settings.releases = None;
    let tuning = best_peer_member::Tuning {
        update_after: Duration::ZERO,
        update_every: Duration::from_millis(50),
        ..quick()
    };
    let node = Node::new(settings, Arc::new(card()), Arc::new(engine()), tuning)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), node.watch_releases())
        .await
        .expect("the watch ends at once when no releases are named");
    let log = captured.text();
    assert_eq!(fake.latest_asked(), 0);
    assert!(log.contains("BEST_PEER_MEMBER_RELEASES is not set"), "{log}");
    assert!(!log.contains(TOLD), "{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_whose_build_is_not_the_latest_released_says_so_once_per_release_with_how_to_upgrade() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.release(200, &format!("{NEXT}\n"));
    let node = node_of(&fake, &[], Some(MINE)).await;
    let watching = tokio::spawn({
        let node = node.clone();
        async move { node.watch_releases().await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let log = captured.text();
    assert!(fake.latest_asked() >= 3, "checked again every update_every");
    assert_eq!(log.matches(TOLD).count(), 1, "{log}");
    assert!(log.contains(&format!("latest={NEXT}")), "{log}");
    assert!(log.contains(&format!("build={MINE}")), "{log}");
    assert!(log.contains("orders it runs end as stopped"), "{log}");
    assert!(
        log.contains("the install command from BEST_PEER_MEMBER_RELEASES"),
        "a place of the host's own is never named: {log}"
    );
    let address = fake.url.trim_start_matches("http://");
    assert!(
        !log.lines()
            .any(|l| l.contains("best_peer_member") && l.contains(address)),
        "{log}"
    );

    fake.release(200, AFTER);
    tokio::time::sleep(Duration::from_millis(300)).await;
    watching.abort();
    let log = captured.text();
    assert_eq!(log.matches(TOLD).count(), 2, "told again only once latest moved: {log}");
    assert!(log.contains(&format!("latest={AFTER}")), "{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_on_the_latest_build_or_given_no_build_by_the_releases_says_nothing() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    let node = node_of(&fake, &[], Some(MINE)).await;
    for (status, body) in [
        (200, MINE.to_string()),
        (404, String::new()),
        (200, "not a sha".to_string()),
        (200, NEXT.repeat(4)),
        (200, "A".repeat(40)),
    ] {
        fake.release(status, &body);
        let asked = fake.latest_asked();
        let _ = tokio::time::timeout(Duration::from_millis(120), node.watch_releases()).await;
        assert!(fake.latest_asked() > asked, "{status} {body}");
    }
    let log = captured.text();
    assert!(!log.contains(TOLD), "{log}");
    assert!(
        log.contains("could not check whether a newer build is released"),
        "{log}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_checks_nothing_when_its_owner_turns_the_check_off_or_it_knows_no_build_of_its_own() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.release(200, NEXT);
    let off = node_of(&fake, &[("BEST_PEER_MEMBER_UPDATE_CHECK", "off")], Some(MINE)).await;
    tokio::time::timeout(Duration::from_millis(200), off.watch_releases())
        .await
        .expect("it returns at once");
    let unknown = node_of(&fake, &[], None).await;
    tokio::time::timeout(Duration::from_millis(200), unknown.watch_releases())
        .await
        .expect("it returns at once");
    assert_eq!(fake.latest_asked(), 0);
    let log = captured.text();
    assert!(log.contains("BEST_PEER_MEMBER_UPDATE_CHECK=off"), "{log}");
    assert!(log.contains("knows no commit it was built from"), "{log}");
    assert!(!log.contains(TOLD), "{log}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_running_node_checks_while_it_runs_and_stops_checking_when_it_ends() {
    let (captured, _guard) = capture();
    let fake = FakePlatform::start().await;
    fake.release(200, NEXT);
    let node = node_of(&fake, &[], Some(MINE)).await;
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async {
        let _ = stopped.await;
    }));
    assert!(
        eventually(|| captured.text().contains(TOLD)).await,
        "{}",
        captured.text()
    );
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap();
    let asked = fake.latest_asked();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fake.latest_asked(), asked, "no check outlives the node");
}

#[tokio::test(flavor = "current_thread")]
async fn latest_is_read_within_the_calls_bound_through_a_few_redirects_and_never_cleartext_off_loopback() {
    let fake = FakePlatform::start().await;
    let releases = format!("{}/releases", fake.url);
    let bound = Duration::from_millis(300);
    fake.release(200, NEXT);
    fake.move_latest(&format!("{}/releases/hop/2", fake.url));
    assert_eq!(
        latest(&releases, Cleartext::Loopback, bound).await.unwrap(),
        NEXT,
        "three redirects are followed"
    );

    fake.move_latest(&format!("{}/releases/hop/3", fake.url));
    let asked = fake.latest_asked();
    let err = latest(&releases, Cleartext::Loopback, bound).await.unwrap_err();
    assert!(err.contains("answered latest with 302"), "{err}");
    assert_eq!(fake.latest_asked() - asked, 4, "the fourth redirect is not followed");

    fake.move_latest("http://192.0.2.1/latest");
    let err = latest(&releases, Cleartext::Loopback, bound).await.unwrap_err();
    assert!(
        err.contains("answered latest with 302"),
        "a redirect to cleartext off loopback is not followed: {err}"
    );

    let fake = FakePlatform::start().await;
    let releases = format!("{}/releases", fake.url);
    fake.release(200, &"0".repeat(1 << 20));
    let err = latest(&releases, Cleartext::Loopback, bound).await.unwrap_err();
    assert!(err.contains("longer than a build's sha"), "{err}");
    fake.endless_latest();
    let err = latest(&releases, Cleartext::Loopback, bound).await.unwrap_err();
    assert!(
        err.contains("longer than a build's sha"),
        "an answer that never ends is cut while it streams: {err}"
    );

    fake.hang_latest();
    let started = std::time::Instant::now();
    let err = latest(&releases, Cleartext::Loopback, bound).await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a host that stalls holds nothing past the bound"
    );
    assert!(err.contains("within the call's bound"), "{err}");

    let err = latest("http://releases.example", Cleartext::Loopback, bound)
        .await
        .unwrap_err();
    assert!(err.contains("BEST_PEER_MEMBER_CLEARTEXT"), "{err}");
}

#[test]
fn the_upgrade_named_is_the_install_command_again_and_never_the_place_it_installs_from() {
    let named = best_peer_member::releases::upgrade(Some("https://releases.example/member"));
    assert!(
        named.contains("the install command from BEST_PEER_MEMBER_RELEASES"),
        "{named}"
    );
    assert!(!named.contains("releases.example"), "{named}");
    assert!(best_peer_member::releases::upgrade(None).contains("install command"));
}
