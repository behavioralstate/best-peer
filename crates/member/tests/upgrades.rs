#![cfg(target_os = "linux")]

mod support;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use support::*;
use windlet_node_member::node::DRAINED_READINGS;
use windlet_node_member::Node;

const OWN: &str = "1111111111111111111111111111111111111111";
const WANTED: &str = "2222222222222222222222222222222222222222";

struct Upgradable {
    fake: FakePlatform,
    node: Arc<Node>,
    data: String,
}

impl Upgradable {
    fn dir(&self) -> PathBuf {
        Path::new(&self.data).join("upgrade")
    }

    fn file(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.dir().join(name))
            .ok()
            .map(|t| t.trim().to_string())
    }

    fn answer(&self, wanted: &str, upgrades: &str) {
        let body = serde_json::json!({ "answer": { "wanted_build": wanted, "upgrades": upgrades } });
        self.fake.answer_next("ReportReadings", 201, &body.to_string());
    }

    async fn readings(&self, wanted: &str, upgrades: &str) {
        self.answer(wanted, upgrades);
        self.node.report_readings().await;
    }

    fn draining(&self) -> Vec<bool> {
        self.fake
            .received("ReportReadings")
            .iter()
            .map(|r| r.data()["Draining"] == true)
            .collect()
    }
}

fn private_dir(dir: &Path) {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .unwrap();
}

async fn upgradable(with_dir: bool, bound: Duration) -> Upgradable {
    let fake = FakePlatform::start().await;
    let data = data_dir();
    if with_dir {
        private_dir(&Path::new(&data).join("upgrade"));
    }
    let mut settings = settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]);
    settings.build = Some(OWN.into());
    let tuning = windlet_node_member::Tuning {
        upgrade_bound: bound,
        ..quick()
    };
    let node = Node::new(settings, Arc::new(card()), Arc::new(engine()), tuning)
        .await
        .unwrap();
    Upgradable { fake, node, data }
}

async fn drained(u: &Upgradable) {
    for _ in 0..=DRAINED_READINGS {
        u.readings(WANTED, "automatic").await;
    }
}

#[tokio::test]
async fn an_automatic_account_drains_its_node_then_asks_the_installer_for_the_wanted_build_once_it_runs_nothing() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.file("wanted"), None, "the first readings only start the drain");
    u.readings(WANTED, "automatic").await;
    assert_eq!(
        u.file("wanted"),
        None,
        "the market is given two readings to see the drain"
    );
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.file("wanted").as_deref(), Some(WANTED));
    assert_eq!(u.draining(), vec![false, true, true]);
    u.readings(WANTED, "automatic").await;
    assert_eq!(
        u.draining(),
        vec![false, true, true, true],
        "it drains until it is restarted"
    );
}

#[tokio::test]
async fn a_manual_account_or_the_nodes_own_build_neither_drains_nor_asks() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    for _ in 0..4 {
        u.readings(WANTED, "manual").await;
    }
    for _ in 0..4 {
        u.readings(OWN, "automatic").await;
    }
    u.node.report_readings().await;
    assert!(u.draining().iter().all(|d| !d));
    assert_eq!(u.file("wanted"), None);
}

#[tokio::test]
async fn a_machine_set_to_manual_upgrades_neither_drains_nor_asks_whatever_its_door_says() {
    let fake = FakePlatform::start().await;
    let data = data_dir();
    private_dir(&Path::new(&data).join("upgrade"));
    let mut settings = settings(
        &fake.url,
        &[
            ("WINDLET_NODE_MEMBER_DATA", &data),
            ("WINDLET_NODE_MEMBER_UPGRADES", "manual"),
        ],
    );
    settings.build = Some(OWN.into());
    let node = Node::new(settings, Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let u = Upgradable { fake, node, data };
    for _ in 0..4 {
        u.readings(WANTED, "automatic").await;
    }
    assert!(u.draining().iter().all(|d| !d));
    assert_eq!(u.file("wanted"), None);
}

#[tokio::test]
async fn a_node_that_runs_an_order_or_holds_its_record_drains_and_does_not_ask() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    record(&u.data, "order-1", Some("container-1"));
    drained(&u).await;
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.file("wanted"), None);
    assert!(u.draining().iter().skip(1).all(|d| *d));
}

#[tokio::test]
async fn the_drain_ends_when_the_account_turns_manual_before_the_node_asks() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    u.readings(WANTED, "automatic").await;
    u.readings(WANTED, "automatic").await;
    u.readings(WANTED, "manual").await;
    u.node.report_readings().await;
    assert_eq!(u.draining(), vec![false, true, true, false]);
    assert_eq!(u.file("wanted"), None);
}

#[tokio::test]
async fn once_it_asked_the_node_drains_whatever_the_platform_answers_until_its_bound() {
    let u = upgradable(true, Duration::from_millis(300)).await;
    drained(&u).await;
    assert_eq!(u.file("wanted").as_deref(), Some(WANTED));
    u.readings(WANTED, "manual").await;
    u.node.report_readings().await;
    u.fake.answer_next(
        "ReportReadings",
        201,
        r#"{"answer":{"wanted_build":null,"upgrades":"automatic"}}"#,
    );
    u.node.report_readings().await;
    u.node.report_readings().await;
    assert_eq!(u.file("wanted").as_deref(), Some(WANTED), "root may be installing it");
    assert!(u.draining().iter().skip(1).all(|d| *d));
    tokio::time::sleep(Duration::from_millis(400)).await;
    u.readings(WANTED, "manual").await;
    assert_eq!(u.file("wanted"), None);
    u.node.report_readings().await;
    assert_eq!(u.draining().last(), Some(&false));
}

#[tokio::test]
async fn a_build_the_installer_put_back_is_never_asked_for_again() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    std::fs::write(u.dir().join("failed"), format!("{WANTED}\n")).unwrap();
    drained(&u).await;
    u.readings(WANTED, "automatic").await;
    assert!(u.draining().iter().all(|d| !d));
    assert_eq!(u.file("wanted"), None);
}

#[tokio::test]
async fn the_last_build_the_installer_put_back_is_reported_once_the_node_has_looked() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    std::fs::write(
        u.dir().join("failed"),
        format!(
            "{OWN}
not a build
{WANTED}
"
        ),
    )
    .unwrap();
    u.readings(OWN, "manual").await;
    u.readings(OWN, "manual").await;
    let failed: Vec<_> = u
        .fake
        .received("ReportReadings")
        .iter()
        .map(|r| r.data()["FailedBuild"].as_str().map(str::to_string))
        .collect();
    assert_eq!(failed, vec![None, Some(WANTED.to_string())]);
    std::fs::remove_file(u.dir().join("failed")).unwrap();
    u.readings(OWN, "manual").await;
    u.readings(OWN, "manual").await;
    let last = u.fake.received("ReportReadings").last().unwrap().data().clone();
    assert_eq!(last.get("FailedBuild"), None);
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_the_platform_holds_tells_its_owner_why_once_and_once_more_when_it_is_served() {
    let (log, _guard) = capture();
    let u = upgradable(false, Duration::from_secs(60)).await;
    let why = "This node's build speaks the node's contract 0: run the install command again";
    for _ in 0..3 {
        let body = serde_json::json!({ "answer": { "wanted_build": null, "upgrades": "manual", "held": why } });
        u.fake.answer_next("ReportReadings", 201, &body.to_string());
        u.node.report_readings().await;
    }
    for lost in ["not an answer", "{}", "null"] {
        u.fake.answer_next("ReportReadings", 201, lost);
        u.node.report_readings().await;
    }
    let body = serde_json::json!({ "answer": { "wanted_build": null, "upgrades": "manual", "held": why } });
    u.fake.answer_next("ReportReadings", 201, &body.to_string());
    u.node.report_readings().await;
    assert!(
        !log.text().contains("serves the node again"),
        "an answer it could not read says nothing of the hold"
    );
    u.readings(OWN, "manual").await;
    u.readings(OWN, "manual").await;
    let text = log.text();
    assert_eq!(text.matches("the platform holds the node").count(), 1, "{text}");
    assert_eq!(text.matches("run the install command again").count(), 1, "{text}");
    assert_eq!(text.matches("the platform serves the node again").count(), 1, "{text}");
    assert!(!text.contains(KEY) && !text.contains(ACCOUNT));
}

#[tokio::test]
async fn a_refused_upgrade_ends_the_drain_and_rests_until_the_bound() {
    let u = upgradable(true, Duration::from_millis(300)).await;
    drained(&u).await;
    std::fs::write(u.dir().join("refused"), format!("{WANTED} not the latest released\n")).unwrap();
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.file("refused"), None, "the node takes the installer's answer");
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.draining().last(), Some(&false));
    tokio::time::sleep(Duration::from_millis(400)).await;
    u.readings(WANTED, "automatic").await;
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.draining().last(), Some(&true), "after the rest it drains again");
}

#[tokio::test]
async fn an_ask_unanswered_within_the_bound_is_withdrawn_and_the_node_takes_orders_again() {
    let u = upgradable(true, Duration::from_millis(200)).await;
    drained(&u).await;
    assert_eq!(u.file("wanted").as_deref(), Some(WANTED));
    tokio::time::sleep(Duration::from_millis(300)).await;
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.file("wanted"), None);
    u.readings(WANTED, "automatic").await;
    assert_eq!(u.draining().last(), Some(&false));
}

#[tokio::test]
async fn a_node_up_on_the_build_it_upgraded_to_tells_the_installer_once_its_readings_are_accepted() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    std::fs::write(u.dir().join("pending"), format!("{OWN}\n")).unwrap();
    u.fake.answer_next("ReportReadings", 400, "refused");
    u.node.report_readings().await;
    assert_eq!(u.file("accepted"), None, "refused readings confirm nothing");
    u.readings(OWN, "automatic").await;
    assert_eq!(u.file("accepted").as_deref(), Some(OWN));
}

#[tokio::test]
async fn a_pending_build_that_is_not_the_nodes_own_is_not_confirmed() {
    let u = upgradable(true, Duration::from_secs(60)).await;
    std::fs::write(u.dir().join("pending"), format!("{WANTED}\n")).unwrap();
    u.readings(OWN, "automatic").await;
    assert_eq!(u.file("accepted"), None);
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_installed_without_upgrades_stays_on_its_build_and_tells_its_owner_once() {
    let (log, _guard) = capture();
    let u = upgradable(false, Duration::from_secs(60)).await;
    drained(&u).await;
    assert!(u.draining().iter().all(|d| !d));
    assert!(!u.dir().exists());
    let text = log.text();
    assert_eq!(text.matches("set up no upgrades").count(), 1, "{text}");
    assert!(!text.contains(KEY) && !text.contains(ACCOUNT));
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_installed_without_upgrades_or_releases_says_how_to_upgrade_it_by_hand() {
    let (log, _guard) = capture();
    let fake = FakePlatform::start().await;
    let data = data_dir();
    let mut settings = settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]);
    settings.build = Some(OWN.into());
    settings.releases = None;
    let node = Node::new(settings, Arc::new(card()), Arc::new(engine()), quick())
        .await
        .unwrap();
    let u = Upgradable { fake, node, data };
    drained(&u).await;
    let text = log.text();
    assert_eq!(text.matches("set up no upgrades").count(), 1, "{text}");
    assert!(text.contains("systemctl restart windlet-node-member"), "{text}");
}

#[tokio::test(flavor = "current_thread")]
async fn the_release_watch_is_quiet_while_the_node_upgrades_itself() {
    let (log, _guard) = capture();
    let fake = FakePlatform::start().await;
    let data = data_dir();
    private_dir(&Path::new(&data).join("upgrade"));
    let mut settings = settings(&fake.url, &[("WINDLET_NODE_MEMBER_DATA", &data)]);
    settings.build = Some(OWN.into());
    fake.release(200, WANTED);
    let tuning = windlet_node_member::Tuning {
        update_after: Duration::ZERO,
        update_every: Duration::from_millis(50),
        ..quick()
    };
    let node = Node::new(settings, Arc::new(card()), Arc::new(engine()), tuning)
        .await
        .unwrap();
    let body = serde_json::json!({ "answer": { "wanted_build": WANTED, "upgrades": "automatic" } });
    fake.answer_next("ReportReadings", 201, &body.to_string());
    node.report_readings().await;
    let watching = {
        let node = node.clone();
        tokio::spawn(async move { node.watch_releases().await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    watching.abort();
    assert!(!log.text().contains("is the latest released"), "{}", log.text());
}
