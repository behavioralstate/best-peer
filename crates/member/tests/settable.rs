#![cfg(target_os = "linux")]

mod support;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use support::*;
use windlet_node_member::node::{RESTARTING_FOR_SETTINGS, SETTINGS_CHANGED_EXIT};
use windlet_node_member::settable::MOST_WHY_CHARS;
use windlet_node_member::{Ended, Node, Settings};

const GIB: u64 = 1 << 30;

struct Up {
    fake: FakePlatform,
    node: Arc<Node>,
    engine: Arc<windlet_node_runtime::Fake>,
    data: String,
    vars: HashMap<String, String>,
}

fn private_dir(dir: &Path) {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .unwrap();
}

fn saved_at(data: &str) -> PathBuf {
    Path::new(data).join("settings.json")
}

fn with_data(url: &str, data: &str, env: &[(&str, &str)]) -> HashMap<String, String> {
    let mut extra = vec![("WINDLET_NODE_MEMBER_DATA", data)];
    extra.extend_from_slice(env);
    env_of(url, &extra)
}

fn started(vars: &HashMap<String, String>) -> Settings {
    Settings::with_saved(|name| vars.get(name).cloned()).unwrap()
}

async fn up_with(env: &[(&str, &str)], saved: Option<&str>, held: u32) -> Up {
    up_tuned(
        env,
        saved,
        windlet_node_member::Tuning {
            settings_held: held,
            ..quick()
        },
    )
    .await
}

async fn up_tuned(env: &[(&str, &str)], saved: Option<&str>, tuning: windlet_node_member::Tuning) -> Up {
    let fake = FakePlatform::start().await;
    let data = data_dir();
    private_dir(Path::new(&data));
    if let Some(text) = saved {
        std::fs::write(saved_at(&data), text).unwrap();
    }
    let vars = with_data(&fake.url, &data, env);
    let engine = Arc::new(engine());
    let node = Node::new(started(&vars), Arc::new(card()), engine.clone(), tuning)
        .await
        .unwrap();
    Up {
        fake,
        node,
        engine,
        data,
        vars,
    }
}

async fn up(env: &[(&str, &str)]) -> Up {
    up_with(env, None, 3).await
}

impl Up {
    fn file(&self) -> Option<Value> {
        std::fs::read_to_string(saved_at(&self.data))
            .ok()
            .map(|t| serde_json::from_str(&t).unwrap())
    }

    fn answer(&self, settings: Value) {
        let body = json!({ "answer": { "wanted_build": null, "upgrades": "manual", "settings": settings } });
        self.fake.answer_next("ReportReadings", 201, &body.to_string());
    }

    async fn readings(&self, settings: Value) {
        self.answer(settings);
        self.node.report_readings().await;
    }

    async fn readings_times(&self, times: usize, settings: Value) {
        for _ in 0..times {
            self.readings(settings.clone()).await;
        }
    }

    fn told(&self) -> Vec<Value> {
        self.fake
            .received("ReportReadings")
            .iter()
            .map(|r| r.data()["Settings"].clone())
            .collect()
    }

    async fn now(&self) -> Value {
        self.node.report_readings().await;
        self.told().pop().unwrap()
    }

    fn waiting(&self) -> Vec<bool> {
        self.told().iter().map(|s| s["Waiting"] == true).collect()
    }
}

#[tokio::test]
async fn a_value_the_platform_set_is_written_and_comes_back_over_the_env_at_the_next_start() {
    let u = up(&[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")]).await;
    assert_eq!(u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 128);
    u.readings_times(3, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }))
        .await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" })));
    assert_eq!(
        u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"],
        128,
        "it runs on what it started on until the restart"
    );
    let back = started(&u.vars);
    assert_eq!(back.job_pids, 64);
    assert_eq!(
        windlet_node_member::settable::report(&back, &[], false)["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"],
        64
    );
}

#[tokio::test]
async fn a_saved_value_past_what_the_machines_env_now_sets_is_dropped_at_the_next_start_and_the_door_is_held_to_the_env(
) {
    let u = up(&[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")]).await;
    u.readings_times(3, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "100" }))
        .await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "100" })));
    let mut vars = u.vars.clone();
    vars.insert("WINDLET_NODE_MEMBER_JOB_PIDS".into(), "50".into());
    let back = started(&vars);
    assert_eq!(back.job_pids, 50, "the owner lowered it in the env since");
    let mut answer = serde_json::Map::new();
    answer.insert("WINDLET_NODE_MEMBER_JOB_PIDS".into(), json!("100"));
    let judged = windlet_node_member::settable::judge(&back, &answer, None);
    assert_eq!(
        judged.refused.len(),
        1,
        "the saved value is checked again, not taken as applied"
    );
    assert!(judged.refused[0].why.contains("machine's own"));
    let lower = windlet_node_member::settable::judge(
        &back,
        &serde_json::Map::from_iter([("WINDLET_NODE_MEMBER_JOB_PIDS".into(), json!("40"))]),
        None,
    );
    assert!(lower.refused.is_empty());
}

#[tokio::test]
async fn a_node_started_on_the_file_reports_its_values_and_an_answer_equal_to_the_file_asks_no_restart() {
    let u = up_with(
        &[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")],
        Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }"#),
        1,
    )
    .await;
    let before = std::fs::metadata(saved_at(&u.data)).unwrap().modified().unwrap();
    assert_eq!(u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 64);
    u.readings_times(4, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }))
        .await;
    assert!(u.waiting().iter().all(|w| !w));
    assert_eq!(
        std::fs::metadata(saved_at(&u.data)).unwrap().modified().unwrap(),
        before
    );
}

#[tokio::test]
async fn the_written_file_is_private_and_nothing_half_written_stays_beside_it() {
    let u = up(&[]).await;
    u.readings_times(3, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }))
        .await;
    let mode = std::fs::metadata(saved_at(&u.data)).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let names: Vec<String> = std::fs::read_dir(&u.data)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert!(!names.iter().any(|n| n.ends_with(".partial")), "{names:?}");
}

#[tokio::test]
async fn a_changed_value_starts_its_count_again_and_several_changes_cost_one_write() {
    let u = up(&[]).await;
    u.readings_times(2, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }))
        .await;
    assert_eq!(u.file(), None, "two readings are not yet three");
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "512" })).await;
    assert_eq!(u.file(), None, "a new value holds for its own three");
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "512" })).await;
    assert_eq!(u.file(), None);
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "512" })).await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "512" })));
    assert_eq!(u.waiting(), vec![false, true, true, true, true]);
}

#[tokio::test]
async fn a_change_taken_back_before_it_holds_is_no_longer_waited_for() {
    let u = up(&[]).await;
    u.readings_times(2, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }))
        .await;
    u.readings(json!({})).await;
    assert_eq!(u.now().await["Waiting"], false);
    assert_eq!(u.file(), None);
}

#[tokio::test]
async fn a_pinned_setting_is_ignored_and_reported_and_a_value_merely_in_the_env_is_lowered_by_the_platform() {
    let u = up(&[
        (
            "WINDLET_NODE_MEMBER_PINNED",
            "WINDLET_NODE_MEMBER_JOB_PIDS, WINDLET_NODE_MEMBER_BUSY",
        ),
        ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
        ("WINDLET_NODE_MEMBER_JOB_FILES", "1024"),
    ])
    .await;
    u.readings_times(3, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }))
        .await;
    assert_eq!(u.file(), None);
    let now = u.now().await;
    assert_eq!(
        now["Pinned"],
        json!(["WINDLET_NODE_MEMBER_JOB_PIDS", "WINDLET_NODE_MEMBER_BUSY"])
    );
    assert_eq!(now["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 128);
    assert_eq!(now["Waiting"], false);
    assert_eq!(now["Refused"], json!([]));
    u.readings_times(
        3,
        json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256", "WINDLET_NODE_MEMBER_JOB_FILES": "512" }),
    )
    .await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_FILES": "512" })));
}

#[tokio::test]
async fn a_pinned_setting_in_the_file_is_not_read_at_start() {
    let u = up_with(
        &[
            ("WINDLET_NODE_MEMBER_PINNED", "WINDLET_NODE_MEMBER_JOB_PIDS"),
            ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
        ],
        Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }"#),
        3,
    )
    .await;
    assert_eq!(u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 128);
}

#[test]
fn a_pinned_name_the_platform_cannot_set_refuses_the_start_in_the_words_of_the_others() {
    let vars = env_of(
        "http://localhost:5180",
        &[("WINDLET_NODE_MEMBER_PINNED", "WINDLET_NODE_MEMBER_REGISTRIES")],
    );
    let why = Settings::with_saved(|name| vars.get(name).cloned()).unwrap_err();
    assert!(why.starts_with("WINDLET_NODE_MEMBER_PINNED"), "{why}");
    assert!(why.contains("WINDLET_NODE_MEMBER_REGISTRIES"), "{why}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_value_keeps_the_node_running_is_reported_on_every_reading_and_logged_once() {
    let (log, _guard) = capture();
    let u = up(&[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")]).await;
    u.readings_times(5, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "many" }))
        .await;
    let now = u.now().await;
    assert_eq!(now["Refused"].as_array().unwrap().len(), 1);
    assert_eq!(now["Refused"][0]["Name"], "WINDLET_NODE_MEMBER_JOB_PIDS");
    let why = now["Refused"][0]["Why"].as_str().unwrap();
    assert!(why.starts_with("WINDLET_NODE_MEMBER_JOB_PIDS=\"many\""), "{why}");
    assert_eq!(now["Waiting"], false, "a refused value is never waited for");
    assert_eq!(now["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 128);
    assert_eq!(u.file(), None);
    let told = u.told();
    assert!(told[1..]
        .iter()
        .all(|s| s["Refused"][0]["Name"] == "WINDLET_NODE_MEMBER_JOB_PIDS"));
    let text = log.text();
    assert_eq!(text.matches("this node refuses").count(), 1, "{text}");
    assert!(!text.contains(KEY) && !text.contains(ACCOUNT));
    u.readings_times(2, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "lots" }))
        .await;
    assert_eq!(
        log.text().matches("this node refuses").count(),
        2,
        "another value is another refusal"
    );
}

#[tokio::test]
async fn a_refused_name_keeps_its_previous_value_in_the_file_while_the_rest_are_applied() {
    let u = up_with(&[], Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }"#), 3).await;
    u.readings_times(
        3,
        json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "many", "WINDLET_NODE_MEMBER_JOB_FILES": "2048" }),
    )
    .await;
    assert_eq!(
        u.file(),
        Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256", "WINDLET_NODE_MEMBER_JOB_FILES": "2048" }))
    );
}

#[tokio::test]
async fn a_refusal_is_cut_to_its_bound_and_a_value_that_is_not_text_is_refused() {
    let u = up(&[]).await;
    let long = "x".repeat(4 * MOST_WHY_CHARS);
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": long, "WINDLET_NODE_MEMBER_CPUS": 1 }))
        .await;
    let now = u.now().await;
    let refused = now["Refused"].as_array().unwrap();
    assert_eq!(refused.len(), 2, "{now}");
    for r in refused {
        assert!(r["Why"].as_str().unwrap().chars().count() <= MOST_WHY_CHARS, "{r}");
    }
    assert!(refused.iter().any(|r| r["Name"] == "WINDLET_NODE_MEMBER_CPUS"));
    assert_eq!(u.file(), None);
}

#[tokio::test]
async fn a_name_outside_the_settable_list_is_ignored() {
    let u = up(&[]).await;
    let answer = json!({
        "WINDLET_NODE_MEMBER_DOOR": "https://elsewhere.example",
        "WINDLET_NODE_MEMBER_DATA": "/elsewhere",
        "WINDLET_NODE_MEMBER_REGISTRIES": "*",
        "WINDLET_NODE_MEMBER_RUNTIMES": "off",
        "WINDLET_NODE_MEMBER_NODE_KEY": "another",
        "WINDLET_NODE_MEMBER_PINNED": "",
        "NOT_A_SETTING": "1",
    });
    u.readings_times(4, answer).await;
    let now = u.now().await;
    assert_eq!(now["Waiting"], false);
    assert_eq!(now["Refused"], json!([]));
    assert_eq!(u.file(), None);
}

#[tokio::test]
async fn the_platform_raising_a_limit_the_machines_env_sets_is_refused_and_nothing_is_written() {
    let u = up(&[
        ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
        ("WINDLET_NODE_MEMBER_JOB_NETWORK", "off"),
    ])
    .await;
    u.readings_times(
        3,
        json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256", "WINDLET_NODE_MEMBER_JOB_NETWORK": "on" }),
    )
    .await;
    assert_eq!(u.file(), None);
    let now = u.now().await;
    let refused: Vec<&str> = now["Refused"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["Name"].as_str().unwrap())
        .collect();
    assert_eq!(
        refused,
        ["WINDLET_NODE_MEMBER_JOB_NETWORK", "WINDLET_NODE_MEMBER_JOB_PIDS"],
        "{now}"
    );
    assert!(
        now["Refused"][0]["Why"].as_str().unwrap().contains("machine's own"),
        "{now}"
    );
    assert_eq!(now["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 128);
}

#[tokio::test]
async fn an_answer_with_no_settings_changes_nothing_at_all() {
    let u = up_with(
        &[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")],
        Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "96" }"#),
        3,
    )
    .await;
    u.readings_times(2, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }))
        .await;
    for body in [
        "{}",
        "not an answer",
        r#"{"answer":{"wanted_build":null,"upgrades":"manual"}}"#,
        r#"{"answer":{"settings":null}}"#,
        r#"{"answer":{"settings":"none"}}"#,
    ] {
        u.fake.answer_next("ReportReadings", 201, body);
        u.node.report_readings().await;
    }
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "96" })));
    assert_eq!(
        u.now().await["Waiting"],
        true,
        "what it was waiting for it still waits for"
    );
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" })).await;
    assert_eq!(
        u.file(),
        Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" })),
        "the count was neither lost nor advanced"
    );
}

#[tokio::test]
async fn an_emptied_object_goes_back_to_the_machines_own_value() {
    let u = up_with(
        &[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")],
        Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "64" }"#),
        3,
    )
    .await;
    assert_eq!(u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"], 64);
    u.readings_times(3, json!({})).await;
    assert_eq!(u.file(), Some(json!({})));
    assert_eq!(started(&u.vars).job_pids, 128);
}

#[tokio::test]
async fn the_change_waits_while_an_order_runs_with_waiting_told_and_takes_nothing_from_it() {
    let u = up(&[]).await;
    record(&u.data, "order-1", Some("container-1"));
    u.readings_times(6, json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }))
        .await;
    assert_eq!(u.file(), None);
    assert_eq!(u.waiting(), vec![false, true, true, true, true, true]);
    let last = u.fake.received("ReportReadings").last().unwrap().data().clone();
    assert_eq!(last.get("Draining"), None, "the node goes on taking orders");
    std::fs::remove_file(runs_dir(&u.data).join("order-1.json")).unwrap();
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })).await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })));
}

#[tokio::test]
async fn the_run_ends_as_settings_changed_once_the_file_is_written() {
    let u = up_with(&[], None, 1).await;
    u.answer(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }));
    let ended = tokio::time::timeout(Duration::from_secs(10), u.node.clone().run(std::future::pending()))
        .await
        .unwrap();
    assert_eq!(ended, Ended::SettingsChanged);
    assert_eq!(SETTINGS_CHANGED_EXIT, 4);
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })));
}

#[tokio::test]
async fn an_order_placed_once_the_node_has_decided_to_restart_ends_in_a_fact_and_never_runs() {
    let u = up_tuned(
        &[],
        None,
        windlet_node_member::Tuning {
            settings_held: 1,
            settings_restart_after: Duration::from_secs(1),
            ..quick()
        },
    )
    .await;
    let telling = async {
        assert!(eventually(|| !u.fake.streams_opened().is_empty()).await);
        u.answer(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }));
        assert!(eventually(|| u.file().is_some()).await);
        u.fake
            .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
            .await;
    };
    let running = tokio::time::timeout(Duration::from_secs(10), u.node.clone().run(std::future::pending()));
    let (_, ended) = tokio::join!(telling, running);
    assert_eq!(ended.unwrap(), Ended::SettingsChanged);
    let facts = u.fake.facts();
    let failed = facts
        .iter()
        .find(|f| f["type"] == "JobFailed")
        .expect("the order ended in a fact");
    assert_eq!(failed["data"]["reason"], RESTARTING_FOR_SETTINGS);
    assert!(!facts.iter().any(|f| f["type"] == "JobStarted"), "it never ran");
}

#[tokio::test]
async fn a_settings_file_that_cannot_be_written_leaves_the_node_taking_orders() {
    let u = up_with(&[], None, 1).await;
    std::fs::create_dir(saved_at(&u.data)).unwrap();
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let telling = async {
        assert!(eventually(|| !u.fake.streams_opened().is_empty()).await);
        u.fake
            .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
            .await;
        assert!(eventually(|| u.fake.facts().iter().any(|f| f["type"] == "JobStarted")).await);
        let _ = stop.send(());
    };
    let running = tokio::time::timeout(
        Duration::from_secs(10),
        u.node.clone().run(async {
            let _ = stopped.await;
        }),
    );
    let (_, ended) = tokio::join!(telling, running);
    assert!(ended.is_ok());
    assert!(!u
        .fake
        .facts()
        .iter()
        .any(|f| f["data"]["reason"] == RESTARTING_FOR_SETTINGS));
}

#[tokio::test(flavor = "current_thread")]
async fn applying_is_logged_and_values_in_force_are_said_at_start() {
    let (log, _guard) = capture();
    let u = up_with(&[], Some(r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }"#), 1).await;
    u.node.announce(&u.node.look().unwrap());
    let text = log.text();
    assert!(text.contains("in force over its env"), "{text}");
    assert!(
        text.contains("WINDLET_NODE_MEMBER_JOB_PIDS=\\\"256\\\"")
            || text.contains("WINDLET_NODE_MEMBER_JOB_PIDS=\"256\""),
        "{text}"
    );
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_FILES": "2048" })).await;
    let text = log.text();
    assert!(text.contains("it restarts to run on them"), "{text}");
    assert!(
        text.contains("WINDLET_NODE_MEMBER_JOB_PIDS back to the machine's own"),
        "{text}"
    );
    assert!(text.contains("WINDLET_NODE_MEMBER_JOB_FILES"), "{text}");
    assert!(!text.contains(KEY) && !text.contains(ACCOUNT));
}

#[tokio::test(flavor = "current_thread")]
async fn no_line_about_the_platforms_values_at_start_when_none_are_in_force() {
    let (log, _guard) = capture();
    let u = up(&[]).await;
    u.node.announce(&u.node.look().unwrap());
    assert!(!log.text().contains("in force over its env"));
}

#[tokio::test(flavor = "current_thread")]
async fn a_damaged_file_never_stops_the_start() {
    let (log, _guard) = capture();
    for damaged in [
        "not json",
        "[1, 2]",
        r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": 256 }"#,
        r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "many" }"#,
        r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "64", "WINDLET_NODE_MEMBER_READINGS_SECONDS": "0" }"#,
    ] {
        let u = up_with(&[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")], Some(damaged), 3).await;
        assert_eq!(
            u.now().await["Values"]["WINDLET_NODE_MEMBER_JOB_PIDS"],
            128,
            "{damaged}"
        );
    }
    assert_eq!(log.text().matches("starts from its env alone").count(), 5);
}

#[tokio::test(flavor = "current_thread")]
async fn a_directory_in_the_files_place_never_stops_the_start() {
    let (log, _guard) = capture();
    let data = data_dir();
    private_dir(&saved_at(&data));
    let vars = with_data(
        "http://localhost:5180",
        &data,
        &[("WINDLET_NODE_MEMBER_JOB_PIDS", "128")],
    );
    assert_eq!(started(&vars).job_pids, 128);
    assert!(log.text().contains("starts from its env alone"));
}

#[tokio::test]
async fn a_damaged_file_is_replaced_by_the_next_accepted_values_and_otherwise_asks_no_restart() {
    let u = up_with(&[], Some("not json"), 1).await;
    u.readings_times(2, json!({})).await;
    assert!(u.waiting().iter().all(|w| !w));
    assert_eq!(std::fs::read_to_string(saved_at(&u.data)).unwrap(), "not json");
    u.readings(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })).await;
    assert_eq!(u.file(), Some(json!({ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" })));
}

#[test]
fn names_in_the_file_outside_the_settable_list_are_ignored_and_the_files_data_is_never_read() {
    let data = data_dir();
    private_dir(Path::new(&data));
    std::fs::write(
        saved_at(&data),
        r#"{ "WINDLET_NODE_MEMBER_DOOR": "https://elsewhere.example", "WINDLET_NODE_MEMBER_DATA": "/elsewhere", "WINDLET_NODE_MEMBER_REGISTRIES": "*", "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }"#,
    )
    .unwrap();
    let vars = with_data("http://localhost:5180", &data, &[]);
    let s = started(&vars);
    assert_eq!(s.job_pids, 256);
    assert_eq!(s.url, "http://localhost:5180");
    assert_eq!(s.data, Path::new(&data));
    assert!(s.registries.is_some());
    assert_eq!(s.applied.len(), 1);
}

#[test]
fn a_node_on_an_onboarding_token_keeps_it_over_the_file_and_never_prints_it() {
    let data = data_dir();
    private_dir(Path::new(&data));
    std::fs::write(saved_at(&data), r#"{ "WINDLET_NODE_MEMBER_JOB_PIDS": "256" }"#).unwrap();
    let mut vars = with_data(
        "http://localhost:5180",
        &data,
        &[("WINDLET_NODE_MEMBER_ONBOARDING_TOKEN", TOKEN)],
    );
    vars.remove("WINDLET_NODE_MEMBER_NODE_KEY");
    let s = started(&vars);
    assert_eq!(s.job_pids, 256);
    assert_eq!(s.onboarding.as_ref().unwrap().expose(), TOKEN);
    let shown = format!("{s:?}");
    assert!(!shown.contains(TOKEN) && !shown.contains(s.key.expose()), "{shown}");
}

#[tokio::test]
async fn the_disk_floor_past_what_the_disk_has_free_is_refused_saying_the_numbers_and_the_fix() {
    let u = up_with(&[], None, 99).await;
    u.engine.set_image_room(Some(60 * GIB));
    u.readings(json!({ "WINDLET_NODE_MEMBER_DISK_FLOOR": "70G" })).await;
    let now = u.now().await;
    assert_eq!(now["Refused"][0]["Name"], "WINDLET_NODE_MEMBER_DISK_FLOOR");
    let why = now["Refused"][0]["Why"].as_str().unwrap();
    assert!(why.contains("70G") && why.contains(&(60 * GIB).to_string()), "{why}");
    assert!(why.contains("free disk") && why.contains("or less"), "{why}");
    assert_eq!(now["Waiting"], false);
    u.readings(json!({ "WINDLET_NODE_MEMBER_DISK_FLOOR": "60G" })).await;
    let now = u.now().await;
    assert_eq!(now["Refused"], json!([]), "all that is free is the owner's to keep");
    assert_eq!(now["Waiting"], true);
}

#[tokio::test]
async fn the_image_bound_past_what_the_disk_can_give_above_the_floor_being_applied_is_refused() {
    let u = up_with(&[("WINDLET_NODE_MEMBER_DISK_FLOOR", "10G")], None, 99).await;
    u.engine.set_image_room(Some(60 * GIB));
    u.readings(json!({ "WINDLET_NODE_MEMBER_IMAGE_BOUND": "11G", "WINDLET_NODE_MEMBER_DISK_FLOOR": "50G" }))
        .await;
    let now = u.now().await;
    assert_eq!(now["Refused"][0]["Name"], "WINDLET_NODE_MEMBER_IMAGE_BOUND");
    let why = now["Refused"][0]["Why"].as_str().unwrap();
    assert!(
        why.contains("11G") && why.contains(&(10 * GIB).to_string()) && why.contains("WINDLET_NODE_MEMBER_DISK_FLOOR"),
        "{why}"
    );
    u.readings(json!({ "WINDLET_NODE_MEMBER_IMAGE_BOUND": "10G", "WINDLET_NODE_MEMBER_DISK_FLOOR": "50G" }))
        .await;
    assert_eq!(u.now().await["Refused"], json!([]));
    u.readings(json!({ "WINDLET_NODE_MEMBER_IMAGE_BOUND": "45G", "WINDLET_NODE_MEMBER_DISK_FLOOR": "10G" }))
        .await;
    assert_eq!(
        u.now().await["Refused"],
        json!([]),
        "the floor comes down in the same answer"
    );
    u.readings(json!({ "WINDLET_NODE_MEMBER_IMAGE_BOUND": "25G", "WINDLET_NODE_MEMBER_DISK_FLOOR": "40G" }))
        .await;
    let now = u.now().await;
    assert_eq!(now["Refused"].as_array().unwrap().len(), 1, "{now}");
    assert_eq!(now["Refused"][0]["Name"], "WINDLET_NODE_MEMBER_IMAGE_BOUND");
    u.readings(json!({ "WINDLET_NODE_MEMBER_IMAGE_BOUND": "0" })).await;
    assert_eq!(u.now().await["Refused"], json!([]), "no bound is always allowed");
}

#[tokio::test]
async fn with_the_engines_room_unknown_a_disk_value_is_accepted() {
    let u = up_with(&[], None, 99).await;
    u.engine.set_image_room(None);
    u.readings(json!({ "WINDLET_NODE_MEMBER_DISK_FLOOR": "9000G", "WINDLET_NODE_MEMBER_IMAGE_BOUND": "9000G" }))
        .await;
    let now = u.now().await;
    assert_eq!(now["Refused"], json!([]));
    assert_eq!(now["Waiting"], true);
}

#[tokio::test]
async fn taking_a_disk_setting_back_to_the_machines_own_is_never_refused_for_the_disk() {
    let u = up_with(
        &[("WINDLET_NODE_MEMBER_DISK_FLOOR", "500G")],
        Some(r#"{ "WINDLET_NODE_MEMBER_DISK_FLOOR": "600G" }"#),
        99,
    )
    .await;
    u.engine.set_image_room(Some(60 * GIB));
    u.readings(json!({})).await;
    let now = u.now().await;
    assert_eq!(now["Refused"], json!([]));
    assert_eq!(now["Waiting"], true);
}

#[tokio::test]
async fn values_are_integers_and_a_threshold_of_a_watch_that_is_off_is_left_out() {
    let u = up(&[
        ("WINDLET_NODE_MEMBER_JOB_NETWORK", "on"),
        ("WINDLET_NODE_MEMBER_IMAGE_BOUND", "0"),
        ("WINDLET_NODE_MEMBER_DISK_FLOOR", "1G"),
        ("WINDLET_NODE_MEMBER_PULL_BOUND", "30m"),
        ("WINDLET_NODE_MEMBER_PULL_LONGEST", "2h"),
        ("WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR", "0"),
        ("WINDLET_NODE_MEMBER_JOB_MEMORY", "1G"),
        ("WINDLET_NODE_MEMBER_CPUS", "1"),
        ("WINDLET_NODE_MEMBER_JOB_PIDS", "128"),
        ("WINDLET_NODE_MEMBER_JOB_FILES", "1024"),
        ("WINDLET_NODE_MEMBER_LOG_BOUND", "1M"),
        ("WINDLET_NODE_MEMBER_BUSY", "off"),
        ("WINDLET_NODE_MEMBER_READINGS_SECONDS", "7"),
        ("WINDLET_NODE_MEMBER_UPDATE_CHECK", "off"),
    ])
    .await;
    assert_eq!(
        u.now().await,
        json!({
            "Values": {
                "WINDLET_NODE_MEMBER_JOB_NETWORK": 1,
                "WINDLET_NODE_MEMBER_IMAGE_BOUND": 0,
                "WINDLET_NODE_MEMBER_DISK_FLOOR": GIB,
                "WINDLET_NODE_MEMBER_PULL_BOUND": 1800,
                "WINDLET_NODE_MEMBER_PULL_LONGEST": 7200,
                "WINDLET_NODE_MEMBER_IMAGES_KEPT_FOR": 0,
                "WINDLET_NODE_MEMBER_JOB_MEMORY": GIB,
                "WINDLET_NODE_MEMBER_CPUS": 1,
                "WINDLET_NODE_MEMBER_JOB_PIDS": 128,
                "WINDLET_NODE_MEMBER_JOB_FILES": 1024,
                "WINDLET_NODE_MEMBER_LOG_BOUND": 1 << 20,
                "WINDLET_NODE_MEMBER_BUSY": 0,
                "WINDLET_NODE_MEMBER_READINGS_SECONDS": 7,
                "WINDLET_NODE_MEMBER_UPDATE_CHECK": 0,
            },
            "Pinned": [],
            "Refused": [],
            "Waiting": false,
        })
    );
}

#[tokio::test]
async fn a_watch_that_is_on_tells_its_thresholds() {
    let u = up(&[
        ("WINDLET_NODE_MEMBER_BUSY_MEMORY", "4G"),
        ("WINDLET_NODE_MEMBER_BUSY_UTILISATION", "50"),
        ("WINDLET_NODE_MEMBER_BUSY_AFTER", "1m"),
        ("WINDLET_NODE_MEMBER_FREE_AFTER", "10m"),
    ])
    .await;
    let values = u.now().await["Values"].clone();
    assert_eq!(values["WINDLET_NODE_MEMBER_BUSY"], 1);
    assert_eq!(values["WINDLET_NODE_MEMBER_BUSY_MEMORY"], 4 * GIB);
    assert_eq!(values["WINDLET_NODE_MEMBER_BUSY_UTILISATION"], 50);
    assert_eq!(values["WINDLET_NODE_MEMBER_BUSY_AFTER"], 60);
    assert_eq!(values["WINDLET_NODE_MEMBER_FREE_AFTER"], 600);
    assert_eq!(values.as_object().unwrap().len(), 18);
}
