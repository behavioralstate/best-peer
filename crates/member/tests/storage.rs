#![cfg(target_os = "linux")]

mod support;

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use support::*;
use tokio::sync::oneshot;
use windlet_node_member::node::{
    INPUTS_NEED_DISK, INPUTS_NOT_FETCHED, NODE_RESTARTED, NO_DISK, NO_DISK_ROOM, OUTPUT_LARGER, OUTPUT_LATE,
    OUTPUT_REFUSED, PROBE_DISK,
};
use windlet_node_member::Node;
use windlet_node_runtime::{ContainerId, Network, Runtime};

const DISK: u64 = 1 << 20;

struct Up {
    fake: FakePlatform,
    engine: Arc<windlet_node_runtime::Fake>,
    data: String,
    stop: Option<oneshot::Sender<()>>,
    running: tokio::task::JoinHandle<windlet_node_member::Ended>,
}

impl Up {
    async fn new() -> Self {
        Self::over(Arc::new(engine()), data_dir(), |_| {}).await
    }

    async fn tuned(tuning: windlet_node_member::Tuning) -> Self {
        let engine = Arc::new(engine());
        let runtime: Arc<dyn Runtime> = engine.clone();
        Self::tuned_over(engine, runtime, data_dir(), &[], |_| {}, tuning).await
    }

    async fn over(engine: Arc<windlet_node_runtime::Fake>, data: String, before: impl FnOnce(&FakePlatform)) -> Self {
        let runtime: Arc<dyn Runtime> = engine.clone();
        Self::through(engine, runtime, data, before).await
    }

    async fn through(
        engine: Arc<windlet_node_runtime::Fake>,
        runtime: Arc<dyn Runtime>,
        data: String,
        before: impl FnOnce(&FakePlatform),
    ) -> Self {
        Self::configured(engine, runtime, data, &[], before).await
    }

    async fn configured(
        engine: Arc<windlet_node_runtime::Fake>,
        runtime: Arc<dyn Runtime>,
        data: String,
        extra: &[(&str, &str)],
        before: impl FnOnce(&FakePlatform),
    ) -> Self {
        Self::tuned_over(engine, runtime, data, extra, before, quick()).await
    }

    async fn tuned_over(
        engine: Arc<windlet_node_runtime::Fake>,
        runtime: Arc<dyn Runtime>,
        data: String,
        extra: &[(&str, &str)],
        before: impl FnOnce(&FakePlatform),
        tuning: windlet_node_member::Tuning,
    ) -> Self {
        let fake = FakePlatform::start().await;
        before(&fake);
        let extra: Vec<(&str, String)> = extra
            .iter()
            .map(|(k, v)| (*k, v.replace("{door}", &fake.url)))
            .collect();
        let mut vars = vec![("WINDLET_NODE_MEMBER_DATA", data.as_str())];
        vars.extend(extra.iter().map(|(k, v)| (*k, v.as_str())));
        let node = Node::new(settings(&fake.url, &vars), Arc::new(card()), runtime, tuning)
            .await
            .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let running = tokio::spawn(node.run(async {
            let _ = stopped.await;
        }));
        Self {
            fake,
            engine,
            data,
            stop: Some(stop),
            running,
        }
    }

    fn of(&self, order: &str) -> Vec<Value> {
        self.fake
            .facts()
            .into_iter()
            .filter(|f| f["correlationid"] == order)
            .collect()
    }

    fn types_of(&self, order: &str) -> Vec<String> {
        self.of(order)
            .iter()
            .map(|f| f["type"].as_str().unwrap().to_string())
            .collect()
    }

    async fn until_told(&self, order: &str, r#type: &str) -> Value {
        assert!(
            eventually(|| self.types_of(order).iter().any(|t| t == r#type)).await,
            "no {type} for {order}; told {:?}",
            self.types_of(order)
        );
        self.of(order).into_iter().find(|f| f["type"] == r#type).unwrap()
    }

    async fn until_received(&self, r#type: &str) -> Value {
        assert!(
            eventually(|| !self.fake.received(r#type).is_empty()).await,
            "no {type} was sent"
        );
        self.fake.received(r#type)[0].data().clone()
    }

    async fn container(&self) -> ContainerId {
        assert!(
            eventually(|| !self.running_now().is_empty()).await,
            "no container started"
        );
        self.running_now().remove(0)
    }

    fn running_now(&self) -> Vec<ContainerId> {
        futures::executor::block_on(self.engine.running()).unwrap()
    }

    fn mount(&self, container: &ContainerId, at: &str) -> (PathBuf, bool) {
        let spec = self.engine.spec_of(container).unwrap();
        let mount = spec.mounts.iter().find(|m| m.container == at).unwrap();
        (PathBuf::from(&mount.host), mount.read_only)
    }

    async fn run(&self, order: &str, disk: u64) -> ContainerId {
        self.fake.tell(1, placed_with_disk(order, disk)).await;
        self.until_told(order, "JobStarted").await;
        self.container().await
    }

    fn recorded(&self) -> Vec<String> {
        recorded(&self.data)
    }

    async fn stop(mut self) {
        let _ = self.stop.take().unwrap().send(());
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.running).await;
    }
}

fn plain(build: impl FnOnce(&mut tar::Builder<Vec<u8>>)) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    build(&mut builder);
    builder.into_inner().unwrap()
}

fn gz(build: impl FnOnce(&mut tar::Builder<Vec<u8>>)) -> Vec<u8> {
    let tarred = plain(build);
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(&tarred).unwrap();
    encoder.finish().unwrap()
}

fn entry(builder: &mut tar::Builder<Vec<u8>>, name: &str, kind: tar::EntryType, link: Option<&str>, data: &[u8]) {
    let mut header = tar::Header::new_gnu();
    header.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
    if let Some(link) = link {
        header.as_old_mut().linkname[..link.len()].copy_from_slice(link.as_bytes());
    }
    header.set_entry_type(kind);
    header.set_size(data.len() as u64);
    header.set_mode(0o777);
    header.set_cksum();
    builder.append(&header, data).unwrap();
}

fn archive_files(archive: &[u8]) -> Vec<(String, Vec<u8>)> {
    assert!(!archive.starts_with(&[0x1f, 0x8b]), "the output is a plain tar");
    let mut found = Vec::new();
    for e in tar::Archive::new(archive).entries().unwrap() {
        let mut e = e.unwrap();
        let mut data = Vec::new();
        e.read_to_end(&mut data).unwrap();
        found.push((e.path().unwrap().to_string_lossy().to_string(), data));
    }
    found
}

fn noise(len: usize) -> Vec<u8> {
    let mut state = 0x9E3779B97F4A7C15u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

#[tokio::test]
async fn an_order_with_a_disk_runs_with_its_inputs_read_only_and_its_output_writable_on_the_disk_made_for_it() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    let spec = up.engine.spec_of(&container).unwrap();
    let disk = up.engine.disk_of("order-1");
    assert_eq!(spec.mounts.len(), 3);
    assert_eq!(up.mount(&container, "/input"), (disk.join("in"), true));
    assert_eq!(up.mount(&container, "/output"), (disk.join("out"), false));
    assert_eq!(up.mount(&container, "/work"), (disk.join("work"), false));
    assert!(spec.env.is_empty(), "the image's own HOME is left as the box sets it");
    assert!(disk.join("in").is_dir() && disk.join("out").is_dir());
    assert_eq!(
        up.engine.disk_room().unwrap().0,
        (1u64 << 40) - DISK,
        "the order's disk is made at the size its placement names"
    );
    assert_eq!(
        spec.confinement,
        windlet_node_runtime::Confinement {
            memory_bytes: spec.confinement.memory_bytes,
            ..windlet_node_runtime::Confinement::default()
        },
        "the same closed box as an order with no disk"
    );
    assert!(spec.ports.is_empty());
    let types = up.types_of("order-1");
    let at = |t: &str| types.iter().position(|x| x == t).unwrap();
    assert!(
        at("ImagePulled") < at("InputsFetched") && at("InputsFetched") < at("JobStarted"),
        "{types:?}"
    );
    let fetched = up.until_told("order-1", "InputsFetched").await;
    assert_eq!(fetched["data"]["objects"], 0);
    assert_eq!(fetched["data"]["bytes"], 0);
    assert!(fetched["data"]["seconds"].is_u64());
    assert_eq!(fetched["data"]["peer"], NODE);
    up.stop().await;
}

#[tokio::test]
async fn an_inputs_are_fetched_into_the_disk_by_their_keys_with_the_nodes_key_sent_to_the_platform_alone() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "data/train/a.csv", b"1,2\n3,4\n", false, None);
        fake.offer_input("order-1", "b.bin", &[7u8; 5000], false, None);
    })
    .await;
    let container = up.run("order-1", DISK).await;
    let (input, _) = up.mount(&container, "/input");
    assert_eq!(std::fs::read(input.join("data/train/a.csv")).unwrap(), b"1,2\n3,4\n");
    assert_eq!(std::fs::read(input.join("b.bin")).unwrap(), vec![7u8; 5000]);
    let fetched = up.until_told("order-1", "InputsFetched").await;
    assert_eq!(fetched["data"]["objects"], 2);
    assert_eq!(fetched["data"]["bytes"], 5008);
    assert_eq!(
        up.fake.inputs_asked(),
        vec![("order-1".to_string(), Some(KEY.to_string()))]
    );
    assert!(
        up.fake.store_keys().iter().all(Option::is_none),
        "the node's key never goes to the store"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_earlier_orders_archive_is_unpacked_into_its_directory_under_orders_while_it_streams() {
    let archive = gz(|b| {
        entry(b, "ckpt/", tar::EntryType::Directory, None, b"");
        entry(b, "ckpt/step-10.pt", tar::EntryType::Regular, None, b"weights");
    });
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-2", "orders/order-1/output.tar.gz", &archive, true, None)
    })
    .await;
    let container = up.run("order-2", DISK).await;
    let (input, read_only) = up.mount(&container, "/input");
    assert!(read_only);
    assert_eq!(
        std::fs::read(input.join("orders/order-1/ckpt/step-10.pt")).unwrap(),
        b"weights"
    );
    assert!(!input.join("orders/order-1/output.tar.gz").exists());
    let fetched = up.until_told("order-2", "InputsFetched").await;
    assert_eq!(fetched["data"]["bytes"], archive.len() as u64);
    up.stop().await;
}

#[tokio::test]
async fn an_earlier_orders_plain_tar_is_unpacked_as_its_gzipped_one_is() {
    let archive = plain(|b| entry(b, "losses.json", tar::EntryType::Regular, None, b"[1,2]"));
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-2", "orders/order-1/output.tar", &archive, true, None)
    })
    .await;
    let container = up.run("order-2", DISK).await;
    let (input, _) = up.mount(&container, "/input");
    assert_eq!(
        std::fs::read(input.join("orders/order-1/losses.json")).unwrap(),
        b"[1,2]"
    );
    assert!(!input.join("orders/order-1/output.tar").exists());
    up.stop().await;
}

async fn failed_before_start(up: &Up, order: &str, reason: &str) {
    let failed = up.until_told(order, "JobFailed").await;
    let told = failed["data"]["reason"].as_str().unwrap_or_default();
    assert!(told == reason || told.starts_with(&format!("{reason}: ")), "{told}");
    let types = up.types_of(order);
    assert!(
        !types.iter().any(|t| t == "JobStarted" || t == "InputsFetched"),
        "{types:?}"
    );
    assert!(up.running_now().is_empty());
    assert!(
        eventually(|| !up.engine.disk_of(order).exists()).await,
        "the order's disk is removed"
    );
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(up.fake.received("BeginJobOutput").is_empty());
}

#[tokio::test]
async fn an_input_whose_size_is_not_the_one_the_order_recorded_fails_the_order_before_it_starts() {
    for recorded in [2u64, 1004] {
        let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
            fake.offer_input("order-1", "a.csv", b"1,2\n", false, Some(recorded))
        })
        .await;
        up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
        failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
        up.stop().await;
    }
}

#[tokio::test]
async fn an_input_whose_url_the_store_refuses_is_fetched_with_a_new_one_and_the_ones_fetched_stay() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "first.bin", &[1u8; 4000], false, None);
        fake.offer_input("order-1", "second.bin", &[2u8; 5000], false, None);
        fake.offer_input("order-1", "third.bin", &[3u8; 6000], false, None);
        fake.refuse_gets("second.bin", 1);
        fake.refuse_gets("third.bin", 1);
    })
    .await;
    let container = up.run("order-1", DISK).await;
    let (input, _) = up.mount(&container, "/input");
    assert_eq!(std::fs::read(input.join("first.bin")).unwrap(), vec![1u8; 4000]);
    assert_eq!(std::fs::read(input.join("second.bin")).unwrap(), vec![2u8; 5000]);
    assert_eq!(std::fs::read(input.join("third.bin")).unwrap(), vec![3u8; 6000]);
    let fetched = up.until_told("order-1", "InputsFetched").await;
    assert_eq!(fetched["data"]["objects"], 3);
    assert_eq!(fetched["data"]["bytes"], 15000);
    assert_eq!(up.fake.inputs_asked().len(), 3, "once to start, once for each refusal");
    up.stop().await;
}

#[tokio::test]
async fn inputs_being_fetched_are_told_with_the_readings_naming_no_object_and_not_after() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "first.bin", &[1u8; 4000], false, None);
        fake.offer_input("order-1", "second.bin", &[2u8; 5000], false, None);
        fake.hold_gets("second.bin");
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    let told_at_one = || {
        up.fake
            .received("ReportReadings")
            .iter()
            .filter_map(|r| r.data()["Fetching"].as_array().cloned())
            .find(|f| f[0]["ObjectsFetched"] == 1)
    };
    assert!(eventually(|| told_at_one().is_some()).await);
    let told = told_at_one().unwrap();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0]["Order"], "order-1");
    assert_eq!(told[0]["Objects"], 2);
    assert_eq!(told[0]["Bytes"], 4000);
    assert_eq!(told[0]["TotalBytes"], 9000);
    assert!(!told[0].to_string().contains("first.bin"));
    up.fake.release_gets();
    up.until_told("order-1", "InputsFetched").await;
    let reported = up.fake.received("ReportReadings").len();
    assert!(eventually(|| up.fake.received("ReportReadings").len() > reported + 1).await);
    let last = up.fake.received("ReportReadings").last().unwrap().data().clone();
    assert!(last.get("Fetching").is_none(), "{last}");
    up.stop().await;
}

#[tokio::test]
async fn an_input_refused_again_with_a_new_url_fails_the_order_before_it_starts() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "a.csv", b"1,2\n", false, None);
        fake.refuse_gets("a.csv", 2);
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
    assert_eq!(
        up.fake.inputs_asked().len(),
        2,
        "one new url, not one for every refusal"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_input_in_the_teams_container_is_read_with_the_nodes_own_read_only_signature() {
    let up = up_with_store_then(
        "azure-blob:{door}/teamacct/runs",
        "teamacct",
        AZURE_ACCOUNT_KEY,
        |fake| {
            let store = format!("azure-blob:{}/teamacct/runs", fake.url);
            fake.offer_own_input(
                "order-1",
                &store,
                "data/train.csv",
                "data/train.csv",
                b"1,2\n3,4\n",
                false,
            );
        },
    )
    .await;
    let container = up.run("order-1", DISK).await;
    let (input, read_only) = up.mount(&container, "/input");
    assert!(read_only);
    assert_eq!(std::fs::read(input.join("data/train.csv")).unwrap(), b"1,2\n3,4\n");
    let fetched = up.until_told("order-1", "InputsFetched").await;
    assert_eq!(fetched["data"]["bytes"], 8);
    assert_eq!(up.fake.own_log(), vec!["read:data/train.csv".to_string()]);
    assert!(
        up.fake.own_queries().iter().all(|q| q.contains("&sp=r&")),
        "{:?}",
        up.fake.own_queries()
    );
    up.stop().await;
}

#[tokio::test]
async fn an_earlier_orders_archive_in_the_teams_bucket_is_read_with_the_nodes_own_signature_and_unpacked() {
    let archive = gz(|b| {
        entry(b, "ckpt/", tar::EntryType::Directory, None, b"");
        entry(b, "ckpt/step-10.pt", tar::EntryType::Regular, None, b"weights");
    });
    let up = up_with_store_then("s3:{door}/team/runs", "AKIDTEAM", "team-secret-never-sent", |fake| {
        let store = format!("s3:{}/team/runs", fake.url);
        fake.offer_own_input(
            "order-2",
            &store,
            "orders/order-1/output.tar.gz",
            "runs/orders/order-1/output.tar.gz",
            &archive,
            true,
        );
    })
    .await;
    let container = up.run("order-2", DISK).await;
    let (input, _) = up.mount(&container, "/input");
    assert_eq!(
        std::fs::read(input.join("orders/order-1/ckpt/step-10.pt")).unwrap(),
        b"weights"
    );
    assert_eq!(
        up.fake.own_log(),
        vec!["read:runs/orders/order-1/output.tar.gz".to_string()]
    );
    assert!(
        up.fake.store_keys().iter().all(Option::is_none),
        "the node's key never goes to the store"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_input_in_a_store_the_node_holds_no_key_for_fails_the_order_before_any_input_is_read() {
    let up = up_with_store_then(
        "azure-blob:{door}/teamacct/runs",
        "teamacct",
        AZURE_ACCOUNT_KEY,
        |fake| {
            fake.offer_input("order-1", "first.csv", b"1,2\\n", false, None);
            let other = format!("azure-blob:{}/otheracct/runs", fake.url);
            fake.offer_own_input("order-1", &other, "a.csv", "a.csv", b"1,2\\n", false);
        },
    )
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(
        failed["data"]["reason"],
        "its inputs were not fetched: input 2 of 2: the node holds no key for the store its door named for it"
    );
    assert!(up.fake.own_log().is_empty(), "nothing read in the store");
    assert!(up.fake.store_keys().is_empty(), "nor the input before it");
    up.stop().await;
}

#[tokio::test]
async fn inputs_whose_size_the_door_does_not_know_are_told_with_no_total() {
    let up = up_with_store_then(
        "azure-blob:{door}/teamacct/runs",
        "teamacct",
        AZURE_ACCOUNT_KEY,
        |fake| {
            fake.offer_input("order-1", "first.bin", &[1u8; 4000], false, None);
            fake.offer_input("order-1", "second.bin", &[2u8; 5000], false, None);
            let store = format!("azure-blob:{}/teamacct/runs", fake.url);
            fake.offer_own_input("order-1", &store, "third.csv", "third.csv", b"1,2\n", false);
            fake.hold_gets("second.bin");
        },
    )
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    let told_at_one = || {
        up.fake
            .received("ReportReadings")
            .iter()
            .filter_map(|r| r.data()["Fetching"].as_array().cloned())
            .find(|f| f[0]["ObjectsFetched"] == 1)
    };
    assert!(eventually(|| told_at_one().is_some()).await);
    let told = told_at_one().unwrap();
    assert_eq!(told[0]["Objects"], 3);
    assert_eq!(told[0]["Bytes"], 4000);
    assert!(
        told[0].get("TotalBytes").is_some_and(|v| v.is_null()),
        "one input's size is not known, so there is no total, never the sum of the others: {}",
        told[0]
    );
    up.fake.release_gets();
    up.until_told("order-1", "InputsFetched").await;
    up.stop().await;
}

#[tokio::test]
async fn a_store_input_the_store_refuses_fails_naming_the_teams_key_and_is_not_asked_again_of_the_door() {
    let up = up_with_store_then(
        "azure-blob:{door}/teamacct/runs",
        "teamacct",
        AZURE_ACCOUNT_KEY,
        |fake| {
            let store = format!("azure-blob:{}/teamacct/runs", fake.url);
            fake.offer_own_input("order-1", &store, "a.csv", "a.csv", b"1,2\\n", false);
            fake.refuse_own_reads();
        },
    )
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(
        failed["data"]["reason"],
        "its inputs were not fetched: input 1 of 1 (in the team's own store): the team's own store refused the node's signed read: check that the node's store key may read under the store's prefix, and the machine's clock"
    );
    assert_eq!(
        up.fake.inputs_asked().len(),
        1,
        "the door signed nothing, so it is not asked again"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_input_the_store_no_longer_has_fails_the_order_before_it_starts() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "a.csv", b"1,2\n", false, None);
        fake.forget_object("a.csv");
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
    assert_eq!(up.fake.inputs_asked().len(), 1, "only a refusal asks for new urls");
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(
        failed["data"]["reason"],
        "its inputs were not fetched: input 1 of 1 (4 bytes): the store no longer has it: check get-storage and order it again with what is there"
    );
    up.stop().await;
}

#[tokio::test]
async fn an_archive_with_a_parent_an_absolute_path_a_link_or_a_device_fails_the_order_and_writes_nothing_outside() {
    let hostile: Vec<Vec<u8>> = vec![
        gz(|b| entry(b, "../escape", tar::EntryType::Regular, None, b"x")),
        gz(|b| {
            entry(
                b,
                "/tmp/windlet-node-member-escape",
                tar::EntryType::Regular,
                None,
                b"x",
            )
        }),
        gz(|b| entry(b, "l", tar::EntryType::Symlink, Some("/etc"), b"")),
        gz(|b| entry(b, "n", tar::EntryType::Char, None, b"")),
    ];
    for archive in hostile {
        let data = data_dir();
        let up = Up::over(Arc::new(engine()), data.clone(), |fake| {
            fake.offer_input("order-1", "orders/order-0/output.tar.gz", &archive, true, None)
        })
        .await;
        up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
        failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
        assert!(!std::path::Path::new("/tmp/windlet-node-member-escape").exists());
        assert!(!up.engine.disk_of("order-1").join("escape").exists());
        up.stop().await;
    }
}

#[tokio::test]
async fn inputs_larger_than_the_disk_or_a_disk_larger_than_the_free_room_fail_the_order_before_it_starts() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.offer_input("order-1", "big", &[1u8; 2048], false, None)
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", 1024)).await;
    failed_before_start(&up, "order-1", INPUTS_NEED_DISK).await;
    up.stop().await;

    let engine = Arc::new(engine());
    engine.set_disk_room(DISK - 1);
    let up = Up::over(engine, data_dir(), |_| {}).await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", NO_DISK_ROOM).await;
    up.stop().await;
}

#[tokio::test]
async fn an_engine_that_makes_no_disk_fails_an_order_that_names_one_and_one_that_names_none_still_runs() {
    let engine = Arc::new(engine());
    engine.makes_no_disks(true);
    let up = Up::over(engine, data_dir(), |_| {}).await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", NO_DISK).await;
    up.fake
        .tell(2, placed("order-2", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-2", "JobStarted").await;
    let container = up.container().await;
    assert!(up.engine.spec_of(&container).unwrap().mounts.is_empty());
    up.stop().await;
}

#[tokio::test]
async fn the_platform_that_cannot_give_the_inputs_yet_is_asked_again_and_one_that_refuses_them_fails_the_order() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.answer_next("get-job-inputs", 503, "later");
        fake.offer_input("order-1", "a.csv", b"1", false, None);
    })
    .await;
    up.run("order-1", DISK).await;
    assert_eq!(up.fake.inputs_asked().len(), 2);
    up.stop().await;

    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.answer_next("get-job-inputs", 404, r#"{"error":{"code":"ORDER_NOT_FOUND"}}"#)
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", INPUTS_NOT_FETCHED).await;
    assert_eq!(up.fake.inputs_asked().len(), 1);
    up.stop().await;
}

#[tokio::test]
async fn an_order_stopped_before_it_starts_has_no_output_and_its_disk_is_removed() {
    let up = Up::over(Arc::new(engine()), data_dir(), |fake| {
        fake.answer_next("get-job-inputs", 503, "later");
        fake.answer_next("get-job-inputs", 503, "later");
        fake.answer_next("get-job-inputs", 503, "later");
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    assert!(eventually(|| !up.fake.inputs_asked().is_empty()).await);
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "order": "order-1", "peer": NODE, "reason": "stop-job" }),
            ),
        )
        .await;
    up.until_told("order-1", "JobStopped").await;
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    assert!(up.fake.received("BeginJobOutput").is_empty());
    assert!(eventually(|| up.recorded().is_empty()).await);
    up.stop().await;
}

fn write_output(up: &Up, container: &ContainerId, files: &[(&str, &[u8])]) {
    let (output, read_only) = up.mount(container, "/output");
    assert!(!read_only);
    for (name, data) in files {
        let path = output.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, data).unwrap();
    }
}

#[tokio::test]
async fn after_the_exit_the_regular_files_of_the_output_are_packed_uploaded_and_completed_with_their_listing() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights"), ("logs/run.txt", b"ok")]);
    let (output, _) = up.mount(&container, "/output");
    std::os::unix::fs::symlink("/etc/passwd", output.join("link")).unwrap();
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(up.fake.received("BeginJobOutput").len(), 1);
    assert_eq!(up.fake.received("BeginJobOutput")[0].data()["Order"], "order-1");
    assert_eq!(up.fake.received("BeginJobOutput")[0].data()["Archive"], "output.tar");
    assert_eq!(up.fake.received("BeginJobOutput")[0].key.as_deref(), Some(KEY));
    assert_eq!(complete["Order"], "order-1");
    assert_eq!(complete["Parts"], json!([{ "Number": 1, "ETag": "\"etag-1\"" }]));
    assert_eq!(
        complete["Files"],
        json!([
            { "Path": "model.bin", "Bytes": 7, "Offset": 512 },
            { "Path": "logs/run.txt", "Bytes": 2, "Offset": 1536 }
        ])
    );
    let uploaded = up.fake.uploaded();
    assert_eq!(
        (&uploaded[512..519], &uploaded[1536..1538]),
        (&b"weights"[..], &b"ok"[..])
    );
    assert_eq!(complete["FilesTruncated"], false);
    assert!(complete["Seconds"].is_u64());
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![
            ("model.bin".to_string(), b"weights".to_vec()),
            ("logs/run.txt".to_string(), b"ok".to_vec())
        ]
    );
    assert!(up.fake.received("FailJobOutput").is_empty());
    assert!(
        up.fake.store_keys().iter().all(Option::is_none),
        "the node's key never goes to the store"
    );
    assert!(
        eventually(|| up.recorded().is_empty()).await,
        "the record goes once the output is stored"
    );
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    up.stop().await;
}

async fn up_with_own_store(store: &str) -> Up {
    up_with_store(store, "AKIDTEAM", "team-secret-never-sent").await
}

const AZURE_ACCOUNT_KEY: &str = "dGVhbS1hY2NvdW50LWtleS1uZXZlci1zZW50";

async fn up_with_azure_store() -> Up {
    up_with_store("azure-blob:{door}/teamacct/runs", "teamacct", AZURE_ACCOUNT_KEY).await
}

async fn up_with_store(store: &str, key_id: &str, key: &str) -> Up {
    up_with_store_then(store, key_id, key, |_| {}).await
}

async fn up_with_store_then(store: &str, key_id: &str, key: &str, before: impl FnOnce(&FakePlatform)) -> Up {
    let engine = Arc::new(engine());
    let runtime: Arc<dyn Runtime> = engine.clone();
    Up::configured(
        engine,
        runtime,
        data_dir(),
        &[
            ("WINDLET_NODE_MEMBER_STORE", store),
            ("WINDLET_NODE_MEMBER_STORE_KEY_ID", key_id),
            ("WINDLET_NODE_MEMBER_STORE_KEY", key),
        ],
        before,
    )
    .await
}

#[tokio::test]
async fn an_output_the_door_sends_to_the_teams_azure_container_is_written_as_blocks_and_committed_by_the_node() {
    let up = up_with_azure_store().await;
    up.fake.answer_outputs_in_own_store(
        &format!("azure-blob:{}/teamacct/runs", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_part_bytes(4096);
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", &noise(10_000))]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Store"], "own");
    let log = up.fake.own_log();
    assert!(
        log.iter().all(|l| !l.starts_with("open") && !l.starts_with("abort")),
        "{log:?}"
    );
    assert_eq!(
        log.last().map(String::as_str),
        Some("commit:runs/orders/order-1/output.tar"),
        "{log:?}"
    );
    let sizes = up.fake.own_part_sizes();
    assert!(
        sizes.len() >= 3 && sizes[..sizes.len() - 1].iter().all(|s| *s == 4096),
        "{sizes:?}"
    );
    let archive: Vec<u8> = up.fake.own_archive();
    assert_eq!(complete["Bytes"], archive.len() as u64);
    assert_eq!(
        complete["Sha256"],
        windlet_node_member::own_store::hex(&<sha2::Sha256 as sha2::Digest>::digest(&archive))
    );
    assert!(up
        .fake
        .own_queries()
        .iter()
        .all(|q| q.contains("sig=") && !q.contains(AZURE_ACCOUNT_KEY)));
    up.stop().await;
}

#[tokio::test]
async fn a_block_the_teams_azure_container_keeps_refusing_fails_the_output_and_nothing_is_committed_or_aborted() {
    let up = up_with_azure_store().await;
    up.fake.answer_outputs_in_own_store(
        &format!("azure-blob:{}/teamacct/runs", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.fail_own_puts(100);
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert_eq!(up.fake.own_log(), vec!["refused".to_string(); 3]);
    up.stop().await;
}

#[tokio::test]
async fn a_block_list_the_teams_azure_container_refuses_fails_the_output_and_nothing_is_aborted() {
    let up = up_with_azure_store().await;
    up.fake.answer_outputs_in_own_store(
        &format!("azure-blob:{}/teamacct/runs", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.refuse_own_commit();
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert_eq!(
        up.fake.own_log(),
        vec![
            "block:1".to_string(),
            "commit refused:runs/orders/order-1/output.tar".to_string()
        ]
    );
    up.stop().await;
}

#[tokio::test]
async fn an_upload_to_the_teams_azure_container_past_its_window_is_late_and_nothing_is_aborted() {
    let up = up_with_azure_store().await;
    up.fake.answer_outputs_in_own_store(
        &format!("azure-blob:{}/teamacct/runs", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_output_seconds(1);
    up.fake.delay_own_completion(Duration::from_secs(4));
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LATE);
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        up.fake
            .own_log()
            .iter()
            .all(|l| l.starts_with("block:") || l.starts_with("commit:")),
        "{:?}",
        up.fake.own_log()
    );
    up.stop().await;
}

#[tokio::test]
async fn an_output_the_door_sends_to_another_azure_container_or_account_fails_and_nothing_is_written() {
    for (store, key) in [
        ("azure-blob:{}/teamacct/other/team", "team/orders/order-1/output.tar"),
        ("azure-blob:{}/otheracct/runs/team", "team/orders/order-1/output.tar"),
        (
            "s3:{}/teamacct/runs/team?region=us-east-1",
            "team/orders/order-1/output.tar",
        ),
        (
            "azure-blob:{}/teamacct/runs/team",
            "elsewhere/orders/order-1/output.tar",
        ),
    ] {
        let up = up_with_store("azure-blob:{door}/teamacct/runs/team", "teamacct", AZURE_ACCOUNT_KEY).await;
        up.fake
            .answer_outputs_in_own_store(&store.replace("{}", &up.fake.url), key);
        let container = up.run("order-1", DISK).await;
        write_output(&up, &container, &[("model.bin", b"weights")]);
        up.engine.exit(&container, 0, "").unwrap();
        let failed = up.until_received("FailJobOutput").await;
        assert_eq!(
            failed["Reason"], "the node holds no key for the store its door named for the output",
            "{store} {key}"
        );
        assert!(up.fake.own_log().is_empty(), "{store} {key}");
        up.stop().await;
    }
}

#[tokio::test]
async fn an_output_the_door_sends_to_the_teams_own_store_is_written_there_by_the_node_and_told_with_its_size_and_hash()
{
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Store"], "own");
    assert!(complete.get("Parts").is_none(), "{complete}");
    let written = up.fake.own_uploaded();
    assert_eq!(complete["Bytes"], written.len() as u64);
    assert_eq!(
        complete["Sha256"],
        windlet_node_member::own_store::hex(&<sha2::Sha256 as sha2::Digest>::digest(&written))
    );
    assert_eq!(
        complete["Files"],
        json!([{ "Path": "model.bin", "Bytes": 7, "Offset": 512 }])
    );
    assert_eq!(
        archive_files(&written),
        vec![("model.bin".to_string(), b"weights".to_vec())]
    );
    assert_eq!(
        up.fake.own_log(),
        vec![
            "open:runs/orders/order-1/output.tar".to_string(),
            "put:1".to_string(),
            "complete:runs/orders/order-1/output.tar".to_string()
        ]
    );
    assert!(up.fake.own_completed().unwrap().contains("<ETag>\"own-1\"</ETag>"));
    assert!(up.fake.store_log().is_empty(), "nothing goes to the door's storage");
    assert!(up
        .fake
        .own_queries()
        .iter()
        .all(|q| q.contains("AKIDTEAM") && !q.contains("team-secret-never-sent")));
    assert!(
        up.fake.store_keys().iter().all(Option::is_none),
        "the node's key never goes to the store"
    );
    assert!(
        !serde_json::to_string(&up.fake.received("CompleteJobOutput")[0].envelope)
            .unwrap()
            .contains("team-secret-never-sent")
    );
    assert!(up.fake.received("FailJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn parts_to_the_teams_store_are_at_least_five_mib_whatever_the_door_answers() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_part_bytes(1024);
    let container = up.run("order-1", 16 << 20).await;
    write_output(&up, &container, &[("model.bin", &noise(6 << 20))]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    let sizes = up.fake.own_part_sizes();
    assert_eq!(sizes.len(), 2, "{sizes:?}");
    assert_eq!(sizes[0], 5 << 20);
    assert_eq!(complete["Bytes"], sizes.iter().sum::<usize>() as u64);
    up.stop().await;
}

#[tokio::test]
async fn a_completion_the_teams_store_answers_slower_than_a_stall_is_still_taken_within_the_window() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.delay_own_completion(Duration::from_secs(4));
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Store"], "own");
    assert!(up.fake.received("FailJobOutput").is_empty());
    assert!(!up.fake.own_log().iter().any(|l| l.starts_with("abort:")));
    up.stop().await;
}

#[tokio::test]
async fn an_upload_the_teams_store_opens_after_the_window_ended_is_aborted_and_the_output_late() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_output_seconds(1);
    up.fake.delay_own_open(Duration::from_millis(1800));
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LATE);
    assert_eq!(
        up.fake.own_log(),
        vec![
            "open:runs/orders/order-1/output.tar".to_string(),
            "abort:runs/orders/order-1/output.tar".to_string()
        ]
    );
    up.stop().await;
}

#[tokio::test]
async fn an_open_the_teams_store_does_not_answer_before_the_window_ends_is_late_and_nothing_is_aborted() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_output_seconds(1);
    up.fake.delay_own_open(Duration::from_secs(4));
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LATE);
    assert!(
        !up.fake.own_log().iter().any(|l| l.starts_with("abort")),
        "{:?}",
        up.fake.own_log()
    );
    up.stop().await;
}

#[tokio::test]
async fn a_completion_the_teams_store_cuts_short_is_not_taken_and_the_upload_is_aborted() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.cut_own_completion();
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert_eq!(
        up.fake.own_log().last().map(String::as_str),
        Some("abort:runs/orders/order-1/output.tar")
    );
    up.stop().await;
}

#[tokio::test]
async fn an_abort_the_teams_store_never_answers_does_not_hold_up_the_failure() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.fail_own_puts(100);
    up.fake.hang_own_aborts();
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert_eq!(up.fake.own_log().last().map(String::as_str), Some("abort hung"));
    up.stop().await;
}

#[tokio::test]
async fn a_part_the_teams_store_keeps_refusing_fails_the_output_and_its_upload_is_aborted() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.fail_own_puts(100);
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert_eq!(
        up.fake.own_log(),
        vec![
            "open:runs/orders/order-1/output.tar".to_string(),
            "refused".to_string(),
            "refused".to_string(),
            "refused".to_string(),
            "abort:runs/orders/order-1/output.tar".to_string()
        ]
    );
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn an_upload_to_the_teams_store_past_its_window_is_aborted_and_the_output_late() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/runs?region=us-east-1", up.fake.url),
        "runs/orders/order-1/output.tar",
    );
    up.fake.set_output_seconds(5);
    up.fake.hang_own_puts();
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LATE);
    assert!(
        eventually(|| up.fake.own_log().last().map(String::as_str) == Some("abort:runs/orders/order-1/output.tar"))
            .await,
        "{:?}",
        up.fake.own_log()
    );
    up.stop().await;
}

#[tokio::test]
async fn an_output_the_door_sends_to_a_store_the_node_holds_no_key_for_fails_and_nothing_is_written() {
    let up = up_with_own_store("s3:{door}/team/runs").await;
    up.fake.answer_outputs_in_own_store(
        &format!("s3:{}/team/other?region=us-east-1", up.fake.url),
        "other/orders/order-1/output.tar",
    );
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(
        failed["Reason"],
        "the node holds no key for the store its door named for the output"
    );
    assert!(up.fake.own_log().is_empty());
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn the_archive_is_streamed_part_by_part_and_each_parts_url_is_asked_only_when_the_part_is_due() {
    let up = Up::new().await;
    up.fake.set_part_bytes(1024);
    let container = up.run("order-1", DISK).await;
    let data = noise(5000);
    write_output(&up, &container, &[("noise.bin", &data)]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    let parts = up.fake.parts();
    assert!(parts.len() >= 5, "{} parts", parts.len());
    assert!(parts[..parts.len() - 1].iter().all(|p| p.len() == 1024));
    let log = up.fake.store_log();
    let expected: Vec<String> = (1..=parts.len())
        .flat_map(|n| [format!("url:{n}"), format!("put:{n}")])
        .collect();
    assert_eq!(log, expected, "one url at a time, each used before the next is asked");
    assert_eq!(complete["Parts"].as_array().unwrap().len(), parts.len());
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("noise.bin".to_string(), data)]
    );
    up.stop().await;
}

#[tokio::test]
async fn an_empty_output_is_stored_as_an_empty_archive() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Files"], json!([]));
    assert_eq!(complete["FilesTruncated"], false);
    assert!(archive_files(&up.fake.uploaded()).is_empty());
    assert!(!up.fake.uploaded().is_empty(), "a valid empty archive, not no bytes");
    up.stop().await;
}

#[tokio::test]
async fn the_listing_holds_a_thousand_files_at_most_and_says_when_it_is_cut() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    let (output, _) = up.mount(&container, "/output");
    for i in 0..1001 {
        std::fs::write(output.join(format!("f{i:04}")), b"x").unwrap();
    }
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Files"].as_array().unwrap().len(), 1000);
    assert_eq!(complete["FilesTruncated"], true);
    assert_eq!(
        archive_files(&up.fake.uploaded()).len(),
        1001,
        "every file is in the archive"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_job_that_fails_on_a_node_that_lives_says_its_output_follows_and_stores_it() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("model.bin", b"weights")]);
    up.engine.fail(&container, "boom").unwrap();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["output_follows"], true);
    up.until_received("CompleteJobOutput").await;
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("model.bin".to_string(), b"weights".to_vec())]
    );
    up.stop().await;
}

#[tokio::test]
async fn a_job_out_of_host_memory_has_its_output_stored() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("ckpt.pt", b"last")]);
    up.engine.out_of_memory(&container).unwrap();
    up.until_told("order-1", "JobFailed").await;
    up.until_received("CompleteJobOutput").await;
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("ckpt.pt".to_string(), b"last".to_vec())]
    );
    up.stop().await;
}

#[tokio::test]
async fn an_order_with_no_disk_that_fails_says_nothing_of_an_output() {
    let up = Up::new().await;
    up.fake
        .tell(1, placed("order-1", NODE, DEVICE, "ghcr.io/example/train:1", &[]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let container = up.container().await;
    up.engine.fail(&container, "boom").unwrap();
    let failed = up.until_told("order-1", "JobFailed").await;
    assert!(failed["data"].get("output_follows").is_none());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(up.fake.received("BeginJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn an_order_stopped_by_the_platform_after_it_started_has_its_output_stored() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("ckpt.pt", b"last checkpoint")]);
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "order": "order-1", "peer": NODE, "reason": "past its deadline_seconds" }),
            ),
        )
        .await;
    up.until_told("order-1", "JobStopped").await;
    up.until_received("CompleteJobOutput").await;
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("ckpt.pt".to_string(), b"last checkpoint".to_vec())]
    );
    up.stop().await;
}

#[tokio::test]
async fn an_order_the_platform_ended_finished_while_the_node_still_ran_it_has_its_output_stored() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.fake
        .tell(
            2,
            platform_event("JobStopped", "order-1", json!({ "job": "order-1", "order": "order-1" })),
        )
        .await;
    up.until_received("CompleteJobOutput").await;
    up.stop().await;
}

#[tokio::test]
async fn a_store_that_refuses_a_part_fails_the_output_with_its_reason_and_the_runs_end_stands() {
    let up = Up::new().await;
    up.fake.fail_puts(100);
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Order"], "order-1");
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert!(up.types_of("order-1").contains(&"JobFinished".to_string()));
    assert!(!up.types_of("order-1").contains(&"JobFailed".to_string()));
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    up.stop().await;
}

#[tokio::test]
async fn an_output_whose_archive_passes_the_orders_disk_fails_as_larger_than_its_disk() {
    let up = Up::new().await;
    up.fake.set_part_bytes(1024);
    let container = up.run("order-1", 4096).await;
    write_output(&up, &container, &[("noise.bin", &noise(20_000))]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LARGER);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert!(up.fake.parts().len() <= 5, "nothing past the disk's size is sent");
    up.stop().await;
}

#[tokio::test]
async fn an_upload_that_outlasts_storage_output_seconds_fails_and_its_record_is_kept_until_then() {
    let up = Up::new().await;
    up.fake.set_output_seconds(5);
    up.fake.hang_puts();
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    assert!(eventually(|| !up.fake.received("BeginJobOutput").is_empty()).await);
    assert!(
        eventually(|| up.recorded() == vec!["order-1.json".to_string()]
            && std::fs::read_to_string(runs_dir(&up.data).join("order-1.json"))
                .ok()
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .is_some_and(|kept| kept["uploading_since"].is_u64()))
        .await,
        "kept while it uploads"
    );
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_LATE);
    assert!(eventually(|| up.recorded().is_empty()).await);
    up.stop().await;
}

#[tokio::test]
async fn an_upload_a_restart_found_is_begun_again_from_the_disk_and_its_end_fact_told_again() {
    let data = data_dir();
    let engine = Arc::new(engine());
    let disk = engine.make_disk("order-1", DISK).await.unwrap();
    std::fs::create_dir_all(disk.join("out")).unwrap();
    std::fs::write(disk.join("out/ckpt.pt"), b"checkpoint").unwrap();
    let end = json!({
        "specversion": "1.0", "id": "end-fact-1", "source": format!("windlet-node-member/{NODE}"), "type": "JobFinished",
        "correlationid": "order-1", "data": { "job": "order-1", "order": "order-1", "peer": NODE, "exit_code": 0 }
    });
    record_with(
        &data,
        "order-1",
        json!({ "disk_bytes": DISK, "uploading_since": unix_now(), "end_fact": end }),
    );
    let up = Up::over(engine.clone(), data, |_| {}).await;
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(
        complete["Files"],
        json!([{ "Path": "ckpt.pt", "Bytes": 10, "Offset": 512 }])
    );
    assert_eq!(up.fake.received("BeginJobOutput").len(), 1);
    assert_eq!(up.of("order-1")[0]["id"], "end-fact-1");
    assert!(
        !up.types_of("order-1").contains(&"JobFailed".to_string()),
        "a run that was uploading is not failed as restarted"
    );
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(eventually(|| !engine.disk_of("order-1").exists()).await);
    up.stop().await;
}

#[tokio::test]
async fn an_upload_a_restart_finds_past_its_window_is_left_to_the_platform_and_its_disk_removed() {
    let data = data_dir();
    let engine = Arc::new(engine());
    let disk = engine.make_disk("order-1", DISK).await.unwrap();
    std::fs::create_dir_all(disk.join("out")).unwrap();
    record_with(
        &data,
        "order-1",
        json!({ "disk_bytes": DISK, "uploading_since": unix_now() - 8000 }),
    );
    let up = Up::over(engine.clone(), data, |_| {}).await;
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(eventually(|| !engine.disk_of("order-1").exists()).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(up.fake.received("BeginJobOutput").is_empty());
    assert!(up.of("order-1").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_run_a_restart_found_still_fetching_ends_job_failed_as_restarted_and_its_disk_is_removed() {
    let data = data_dir();
    let engine = Arc::new(engine());
    engine.make_disk("order-1", DISK).await.unwrap();
    record_with(&data, "order-1", json!({ "disk_bytes": DISK }));
    let up = Up::over(engine.clone(), data, |_| {}).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], NODE_RESTARTED);
    assert!(eventually(|| !engine.disk_of("order-1").exists()).await);
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(up.fake.received("BeginJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_disk_of_an_order_the_node_no_longer_runs_is_removed_at_start_and_one_it_still_holds_is_kept() {
    let data = data_dir();
    let engine = Arc::new(engine());
    engine.make_disk("stray", DISK).await.unwrap();
    engine.make_disk("order-1", DISK).await.unwrap();
    record_with(
        &data,
        "order-1",
        json!({ "disk_bytes": DISK, "uploading_since": unix_now() }),
    );
    let up = Up::over(engine.clone(), data, |fake| fake.hang_puts()).await;
    assert!(eventually(|| !engine.disk_of("stray").exists()).await);
    assert!(engine.disk_of("order-1").exists());
    up.stop().await;
    assert!(
        engine.disk_of("order-1").exists(),
        "a node stopped mid-upload leaves the disk for its next start"
    );
}

#[tokio::test]
async fn what_a_job_left_is_released_to_the_peer_before_it_is_packed_and_opened_to_it() {
    let engine = Arc::new(engine());
    engine.holds_outputs(true);
    let up = Up::over(engine.clone(), data_dir(), |_| {}).await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("sealed.bin", b"0600 data")]);
    let (output, _) = up.mount(&container, "/output");
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(output.join("sealed.bin"), std::fs::Permissions::from_mode(0o000)).unwrap();
    up.engine.exit(&container, 0, "").unwrap();
    up.until_received("CompleteJobOutput").await;
    assert_eq!(engine.released(), vec!["order-1".to_string()]);
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("sealed.bin".to_string(), b"0600 data".to_vec())],
        "a file the job left unreadable is packed too"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_release_the_helper_does_not_answer_fails_the_output_and_stores_nothing() {
    let engine = Arc::new(engine());
    engine.break_next_release("the helper is gone");
    let up = Up::over(engine.clone(), data_dir(), |_| {}).await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_disk_past_the_helpers_largest_or_its_most_disks_is_refused_before_anything_is_fetched() {
    let small = Arc::new(engine());
    small.set_most_disk_bytes(Some(DISK - 1));
    let up = Up::over(small, data_dir(), |_| {}).await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", NO_DISK).await;
    assert!(up.fake.inputs_asked().is_empty());
    up.stop().await;

    let data = data_dir();
    let full = Arc::new(engine());
    full.make_disk("order-held", DISK).await.unwrap();
    record_with(
        &data,
        "order-held",
        json!({ "disk_bytes": DISK, "uploading_since": unix_now() }),
    );
    full.set_most_disks(Some(1));
    let up = Up::over(full, data, |fake| fake.hang_puts()).await;
    assert!(eventually(|| !up.fake.received("BeginJobOutput").is_empty()).await);
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], NO_DISK);
    assert!(!up.types_of("order-1").contains(&"JobStarted".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn a_listing_leaves_out_a_path_past_256_bytes_and_says_the_listing_is_cut_while_the_archive_keeps_it() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    let long = "d".repeat(100);
    let deep = format!("{long}/{long}/{long}");
    write_output(
        &up,
        &container,
        &[("short.txt", b"s"), (&format!("{deep}/f.txt"), b"l")],
    );
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(
        complete["Files"],
        json!([{ "Path": "short.txt", "Bytes": 1, "Offset": 512 }])
    );
    assert_eq!(complete["FilesTruncated"], true);
    let packed: Vec<String> = archive_files(&up.fake.uploaded()).into_iter().map(|(p, _)| p).collect();
    assert!(packed.contains(&format!("{deep}/f.txt")));
    up.stop().await;
}

#[tokio::test]
async fn a_path_of_exactly_256_bytes_is_listed() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    let name = "e".repeat(100);
    let path = format!("{name}/{name}/{}", "f".repeat(54));
    assert_eq!(path.len(), 256);
    write_output(&up, &container, &[(&path, b"x")]);
    up.engine.exit(&container, 0, "").unwrap();
    let complete = up.until_received("CompleteJobOutput").await;
    assert_eq!(complete["Files"], json!([{ "Path": path, "Bytes": 1, "Offset": 1536 }]));
    assert_eq!(up.fake.uploaded()[1536], b'x');
    assert_eq!(complete["FilesTruncated"], false);
    up.stop().await;
}

fn flaky(inner: &Arc<windlet_node_runtime::Fake>) -> Arc<Wrapped> {
    Arc::new(Wrapped::over(inner.clone()))
}

#[tokio::test]
async fn a_disk_the_helper_would_not_remove_is_removed_when_it_will_and_never_forgotten_before() {
    let inner = Arc::new(engine());
    let wrapped = flaky(&inner);
    *wrapped.refused_removals.lock().unwrap() = 2;
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |fake| {
        fake.answer_next("get-job-inputs", 404, "{}")
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    up.until_told("order-1", "JobFailed").await;
    assert!(eventually(|| !inner.disk_of("order-1").exists()).await);
    assert_eq!(*wrapped.refused_removals.lock().unwrap(), 0, "it was asked again");
    up.stop().await;

    let inner = Arc::new(engine());
    let wrapped = flaky(&inner);
    *wrapped.refused_removals.lock().unwrap() = 1000;
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    let container = up.run("order-1", DISK).await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_received("CompleteJobOutput").await;
    assert!(eventually(|| *wrapped.refused_removals.lock().unwrap() < 1000).await);
    let kept: Value =
        serde_json::from_str(&std::fs::read_to_string(runs_dir(&up.data).join("order-1.json")).unwrap()).unwrap();
    assert_eq!(kept["removing"], true, "the record is kept until the disk is gone");
    assert!(inner.disk_of("order-1").exists());
    *wrapped.refused_removals.lock().unwrap() = 0;
    assert!(eventually(|| !inner.disk_of("order-1").exists()).await);
    assert!(eventually(|| up.recorded().is_empty()).await);
    up.stop().await;
}

#[tokio::test]
async fn a_record_of_a_disk_being_removed_is_finished_at_start_without_telling_or_uploading() {
    let data = data_dir();
    let inner = Arc::new(engine());
    inner.make_disk("order-1", DISK).await.unwrap();
    record_with(
        &data,
        "order-1",
        json!({ "disk_bytes": DISK, "uploading_since": unix_now(), "removing": true }),
    );
    let up = Up::over(inner.clone(), data, |_| {}).await;
    assert!(eventually(|| !inner.disk_of("order-1").exists()).await);
    assert!(eventually(|| up.recorded().is_empty()).await);
    assert!(up.fake.received("BeginJobOutput").is_empty());
    assert!(up.of("order-1").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_stop_while_the_disk_is_being_made_lets_the_make_finish_and_then_removes_the_disk() {
    let inner = Arc::new(engine());
    let wrapped = flaky(&inner);
    *wrapped.slow_make.lock().unwrap() = Duration::from_millis(400);
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    assert!(eventually(|| wrapped.disk_log.lock().unwrap().contains(&"making:order-1".to_string())).await);
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "order": "order-1", "peer": NODE, "reason": "stop-job" }),
            ),
        )
        .await;
    up.until_told("order-1", "JobStopped").await;
    assert!(
        eventually(|| wrapped
            .disk_log
            .lock()
            .unwrap()
            .contains(&"removed:order-1".to_string()))
        .await
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        wrapped
            .disk_log
            .lock()
            .unwrap()
            .iter()
            .filter(|step| !step.ends_with(PROBE_DISK))
            .cloned()
            .collect::<Vec<_>>(),
        vec![
            "making:order-1".to_string(),
            "made:order-1".to_string(),
            "removed:order-1".to_string()
        ]
    );
    assert!(!inner.disk_of("order-1").exists(), "no disk is left behind");
    up.stop().await;
}

fn told_free_disk(up: &Up) -> Option<u64> {
    up.fake
        .received("ReportReadings")
        .last()
        .and_then(|r| r.data()["FreeDiskBytes"].as_u64())
}

fn told_land(up: &Up) -> Option<bool> {
    up.fake
        .received("ReportReadings")
        .last()
        .map(|r| r.data().get("JobLand").is_some())
}

#[tokio::test]
async fn an_order_asking_all_the_free_disk_told_runs_though_the_host_wrote_a_little_since() {
    let engine = Arc::new(engine());
    engine.set_disk_room(5 << 30);
    let tuning = windlet_node_member::Tuning {
        disk_slack: windlet_node_member::Tuning::default().disk_slack,
        ..quick()
    };
    let up = Up::tuned_over(engine.clone(), engine.clone(), data_dir(), &[], |_| {}, tuning).await;
    assert!(eventually(|| told_free_disk(&up) == Some(4 << 30)).await);
    engine.set_disk_room((5 << 30) - (64 << 20));
    up.fake.tell(1, placed_with_disk("order-1", 4 << 30)).await;
    up.until_told("order-1", "JobStarted").await;
    up.stop().await;
}

#[tokio::test]
async fn a_disk_helper_older_than_the_node_is_found_at_start_and_the_node_offers_no_room_for_a_disk() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let wrapped = flaky(&inner);
    *wrapped.no_work.lock().unwrap() = true;
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    assert!(eventually(|| told_free_disk(&up) == Some(0)).await);
    assert_eq!(told_land(&up), Some(false));
    assert!(wrapped.disk_log.lock().unwrap().contains(&format!("made:{PROBE_DISK}")));
    assert!(!inner.disk_of(PROBE_DISK).exists(), "the probe disk is removed");
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", NO_DISK).await;
    assert!(!wrapped.disk_log.lock().unwrap().contains(&"making:order-1".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn a_whole_disk_helper_leaves_no_probe_and_the_room_as_it_keeps_it() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let wrapped = flaky(&inner);
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    assert!(eventually(|| told_free_disk(&up) == Some(5 << 30)).await);
    assert_eq!(told_land(&up), Some(true));
    assert!(!inner.disk_of(PROBE_DISK).exists(), "the probe disk is removed");
    up.run("order-1", DISK).await;
    up.stop().await;
}

#[tokio::test]
async fn a_probe_the_helper_does_not_make_leaves_the_disks_on_and_no_probe_behind() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    inner.break_next_disk("the helper is busy");
    let up = Up::over(inner.clone(), data_dir(), |_| {}).await;
    assert!(eventually(|| told_free_disk(&up) == Some(5 << 30)).await);
    assert_eq!(told_land(&up), Some(true));
    assert!(!inner.disk_of(PROBE_DISK).exists(), "the probe disk is removed");
    up.run("order-1", DISK).await;
    up.stop().await;
}

#[tokio::test]
async fn a_probe_left_by_an_earlier_start_is_removed_before_the_helper_is_probed() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    std::fs::create_dir_all(inner.disk_of(PROBE_DISK)).unwrap();
    let wrapped = flaky(&inner);
    *wrapped.no_work.lock().unwrap() = true;
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    assert!(eventually(|| told_free_disk(&up) == Some(0)).await);
    assert!(!inner.disk_of(PROBE_DISK).exists(), "the probe disk is removed");
    up.stop().await;
}

#[tokio::test]
async fn an_order_disk_without_work_fails_the_order_before_it_starts_and_the_node_offers_no_room_for_a_disk_from_then()
{
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let wrapped = flaky(&inner);
    let up = Up::through(inner.clone(), wrapped.clone(), data_dir(), |_| {}).await;
    assert!(eventually(|| told_free_disk(&up) == Some(5 << 30)).await);
    *wrapped.no_work.lock().unwrap() = true;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    failed_before_start(&up, "order-1", NO_DISK).await;
    assert!(
        eventually(|| !inner.disk_of("order-1").exists()).await,
        "the order's disk is removed"
    );
    assert!(eventually(|| told_free_disk(&up) == Some(0)).await);
    assert_eq!(told_land(&up), Some(false));
    up.stop().await;
}

#[tokio::test]
async fn the_free_disk_told_is_the_room_plus_the_disks_the_node_holds_for_its_orders() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let up = Up::over(inner, data_dir(), |_| {}).await;
    let told = |up: &Up| {
        up.fake
            .received("ReportReadings")
            .last()
            .and_then(|r| r.data()["FreeDiskBytes"].as_u64())
    };
    assert!(eventually(|| told(&up) == Some(5 << 30)).await);
    up.run("order-1", DISK).await;
    let seen = up.fake.received("ReportReadings").len();
    assert!(eventually(|| up.fake.received("ReportReadings").len() > seen + 1).await);
    assert_eq!(
        told(&up),
        Some(5 << 30),
        "the platform takes the disks of the orders the node keeps off it, so the node does not"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_begin_the_platform_refuses_at_first_is_asked_again_and_the_upload_goes_on() {
    let up = Up::new().await;
    up.fake
        .answer_next("BeginJobOutput", 409, r#"{"error":{"code":"ORDER_NOT_ENDED"}}"#);
    up.fake
        .answer_next("BeginJobOutput", 400, r#"{"error":{"code":"NOT_YET"}}"#);
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.engine.exit(&container, 0, "").unwrap();
    up.until_received("CompleteJobOutput").await;
    assert_eq!(up.fake.received("BeginJobOutput").len(), 3);
    assert!(up.fake.received("FailJobOutput").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_begin_the_platform_keeps_refusing_ends_with_fail_job_output_and_the_disk_removed() {
    let inner = Arc::new(engine());
    let runtime: Arc<dyn Runtime> = inner.clone();
    let up = Up::configured(
        inner.clone(),
        runtime,
        data_dir(),
        &[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")],
        |fake| {
            for _ in 0..100 {
                fake.answer_next("BeginJobOutput", 409, r#"{"error":{"code":"ORDER_NOT_ENDED"}}"#);
            }
        },
    )
    .await;
    let container = up.run("order-1", DISK).await;
    up.engine.exit(&container, 0, "").unwrap();
    let failed = up.until_received("FailJobOutput").await;
    assert_eq!(failed["Reason"], OUTPUT_REFUSED);
    assert!(
        up.fake.received("BeginJobOutput").len() > 1,
        "it was asked again meanwhile"
    );
    assert!(up.fake.received("CompleteJobOutput").is_empty());
    assert!(eventually(|| !inner.disk_of("order-1").exists()).await);
    assert!(eventually(|| up.recorded().is_empty()).await);
    up.stop().await;
}

#[tokio::test]
async fn a_begin_the_platform_cannot_answer_for_longer_than_the_pull_bound_is_still_asked_until_the_window_ends() {
    let inner = Arc::new(engine());
    let runtime: Arc<dyn Runtime> = inner.clone();
    let up = Up::configured(
        inner,
        runtime,
        data_dir(),
        &[("WINDLET_NODE_MEMBER_PULL_BOUND", "1s")],
        |fake| {
            for _ in 0..5 {
                fake.answer_next("BeginJobOutput", 503, "down");
            }
        },
    )
    .await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("a", b"a")]);
    up.engine.exit(&container, 0, "").unwrap();
    let started = std::time::Instant::now();
    up.until_received("CompleteJobOutput").await;
    assert!(
        started.elapsed() > Duration::from_millis(1200),
        "the outage outlasted the bound"
    );
    assert_eq!(up.fake.received("BeginJobOutput").len(), 6);
    assert!(up.fake.received("FailJobOutput").is_empty());
    up.stop().await;
}

fn free_told(up: &Up) -> Option<u64> {
    up.fake
        .received("ReportReadings")
        .last()
        .and_then(|r| r.data()["FreeDiskBytes"].as_u64())
}

#[tokio::test]
async fn a_disk_is_added_back_to_the_free_disk_only_while_the_platform_still_counts_it() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let wrapped = flaky(&inner);
    *wrapped.refused_removals.lock().unwrap() = 100_000;
    let up = Up::through(inner.clone(), wrapped, data_dir(), |_| {}).await;
    let container = up.run("order-1", DISK).await;
    up.engine.exit(&container, 0, "").unwrap();
    up.until_received("CompleteJobOutput").await;
    let seen = up.fake.received("ReportReadings").len();
    assert!(eventually(|| up.fake.received("ReportReadings").len() > seen + 1).await);
    assert_eq!(
        free_told(&up),
        Some(5 << 30),
        "the output is pending: the platform counts the disk"
    );
    up.fake
        .tell(
            2,
            platform_event(
                "OutputsStored",
                "order-1",
                json!({ "job": "order-1", "order": "order-1" }),
            ),
        )
        .await;
    assert!(
        eventually(|| free_told(&up) == Some((5 << 30) - DISK)).await,
        "stored: the platform no longer counts it, though the helper has not removed it"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_disk_of_an_order_that_failed_before_it_started_is_not_added_back_once_its_end_is_taken() {
    let inner = Arc::new(engine());
    inner.set_disk_room(5 << 30);
    let wrapped = flaky(&inner);
    *wrapped.refused_removals.lock().unwrap() = 100_000;
    let up = Up::through(inner.clone(), wrapped, data_dir(), |fake| {
        fake.answer_next("get-job-inputs", 404, "{}")
    })
    .await;
    up.fake.tell(1, placed_with_disk("order-1", DISK)).await;
    up.until_told("order-1", "JobFailed").await;
    assert!(eventually(|| free_told(&up) == Some((5 << 30) - DISK)).await);
    up.stop().await;
}

fn placed_on_sites(order: &str, disk: u64, sites: &[&str]) -> Value {
    let mut placed = placed_with_disk(order, disk);
    placed["data"]["network"] = json!("sites");
    placed["data"]["sites"] = json!(sites);
    placed
}

async fn up_with_the_network(engine: Arc<windlet_node_runtime::Fake>, data: String) -> Up {
    let runtime: Arc<dyn Runtime> = engine.clone();
    Up::configured(
        engine,
        runtime,
        data,
        &[("WINDLET_NODE_MEMBER_JOB_NETWORK", "on")],
        |_| {},
    )
    .await
}

fn named(up: &Up, name: &str) -> Option<ContainerId> {
    futures::executor::block_on(up.engine.named(name)).unwrap()
}

#[tokio::test]
async fn an_order_for_listed_sites_runs_closed_behind_its_own_door_with_home_on_its_disk() {
    let up = up_with_the_network(Arc::new(engine()), data_dir()).await;
    up.fake
        .tell(1, placed_on_sites("order-1", DISK, &["pypi.org", "huggingface.co"]))
        .await;
    up.until_told("order-1", "JobStarted").await;
    let network = windlet_node_member::node::door_of("order-1");
    assert_eq!(up.engine.networks(), vec![network.clone()]);

    let door = up.engine.spec_of(&named(&up, &network).unwrap()).unwrap();
    assert_eq!(door.image.0, windlet_node_member::node::PROXY_IMAGE);
    assert_eq!(door.args, vec!["/windlet-node-member-proxy", "member", "proxy"]);
    assert_eq!(
        door.env,
        vec![(
            "WINDLET_NODE_MEMBER_SITES".to_string(),
            "pypi.org,huggingface.co".to_string()
        )]
    );
    assert!(door.devices.is_empty() && door.ports.is_empty());
    assert_eq!(door.mounts.len(), 1);
    assert!(door.mounts[0].read_only && door.mounts[0].container == "/windlet-node-member-proxy");
    assert_eq!(
        door.confinement.network,
        Network::Door {
            network: network.clone(),
            alias: "side".into()
        }
    );
    assert!(
        door.confinement.read_only_root && door.confinement.drop_capabilities && door.confinement.no_new_privileges
    );
    assert_eq!(door.confinement.user, Some(windlet_node_runtime::User::NOBODY));
    assert!(door.confinement.memory_bytes.is_some() && door.confinement.pids.is_some());

    let job = up.engine.spec_of(&named(&up, "order-1").unwrap()).unwrap();
    assert_eq!(job.confinement.network, Network::Closed(network));
    assert!(job.confinement.read_only_root && job.confinement.drop_capabilities && job.confinement.no_new_privileges);
    assert_eq!(job.confinement.user, Some(windlet_node_runtime::User::NOBODY));
    assert!(job.ports.is_empty());
    let env: std::collections::HashMap<&str, &str> = job.env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    for proxy in ["HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"] {
        assert_eq!(env[proxy], "http://side:8888", "{proxy}");
    }
    for own in ["NO_PROXY", "no_proxy"] {
        assert_eq!(env[own], "localhost,127.0.0.1,0.0.0.0,::1", "{own}");
    }
    assert_eq!(env["HOME"], "/work");
    let work = job.mounts.iter().find(|m| m.container == "/work").unwrap();
    assert!(!work.read_only);
    assert_eq!(PathBuf::from(&work.host), up.engine.disk_of("order-1").join("work"));
    up.stop().await;
}

#[tokio::test]
async fn an_order_that_asks_for_no_network_starts_in_the_same_box_on_a_node_that_offers_one() {
    let up = up_with_the_network(Arc::new(engine()), data_dir()).await;
    let container = up.run("order-1", DISK).await;
    let job = up.engine.spec_of(&container).unwrap();
    assert_eq!(job.confinement.network, Network::None);
    assert!(job.env.is_empty());
    assert_eq!(
        job.mounts.iter().map(|m| m.container.as_str()).collect::<Vec<_>>(),
        vec!["/input", "/output", "/work"]
    );
    assert!(up.engine.networks().is_empty());
    assert_eq!(up.running_now().len(), 1, "no door beside it");
    up.stop().await;
}

#[tokio::test]
async fn what_a_job_in_the_closed_box_writes_to_work_is_never_packed() {
    let up = Up::new().await;
    let container = up.run("order-1", DISK).await;
    write_output(&up, &container, &[("answer.txt", b"42")]);
    std::fs::write(up.engine.disk_of("order-1").join("work/frames.bin"), b"frames").unwrap();
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    up.until_received("CompleteJobOutput").await;
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("answer.txt".to_string(), b"42".to_vec())]
    );
    up.stop().await;
}

#[tokio::test]
async fn at_its_end_the_door_and_the_network_go_and_what_work_holds_is_never_packed() {
    let up = up_with_the_network(Arc::new(engine()), data_dir()).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    up.until_told("order-1", "JobStarted").await;
    let container = named(&up, "order-1").unwrap();
    write_output(&up, &container, &[("answer.txt", b"42")]);
    std::fs::write(up.engine.disk_of("order-1").join("work/weights.bin"), b"weights").unwrap();
    up.engine.exit(&container, 0, "").unwrap();
    up.until_told("order-1", "JobFinished").await;
    up.until_received("CompleteJobOutput").await;
    assert_eq!(
        archive_files(&up.fake.uploaded()),
        vec![("answer.txt".to_string(), b"42".to_vec())]
    );
    assert!(eventually(|| up.engine.networks().is_empty()).await);
    assert!(up.running_now().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_network_that_cannot_open_fails_the_order_before_its_job_starts() {
    let engine = Arc::new(engine());
    engine.break_next_network("no room");
    let up = up_with_the_network(engine, data_dir()).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NETWORK_UNOPENED);
    assert!(up.running_now().is_empty());
    assert!(!up.types_of("order-1").iter().any(|t| t == "JobStarted"));
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    up.stop().await;
}

#[tokio::test]
async fn a_door_that_cannot_start_fails_the_order_and_leaves_no_network() {
    let engine = Arc::new(engine());
    engine.refuse_starts("no room");
    let up = up_with_the_network(engine, data_dir()).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NETWORK_UNOPENED);
    assert!(eventually(|| up.engine.networks().is_empty()).await);
    assert!(up.running_now().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_door_image_that_stalls_fails_the_order_within_the_pull_bound() {
    let engine = Arc::new(engine());
    let gate = engine.hold_pulls();
    let runtime: Arc<dyn Runtime> = engine.clone();
    let vars = [
        ("WINDLET_NODE_MEMBER_JOB_NETWORK", "on"),
        ("WINDLET_NODE_MEMBER_PULL_BOUND", "2s"),
    ];
    let up = Up::configured(engine, runtime, data_dir(), &vars, |_| {}).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    assert!(eventually(|| !up.engine.pulled().is_empty()).await);
    gate.add_permits(1);
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NETWORK_UNOPENED);
    assert!(up.running_now().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_stop_heard_while_the_door_opens_ends_the_order_and_leaves_nothing() {
    let engine = Arc::new(engine());
    let gate = engine.hold_pulls();
    let up = up_with_the_network(engine, data_dir()).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    assert!(eventually(|| !up.engine.pulled().is_empty()).await);
    gate.add_permits(1);
    assert!(eventually(|| up.engine.pulled().len() == 2).await);
    up.fake
        .tell(
            2,
            platform_event(
                "JobStopping",
                "order-1",
                json!({ "job": "order-1", "peer": NODE, "reason": "stopped by its client" }),
            ),
        )
        .await;
    let stopped = up.until_told("order-1", "JobStopped").await;
    assert_eq!(stopped["data"]["reason"], "stopped by its client");
    assert!(eventually(|| up.engine.networks().is_empty()).await);
    assert!(up.running_now().is_empty());
    assert!(!up.types_of("order-1").contains(&"JobStarted".to_string()));
    up.stop().await;
}

#[tokio::test]
async fn a_node_that_offers_no_network_fails_such_an_order_and_starts_nothing() {
    let up = Up::new().await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_JOB_NETWORK);
    assert!(up.running_now().is_empty() && up.engine.networks().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn an_engine_that_does_not_hold_a_network_closed_is_offered_none_whatever_the_setting() {
    let engine = Arc::new(engine());
    engine.set_closes_networks(false);
    let up = up_with_the_network(engine, data_dir()).await;
    up.fake.tell(1, placed_on_sites("order-1", DISK, &["pypi.org"])).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_JOB_NETWORK);
    let readings = up.until_received("ReportReadings").await;
    assert!(readings.get("JobNetwork").is_none());
    up.stop().await;
}

#[tokio::test]
async fn a_network_this_node_does_not_know_or_one_with_no_sites_or_disk_runs_nothing() {
    let up = up_with_the_network(Arc::new(engine()), data_dir()).await;
    let mut unknown = placed_with_disk("order-1", DISK);
    unknown["data"]["network"] = json!("open");
    up.fake.tell(1, unknown).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_JOB_NETWORK);
    up.fake.tell(2, placed_on_sites("order-2", DISK, &[])).await;
    up.until_told("order-2", "JobFailed").await;
    let mut no_disk = placed_on_sites("order-3", DISK, &["pypi.org"]);
    no_disk["data"].as_object_mut().unwrap().remove("disk_bytes");
    up.fake.tell(3, no_disk).await;
    up.until_told("order-3", "JobFailed").await;
    up.fake
        .tell(4, placed_on_sites("order-4", DISK, &["pypi.org,example.com"]))
        .await;
    up.until_told("order-4", "JobFailed").await;
    up.fake.tell(5, placed_on_sites("order-5", DISK, &[" "])).await;
    up.until_told("order-5", "JobFailed").await;
    assert!(up.running_now().is_empty() && up.engine.networks().is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_door_an_earlier_run_left_is_closed_at_start_with_its_network() {
    let (data, engine) = (data_dir(), Arc::new(engine()));
    let network = windlet_node_member::node::door_of("order-1");
    let image = windlet_node_runtime::ImageRef(windlet_node_member::node::PROXY_IMAGE.into());
    engine.pull(&image, Arc::new(|_| {})).await.unwrap();
    engine.make_closed_network(&network).await.unwrap();
    engine
        .start(windlet_node_runtime::Spec {
            image,
            args: vec![],
            env: vec![],
            devices: vec![],
            ports: vec![],
            mounts: vec![],
            confinement: windlet_node_runtime::Confinement {
                network: Network::Door {
                    network: network.clone(),
                    alias: "side".into(),
                },
                ..Default::default()
            },
            name: Some(network),
        })
        .await
        .unwrap();
    record_with(&data, "order-1", json!({ "network": true }));
    let up = up_with_the_network(engine.clone(), data).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], NODE_RESTARTED);
    assert!(eventually(|| engine.networks().is_empty()).await);
    assert!(up.running_now().is_empty());
    up.stop().await;
}

fn placed_to_land(order: &str) -> Value {
    let mut placed = placed_with_disk(order, DISK);
    placed["data"]["land"] = json!(true);
    placed
}

async fn up_landing(up: &Up, order: &str) -> (ContainerId, PathBuf) {
    up.fake.tell(1, placed_to_land(order)).await;
    up.until_told(order, "JobStarted").await;
    let container = up.container().await;
    let (land, read_only) = up.mount(&container, "/land");
    assert!(!read_only);
    (container, land)
}

fn landed_file(land: &std::path::Path, name: &str, data: &[u8]) {
    let scratch = land.join(".tmp").join(name);
    std::fs::write(&scratch, data).unwrap();
    std::fs::rename(&scratch, land.join(name)).unwrap();
}

fn sha256(data: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

fn logs_of(up: &Up) -> String {
    up.fake
        .received("ReportLogs")
        .iter()
        .map(|r| r.data()["Logs"].to_string())
        .collect()
}

#[tokio::test]
async fn an_order_that_lands_has_land_mounted_away_from_the_disks_shared_parts_and_one_that_does_not_has_none() {
    let up = Up::new().await;
    let (_, land) = up_landing(&up, "order-1").await;
    assert_eq!(land, up.engine.disk_of("order-1").join("land"));
    assert!(land.join(".tmp").is_dir());
    up.stop().await;

    let up = Up::new().await;
    let container = up.run("order-2", DISK).await;
    assert!(up
        .engine
        .spec_of(&container)
        .unwrap()
        .mounts
        .iter()
        .all(|m| m.container != "/land"));
    let unlanded = up.engine.disk_of("order-2").join("land");
    assert!(!unlanded.exists() || std::fs::read_dir(&unlanded).unwrap().next().is_none());
    up.stop().await;
}

#[tokio::test]
async fn a_file_renamed_into_land_is_stored_while_the_job_runs_and_leaves_the_disk() {
    let up = Up::new().await;
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "clip-1.mp4", b"the first clip");

    let complete = up.until_received("CompleteJobLanding").await;
    let begin = up.fake.received("BeginJobLanding")[0].data().clone();
    assert_eq!(
        (begin["Order"].as_str(), begin["Name"].as_str()),
        (Some("order-1"), Some("clip-1.mp4"))
    );
    assert_eq!(begin["Bytes"], 14);
    assert_eq!(complete["Upload"], "upload-clip-1.mp4");
    assert_eq!(complete["Sha256"], sha256(b"the first clip"));
    assert_eq!(up.fake.landed("clip-1.mp4").unwrap(), b"the first clip");
    let taken = up.engine.disk_of("order-1").join("peer").join("taken");
    assert!(eventually(|| std::fs::read_dir(&taken).unwrap().count() == 0).await);
    assert!(!land.join("clip-1.mp4").exists());
    assert!(
        up.of("order-1").iter().all(|f| f["type"] != "JobFinished"),
        "the job runs on"
    );
    up.stop().await;
}

#[tokio::test]
async fn a_file_the_door_sends_to_the_teams_azure_container_is_written_whole_by_the_node_with_its_own_key() {
    let up = up_with_azure_store().await;
    up.fake
        .answer_landings_in_own_store(&format!("azure-blob:{}/teamacct/runs", up.fake.url), "landed/order-1/");
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "model.bin", b"the team's weights");

    let complete = up.until_received("CompleteJobLanding").await;
    assert_eq!(complete["Upload"], "upload-model.bin");
    assert_eq!(complete["Sha256"], sha256(b"the team's weights"));
    assert_eq!(
        up.fake.own_single("landed/order-1/model.bin").unwrap(),
        b"the team's weights"
    );
    assert!(
        up.fake.landed("model.bin").is_none(),
        "nothing reaches the platform's storage"
    );
    assert!(up
        .fake
        .own_queries()
        .iter()
        .all(|q| q.contains("sig=") && !q.contains(AZURE_ACCOUNT_KEY)));
    up.stop().await;
}

#[tokio::test]
async fn a_file_the_door_sends_to_the_teams_s3_bucket_is_one_signed_put() {
    let up = up_with_own_store("s3:{door}/team?region=eu-west-1").await;
    up.fake
        .answer_landings_in_own_store(&format!("s3:{}/team?region=eu-west-1", up.fake.url), "landed/order-1/");
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "clip.mp4", b"a clip");

    up.until_received("CompleteJobLanding").await;
    assert_eq!(up.fake.own_single("landed/order-1/clip.mp4").unwrap(), b"a clip");
    assert!(up
        .fake
        .own_queries()
        .iter()
        .all(|q| q.contains("X-Amz-Signature") && !q.contains("team-secret-never-sent")));
    up.stop().await;
}

#[tokio::test]
async fn a_file_the_door_sends_to_a_store_the_node_holds_no_key_for_stays_and_the_logs_say_why() {
    let up = up_with_azure_store().await;
    up.fake
        .answer_landings_in_own_store("azure-blob:https://other.blob.core.windows.net/runs", "landed/order-1/");
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "model.bin", b"kept");

    assert!(
        eventually(|| logs_of(&up)
            .contains("/land/model.bin: not stored: the node holds no key for the store its door named for it"))
        .await
    );
    assert!(up.fake.received("CompleteJobLanding").is_empty());
    assert!(up.fake.own_log().is_empty(), "nothing written anywhere");
    up.stop().await;
}

#[tokio::test]
async fn a_file_the_door_sends_outside_the_stores_prefix_stays_and_nothing_is_written() {
    let up = up_with_store("azure-blob:{door}/teamacct/runs/team", "teamacct", AZURE_ACCOUNT_KEY).await;
    up.fake.answer_landings_in_own_store(
        &format!("azure-blob:{}/teamacct/runs/team", up.fake.url),
        "elsewhere/landed/order-1/",
    );
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "model.bin", b"kept");

    assert!(
        eventually(|| logs_of(&up)
            .contains("/land/model.bin: not stored: the node holds no key for the store its door named for it"))
        .await
    );
    assert!(
        up.fake.own_log().is_empty(),
        "nothing written anywhere in the container"
    );
    assert!(up.fake.received("CompleteJobLanding").is_empty());
    up.stop().await;
}

#[tokio::test]
async fn a_write_to_the_teams_store_that_fails_three_times_is_begun_again_and_then_lands() {
    let up = up_with_azure_store().await;
    up.fake
        .answer_landings_in_own_store(&format!("azure-blob:{}/teamacct/runs", up.fake.url), "landed/order-1/");
    up.fake.fail_own_puts(3);
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "model.bin", b"the weights");

    up.until_received("CompleteJobLanding").await;
    assert_eq!(
        up.fake.received("BeginJobLanding").len(),
        2,
        "three tries, then the door is asked again"
    );
    assert_eq!(up.fake.own_log().iter().filter(|l| *l == "refused").count(), 3);
    assert_eq!(up.fake.own_single("landed/order-1/model.bin").unwrap(), b"the weights");
    up.stop().await;
}

#[tokio::test]
async fn a_name_stored_is_never_taken_again_and_the_jobs_logs_say_so() {
    let up = Up::new().await;
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "a.bin", b"first");
    up.until_received("CompleteJobLanding").await;
    let taken = up.engine.disk_of("order-1").join("peer").join("taken");
    assert!(eventually(|| std::fs::read_dir(&taken).unwrap().count() == 0).await);

    landed_file(&land, "a.bin", b"second");
    assert!(eventually(|| logs_of(&up).contains("/land/a.bin: not taken: this name has landed")).await);
    assert!(land.join("a.bin").exists());
    assert_eq!(up.fake.received("BeginJobLanding").len(), 1);
    assert_eq!(up.fake.landed("a.bin").unwrap(), b"first");
    up.stop().await;
}

#[tokio::test]
async fn a_file_the_platform_refuses_stays_on_the_disk_the_logs_say_why_once_and_it_lands_when_it_may() {
    let up = Up::new().await;
    let (_, land) = up_landing(&up, "order-1").await;
    let refusal =
        r#"{"error":{"code":"INVALID","message":"Bytes: 14 bytes is more than the 0 the account's quota leaves it."}}"#;
    up.fake.answer_next("BeginJobLanding", 400, refusal);
    up.fake.answer_next("BeginJobLanding", 400, refusal);
    landed_file(&land, "clip-1.mp4", b"the first clip");

    assert!(eventually(|| logs_of(&up).contains("/land/clip-1.mp4: not stored yet: Bytes: 14 bytes")).await);
    up.until_received("CompleteJobLanding").await;
    assert_eq!(up.fake.received("BeginJobLanding").len(), 3);
    assert_eq!(logs_of(&up).matches("not stored yet").count(), 1, "said once");
    assert_eq!(up.fake.landed("clip-1.mp4").unwrap(), b"the first clip");
    up.stop().await;
}

#[tokio::test]
async fn a_put_that_fails_is_tried_again_at_the_same_url_and_a_completion_that_fails_sends_nothing_again() {
    let up = Up::new().await;
    up.fake.fail_puts(2);
    up.fake.answer_next("CompleteJobLanding", 503, "");
    let (_, land) = up_landing(&up, "order-1").await;
    landed_file(&land, "a.bin", b"bytes");

    assert!(eventually(|| up.fake.received("CompleteJobLanding").len() == 2).await);
    assert_eq!(up.fake.received("BeginJobLanding").len(), 1);
    assert_eq!(up.fake.store_log().iter().filter(|l| *l == "land:a.bin").count(), 1);
    up.stop().await;
}

#[tokio::test]
async fn what_a_failed_job_left_in_land_is_stored_after_its_end_is_told_and_before_its_disk_goes() {
    let up = Up::tuned(windlet_node_member::Tuning {
        call_bound: Duration::from_secs(10),
        ..quick()
    })
    .await;
    let (container, land) = up_landing(&up, "order-1").await;
    up.fake.delay("BeginJobLanding", Duration::from_secs(2));
    landed_file(&land, "last.bin", b"the last words");
    up.engine.fail(&container, "out of memory").unwrap();

    up.until_told("order-1", "JobFailed").await;
    assert!(
        up.fake.landed("last.bin").is_none(),
        "the end is told without waiting for what is being stored"
    );
    assert!(up.engine.disk_of("order-1").exists());
    up.until_received("CompleteJobLanding").await;
    assert_eq!(up.fake.landed("last.bin").unwrap(), b"the last words");
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    up.stop().await;
}

#[tokio::test]
async fn files_past_what_may_wait_still_land_at_the_end_when_those_waiting_land_first() {
    let up = Up::tuned(windlet_node_member::Tuning {
        land_refused_after: Duration::from_secs(600),
        ..quick()
    })
    .await;
    let (container, land) = up_landing(&up, "order-1").await;
    let most = windlet_node_member::landing::MOST_WAITING;
    let files = most + 8;
    let refusal = r#"{"error":{"code":"INVALID","message":"Bytes: the quota is full."}}"#;
    for _ in 0..most {
        up.fake.answer_next("BeginJobLanding", 400, refusal);
    }
    for n in 0..files {
        landed_file(&land, &format!("clip-{n}"), b"bytes");
    }
    assert!(eventually(|| up.fake.received("BeginJobLanding").len() == most).await);
    up.engine.fail(&container, "out of memory").unwrap();

    up.until_told("order-1", "JobFailed").await;
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    assert_eq!(up.fake.received("CompleteJobLanding").len(), files);
    up.stop().await;
}

#[tokio::test]
async fn a_file_still_being_sent_when_the_order_ends_holds_its_disk_no_longer_than_the_bound() {
    let up = Up::new().await;
    let (container, land) = up_landing(&up, "order-1").await;
    up.fake.delay("BeginJobLanding", Duration::from_secs(600));
    landed_file(&land, "stuck.bin", b"never answered");
    up.until_received("BeginJobLanding").await;
    up.engine.fail(&container, "out of memory").unwrap();

    up.until_told("order-1", "JobFailed").await;
    assert!(eventually(|| !up.engine.disk_of("order-1").exists()).await);
    assert!(up.fake.landed("stuck.bin").is_none());
    up.stop().await;
}

#[tokio::test]
async fn a_node_that_makes_no_disk_offers_no_landing_and_fails_an_order_placed_to_land() {
    let engine = engine();
    engine.makes_no_disks(true);
    let up = Up::over(Arc::new(engine), data_dir(), |_| {}).await;
    let readings = up.until_received("ReportReadings").await;
    assert!(readings.get("JobLand").is_none());

    up.fake.tell(1, placed_to_land("order-1")).await;
    let failed = up.until_told("order-1", "JobFailed").await;
    assert_eq!(failed["data"]["reason"], windlet_node_member::node::NO_JOB_LAND);
    up.stop().await;
}

#[tokio::test]
async fn a_node_that_makes_disks_says_it_lands() {
    let up = Up::new().await;
    assert_eq!(up.until_received("ReportReadings").await["JobLand"], true);
    up.stop().await;
}
