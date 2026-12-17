#![cfg(target_os = "linux")]

mod support;

use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use support::{data_dir, FakePlatform, ACCOUNT, NODE, ONBOARDING, TOKEN};
use windlet_node_member::onboarding::{claim, key_file, key_sha256, Unclaimed};
use windlet_node_member::platform::Platform;
use windlet_node_member::Settings;

fn onboarded(url: &str, data: &str) -> Result<Settings, String> {
    let vars = [
        ("WINDLET_NODE_MEMBER_DOOR", url),
        ("WINDLET_NODE_MEMBER_ACCOUNT", ACCOUNT),
        ("WINDLET_NODE_MEMBER_NODE", NODE),
        ("WINDLET_NODE_MEMBER_ONBOARDING_TOKEN", TOKEN),
        ("WINDLET_NODE_MEMBER_DATA", data),
    ];
    Settings::read(|name| vars.iter().find(|(k, _)| *k == name).map(|(_, v)| v.to_string()))
}

#[test]
fn a_node_onboarded_on_a_token_makes_its_own_key_once_and_keeps_it_for_its_owner_alone() {
    let data = data_dir();
    let first = onboarded("http://127.0.0.1:5180", &data).unwrap();
    let path = key_file(std::path::Path::new(&data), NODE);
    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let key = first.key.expose().to_string();
    assert_eq!(key.len(), 64);
    assert!(key.bytes().all(|b| b.is_ascii_hexdigit()), "{key}");
    assert_eq!(first.onboarding.as_ref().map(|t| t.expose()), Some(TOKEN));

    let again = onboarded("http://127.0.0.1:5180", &data).unwrap();
    assert_eq!(again.key.expose(), key, "the node's key is made once");
    let shown = format!("{again:?}");
    assert!(!shown.contains(&key) && !shown.contains(TOKEN), "{shown}");

    let other = onboarded("http://127.0.0.1:5180", &data_dir()).unwrap();
    assert_ne!(other.key.expose(), key, "every machine makes a key of its own");
}

#[test]
fn first_starts_together_on_one_data_directory_agree_on_one_key_and_leave_nothing_half_made() {
    let data = data_dir();
    let starts: Vec<_> = (0..8)
        .map(|_| {
            let data = data.clone();
            std::thread::spawn(move || {
                onboarded("http://127.0.0.1:5180", &data)
                    .unwrap()
                    .key
                    .expose()
                    .to_string()
            })
        })
        .collect();
    let keys: std::collections::HashSet<String> = starts.into_iter().map(|s| s.join().unwrap()).collect();
    assert_eq!(keys.len(), 1, "every start runs on the key in the file");
    let on_disk = std::fs::read_to_string(key_file(std::path::Path::new(&data), NODE)).unwrap();
    assert!(keys.contains(on_disk.trim()));
    let left: Vec<_> = std::fs::read_dir(&data)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".partial"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

#[test]
fn a_key_others_could_read_or_one_the_node_did_not_make_refuses_the_start_naming_it() {
    let data = data_dir();
    onboarded("http://127.0.0.1:5180", &data).unwrap();
    let path = key_file(std::path::Path::new(&data), NODE);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    let why = onboarded("http://127.0.0.1:5180", &data).unwrap_err();
    assert!(why.contains("not 0600"), "{why}");

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(&path, "short").unwrap();
    let why = onboarded("http://127.0.0.1:5180", &data).unwrap_err();
    assert!(why.contains("not a key the node made"), "{why}");
    assert!(!why.contains("short"), "{why}");
}

#[test]
fn a_key_and_a_token_both_set_refuse_the_start_naming_both() {
    let data = data_dir();
    let vars = [
        ("WINDLET_NODE_MEMBER_DOOR", "https://door.example"),
        ("WINDLET_NODE_MEMBER_ACCOUNT", ACCOUNT),
        ("WINDLET_NODE_MEMBER_NODE", NODE),
        ("WINDLET_NODE_MEMBER_NODE_KEY", "a-key"),
        ("WINDLET_NODE_MEMBER_ONBOARDING_TOKEN", TOKEN),
        ("WINDLET_NODE_MEMBER_DATA", data.as_str()),
    ];
    let why = Settings::read(|name| vars.iter().find(|(k, _)| *k == name).map(|(_, v)| v.to_string())).unwrap_err();
    assert!(
        why.contains("WINDLET_NODE_MEMBER_NODE_KEY and WINDLET_NODE_MEMBER_ONBOARDING_TOKEN"),
        "{why}"
    );
    assert!(!why.contains(TOKEN) && !why.contains("a-key"), "{why}");
    assert!(
        !std::path::Path::new(&data).exists(),
        "no key is made for a start refused"
    );
}

#[tokio::test]
async fn the_node_claims_its_onboarding_with_the_tokens_and_its_keys_hash_until_the_platform_confirms_it() {
    let platform = FakePlatform::start().await;
    platform.answer_next(ONBOARDING, 503, "not confirmed");
    platform.slow_down_next(ONBOARDING, Some("0"));
    let settings = onboarded(&platform.url, &data_dir()).unwrap();
    let node = Platform::new(&settings, Duration::from_millis(500)).unwrap();

    let claimed = claim(&node, settings.onboarding.as_ref().unwrap(), Duration::from_millis(10)).await;

    assert_eq!(claimed, Ok(()));
    let sent = platform.received(ONBOARDING);
    assert_eq!(sent.len(), 3, "sent again after a 503 and a 429");
    for claim in &sent {
        assert_eq!(claim.envelope["account"], ACCOUNT);
        assert_eq!(claim.envelope["node"], NODE);
        assert_eq!(claim.envelope["token"], TOKEN);
        assert_eq!(claim.envelope["key_hash"], key_sha256(&settings.key).as_str());
        assert_eq!(claim.key, None, "the claim carries no key");
        assert!(
            !claim.envelope.to_string().contains(settings.key.expose()),
            "the key never leaves the machine"
        );
    }
}

#[tokio::test]
async fn a_slow_down_that_asks_for_no_wait_is_still_waited_out_and_longer_each_time() {
    let platform = FakePlatform::start().await;
    for _ in 0..3 {
        platform.slow_down_next(ONBOARDING, Some("0"));
    }
    let settings = onboarded(&platform.url, &data_dir()).unwrap();
    let node = Platform::new(&settings, Duration::from_millis(500)).unwrap();
    let started = std::time::Instant::now();

    let claimed = claim(&node, settings.onboarding.as_ref().unwrap(), Duration::from_millis(50)).await;

    assert_eq!(claimed, Ok(()));
    assert_eq!(platform.received(ONBOARDING).len(), 4);
    assert!(
        started.elapsed() >= Duration::from_millis(350),
        "waited {:?}, not 50, 100 and 200 ms",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_token_the_platform_refuses_stops_the_claim_at_once_and_a_claim_it_cannot_read_is_not_sent_again() {
    let platform = FakePlatform::start().await;
    let settings = onboarded(&platform.url, &data_dir()).unwrap();
    let node = Platform::new(&settings, Duration::from_millis(500)).unwrap();
    let token = settings.onboarding.clone().unwrap();

    platform.answer_next(ONBOARDING, 401, "INVALID_TOKEN");
    assert_eq!(
        claim(&node, &token, Duration::from_millis(10)).await,
        Err(Unclaimed::TokenRefused)
    );
    assert_eq!(platform.received(ONBOARDING).len(), 1);

    platform.answer_next(ONBOARDING, 400, "INVALID_REQUEST");
    assert!(
        matches!(claim(&node, &token, Duration::from_millis(10)).await, Err(Unclaimed::Refused(why)) if why.contains("400"))
    );
    assert_eq!(platform.received(ONBOARDING).len(), 2);
    assert!(!node.key_refused(), "a refused token is not a refused key");
}
