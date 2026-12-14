#![cfg(target_os = "linux")]

use std::process::Command;

#[test]
fn a_missing_setting_refuses_the_start_naming_it_before_anything_is_touched() {
    let all = [
        ("BEST_PEER_MEMBER_DOOR", "https://door.example"),
        ("BEST_PEER_MEMBER_ACCOUNT", "account-1"),
        ("BEST_PEER_MEMBER_NODE", "lab-a"),
        ("BEST_PEER_MEMBER_NODE_KEY", "node-key-that-must-never-be-logged"),
    ];
    for missing in [
        "BEST_PEER_MEMBER_DOOR",
        "BEST_PEER_MEMBER_ACCOUNT",
        "BEST_PEER_MEMBER_NODE",
        "BEST_PEER_MEMBER_NODE_KEY",
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_best-peer"));
        command.arg("member");
        command.env_clear();
        for (k, v) in all.iter().filter(|(k, _)| *k != missing) {
            command.env(k, v);
        }
        let out = command.output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{said}");
        assert!(said.contains(&format!("{missing} is not set")), "{said}");
        assert!(!said.contains("node-key-that-must-never-be-logged"), "{said}");
    }
}

#[test]
fn a_cleartext_platform_off_loopback_refuses_the_start() {
    let out = Command::new(env!("CARGO_BIN_EXE_best-peer"))
        .arg("member")
        .env_clear()
        .env("BEST_PEER_MEMBER_DOOR", "http://platform.example:5180")
        .env("BEST_PEER_MEMBER_ACCOUNT", "account-1")
        .env("BEST_PEER_MEMBER_NODE", "lab-a")
        .env("BEST_PEER_MEMBER_NODE_KEY", "node-key-that-must-never-be-logged")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{said}");
    assert!(said.contains("BEST_PEER_MEMBER_CLEARTEXT=vpn"), "{said}");
}
