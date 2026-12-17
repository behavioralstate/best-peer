//! The binary's help, run as an operator runs it: it answers on its own, without a peer, a driver or an engine.

use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_windlet-node"))
        .args(args)
        .env(
            "WINDLET_NODE_DATA",
            std::env::temp_dir().join("windlet-node-help-has-no-data"),
        )
        .output()
        .unwrap()
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

#[test]
fn help_names_every_command_and_the_settings_an_operator_starts_with() {
    for flag in ["--help", "-h", "help"] {
        let o = run(&[flag]);
        assert!(o.status.success(), "{flag}: {o:?}");
        let text = stdout(&o);
        for named in [
            "windlet-node approve <code>",
            "windlet-node revoke <name>",
            "windlet-node hold",
            "windlet-node release",
            "windlet-node --version",
            "WINDLET_NODE_LISTEN",
            "WINDLET_NODE_ENDPOINT",
            "WINDLET_NODE_DATA",
            "WINDLET_NODE_RUNTIME",
            "WINDLET_NODE_GPU",
            "WINDLET_NODE_DISK_HELPER",
            "default 127.0.0.1:7777",
        ] {
            assert!(text.contains(named), "{flag} does not name {named}: {text}");
        }
    }
}

#[test]
fn a_commands_help_is_its_usage_and_reaches_no_peer() {
    for (command, usage) in [
        ("approve", "usage: windlet-node approve <code>"),
        ("revoke", "usage: windlet-node revoke <name>"),
        ("hold", "usage: windlet-node hold"),
        ("release", "usage: windlet-node release"),
    ] {
        for flag in ["--help", "-h"] {
            let o = run(&[command, flag]);
            assert!(o.status.success(), "{command} {flag}: {o:?}");
            assert!(stdout(&o).starts_with(usage), "{command} {flag}: {o:?}");
        }
        // After the arguments too, where a person adds it on finding they do not know the rest.
        let o = run(&[command, "ABCD-EFGH", "--help"]);
        assert!(
            o.status.success() && stdout(&o).starts_with(usage),
            "{command} … --help: {o:?}"
        );
    }
}

#[test]
fn an_unknown_command_fails_with_the_help() {
    let o = run(&["serve"]);
    assert_eq!(o.status.code(), Some(2));
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.starts_with("unknown command \"serve\"") && err.contains("windlet-node --help"),
        "{err}"
    );
    assert!(o.stdout.is_empty());
}
