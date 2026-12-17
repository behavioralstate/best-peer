//! What the guard lets through to the engine. A member's calls are a few, on its own things: containers and networks
//! it labelled, the images it pulls, and the engine's own answers about itself. Each request is judged here, with what
//! the engine says about the thing it names asked by the server, and anything else is refused, so a fault of the
//! member's, or a member someone else drives, gets nothing past the box it puts its own jobs in.

use serde_json::{Map, Value};

/// The label a member puts on what it makes, with the value `1`.
pub const LABEL: &str = "best-peer";
/// The one label filter a member prunes images by, which no image has, so the prune lets go of what pulls given up
/// hold and removes no image.
pub const NO_IMAGE_HAS_THIS: &str = "best-peer.no-image-has-this";

const SECURITY_OPTIONS: &[&str] = &[
    "no-new-privileges",
    "no-new-privileges:true",
    "seccomp=builtin",
    "apparmor=docker-default",
];

/// What the guard holds a container to, from its command line.
#[derive(Clone, Debug, Default)]
pub struct Rules {
    /// Directories a container's bind may come from, below them.
    pub bind_under: Vec<String>,
    /// Files a container's bind may be, as they are.
    pub bind_files: Vec<String>,
    /// The host addresses a container's port may be published on.
    pub publish_on: Vec<String>,
    /// The caller's uid: no directory a bind comes through may be one it can change.
    pub caller_uid: u32,
}

/// A call as the guard reads it, its path without the API's version.
#[derive(Debug, PartialEq, Eq)]
pub enum Call {
    /// Passed on as it is.
    Plain,
    /// The engine's list of containers, by the member's label.
    ListContainers,
    CreateContainer,
    /// A call on one container, passed on only when it is the member's.
    OnContainer(String),
    /// A pull of `image`, whose reference the guard notes before.
    Pull {
        image: String,
    },
    /// A reference given back to the image the engine held under it before a pull.
    Tag {
        source: String,
        reference: String,
    },
    RemoveImage,
    PruneImages,
    CreateNetwork,
    /// A call on one network, passed on only when it is the member's.
    OnNetwork(String),
    Connect(String),
}

fn versionless(path: &str) -> &str {
    let Some(rest) = path.strip_prefix("/v") else {
        return path;
    };
    let digits = rest.find('/').unwrap_or(rest.len());
    if digits > 0 && rest[..digits].chars().all(|c| c.is_ascii_digit() || c == '.') {
        &rest[digits..]
    } else {
        path
    }
}

/// The query's pairs, decoded.
pub fn query(text: Option<&str>) -> Vec<(String, String)> {
    let decode = |s: &str| -> String {
        let bytes = s.as_bytes();
        let hex = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            match (
                bytes[i],
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            ) {
                (b'%', Some(high), Some(low)) => {
                    out.push(high << 4 | low);
                    i += 3;
                }
                (b'+', _, _) => {
                    out.push(b' ');
                    i += 1;
                }
                (b, _, _) => {
                    out.push(b);
                    i += 1;
                }
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    };
    text.unwrap_or("")
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (decode(k), decode(v)),
            None => (decode(p), String::new()),
        })
        .collect()
}

fn param<'a>(pairs: &'a [(String, String)], name: &str) -> Option<&'a str> {
    pairs.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

/// Whether a `filters` value keeps to what carries `prefix` in its label filter, and filters by nothing that widens it.
fn labelled_filter(pairs: &[(String, String)], wanted: impl Fn(&str) -> bool) -> Result<(), String> {
    let text = param(pairs, "filters").ok_or("it names no label to filter by")?;
    let filters: Value = serde_json::from_str(text).map_err(|_| "its filters are not JSON".to_string())?;
    let labels: Vec<&str> = match filters.get("label") {
        Some(Value::Array(values)) => values.iter().filter_map(Value::as_str).collect(),
        Some(Value::Object(values)) => values.keys().map(String::as_str).collect(),
        _ => Vec::new(),
    };
    if labels.is_empty() || !labels.iter().any(|l| wanted(l)) {
        return Err("it does not filter by the member's label".into());
    }
    Ok(())
}

/// The call a request is, or why it is refused, from its method, path and query alone.
pub fn call(method: &str, path: &str, query_text: Option<&str>) -> Result<Call, String> {
    let path = versionless(path);
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let pairs = query(query_text);
    let refused = || Err(format!("{method} {path} is not a call a member makes"));
    match (method, segments.as_slice()) {
        ("GET" | "HEAD", ["_ping"]) | ("GET", ["version"]) | ("GET", ["info"]) | ("GET", ["events"]) => Ok(Call::Plain),
        ("GET", ["containers", "json"]) => {
            labelled_filter(&pairs, |l| l == LABEL || l.starts_with(&format!("{LABEL}=")))?;
            Ok(Call::ListContainers)
        }
        ("POST", ["containers", "create"]) => Ok(Call::CreateContainer),
        ("POST", ["containers", id, "start" | "stop" | "kill"])
        | ("GET", ["containers", id, "json" | "logs" | "top"])
        | ("DELETE", ["containers", id]) => Ok(Call::OnContainer(id.to_string())),
        ("POST", ["images", "create"]) => {
            if param(&pairs, "fromSrc").is_some() {
                return Err("an image is pulled, never imported".into());
            }
            let from = param(&pairs, "fromImage")
                .filter(|f| !f.is_empty())
                .ok_or("the pull names no image")?;
            let image = match param(&pairs, "tag").filter(|t| !t.is_empty()) {
                Some(tag) if tag.starts_with("sha256:") => format!("{from}@{tag}"),
                Some(tag) => format!("{from}:{tag}"),
                None => from.to_string(),
            };
            Ok(Call::Pull { image })
        }
        ("POST", ["images", "prune"]) => {
            labelled_filter(&pairs, |l| l == NO_IMAGE_HAS_THIS)?;
            Ok(Call::PruneImages)
        }
        ("GET", ["images", name @ .., "json"]) | ("GET", ["distribution", name @ .., "json"]) if !name.is_empty() => {
            Ok(Call::Plain)
        }
        ("POST", ["images", source @ .., "tag"]) if !source.is_empty() => {
            let repo = param(&pairs, "repo")
                .filter(|r| !r.is_empty())
                .ok_or("the tag names no reference")?;
            let tag = param(&pairs, "tag")
                .filter(|t| !t.is_empty())
                .ok_or("the tag names no tag")?;
            Ok(Call::Tag {
                source: source.join("/"),
                reference: format!("{repo}:{tag}"),
            })
        }
        ("DELETE", ["images", name @ ..]) if !name.is_empty() => {
            if matches!(param(&pairs, "force"), Some("1" | "true" | "True")) {
                return Err("an image is removed only when nothing uses it, never by force".into());
            }
            Ok(Call::RemoveImage)
        }
        ("GET", ["networks", id]) if *id != "create" => Ok(Call::Plain),
        ("POST", ["networks", "create"]) => Ok(Call::CreateNetwork),
        ("DELETE", ["networks", id]) => Ok(Call::OnNetwork(id.to_string())),
        ("POST", ["networks", id, "connect"]) => Ok(Call::Connect(id.to_string())),
        _ => refused(),
    }
}

fn object<'a>(value: &'a Value, what: &str) -> Result<&'a Map<String, Value>, String> {
    value.as_object().ok_or_else(|| format!("{what} is not an object"))
}

fn only(map: &Map<String, Value>, allowed: &[&str], what: &str) -> Result<(), String> {
    match map.iter().find(|(k, v)| !v.is_null() && !allowed.contains(&k.as_str())) {
        Some((k, _)) => Err(format!("{what} sets {k}, which a member never sets")),
        None => Ok(()),
    }
}

fn strings(value: Option<&Value>) -> Vec<&str> {
    value
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

fn labelled(map: &Map<String, Value>) -> bool {
    map.get("Labels").and_then(|l| l.get(LABEL)).and_then(Value::as_str) == Some("1")
}

fn device_node(path: &str) -> bool {
    let numbered = |rest: &str| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit());
    path == "/dev/kfd"
        || path.strip_prefix("/dev/dri/renderD").is_some_and(numbered)
        || path.strip_prefix("/dev/dri/card").is_some_and(numbered)
}

/// Whether a container a member asks for is one boxed as a member boxes it: its label on it; no privilege, capability,
/// host namespace or device beyond a GPU's; binds only from where the rules say, each checked by `bind`; ports only on
/// the rules' addresses; and a network that is none, the engine's default, or one `network` says is the member's.
pub fn judge_create(
    body: &Value,
    rules: &Rules,
    bind: impl Fn(&str) -> Result<(), String>,
    network: impl Fn(&str) -> bool,
) -> Result<(), String> {
    let top = object(body, "the container")?;
    only(
        top,
        &["Image", "Cmd", "Env", "User", "ExposedPorts", "Labels", "HostConfig"],
        "the container",
    )?;
    if !labelled(top) {
        return Err(format!("the container does not carry the member's label, {LABEL}=1"));
    }
    let Some(host) = top.get("HostConfig").filter(|h| !h.is_null()) else {
        return Ok(());
    };
    let host = object(host, "its host config")?;
    only(
        host,
        &[
            "AutoRemove",
            "PortBindings",
            "DeviceRequests",
            "Devices",
            "GroupAdd",
            "Mounts",
            "CapDrop",
            "SecurityOpt",
            "ReadonlyRootfs",
            "Tmpfs",
            "PidsLimit",
            "Memory",
            "MemorySwap",
            "NanoCpus",
            "Ulimits",
            "NetworkMode",
            "Init",
            "LogConfig",
        ],
        "its host config",
    )?;
    if let Some(mode) = host.get("NetworkMode").and_then(Value::as_str) {
        if mode != "none" && !network(mode) {
            return Err(format!("its network {mode} is not none, nor one the member made"));
        }
    }
    if let Some(bindings) = host.get("PortBindings").and_then(Value::as_object) {
        for binding in bindings.values().filter_map(Value::as_array).flatten() {
            let ip = binding.get("HostIp").and_then(Value::as_str).unwrap_or("");
            if !rules.publish_on.iter().any(|on| on == ip) {
                return Err(format!("it publishes a port on {ip:?}, where a member publishes none"));
            }
            if binding
                .get("HostPort")
                .and_then(Value::as_str)
                .is_some_and(|p| !p.is_empty())
            {
                return Err("it names the host's port, which the engine picks for a member".into());
            }
        }
    }
    for request in host
        .get("DeviceRequests")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let request = object(request, "a device request")?;
        only(request, &["Driver", "DeviceIDs", "Capabilities"], "a device request")?;
        let ids = strings(request.get("DeviceIDs"));
        let gpu = request.get("Driver").and_then(Value::as_str) == Some("nvidia")
            && !ids.is_empty()
            && ids.iter().all(|id| id.starts_with("GPU-") || id.starts_with("MIG-"))
            && request.get("Capabilities") == Some(&serde_json::json!([["gpu"]]));
        if !gpu {
            return Err("a device request is not for an NVIDIA card a member names".into());
        }
    }
    for device in host.get("Devices").and_then(Value::as_array).into_iter().flatten() {
        let device = object(device, "a device")?;
        only(
            device,
            &["PathOnHost", "PathInContainer", "CgroupPermissions"],
            "a device",
        )?;
        let on_host = device.get("PathOnHost").and_then(Value::as_str).unwrap_or("");
        let inside = device.get("PathInContainer").and_then(Value::as_str).unwrap_or("");
        let permissions = device.get("CgroupPermissions").and_then(Value::as_str).unwrap_or("");
        if !device_node(on_host) || inside != on_host || !matches!(permissions, "r" | "rw") {
            return Err(format!(
                "the device {on_host:?} is not an AMD card's node a member hands over"
            ));
        }
    }
    if strings(host.get("GroupAdd"))
        .iter()
        .any(|g| !g.chars().all(|c| c.is_ascii_digit()))
    {
        return Err("a group it adds is not a number".into());
    }
    for mount in host.get("Mounts").and_then(Value::as_array).into_iter().flatten() {
        let mount = object(mount, "a mount")?;
        only(mount, &["Target", "Source", "Type", "ReadOnly"], "a mount")?;
        if mount.get("Type").and_then(Value::as_str) != Some("bind") {
            return Err("a mount is not a bind".into());
        }
        let source = mount.get("Source").and_then(Value::as_str).unwrap_or("");
        let within = rules.bind_files.iter().any(|f| f == source)
            || rules.bind_under.iter().any(|d| {
                source
                    .strip_prefix(d.trim_end_matches('/'))
                    .is_some_and(|rest| rest.len() > 1 && rest.starts_with('/'))
            });
        if !within {
            return Err(format!("a bind comes from {source}, outside what a member binds"));
        }
        bind(source).map_err(|e| format!("a bind from {source}: {e}"))?;
    }
    if let Some(added) = host.get("CapAdd").filter(|v| !v.is_null()) {
        return Err(format!("it adds capabilities, {added}"));
    }
    if let Some(option) = strings(host.get("SecurityOpt"))
        .into_iter()
        .find(|o| !SECURITY_OPTIONS.contains(o))
    {
        return Err(format!("its security option {option} is not one a member sets"));
    }
    if let Some(tmpfs) = host.get("Tmpfs").and_then(Value::as_object) {
        for (path, options) in tmpfs {
            let options: Vec<&str> = options.as_str().unwrap_or("").split(',').collect();
            if !options.contains(&"nosuid") || !options.contains(&"nodev") {
                return Err(format!("its tmpfs at {path} is not nosuid,nodev"));
            }
        }
    }
    if let Some(log) = host.get("LogConfig").filter(|v| !v.is_null()) {
        if log.get("Type").and_then(Value::as_str) != Some("json-file") {
            return Err("its log is not the engine's json-file".into());
        }
    }
    Ok(())
}

/// Whether a network a member asks for is one of the two it makes: a closed one (`internal`, no address of the host's
/// on it), or its doors' one (a bridge it names, whose containers do not reach each other); each a bridge with its
/// label, and nothing else set.
pub fn judge_network(body: &Value) -> Result<(), String> {
    let top = object(body, "the network")?;
    only(top, &["Name", "Driver", "Internal", "Options", "Labels"], "the network")?;
    if !labelled(top) {
        return Err(format!("the network does not carry the member's label, {LABEL}=1"));
    }
    if top.get("Driver").and_then(Value::as_str) != Some("bridge") {
        return Err("the network is not a bridge".into());
    }
    let options = top
        .get("Options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let text = |name: &str| options.get(name).and_then(Value::as_str);
    let internal = top.get("Internal").and_then(Value::as_bool) == Some(true);
    let closed = internal && options.len() == 1 && text("com.docker.network.bridge.inhibit_ipv4") == Some("true");
    let doors = !internal
        && options.len() == 2
        && text("com.docker.network.bridge.enable_icc") == Some("false")
        && text("com.docker.network.bridge.name").is_some_and(|n| n.starts_with("bp-"));
    if closed || doors {
        Ok(())
    } else {
        Err("the network is neither a closed one nor the doors' one a member makes".into())
    }
}

/// Whether a connection a member asks for names only the container and its aliases.
pub fn judge_connect(body: &Value) -> Result<String, String> {
    let top = object(body, "the connection")?;
    only(top, &["Container", "EndpointConfig"], "the connection")?;
    if let Some(endpoint) = top.get("EndpointConfig").filter(|v| !v.is_null()) {
        only(object(endpoint, "its endpoint")?, &["Aliases"], "its endpoint")?;
    }
    top.get("Container")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| "the connection names no container".into())
}

/// Whether the engine's answer about a container or network says it is the member's.
pub fn ours(answer: &Value) -> bool {
    let labels = answer
        .get("Config")
        .and_then(|c| c.get("Labels"))
        .or_else(|| answer.get("Labels"));
    labels.and_then(|l| l.get(LABEL)).and_then(Value::as_str) == Some("1")
}

/// Whether a bind from `source` is held where the engine reads it: no part of the path is a link, and no directory
/// on the way is one the caller can change, so the path cannot be pointed elsewhere between this check and the mount.
#[cfg(unix)]
pub fn bind_is_held(source: &str, caller_uid: u32) -> Result<(), String> {
    use std::os::unix::fs::MetadataExt;
    let path = std::path::Path::new(source);
    if !path.is_absolute() {
        return Err("the path is not absolute".into());
    }
    let mut at = std::path::PathBuf::from("/");
    let parts: Vec<_> = path.components().skip(1).collect();
    for (i, part) in parts.iter().enumerate() {
        let std::path::Component::Normal(name) = part else {
            return Err("the path has a . or .. in it".into());
        };
        let dir = std::fs::symlink_metadata(&at).map_err(|e| format!("{} cannot be read: {e}", at.display()))?;
        if dir.uid() == caller_uid || dir.mode() & 0o022 != 0 {
            return Err(format!(
                "{} is a directory the member or others can change",
                at.display()
            ));
        }
        at.push(name);
        let meta = std::fs::symlink_metadata(&at).map_err(|e| format!("{} cannot be read: {e}", at.display()))?;
        if meta.file_type().is_symlink() {
            return Err(format!("{} is a link", at.display()));
        }
        let last = i + 1 == parts.len();
        if !last && !meta.is_dir() {
            return Err(format!("{} is not a directory", at.display()));
        }
        if last && !(meta.is_dir() || meta.is_file()) {
            return Err(format!("{} is neither a directory nor a file", at.display()));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn bind_is_held(_source: &str, _caller_uid: u32) -> Result<(), String> {
    Err("the guard checks binds on Linux alone".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rules() -> Rules {
        Rules {
            bind_under: vec!["/var/lib/best-peer-disk".into()],
            bind_files: vec!["/usr/local/bin/best-peer".into()],
            publish_on: vec!["127.77.0.1".into()],
            caller_uid: 999,
        }
    }

    fn job() -> Value {
        json!({
            "Image": "ghcr.io/x/y:1",
            "Cmd": ["python", "train.py"],
            "Env": ["A=1"],
            "User": "65534:65534",
            "ExposedPorts": ["8889/tcp"],
            "Labels": {"best-peer": "1", "best-peer.name": "o-1"},
            "HostConfig": {
                "AutoRemove": false,
                "PortBindings": {"8889/tcp": [{"HostIp": "127.77.0.1", "HostPort": ""}]},
                "DeviceRequests": [{"Driver": "nvidia", "DeviceIDs": ["GPU-1"], "Capabilities": [["gpu"]]}],
                "Mounts": [{"Target": "/input", "Source": "/var/lib/best-peer-disk/o-1/in", "Type": "bind", "ReadOnly": true}],
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges", "seccomp=builtin"],
                "ReadonlyRootfs": true,
                "Tmpfs": {"/tmp": "rw,nosuid,nodev,size=1g"},
                "NetworkMode": "best-peer-o-1",
                "Init": true,
                "LogConfig": {"Type": "json-file", "Config": {"max-size": "10m"}}
            }
        })
    }

    fn judged(body: &Value) -> Result<(), String> {
        judge_create(body, &rules(), |_| Ok(()), |n| n.starts_with("best-peer-"))
    }

    fn with(path: &[&str], value: Value) -> Value {
        let mut body = job();
        let mut at = &mut body;
        for key in &path[..path.len() - 1] {
            at = at.get_mut(*key).unwrap();
        }
        at[path[path.len() - 1]] = value;
        body
    }

    #[test]
    fn a_job_boxed_as_a_member_boxes_it_goes_through() {
        assert_eq!(judged(&job()), Ok(()));
    }

    #[test]
    fn a_container_that_would_reach_the_host_is_refused() {
        for (path, value) in [
            (&["HostConfig", "Privileged"][..], json!(true)),
            (&["HostConfig", "PidMode"][..], json!("host")),
            (&["HostConfig", "CapAdd"][..], json!(["SYS_ADMIN"])),
            (&["HostConfig", "Binds"][..], json!(["/:/host"])),
            (&["HostConfig", "NetworkMode"][..], json!("host")),
            (&["HostConfig", "NetworkMode"][..], json!("container:abc")),
            (&["HostConfig", "SecurityOpt"][..], json!(["seccomp=unconfined"])),
            (
                &["HostConfig", "Devices"][..],
                json!([{"PathOnHost": "/dev/sda", "PathInContainer": "/dev/sda", "CgroupPermissions": "rwm"}]),
            ),
            (
                &["HostConfig", "DeviceRequests"][..],
                json!([{"Driver": "nvidia", "Count": -1, "Capabilities": [["gpu"]]}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/etc", "Type": "bind"}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/var/lib/best-peer-disk", "Type": "bind"}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/var/lib/best-peer-disk-x/a", "Type": "bind"}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/var/lib/best-peer-disk/a", "Type": "bind", "BindOptions": {"Propagation": "rshared"}}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Type": "volume", "Source": "/var/lib/best-peer-disk/a"}]),
            ),
            (
                &["HostConfig", "PortBindings"][..],
                json!({"8889/tcp": [{"HostIp": "0.0.0.0", "HostPort": ""}]}),
            ),
            (
                &["HostConfig", "PortBindings"][..],
                json!({"8889/tcp": [{"HostIp": "127.77.0.1", "HostPort": "22"}]}),
            ),
            (&["HostConfig", "Tmpfs"][..], json!({"/tmp": "rw,exec"})),
            (&["HostConfig", "LogConfig"][..], json!({"Type": "syslog"})),
            (&["Labels"][..], json!({})),
            (&["Entrypoint"][..], json!(["/bin/sh"])),
            (&["HostConfig", "GroupAdd"][..], json!(["docker"])),
        ] {
            assert!(
                judged(&with(path, value.clone())).is_err(),
                "{path:?} = {value} went through"
            );
        }
    }

    #[test]
    fn a_bind_is_passed_to_the_check_and_its_refusal_said() {
        let refused = judge_create(&job(), &rules(), |_| Err("a link".into()), |_| true).unwrap_err();
        assert!(refused.contains("/var/lib/best-peer-disk/o-1/in: a link"), "{refused}");
        let file = with(
            &["HostConfig", "Mounts"],
            json!([{"Target": "/p", "Source": "/usr/local/bin/best-peer", "Type": "bind", "ReadOnly": true}]),
        );
        assert_eq!(judged(&file), Ok(()));
    }

    #[test]
    fn the_calls_a_member_makes_are_read_and_others_refused() {
        assert_eq!(call("GET", "/v1.47/_ping", None), Ok(Call::Plain));
        assert_eq!(call("GET", "/version", None), Ok(Call::Plain));
        assert_eq!(
            call("POST", "/v1.47/containers/abc/stop", Some("t=10")),
            Ok(Call::OnContainer("abc".into()))
        );
        assert_eq!(
            call("POST", "/v1.47/images/create", Some("fromImage=ghcr.io%2Fx%2Fy&tag=1")),
            Ok(Call::Pull {
                image: "ghcr.io/x/y:1".into()
            })
        );
        assert_eq!(
            call("POST", "/v1.47/images/sha256:ab/tag", Some("repo=ghcr.io/x/y&tag=1")),
            Ok(Call::Tag {
                source: "sha256:ab".into(),
                reference: "ghcr.io/x/y:1".into()
            })
        );
        assert_eq!(call("GET", "/v1.47/images/ghcr.io/x/y:1/json", None), Ok(Call::Plain));
        assert_eq!(
            call("GET", "/v1.47/distribution/ghcr.io/x/y:1/json", None),
            Ok(Call::Plain)
        );
        assert_eq!(
            call("DELETE", "/v1.47/images/ghcr.io/x/y:1", None),
            Ok(Call::RemoveImage)
        );
        assert_eq!(
            call(
                "GET",
                "/v1.47/containers/json",
                Some("filters=%7B%22label%22%3A%5B%22best-peer%22%5D%7D")
            ),
            Ok(Call::ListContainers)
        );
        assert_eq!(
            call(
                "POST",
                "/v1.47/images/prune",
                Some("filters=%7B%22label%22%3A%5B%22best-peer.no-image-has-this%22%5D%7D")
            ),
            Ok(Call::PruneImages)
        );
        for (method, path, query) in [
            ("POST", "/v1.47/containers/abc/exec", None),
            ("POST", "/v1.47/exec/abc/start", None),
            ("POST", "/v1.47/build", None),
            ("POST", "/v1.47/commit", None),
            ("PUT", "/v1.47/containers/abc/archive", None),
            ("GET", "/v1.47/containers/abc/export", None),
            ("POST", "/v1.47/containers/abc/attach", None),
            ("POST", "/v1.47/volumes/create", None),
            ("POST", "/v1.47/swarm/init", None),
            ("POST", "/v1.47/plugins/pull", None),
            ("GET", "/v1.47/containers/json", None),
            (
                "GET",
                "/v1.47/containers/json",
                Some("filters=%7B%22status%22%3A%5B%22running%22%5D%7D"),
            ),
            ("POST", "/v1.47/images/prune", None),
            (
                "POST",
                "/v1.47/images/prune",
                Some("filters=%7B%22dangling%22%3A%5B%22false%22%5D%7D"),
            ),
            ("POST", "/v1.47/images/create", Some("fromSrc=-")),
            ("DELETE", "/v1.47/images/ubuntu", Some("force=true")),
            ("POST", "/v1.47/images/load", None),
        ] {
            assert!(
                call(method, path, query).is_err(),
                "{method} {path} {query:?} was let through"
            );
        }
    }

    #[test]
    fn only_the_two_networks_a_member_makes_are_made() {
        let closed = json!({"Name": "best-peer-o-1", "Driver": "bridge", "Internal": true,
            "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"best-peer": "1"}});
        let doors = json!({"Name": "best-peer-doors", "Driver": "bridge",
            "Options": {"com.docker.network.bridge.name": "bp-doors", "com.docker.network.bridge.enable_icc": "false"},
            "Labels": {"best-peer": "1"}});
        assert_eq!(judge_network(&closed), Ok(()));
        assert_eq!(judge_network(&doors), Ok(()));
        for bad in [
            json!({"Name": "n", "Driver": "macvlan", "Internal": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"best-peer": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Options": {"com.docker.network.bridge.name": "docker0", "com.docker.network.bridge.enable_icc": "false"}, "Labels": {"best-peer": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Options": {"com.docker.network.bridge.name": "bp-doors", "com.docker.network.bridge.enable_icc": "true"}, "Labels": {"best-peer": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Internal": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}}),
            json!({"Name": "n", "Driver": "bridge", "Internal": true, "Attachable": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"best-peer": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Labels": {"best-peer": "1"}}),
        ] {
            assert!(judge_network(&bad).is_err(), "{bad} was made");
        }
        assert_eq!(
            judge_connect(&json!({"Container": "abc", "EndpointConfig": {"Aliases": ["side"]}})),
            Ok("abc".into())
        );
        assert!(judge_connect(&json!({"Container": "abc", "EndpointConfig": {"IPAddress": "10.0.0.2"}})).is_err());
    }

    #[test]
    fn a_query_is_decoded_whatever_it_holds() {
        assert_eq!(
            query(Some("fromImage=ghcr.io%2Fx&tag=1+2&bad=%zz&odd=%E2%82%AC&end=%4")),
            vec![
                ("fromImage".to_string(), "ghcr.io/x".to_string()),
                ("tag".to_string(), "1 2".to_string()),
                ("bad".to_string(), "%zz".to_string()),
                ("odd".to_string(), "\u{20ac}".to_string()),
                ("end".to_string(), "%4".to_string()),
            ]
        );
        assert_eq!(query(Some("a=\u{e9}%")), vec![("a".to_string(), "\u{e9}%".to_string())]);
    }

    #[test]
    fn the_engines_answer_says_whose_a_thing_is() {
        assert!(ours(&json!({"Config": {"Labels": {"best-peer": "1"}}})));
        assert!(ours(&json!({"Labels": {"best-peer": "1"}})));
        assert!(!ours(&json!({"Config": {"Labels": {"other": "1"}}})));
        assert!(!ours(&json!({"Labels": null})));
    }

    #[cfg(unix)]
    #[test]
    fn a_bind_is_held_only_through_directories_the_member_cannot_change_and_no_link() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("held");
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o750)).unwrap();
        std::fs::create_dir(root.join("in")).unwrap();
        std::fs::write(root.join("file"), b"x").unwrap();
        symlink("/", root.join("link")).unwrap();
        let open = base.path().join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::create_dir(open.join("in")).unwrap();
        let me = std::fs::metadata(&root)
            .map(|m| std::os::unix::fs::MetadataExt::uid(&m))
            .unwrap();
        let tmp_is_open = std::fs::metadata(base.path().parent().unwrap())
            .map(|m| m.permissions().mode() & 0o022 != 0)
            .unwrap();
        let p = |path: std::path::PathBuf| path.to_string_lossy().to_string();
        if !tmp_is_open {
            assert_eq!(bind_is_held(&p(root.join("in")), me + 1), Ok(()));
            assert_eq!(bind_is_held(&p(root.join("file")), me + 1), Ok(()));
        }
        assert!(
            bind_is_held(&p(root.join("in")), me).is_err(),
            "a directory of the member's own"
        );
        assert!(bind_is_held(&p(root.join("link")), me + 1).is_err());
        assert!(bind_is_held(&p(open.join("in")), me + 1).is_err());
        assert!(bind_is_held(&p(root.join("in").join("..").join("file")), me + 1).is_err());
        assert!(bind_is_held("relative/in", me + 1).is_err());
        assert!(bind_is_held(&p(root.join("missing")), me + 1).is_err());
    }
}
