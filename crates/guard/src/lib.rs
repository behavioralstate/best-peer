//! What the guard lets through to the engine. A member's calls are a few, on its own things: containers and networks
//! it labelled, the images it pulls, and the engine's own answers about itself. Each request is judged here, with what
//! the engine says about the thing it names asked by the server, and anything else is refused, so a fault of the
//! member's, or a member someone else drives, gets nothing past the box it puts its own jobs in.

use std::collections::HashMap;
use std::sync::Mutex;

use serde_json::{Map, Value};

/// The label a member puts on what it makes, with the value `1`.
pub const LABEL: &str = "windlet-node";
/// The one label filter a member prunes images by, which no image has, so the prune lets go of what pulls given up
/// hold and removes no image.
pub const NO_IMAGE_HAS_THIS: &str = "windlet-node.no-image-has-this";
/// The one network a member's doors run on, and the bridge the host's firewall knows it by.
pub const DOORS_NETWORK: &str = "windlet-node-doors";
pub const DOORS_BRIDGE: &str = "bp-doors";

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
            if !matches!(param(&pairs, "force"), None | Some("" | "0" | "false")) {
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
    match map.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(format!("{what} sets {k}, which a member never sets")),
        None => Ok(()),
    }
}

/// The body as the guard judges and passes it on: every key set to null left out, which the engine reads as not set,
/// and refused when two keys of one object differ only in case, or a key is not plain ASCII, since the engine matches a
/// key by case folding, `ſ` as `s` among others, and would take the one the guard did not judge.
pub fn canonical(value: &mut Value) -> Result<(), String> {
    match value {
        Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            let mut seen = std::collections::HashSet::new();
            for key in map.keys() {
                if !key.is_ascii() {
                    return Err(format!("it sets {key:?}, a key that is not plain ASCII"));
                }
                if !seen.insert(key.to_ascii_lowercase()) {
                    return Err(format!("it sets {key} twice, in two cases"));
                }
            }
            map.values_mut().try_for_each(canonical)
        }
        Value::Array(items) => items.iter_mut().try_for_each(canonical),
        _ => Ok(()),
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

/// Whether a container a member asks for is one boxed as a member boxes it: its label on it; every capability dropped and
/// no new privileges; no privilege, host namespace or device beyond a GPU's; binds only from where the rules say, each
/// checked by `bind`, and a file bound read-only; ports only on the rules' addresses; and a network that is none or one
/// `network` says is the member's, never the engine's default, which reaches what the member's own user may not.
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
    let host = top
        .get("HostConfig")
        .filter(|h| !h.is_null())
        .ok_or("it has no host config, so it would get the engine's defaults")?;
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
    let mode = host
        .get("NetworkMode")
        .and_then(Value::as_str)
        .ok_or("it names no network, so it would be on the engine's default one")?;
    if mode != "none" && !(network_name(mode) && network(mode)) {
        return Err(format!("its network {mode} is not none, nor one the member made"));
    }
    if !strings(host.get("CapDrop")).contains(&"ALL") {
        return Err("it does not drop every capability".into());
    }
    if !strings(host.get("SecurityOpt"))
        .iter()
        .any(|o| *o == "no-new-privileges" || *o == "no-new-privileges:true")
    {
        return Err("it does not keep its processes from gaining privileges".into());
    }
    if let Some(bindings) = host.get("PortBindings").and_then(Value::as_object) {
        for binding in bindings.values().filter_map(Value::as_array).flatten() {
            only(
                object(binding, "a port binding")?,
                &["HostIp", "HostPort"],
                "a port binding",
            )?;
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
        let file = rules.bind_files.iter().any(|f| f == source);
        if file && mount.get("ReadOnly").and_then(Value::as_bool) != Some(true) {
            return Err(format!(
                "the file {source} is bound writable, where a member binds it read-only"
            ));
        }
        let within = file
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
        only(object(log, "its log")?, &["Type", "Config"], "its log")?;
        if log.get("Type").and_then(Value::as_str) != Some("json-file") {
            return Err("its log is not the engine's json-file".into());
        }
    }
    Ok(())
}

/// Whether a network a member asks for is one of the two it makes: a closed one (`internal`, no address of the host's
/// on it), or its doors' one, [`DOORS_NETWORK`] on the bridge [`DOORS_BRIDGE`] the host's firewall knows, whose
/// containers do not reach each other; each a bridge with its label, and nothing else set.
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
        && top.get("Name").and_then(Value::as_str) == Some(DOORS_NETWORK)
        && options.len() == 2
        && text("com.docker.network.bridge.enable_icc") == Some("false")
        && text("com.docker.network.bridge.name") == Some(DOORS_BRIDGE);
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

/// Whether the engine's answer about a network says it is one a member's container may be on: the member's, and a
/// closed one or the doors' one as [`judge_network`] lets a member make them, so a network the member's label was put
/// on some other way, open to the host's network, is not.
pub fn member_network(answer: &Value) -> bool {
    let options = answer.get("Options");
    let text = |name: &str| options.and_then(|o| o.get(name)).and_then(Value::as_str);
    ours(answer)
        && answer.get("Driver").and_then(Value::as_str) == Some("bridge")
        && ((answer.get("Internal").and_then(Value::as_bool) == Some(true)
            && text("com.docker.network.bridge.inhibit_ipv4") == Some("true"))
            || (answer.get("Name").and_then(Value::as_str) == Some(DOORS_NETWORK)
                && text("com.docker.network.bridge.name") == Some(DOORS_BRIDGE)
                && text("com.docker.network.bridge.enable_icc") == Some("false")))
}

/// Whether `name` reads as a network's name the engine gives, and as nothing else in a path.
fn network_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        && !matches!(name, "default" | "bridge" | "host")
}

/// What the guard asks the engine about the thing a call names.
pub trait Engine {
    /// The engine's JSON answer to a GET of `path`, `None` when it has no such thing.
    fn read(&self, path: &str) -> impl std::future::Future<Output = Result<Option<Value>, String>> + Send;
}

/// The guard's decisions, with what it remembers between calls: for each reference a pull named, the image the engine
/// held under it before, which is the one image the reference may be given back to.
pub struct Guard<E> {
    engine: E,
    rules: Rules,
    before: Mutex<HashMap<String, String>>,
}

impl<E: Engine + Sync> Guard<E> {
    pub fn engine(&self) -> &E {
        &self.engine
    }

    pub fn new(engine: E, rules: Rules) -> Self {
        Guard {
            engine,
            rules,
            before: Mutex::new(HashMap::new()),
        }
    }

    /// Whether the container or network at `path` is the member's; one the engine does not have is left to the
    /// engine to say so.
    async fn is_ours(&self, path: &str, what: &str) -> Result<(), String> {
        match self.engine.read(path).await? {
            None => Ok(()),
            Some(answer) if ours(&answer) => Ok(()),
            Some(_) => Err(format!("the {what} is not one the member made")),
        }
    }

    async fn network_is_ours(&self, name: &str) -> bool {
        network_name(name)
            && matches!(self.engine.read(&format!("/networks/{name}")).await, Ok(Some(answer)) if member_network(&answer))
    }

    /// The body to pass on to the engine for this request, or why it is refused. A body the guard judged is passed on
    /// as the guard read it, written again, so the engine reads only what was judged: a key given twice, which a reader
    /// may take either way, reaches it once.
    pub async fn decide(&self, method: &str, path: &str, query: Option<&str>, body: &[u8]) -> Result<Vec<u8>, String> {
        let json = || {
            let mut value = serde_json::from_slice::<Value>(body).map_err(|_| "its body is not JSON".to_string())?;
            canonical(&mut value)?;
            Ok::<_, String>(value)
        };
        let judged = |value: &Value| serde_json::to_vec(value).map_err(|e| e.to_string());
        let called = call(method, path, query)?;
        if !matches!(called, Call::CreateContainer | Call::CreateNetwork | Call::Connect(_)) && !body.is_empty() {
            return Err("it carries a body, where the call a member makes carries none".into());
        }
        match called {
            Call::Plain | Call::ListContainers | Call::RemoveImage | Call::PruneImages => Ok(Vec::new()),
            Call::CreateContainer => {
                let value = json()?;
                let mode = value
                    .get("HostConfig")
                    .and_then(|h| h.get("NetworkMode"))
                    .and_then(Value::as_str)
                    .filter(|m| *m != "none")
                    .map(str::to_string);
                let network_ok = match &mode {
                    Some(name) => self.network_is_ours(name).await,
                    None => true,
                };
                let caller = self.rules.caller_uid;
                judge_create(
                    &value,
                    &self.rules,
                    |source| bind_is_held(source, caller),
                    |_| network_ok,
                )?;
                judged(&value)
            }
            Call::OnContainer(id) => {
                self.is_ours(&format!("/containers/{id}/json"), "container").await?;
                Ok(Vec::new())
            }
            Call::OnNetwork(id) => {
                self.is_ours(&format!("/networks/{id}"), "network").await?;
                Ok(Vec::new())
            }
            Call::CreateNetwork => {
                let value = json()?;
                judge_network(&value)?;
                judged(&value)
            }
            Call::Connect(network) => {
                let value = json()?;
                let container = judge_connect(&value)?;
                if !self.network_is_ours(&network).await {
                    return Err("the network is not one the member made".into());
                }
                self.is_ours(&format!("/containers/{container}/json"), "container")
                    .await?;
                judged(&value)
            }
            Call::Pull { image } => {
                let held = self
                    .engine
                    .read(&format!("/images/{image}/json"))
                    .await
                    .ok()
                    .flatten()
                    .and_then(|a| a.get("Id").and_then(Value::as_str).map(str::to_string));
                let mut before = self.before.lock().unwrap();
                match held {
                    Some(id) => {
                        before.insert(image, id);
                    }
                    None => {
                        before.remove(&image);
                    }
                }
                Ok(Vec::new())
            }
            Call::Tag { source, reference } => {
                let mut before = self.before.lock().unwrap();
                match before.get(&reference) {
                    Some(id) if *id == source => {
                        before.remove(&reference);
                        Ok(Vec::new())
                    }
                    _ => Err(format!(
                        "{reference} is given back only to the image the engine held under it before the member pulled it"
                    )),
                }
            }
        }
    }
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
            bind_under: vec!["/var/lib/windlet-node-disk".into()],
            bind_files: vec!["/usr/local/bin/windlet-node".into()],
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
            "Labels": {"windlet-node": "1", "windlet-node.name": "o-1"},
            "HostConfig": {
                "AutoRemove": false,
                "PortBindings": {"8889/tcp": [{"HostIp": "127.77.0.1", "HostPort": ""}]},
                "DeviceRequests": [{"Driver": "nvidia", "DeviceIDs": ["GPU-1"], "Capabilities": [["gpu"]]}],
                "Mounts": [{"Target": "/input", "Source": "/var/lib/windlet-node-disk/o-1/in", "Type": "bind", "ReadOnly": true}],
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges", "seccomp=builtin"],
                "ReadonlyRootfs": true,
                "Tmpfs": {"/tmp": "rw,nosuid,nodev,size=1g"},
                "NetworkMode": "windlet-node-o-1",
                "Init": true,
                "LogConfig": {"Type": "json-file", "Config": {"max-size": "10m"}}
            }
        })
    }

    fn judged(body: &Value) -> Result<(), String> {
        judge_create(body, &rules(), |_| Ok(()), |n| n.starts_with("windlet-node-"))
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
                json!([{"Target": "/h", "Source": "/var/lib/windlet-node-disk", "Type": "bind"}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/var/lib/windlet-node-disk-x/a", "Type": "bind"}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Source": "/var/lib/windlet-node-disk/a", "Type": "bind", "BindOptions": {"Propagation": "rshared"}}]),
            ),
            (
                &["HostConfig", "Mounts"][..],
                json!([{"Target": "/h", "Type": "volume", "Source": "/var/lib/windlet-node-disk/a"}]),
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
        assert!(
            refused.contains("/var/lib/windlet-node-disk/o-1/in: a link"),
            "{refused}"
        );
        let file = with(
            &["HostConfig", "Mounts"],
            json!([{"Target": "/p", "Source": "/usr/local/bin/windlet-node", "Type": "bind", "ReadOnly": true}]),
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
                Some("filters=%7B%22label%22%3A%5B%22windlet-node%22%5D%7D")
            ),
            Ok(Call::ListContainers)
        );
        assert_eq!(
            call(
                "POST",
                "/v1.47/images/prune",
                Some("filters=%7B%22label%22%3A%5B%22windlet-node.no-image-has-this%22%5D%7D")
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
    fn a_key_the_engine_folds_onto_a_judged_one_is_refused() {
        let mut long_s = json!({"HostConfig": {"PortBindings": {"8889/tcp": [{"HostIp": "127.77.0.1", "HostPort": "", "Ho\u{17f}tIp": "0.0.0.0"}]}}});
        assert!(canonical(&mut long_s).unwrap_err().contains("not plain ASCII"));
        let mut kelvin = json!({"\u{212a}ind": 1});
        assert!(canonical(&mut kelvin).is_err());
        let extra = json!({"HostIp": "127.77.0.1", "HostPort": "", "Extra": "x"});
        assert!(
            only(extra.as_object().unwrap(), &["HostIp", "HostPort"], "a port binding")
                .unwrap_err()
                .contains("Extra")
        );
    }

    #[test]
    fn only_the_two_networks_a_member_makes_are_made() {
        let closed = json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Internal": true,
            "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"windlet-node": "1"}});
        let doors = json!({"Name": "windlet-node-doors", "Driver": "bridge",
            "Options": {"com.docker.network.bridge.name": "bp-doors", "com.docker.network.bridge.enable_icc": "false"},
            "Labels": {"windlet-node": "1"}});
        assert_eq!(judge_network(&closed), Ok(()));
        assert_eq!(judge_network(&doors), Ok(()));
        for bad in [
            json!({"Name": "n", "Driver": "macvlan", "Internal": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"windlet-node": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Options": {"com.docker.network.bridge.name": "docker0", "com.docker.network.bridge.enable_icc": "false"}, "Labels": {"windlet-node": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Options": {"com.docker.network.bridge.name": "bp-doors", "com.docker.network.bridge.enable_icc": "true"}, "Labels": {"windlet-node": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Internal": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}}),
            json!({"Name": "n", "Driver": "bridge", "Internal": true, "Attachable": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}, "Labels": {"windlet-node": "1"}}),
            json!({"Name": "n", "Driver": "bridge", "Labels": {"windlet-node": "1"}}),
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
        assert!(ours(&json!({"Config": {"Labels": {"windlet-node": "1"}}})));
        assert!(ours(&json!({"Labels": {"windlet-node": "1"}})));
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

    #[test]
    fn a_container_that_would_get_the_engines_defaults_or_keep_its_privileges_is_refused() {
        let mut bare = job();
        bare.as_object_mut().unwrap().remove("HostConfig");
        assert!(judged(&bare).unwrap_err().contains("no host config"));
        let mut defaulted = job();
        defaulted["HostConfig"].as_object_mut().unwrap().remove("NetworkMode");
        assert!(judged(&defaulted).unwrap_err().contains("names no network"));
        for mode in ["default", "bridge", "windlet-node-../x", ""] {
            assert!(
                judged(&with(&["HostConfig", "NetworkMode"], json!(mode))).is_err(),
                "{mode}"
            );
        }
        assert!(judged(&with(&["HostConfig", "CapDrop"], json!(["NET_RAW"])))
            .unwrap_err()
            .contains("every capability"));
        assert!(
            judged(&with(&["HostConfig", "SecurityOpt"], json!(["seccomp=builtin"])))
                .unwrap_err()
                .contains("gaining privileges")
        );
        assert_eq!(judged(&with(&["HostConfig", "NetworkMode"], json!("none"))), Ok(()));
    }

    #[test]
    fn the_members_binary_is_bound_read_only_and_never_writable() {
        let file = |read_only: Value| {
            with(
                &["HostConfig", "Mounts"],
                json!([{"Target": "/windlet-node-member-proxy", "Source": "/usr/local/bin/windlet-node", "Type": "bind", "ReadOnly": read_only}]),
            )
        };
        assert_eq!(judged(&file(json!(true))), Ok(()));
        for writable in [json!(false), Value::Null] {
            assert!(
                judged(&file(writable.clone())).unwrap_err().contains("read-only"),
                "{writable}"
            );
        }
    }

    #[test]
    fn the_doors_network_is_the_one_the_firewall_knows_by_name_and_bridge() {
        let doors = |name: &str, bridge: &str| {
            json!({"Name": name, "Driver": "bridge", "Labels": {"windlet-node": "1"},
                "Options": {"com.docker.network.bridge.name": bridge, "com.docker.network.bridge.enable_icc": "false"}})
        };
        assert_eq!(judge_network(&doors(DOORS_NETWORK, DOORS_BRIDGE)), Ok(()));
        assert!(judge_network(&doors(DOORS_NETWORK, "bp-x")).is_err());
        assert!(judge_network(&doors("other", DOORS_BRIDGE)).is_err());
        assert!(member_network(&doors(DOORS_NETWORK, DOORS_BRIDGE)));
        assert!(!member_network(&doors(DOORS_NETWORK, "bp-x")));
        assert!(!member_network(
            &json!({"Name": "open", "Driver": "bridge", "Labels": {"windlet-node": "1"}, "Internal": false})
        ));
        assert!(member_network(
            &json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Labels": {"windlet-node": "1"}, "Internal": true, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}})
        ));
        assert!(!member_network(
            &json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Internal": true})
        ));
    }

    #[test]
    fn an_image_is_removed_by_force_under_no_spelling_of_it() {
        for force in ["", "0", "false"] {
            assert_eq!(
                call("DELETE", "/images/x", Some(&format!("force={force}"))),
                Ok(Call::RemoveImage),
                "{force}"
            );
        }
        assert_eq!(call("DELETE", "/images/x", None), Ok(Call::RemoveImage));
        for force in ["1", "true", "True", "TRUE", "yes", "on", "t", "%31"] {
            assert!(
                call("DELETE", "/images/x", Some(&format!("force={force}"))).is_err(),
                "{force}"
            );
        }
    }

    /// An engine that holds what it is given, by path.
    struct Fake(HashMap<String, Value>);

    impl Engine for Fake {
        async fn read(&self, path: &str) -> Result<Option<Value>, String> {
            Ok(self.0.get(path).cloned())
        }
    }

    fn guard(held: &[(&str, Value)]) -> Guard<Fake> {
        let mut rules = rules();
        rules.bind_under.clear();
        rules.bind_files.clear();
        Guard::new(
            Fake(held.iter().map(|(p, v)| (p.to_string(), v.clone())).collect()),
            rules,
        )
    }

    fn closed() -> (&'static str, Value) {
        (
            "/networks/windlet-node-o-1",
            json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Internal": true, "Labels": {"windlet-node": "1"}, "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}}),
        )
    }

    fn unmounted() -> Value {
        let mut body = job();
        body["HostConfig"].as_object_mut().unwrap().remove("Mounts");
        body
    }

    #[tokio::test]
    async fn the_engine_reads_only_what_was_judged_with_a_key_given_twice_once() {
        let guard = guard(&[closed()]);
        let text = unmounted().to_string();
        let twice = text.replacen(
            "\"HostConfig\":{",
            "\"HostConfig\":{\"Privileged\":true},\"HostConfig\":{",
            1,
        );
        assert_ne!(twice, text);
        let passed = guard
            .decide("POST", "/v1.47/containers/create", None, twice.as_bytes())
            .await
            .unwrap();
        let passed: Value = serde_json::from_slice(&passed).unwrap();
        assert_eq!(passed, unmounted());
        assert!(!String::from_utf8(serde_json::to_vec(&passed).unwrap())
            .unwrap()
            .contains("Privileged"));
    }

    #[tokio::test]
    async fn a_container_on_a_network_the_member_did_not_make_is_refused() {
        let open = (
            "/networks/windlet-node-o-1",
            json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Internal": false, "Labels": {"windlet-node": "1"}}),
        );
        let body = unmounted().to_string();
        assert!(guard(&[open])
            .decide("POST", "/containers/create", None, body.as_bytes())
            .await
            .is_err());
        assert!(guard(&[])
            .decide("POST", "/containers/create", None, body.as_bytes())
            .await
            .is_err());
        assert!(guard(&[closed()])
            .decide("POST", "/containers/create", None, body.as_bytes())
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn a_call_on_a_container_or_network_of_someone_elses_is_refused_and_one_the_engine_lacks_is_its_to_answer() {
        let guard = guard(&[
            (
                "/containers/mine/json",
                json!({"Config": {"Labels": {"windlet-node": "1"}}}),
            ),
            ("/containers/owners/json", json!({"Config": {"Labels": {}}})),
            ("/networks/owners", json!({"Labels": {}})),
            closed(),
        ]);
        assert!(guard.decide("POST", "/containers/mine/stop", None, b"").await.is_ok());
        assert!(guard
            .decide("POST", "/containers/owners/stop", None, b"")
            .await
            .unwrap_err()
            .contains("not one the member made"));
        assert!(guard.decide("DELETE", "/containers/gone", None, b"").await.is_ok());
        assert!(guard.decide("DELETE", "/networks/owners", None, b"").await.is_err());
        let connect = json!({"Container": "owners"}).to_string();
        assert!(guard
            .decide("POST", "/networks/windlet-node-o-1/connect", None, connect.as_bytes())
            .await
            .is_err());
        let connect = json!({"Container": "mine", "EndpointConfig": {"Aliases": ["door"]}}).to_string();
        assert!(guard
            .decide("POST", "/networks/windlet-node-o-1/connect", None, connect.as_bytes())
            .await
            .is_ok());
        assert!(guard
            .decide("POST", "/networks/owners/connect", None, connect.as_bytes())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn a_reference_is_given_back_only_to_the_image_it_named_before_the_members_pull() {
        let guard = guard(&[("/images/ghcr.io/x/y:1/json", json!({"Id": "sha256:old"}))]);
        let tag = |source: &str| format!("/images/{source}/tag");
        let back = Some("repo=ghcr.io/x/y&tag=1");
        assert!(
            guard.decide("POST", &tag("sha256:old"), back, b"").await.is_err(),
            "no pull yet"
        );
        assert!(guard
            .decide("POST", "/images/create", Some("fromImage=ghcr.io/x/y&tag=1"), b"")
            .await
            .is_ok());
        assert!(guard.decide("POST", &tag("sha256:other"), back, b"").await.is_err());
        assert!(guard.decide("POST", &tag("sha256:old"), back, b"").await.is_ok());
        assert!(
            guard.decide("POST", &tag("sha256:old"), back, b"").await.is_err(),
            "once"
        );
        assert!(guard
            .decide("POST", "/images/create", Some("fromImage=ghcr.io/x/new&tag=1"), b"")
            .await
            .is_ok());
        assert!(
            guard
                .decide("POST", &tag("sha256:old"), Some("repo=ghcr.io/x/new&tag=1"), b"")
                .await
                .is_err(),
            "nothing was held under it"
        );
    }

    #[tokio::test]
    async fn a_key_set_to_null_is_left_out_and_two_keys_in_two_cases_are_refused_since_the_engine_reads_either() {
        let guard = guard(&[closed()]);
        let mut body = unmounted();
        body["hostconfig"] = Value::Null;
        body["HostConfig"]["capdrop"] = Value::Null;
        let passed = guard
            .decide("POST", "/containers/create", None, body.to_string().as_bytes())
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&passed).unwrap(),
            unmounted(),
            "the nulls are not passed on"
        );
        let mut twins = unmounted();
        twins["hostconfig"] = json!({"Privileged": true});
        assert!(guard
            .decide("POST", "/containers/create", None, twins.to_string().as_bytes())
            .await
            .unwrap_err()
            .contains("two cases"));
        let mut nested = unmounted();
        nested["HostConfig"]["capdrop"] = json!([]);
        assert!(guard
            .decide("POST", "/containers/create", None, nested.to_string().as_bytes())
            .await
            .is_err());
        let mut network = json!({"Name": "windlet-node-o-2", "Driver": "bridge", "Internal": true, "Labels": {"windlet-node": "1"},
            "Options": {"com.docker.network.bridge.inhibit_ipv4": "true"}});
        assert!(guard
            .decide("POST", "/networks/create", None, network.to_string().as_bytes())
            .await
            .is_ok());
        network["options"] = json!({});
        assert!(guard
            .decide("POST", "/networks/create", None, network.to_string().as_bytes())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn a_call_that_takes_no_body_is_refused_one_so_a_form_cannot_change_what_was_judged() {
        let guard = guard(&[(
            "/containers/mine/json",
            json!({"Config": {"Labels": {"windlet-node": "1"}}}),
        )]);
        for (method, path, query) in [
            ("POST", "/images/create", Some("fromImage=ghcr.io/x/y&tag=1")),
            (
                "POST",
                "/images/prune",
                Some("filters=%7B%22label%22%3A%5B%22windlet-node.no-image-has-this%22%5D%7D"),
            ),
            ("POST", "/v1.24/containers/mine/start", None),
            ("GET", "/_ping", None),
        ] {
            assert!(guard.decide(method, path, query, b"").await.is_ok(), "{method} {path}");
            let form = b"fromImage=&fromSrc=http://169.254.169.254/x";
            assert!(
                guard
                    .decide(method, path, query, form)
                    .await
                    .unwrap_err()
                    .contains("carries a body"),
                "{method} {path}"
            );
        }
    }

    #[test]
    fn a_closed_network_the_engine_answers_for_is_the_members_only_with_no_address_of_the_hosts_on_it() {
        let closed = |options: Value| json!({"Name": "windlet-node-o-1", "Driver": "bridge", "Internal": true, "Labels": {"windlet-node": "1"}, "Options": options});
        assert!(member_network(&closed(
            json!({"com.docker.network.bridge.inhibit_ipv4": "true"})
        )));
        assert!(!member_network(&closed(json!({}))));
    }
}
