use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use futures::future::BoxFuture;

pub const LONGEST_NAME: usize = 255;
pub const LONGEST_TAG: usize = 128;
pub const DEFAULT_REGISTRIES: [&str; 3] = ["docker.io", "ghcr.io", "nvcr.io"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    Local,
    Unlisted,
}

pub fn registry(reference: &str) -> String {
    let name = reference.split('@').next().unwrap_or(reference);
    match name.split_once('/') {
        Some((first, _)) if domain(first) => canonical_registry(first),
        _ => "docker.io".into(),
    }
}

fn domain(first: &str) -> bool {
    first.contains(['.', ':']) || first == "localhost" || first.chars().any(|c| c.is_ascii_uppercase())
}

pub fn canonical_registry(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    match name.as_str() {
        "index.docker.io" | "registry-1.docker.io" => "docker.io".into(),
        _ => name,
    }
}

pub fn registry_host(registry: &str) -> &str {
    if let Some(v6) = registry.strip_prefix('[') {
        return v6.split(']').next().unwrap_or(v6);
    }
    registry.rsplit_once(':').map_or(registry, |(host, _)| host)
}

pub fn admitted(reference: &str, allowed: Option<&[String]>) -> Result<(), Refused> {
    let registry = registry(reference);
    if local(&registry) {
        return Err(Refused::Local);
    }
    match allowed.is_none_or(|list| list.contains(&registry)) {
        true => Ok(()),
        false => Err(Refused::Unlisted),
    }
}

pub fn local(registry: &str) -> bool {
    let host = registry_host(registry).to_ascii_lowercase();
    host == "localhost" || host.ends_with(".localhost") || host.parse::<IpAddr>().is_ok_and(|ip| !public(ip))
}

pub fn named_by_default_port(registry: &str) -> bool {
    !registry.starts_with('[') && (registry.ends_with(":443") || registry.ends_with(":80"))
        || registry.starts_with('[') && (registry.ends_with("]:443") || registry.ends_with("]:80"))
}

pub fn lookup_name(registry: &str) -> String {
    match registry {
        "docker.io" => "registry-1.docker.io".into(),
        _ => registry_host(registry).to_string(),
    }
}

pub fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_unspecified()
        || a == 0
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || (a == 100 && (64..128).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || a >= 240)
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let s = ip.segments();
    let embedded = Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    if let Some(v4) = ip.to_ipv4_mapped() {
        return public_v4(v4);
    }
    if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] || (s[..6] == [0; 6] && !ip.is_loopback() && !ip.is_unspecified()) {
        return public_v4(embedded);
    }
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (s[0] & 0xfe00) == 0xfc00
        || (s[0] & 0xffc0) == 0xfe80
        || (s[0] & 0xffc0) == 0xfec0)
}

pub type Lookup = Arc<dyn Fn(String) -> BoxFuture<'static, std::io::Result<Vec<IpAddr>>> + Send + Sync>;

#[derive(Clone)]
pub struct Resolve(pub Lookup);

impl Resolve {
    pub fn new(
        lookup: impl Fn(String) -> BoxFuture<'static, std::io::Result<Vec<IpAddr>>> + Send + Sync + 'static,
    ) -> Self {
        Resolve(Arc::new(lookup))
    }

    pub async fn lookup(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        (self.0)(host.to_string()).await
    }
}

impl Default for Resolve {
    fn default() -> Self {
        Resolve::new(|host| {
            Box::pin(async move {
                Ok(tokio::net::lookup_host((host.as_str(), 443))
                    .await?
                    .map(|a| a.ip())
                    .collect())
            })
        })
    }
}

impl std::fmt::Debug for Resolve {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Resolve")
    }
}

pub fn readable(reference: &str) -> bool {
    let (rest, digest) = match reference.split_once('@') {
        Some((rest, digest)) => (rest, Some(digest)),
        None => (reference, None),
    };
    let after_slash = rest.rfind('/').map_or(0, |i| i + 1);
    let (name, tag) = match rest[after_slash..].rfind(':') {
        Some(i) => (&rest[..after_slash + i], Some(&rest[after_slash + i + 1..])),
        None => (rest, None),
    };
    named(name) && tag.is_none_or(tagged) && digest.is_none_or(digested)
}

fn named(name: &str) -> bool {
    if name.is_empty() || name.len() > LONGEST_NAME {
        return false;
    }
    let (domain, path) = match name.split_once('/') {
        Some((first, rest)) if domain(first) => (Some(first), rest),
        _ => (None, name),
    };
    if domain.is_none() && path.len() == 64 && path.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    domain.is_none_or(hosted) && path.split('/').all(component)
}

fn hosted(domain: &str) -> bool {
    let (host, port) = match domain.strip_prefix('[') {
        Some(v6) => {
            let Some((address, after)) = v6.split_once(']') else {
                return false;
            };
            if address.is_empty() || !address.chars().all(|c| c.is_ascii_hexdigit() || c == ':') {
                return false;
            }
            match after {
                "" => (None, None),
                _ => match after.strip_prefix(':') {
                    Some(port) => (None, Some(port)),
                    None => return false,
                },
            }
        }
        None => match domain.split_once(':') {
            Some((host, port)) => (Some(host), Some(port)),
            None => (Some(domain), None),
        },
    };
    let port_reads = port.is_none_or(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    let host_reads = host.is_none_or(|h| {
        h.split('.').all(|part| {
            let b = part.as_bytes();
            !b.is_empty()
                && b[0].is_ascii_alphanumeric()
                && b[b.len() - 1].is_ascii_alphanumeric()
                && b.iter().all(|c| c.is_ascii_alphanumeric() || *c == b'-')
        })
    });
    port_reads && host_reads
}

fn component(part: &str) -> bool {
    let lower = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    let mut chars = part.chars().peekable();
    if !chars.peek().is_some_and(|c| lower(*c)) {
        return false;
    }
    while let Some(c) = chars.next() {
        match c {
            c if lower(c) => continue,
            '.' => {}
            '_' => {
                chars.next_if_eq(&'_');
            }
            '-' => while chars.next_if_eq(&'-').is_some() {},
            _ => return false,
        }
        if !chars.peek().is_some_and(|c| lower(*c)) {
            return false;
        }
    }
    true
}

fn tagged(tag: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    tag.len() <= LONGEST_TAG
        && tag.chars().next().is_some_and(word)
        && tag.chars().all(|c| word(c) || c == '.' || c == '-')
}

fn digested(digest: &str) -> bool {
    let Some((algorithm, hex)) = digest.split_once(':') else {
        return false;
    };
    let algorithm_reads = algorithm.split(['+', '.', '-', '_']).all(|part| {
        part.chars().next().is_some_and(|c| c.is_ascii_alphabetic()) && part.chars().all(|c| c.is_ascii_alphanumeric())
    });
    algorithm_reads && hex.len() >= 32 && hex.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIGEST: &str = "sha256:6f8a2e3c9d1b4a5f7e0c2d4b6a8f1e3c5d7b9a0f2e4c6d8b1a3f5e7c9d0b2a4f";

    fn listed() -> Vec<String> {
        ["docker.io", "ghcr.io", "nvcr.io"]
            .iter()
            .map(|r| r.to_string())
            .collect()
    }

    #[test]
    fn a_reference_names_its_registry_as_docker_does() {
        for (reference, expected) in [
            ("ubuntu", "docker.io"),
            ("ubuntu:24.04", "docker.io"),
            ("library/ubuntu", "docker.io"),
            ("user/repo:1", "docker.io"),
            ("localhost:5000", "docker.io"),
            ("index.docker.io/library/ubuntu", "docker.io"),
            ("registry-1.docker.io/user/repo", "docker.io"),
            ("Docker.IO/user/repo", "docker.io"),
            ("ghcr.io/example/train:1", "ghcr.io"),
            ("nvcr.io/nvidia/pytorch:24.01-py3", "nvcr.io"),
            ("localhost/x", "localhost"),
            ("localhost:5000/x", "localhost:5000"),
            ("[::1]:5000/x", "[::1]:5000"),
            ("registry.example:443/x/y", "registry.example:443"),
        ] {
            assert_eq!(registry(reference), expected, "{reference}");
        }
        assert_eq!(registry(&format!("ghcr.io/x@{DIGEST}")), "ghcr.io");
        assert_eq!(registry(&format!("x@{DIGEST}")), "docker.io");
    }

    #[test]
    fn with_any_registry_allowed_a_public_one_runs_and_a_local_one_is_refused() {
        for good in [
            "busybox",
            "user/repo",
            "ghcr.io/example/train:1",
            "quay.io/x",
            "registry.example/x",
            "registry.example:5000/x",
        ] {
            assert_eq!(admitted(good, None), Ok(()), "{good}");
        }
        assert_eq!(admitted("localhost:5000/x", None), Err(Refused::Local));
    }

    #[test]
    fn a_registry_named_with_its_schemes_default_port_is_told_apart() {
        for named in ["ghcr.io:443", "registry.example:80", "[2001:db8::1]:443"] {
            assert!(named_by_default_port(named), "{named}");
        }
        for plain in ["ghcr.io", "registry.example:5000", "[2001:db8::1]", "a.io:4430"] {
            assert!(!named_by_default_port(plain), "{plain}");
        }
    }

    #[test]
    fn a_set_list_refuses_a_registry_off_it() {
        for good in [
            "busybox",
            "library/ubuntu",
            "user/repo",
            "ghcr.io/example/train:1",
            "nvcr.io/nvidia/cuda:12",
        ] {
            assert_eq!(admitted(good, Some(&listed())), Ok(()), "{good}");
        }
        for unlisted in [
            "quay.io/x/y",
            "ghcr.io:443/example/train",
            "registry.example/x",
            "ghcr.io.registry.example/x",
            "gcr.io/x/y",
        ] {
            assert_eq!(
                admitted(unlisted, Some(&listed())),
                Err(Refused::Unlisted),
                "{unlisted}"
            );
        }
        let one = vec!["ghcr.io".to_string()];
        assert_eq!(admitted("ghcr.io/example/train:1", Some(&one)), Ok(()));
        assert_eq!(admitted("busybox", Some(&one)), Err(Refused::Unlisted));
        let own = vec!["registry.example:5000".to_string()];
        assert_eq!(admitted("registry.example:5000/x", Some(&own)), Ok(()));
        let wider = vec!["docker.io".to_string(), "quay.io".into()];
        assert_eq!(admitted("quay.io/x/y", Some(&wider)), Ok(()));
    }

    #[test]
    fn a_registry_on_a_loopback_private_or_link_local_address_is_refused_whatever_the_list() {
        let everything = vec![
            "localhost".to_string(),
            "localhost:5000".into(),
            "[::1]:5000".into(),
            "127.0.0.1:5000".into(),
        ];
        for local in [
            "localhost/x",
            "localhost:5000/x",
            "registry.localhost/x",
            "[::1]:5000/x",
            "[::1]/x",
            "[::]:5000/x",
            "[fd00::1]:5000/x",
            "[fe80::1]/x",
            "[::ffff:127.0.0.1]:5000/x",
            "[::ffff:7f00:1]:5000/x",
            "[::ffff:10.0.0.1]/x",
            "127.0.0.1:5000/x",
            "127.1.2.3/x",
            "10.1.2.3:5000/x",
            "172.16.0.1/x",
            "172.31.255.255/x",
            "192.168.1.1:5000/x",
            "169.254.169.254/x",
            "0.0.0.0:5000/x",
            "100.64.0.1/x",
        ] {
            assert_eq!(admitted(local, Some(&everything)), Err(Refused::Local), "{local}");
            assert_eq!(admitted(local, None), Err(Refused::Local), "{local}");
        }
        assert_eq!(admitted("172.32.0.1/x", None), Ok(()));
    }

    #[test]
    fn an_address_is_public_unless_it_is_loopback_private_link_local_or_unspecified_in_v4_or_v6() {
        for local in [
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.0.1",
            "192.168.0.1",
            "169.254.169.254",
            "0.0.0.0",
            "0.1.2.3",
            "100.64.0.1",
            "100.127.255.255",
            "255.255.255.255",
            "224.0.0.1",
            "::",
            "::1",
            "fc00::1",
            "fdff::1",
            "fe80::1",
            "febf::1",
            "fec0::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:169.254.169.254",
            "::127.0.0.1",
            "64:ff9b::10.0.0.1",
        ] {
            assert!(!public(local.parse().unwrap()), "{local}");
        }
        for open in [
            "203.0.113.10",
            "172.32.0.1",
            "100.128.0.1",
            "8.8.8.8",
            "2001:db8::1",
            "2606:4700::1",
            "::ffff:203.0.113.10",
            "64:ff9b::203.0.113.10",
        ] {
            assert!(public(open.parse().unwrap()), "{open}");
        }
    }

    #[test]
    fn the_name_looked_up_is_the_registrys_host_and_docker_ios_is_its_registry() {
        assert_eq!(lookup_name("docker.io"), "registry-1.docker.io");
        assert_eq!(lookup_name("ghcr.io"), "ghcr.io");
        assert_eq!(lookup_name("registry.example:5000"), "registry.example");
        assert_eq!(lookup_name("[::1]:5000"), "::1");
    }

    #[test]
    fn a_reference_reads_as_dockers_with_its_registry_path_tag_and_digest() {
        for good in [
            "busybox".to_string(),
            "busybox:1.36".into(),
            "library/busybox:latest".into(),
            "ghcr.io/example/train:1".into(),
            "nvcr.io/nvidia/pytorch:24.01-py3".into(),
            "localhost:5000/a/b:tag".into(),
            "Registry.Example.com:443/x/y".into(),
            "[::1]:5000/x".into(),
            "a__b/c-d--e/f.g_h:V_1.2-rc".into(),
            format!("ghcr.io/example/train@{DIGEST}"),
            format!("train:1@{DIGEST}"),
            "localhost:5000".into(),
        ] {
            assert!(readable(&good), "{good}");
        }
    }

    #[test]
    fn anything_else_is_refused_before_the_engine_sees_it() {
        for bad in [
            String::new(),
            "Busybox".into(),
            "ghcr.io/Example/train".into(),
            "busybox:".into(),
            ":tag".into(),
            "a//b".into(),
            "a/".into(),
            "/a".into(),
            "a b".into(),
            "a\nb".into(),
            "a\u{1b}[31m".into(),
            "a:tag:more".into(),
            "a:ta g".into(),
            "a:-tag".into(),
            "-a".into(),
            "a-".into(),
            "a..b".into(),
            "a___b".into(),
            format!("@{DIGEST}"),
            "a@sha256:abc".into(),
            "a@sha256".into(),
            "a@1sha:6f8a2e3c9d1b4a5f7e0c2d4b6a8f1e3c".into(),
            format!("a:{}", "t".repeat(129)),
            "a".repeat(256),
            "6f8a2e3c9d1b4a5f7e0c2d4b6a8f1e3c5d7b9a0f2e4c6d8b1a3f5e7c9d0b2a4f".into(),
            "bad_host.example.com:x/a".into(),
            "-host.example.com/a".into(),
            "[::1/a".into(),
        ] {
            assert!(!readable(&bad), "{bad:?}");
        }
        assert!(readable(&format!("a:{}", "t".repeat(128))));
        assert!(readable(&"a".repeat(255)));
    }
}
